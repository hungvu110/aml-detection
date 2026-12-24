# Telegram alerting: step-by-step setup

Written on 21 Dec 2026, for the owner. It follows the plan in document 12 (alerts, severities, phases). **Steps 1 to 4 (section 4) need no cluster and can be done today.** Steps 5 to 9 need the monitoring stack of phase 1 (document 12, section 9). The config blocks below are in `deploy/values/monitoring/values.yaml` (pull request of phase 1 and 2 together, because the Secret of step 5 already exists); the chart's Alertmanager is v0.35.1, which has `bot_token_file` and `chat_id_file`.

Alertmanager (the component that sends the messages) has a Telegram integration of its own, so no extra service is needed. The facts used here come from the Alertmanager configuration reference: the options `bot_token_file` (since Alertmanager 0.26), `chat_id`, `chat_id_file`, `message_thread_id`, `parse_mode` and `disable_notifications`. **Check the version of Alertmanager in the chart you pick** (document 12, section 13): if it is older than the one that has `chat_id_file`, use the fallback in step 6.

## 1. What you will have at the end

- A Telegram bot of your own and a chat (private or a group) where it writes.
- **Critical** alerts arrive with sound, **warnings** arrive silently and grouped, resolved alerts are marked.
- The bot token lives in a Kubernetes Secret only. It is **never** in Git (the repository is public), in a chat or in a screenshot.

## 2. What you need

- A Telegram account and the app (phone or desktop).
- A terminal with `curl` and `python3`, and later `kubectl` pointed at this cluster.
- If a command prints nothing or looks wrong: a local command hook on this machine may rewrite `curl` output. Use the full path `/usr/bin/curl`.

## 3. Decide the chat type

| | Private chat with the bot | Group with the bot |
|---|---|---|
| Setup | simplest | one more step |
| Other people | no | yes (everyone in the group sees every alert: DAG, pod and table names) |
| Topics (a thread for critical, one for warnings) | no | yes, in a supergroup with topics on (`message_thread_id`) |
| Chat id | positive number | negative number; a supergroup starts with `-100` |

Recommended to start: **a private chat**. Moving to a group later changes one value (the chat id).

## 4. The steps

### Step 1. Create the bot (BotFather)

1. In Telegram search for **@BotFather** (it has a blue check mark) and open it.
2. Send `/newbot`.
3. Give it a name, for example `AML Alerts`.
4. Give it a username that ends in `bot` and is not taken, for example `aml_alerts_hung_bot`.
5. BotFather answers with a **token** that looks like `123456789:<a long string of letters and digits>`. **This is a password.** Do not paste it in a chat, a ticket, a commit or a screenshot. Keep it only until step 5 puts it in the cluster.
6. Optional hardening, still in BotFather: `/setjoingroups` -> choose the bot -> **Disable** (nobody else can add it to other groups).

If the token leaks: BotFather `/revoke` -> choose the bot. The old token stops working at once; then repeat step 5 with the new token.

### Step 2. Create the chat

**Private chat:** open the link `t.me/<the username of the bot>`, press **Start**. A bot cannot write to you before you do this.

**Group:** create a new group, add the bot, send one message. Optionally turn **Topics** on in the group settings (this makes it a supergroup).

### Step 3. Find the chat id

Send any message in the chat (private: `hello`; group: `/start@<the username of the bot>`). Then, in a terminal on your machine (the token is typed without being shown and is not stored in the shell history):

```bash
read -rs TELEGRAM_TOKEN          # paste the token, press Enter; nothing appears
/usr/bin/curl -s "https://api.telegram.org/bot${TELEGRAM_TOKEN}/getUpdates" \
  | python3 -c 'import json,sys; d=json.load(sys.stdin); [print(u["message"]["chat"]) for u in d["result"] if "message" in u]'
```

You get one line for each chat that wrote to the bot. The number after `id` is the chat id; **copy it exactly as printed** and look at `type`:

- `'type': 'private'` (a private chat): the id is a **positive** number, for example `{'id': 123456789, 'first_name': '...', 'type': 'private'}`. Do **not** add a minus sign.
- `'type': 'group'` or `'supergroup'` (a group): the id is **negative**, for example `{'id': -1001234567890, 'title': 'AML Alerts', 'type': 'supergroup'}`; keep the minus sign (and the `-100` of a supergroup).

Save it (the variable is named exactly `TELEGRAM_CHAT_ID`; a typo means the next command sends an empty chat id):

```bash
TELEGRAM_CHAT_ID=123456789        # your number, with or without a minus sign exactly as in the output
```

If the result is empty (`"result": []`): the bot has not seen a message yet. Send another one and repeat. If you see `"ok": false`: the token is wrong (section 8).

### Step 4. Send a test message

```bash
/usr/bin/curl -s -X POST "https://api.telegram.org/bot${TELEGRAM_TOKEN}/sendMessage" \
  -d chat_id="${TELEGRAM_CHAT_ID}" -d parse_mode=HTML \
  --data-urlencode text="<b>AML alerts</b>: test message"
```

The chat shows the message, and the answer contains `"ok":true`. If not, see section 8. **Stop here** if the monitoring stack is not up yet; keep the terminal open, or repeat steps 3 and 4 later (the variables disappear when the terminal closes).

### Step 5. Put the token in the cluster (a Secret)

Needs the namespace `monitoring` (phase 1 creates it). Run it in the same terminal as steps 3 and 4:

```bash
kubectl -n monitoring create secret generic alertmanager-telegram \
  --from-literal=bot_token="${TELEGRAM_TOKEN}" \
  --from-literal=chat_id="${TELEGRAM_CHAT_ID}"
unset TELEGRAM_TOKEN TELEGRAM_CHAT_ID
```

- The Secret is **not in Git**. If the cluster is rebuilt, repeat step 5: the other Secrets are made inside the cluster by `deploy/helm/platform-secrets`, but this token comes from BotFather.
- `--from-literal` writes the value without a trailing newline, which is what the `*_file` options need.
- Never print it: do not run `kubectl get secret ... -o yaml` on a shared screen.

### Step 6. Configure Alertmanager

In `deploy/values/monitoring/values.yaml` (the values of the `kube-prometheus-stack` chart). The block below is the whole Telegram part.

```yaml
alertmanager:
  alertmanagerSpec:
    secrets: [alertmanager-telegram]          # mounted at /etc/alertmanager/secrets/alertmanager-telegram/
  config:
    global:
      resolve_timeout: 5m
    route:
      receiver: "null"
      group_by: [alertname, namespace]
      group_wait: 30s
      group_interval: 5m
      repeat_interval: 12h
      routes:
        - receiver: "null"                    # Watchdog always fires; send it nowhere
          matchers: ['alertname="Watchdog"']
        - receiver: telegram-critical
          matchers: ['severity="critical"']
          group_wait: 30s
          repeat_interval: 1h
        - receiver: telegram-warning
          matchers: ['severity="warning"']
          group_wait: 5m
          group_interval: 15m
          repeat_interval: 12h
    receivers:
      - name: "null"
      - name: telegram-critical               # with sound
        telegram_configs:
          - bot_token_file: /etc/alertmanager/secrets/alertmanager-telegram/bot_token
            chat_id_file: /etc/alertmanager/secrets/alertmanager-telegram/chat_id
            parse_mode: HTML
            send_resolved: true
            message: '{{ template "aml.telegram.message" . }}'
      - name: telegram-warning                # silent
        telegram_configs:
          - bot_token_file: /etc/alertmanager/secrets/alertmanager-telegram/bot_token
            chat_id_file: /etc/alertmanager/secrets/alertmanager-telegram/chat_id
            parse_mode: HTML
            send_resolved: true
            disable_notifications: true
            message: '{{ template "aml.telegram.message" . }}'
    inhibit_rules:                            # one cause, one message (document 12, section 7.4)
      - source_matchers: ['alertname=~"NodeDiskPressure|VmDiskLow|HostDiskLow"']
        target_matchers: ['alertname=~"PodCrashLooping|PodEvicted|DependencyDown|PodRestarting|ContainerOOMKilled|SparkJobSlow"']
      - source_matchers: ['alertname="AirflowSchedulerDown"']
        target_matchers: ['alertname=~"AirflowTaskFailed|SparkPoolStalled|PipelineStalled"']
    templates: ["/etc/alertmanager/config/*.tmpl"]
  templateFiles:
    aml.tmpl: |-
      {{ define "aml.telegram.message" -}}
      {{ if .Alerts.Firing -}}
      {{ $sev := (index .Alerts.Firing 0).Labels.severity -}}
      {{ if eq $sev "critical" }}🔴 <b>CRITICAL</b>{{ else if eq $sev "warning" }}🟠 <b>WARNING</b>{{ else }}🔵 <b>{{ $sev | toUpper }}</b>{{ end }}{{ if gt (len .Alerts.Firing) 1 }} · {{ len .Alerts.Firing }} alerts{{ end }}
      {{ range .Alerts.Firing }}
      <b>{{ .Labels.alertname }}</b>
      {{ .Annotations.summary }}
      {{ if .Annotations.description }}{{ .Annotations.description }}
      {{ end }}{{ if .Annotations.action }}👉 {{ .Annotations.action }}
      {{ end }}{{ end }}{{ end }}
      {{- if .Alerts.Resolved }}{{ if .Alerts.Firing }}
      {{ end }}✅ <b>RESOLVED</b>{{ if gt (len .Alerts.Resolved) 1 }} · {{ len .Alerts.Resolved }} alerts{{ end }}
      {{ range .Alerts.Resolved }}• {{ .Labels.alertname }}: {{ .Annotations.summary }}
      {{ end }}{{ end }}
      {{- end }}
```

Notes:

- Every alert rule of document 12 needs the label `severity` (`critical` or `warning`) and the annotations `summary` (what happened), `description` (the detail) and `action` (one sentence: what to do). The annotation `runbook` stays on the Alertmanager page and is **not** in the message: a link to a file cannot be opened from Telegram. Keep the text short: Telegram cuts a message at 4096 characters.
- With `parse_mode: HTML`, Alertmanager escapes the template output; do not write a raw `<` or `&` in a hand-made message.
- **Topics (group only):** add `message_thread_id: <number>` to a receiver to write to one topic (one topic for critical, one for warnings).
- **Fallback if `chat_id_file` is not in your Alertmanager:** keep `bot_token_file`, and write the chat id as `chat_id: -1001234567890` in the values. A chat id alone cannot send anything, but it does name your chat, so prefer the file. If even `bot_token_file` is missing (before 0.26), put the **whole** Alertmanager configuration in a Secret and point `alertmanager.alertmanagerSpec.configSecret` at it, and keep the token only there.
- Merge by pull request as usual; Argo CD reloads Alertmanager.

### Step 7. Add the rules

The rules of document 12, section 7, go in `deploy/k8s/monitoring/rules/` as `PrometheusRule` objects. One example (the disk rule, the first to write):

```yaml
apiVersion: monitoring.coreos.com/v1
kind: PrometheusRule
metadata:
  name: aml-disk
  namespace: monitoring
  labels: {release: monitoring}         # the chart's Prometheus selects rules by this label; confirm it in phase 1
spec:
  groups:
    - name: aml-disk
      rules:
        - alert: VmDiskLow
          expr: node_filesystem_avail_bytes{device="/dev/vda1"} / node_filesystem_size_bytes{device="/dev/vda1"} < 0.18
          for: 5m
          labels: {severity: critical}
          annotations:
            summary: "VM disk almost full: {{ $value | humanizePercentage }} free"
            description: "Pods are evicted below 15% free."
            action: "Pause the IBM DAG and free disk space."
            runbook: "docs/eng/12-aml-monitoring-plan-en.md section 12, R1"
```

### Step 8. Test the whole chain

1. Reach Alertmanager (it is not exposed):
   ```bash
   kubectl -n monitoring port-forward svc/monitoring-kube-prometheus-alertmanager 9093:9093   # release name `monitoring`
   ```
2. In a second terminal, send a test alert:
   ```bash
   /usr/bin/curl -s -XPOST http://localhost:9093/api/v2/alerts -H 'Content-Type: application/json' -d '[
     {"labels":{"alertname":"TestAlert","severity":"critical"},
      "annotations":{"summary":"Test alert from the setup guide","description":"If you read this on Telegram, the chain works."}}]'
   ```
3. Within about 30 seconds (the `group_wait` of critical) a message with sound arrives. A `severity: warning` test arrives silently after about 5 minutes.
4. The alert resolves by itself after `resolve_timeout` (5 minutes) and a second message with a check mark arrives.

If nothing arrives: section 8.

### Step 9. Run a real drill

Follow document 12, section 10: scale the scheduler to 0 for 5 minutes and watch `AirflowSchedulerDown` fire and resolve. Do it when no big job runs. Then tick the list:

- [ ] A critical test arrived with sound
- [ ] A warning test arrived silently
- [ ] A resolved message arrived
- [ ] A real drill (scheduler) fired and resolved
- [ ] The token is in no file of the repository (`git grep -n "<the first 10 characters of your token>"` finds nothing)

## 5. Quiet hours, silences and a daily "alive" message

**Quiet hours** (warnings are not sent at night; critical always are):

```yaml
alertmanager:
  config:
    time_intervals:
      - name: night
        time_intervals:
          - times: [{start_time: "23:00", end_time: "07:00"}]
            location: Asia/Ho_Chi_Minh        # confirm the image knows time zones; otherwise use UTC hours
    route:
      routes:
        - receiver: telegram-warning
          matchers: ['severity="warning"']
          mute_time_intervals: [night]
```

**Silence an alert** (for example while you work on the cluster): in the Alertmanager page (port-forward as in step 8) press **Silence**, or from a terminal inside the pod `amtool silence add alertname=VmDiskLow --duration=2h --comment="working on disk"`. Telegram has no buttons for this.

**Daily "alive" message** (optional): the `Watchdog` alert always fires. Send it once a day, so a day without the message tells you that the cluster or the chain is down:

```yaml
        - receiver: telegram-warning
          matchers: ['alertname="Watchdog"']
          repeat_interval: 24h
```

(Replace the `"null"` route of Watchdog in step 6 with this.)

## 6. Operating it

| Task | How |
|---|---|
| Rotate the token | BotFather `/revoke`; make the Secret again (step 5, delete the old one first); delete the Alertmanager pod so it re-reads the file |
| Move to a group | New chat id (step 3), then replace the `chat_id` key of the Secret; no change in Git |
| Add a person | Add them to the group (they see every alert) |
| Mute for a while | A silence (section 5) |
| Stop all messages | `kubectl -n monitoring scale statefulset alertmanager-monitoring-kube-prometheus-alertmanager --replicas=0`; scale back after |

## 7. What the messages look like

The title is the severity (`CRITICAL` with sound, `WARNING` silent), not the state of the alert. Each alert has its name, what happened, the detail and one line of what to do. No links.

```
🔴 CRITICAL

VmDiskLow
VM disk almost full: 17.4% free
Pods are evicted below 15% free.
👉 Pause the IBM DAG and free disk space.
```

When several alerts of one severity arrive together the title says how many (`🟠 WARNING · 3 alerts`). When an alert ends:

```
✅ RESOLVED
• VmDiskLow: VM disk almost full: 17.4% free
```

## 8. Troubleshooting

| What you see | Cause | Fix |
|---|---|---|
| `401 Unauthorized` or `"ok":false,"error_code":401` | Wrong or revoked token (an extra space, a cut paste) | Paste it again with `read -rs`; if revoked, take the new one from BotFather |
| `400 Bad Request: chat not found` | Wrong chat id (for example a minus sign added to a private chat id, or a typo in the variable name); you did not press **Start**; the bot is not in the group; a supergroup id lacks the `-100` prefix | Repeat steps 2 and 3, send a new message, read the id again |
| `403 Forbidden: bot was blocked by the user` or `kicked from the group` | You blocked the bot or removed it | Unblock it (Start again) or add it back |
| `400 can't parse entities` | A raw `<` or `&` in a message sent by hand with `parse_mode=HTML` | Escape them (`&lt;`, `&amp;`) or send plain text |
| `429 Too Many Requests` | More than about 20 messages a minute to one group | Group alerts more (`group_by`, longer `group_interval`) |
| The test alert shows in Alertmanager but no message | No route matches (the label `severity` is missing or misspelt); an inhibition or a silence is active; `group_wait` has not passed | Open Alertmanager, look at **Status** and **Alerts**, wait 30 s (critical) or 5 min (warning) |
| Alertmanager log says `no such file` | The Secret has other key names | The keys must be `bot_token` and `chat_id`; recreate the Secret (step 5) |
| Alertmanager does not start after a change | A syntax error in the values | `kubectl -n monitoring logs <alertmanager pod> -c config-reloader` and `-c alertmanager`; fix and merge |
| Messages stopped, nobody knows | Telegram failing is itself an alert (`MonitoringBroken`, document 12) but it can only reach you through the same channel | Look at `alertmanager_notifications_failed_total{integration="telegram"}` on the dashboard 6 and in the Alertmanager log: `kubectl -n monitoring logs <pod> -c alertmanager \| grep -i telegram` |

## 9. Safety checklist

- [ ] The token is only in the Secret `alertmanager-telegram` (and for a short time in one terminal).
- [ ] `git grep -n` for the first 10 characters of your token finds nothing in the repository; no screenshot shows it.
- [ ] Only people who may see pod, DAG and table names are in the chat.
- [ ] `/setjoingroups` is **Disable** for the bot.
- [ ] You know where `/revoke` is (BotFather) and how to repeat step 5.
- [ ] The alert text carries no personal data or customer names: it holds DAG names, table names, numbers and pod names only (the AML data stays in the lakehouse).
