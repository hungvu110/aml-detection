# Cảnh báo qua Telegram: hướng dẫn từng bước

Viết ngày 21/12/2026, cho chủ dự án. Tài liệu bám theo kế hoạch ở tài liệu 12 (cảnh báo, mức nghiêm trọng, các phase). **Các bước 1 đến 4 (mục 4) không cần cụm và làm được ngay hôm nay.** Các bước 5 đến 9 cần stack giám sát của phase 1 (tài liệu 12, mục 9). Các khối cấu hình bên dưới nằm trong `deploy/values/monitoring/values.yaml` (pull request gộp phase 1 và 2, vì Secret của bước 5 đã có sẵn); Alertmanager của chart là v0.35.1, có `bot_token_file` và `chat_id_file`.

Alertmanager (thành phần gửi tin) có sẵn tích hợp Telegram, nên không cần dịch vụ nào thêm. Các dữ kiện dùng ở đây lấy từ tài liệu cấu hình của Alertmanager: các tuỳ chọn `bot_token_file` (từ Alertmanager 0.26), `chat_id`, `chat_id_file`, `message_thread_id`, `parse_mode` và `disable_notifications`. **Hãy kiểm tra phiên bản Alertmanager trong chart bạn chọn** (tài liệu 12, mục 13): nếu cũ hơn bản có `chat_id_file`, dùng phương án dự phòng ở bước 6.

## 1. Cuối cùng bạn sẽ có gì

- Một bot Telegram của riêng bạn và một chat (riêng hoặc nhóm) để nó nhắn vào.
- Cảnh báo **critical** đến với âm báo, **warning** đến im lặng và gộp nhóm, cảnh báo đã hết được đánh dấu.
- Token của bot chỉ nằm trong một Kubernetes Secret. **Không bao giờ** nằm trong Git (kho mã là công khai), trong một cuộc chat hay trong ảnh chụp màn hình.

## 2. Bạn cần gì

- Một tài khoản Telegram và ứng dụng (điện thoại hoặc máy tính).
- Một terminal có `curl` và `python3`, và về sau `kubectl` trỏ vào cụm này.
- Nếu một lệnh không in ra gì hoặc trông sai: một hook lệnh cục bộ trên máy này có thể viết lại kết quả của `curl`. Hãy dùng đường dẫn đầy đủ `/usr/bin/curl`.

## 3. Chọn loại chat

|                                                           | Chat riêng với bot | Nhóm có bot                                                              |
| --------------------------------------------------------- | -------------------- | -------------------------------------------------------------------------- |
| Thiết lập                                               | đơn giản nhất    | thêm một bước                                                          |
| Người khác                                             | không               | có (mọi người trong nhóm thấy mọi cảnh báo: tên DAG, pod, bảng) |
| Topic (một luồng cho critical, một luồng cho warning) | không               | có, trong supergroup bật topic (`message_thread_id`)                   |
| Chat id                                                   | số dương          | số âm; supergroup bắt đầu bằng `-100`                              |

Khuyến nghị để bắt đầu: **chat riêng**. Chuyển sang nhóm về sau chỉ đổi một giá trị (chat id).

## 4. Các bước

### Bước 1. Tạo bot (BotFather)

1. Trong Telegram tìm **@BotFather** (có dấu tích xanh) và mở nó.
2. Gửi `/newbot`.
3. Đặt tên, ví dụ `AML Alerts`.
4. Đặt username kết thúc bằng `bot` và chưa ai dùng, ví dụ `aml_alerts_hung_bot`.
5. BotFather trả về một **token** dạng `123456789:<một chuỗi dài chữ và số>`. **Đây là mật khẩu.** Đừng dán nó vào chat, ticket, commit hay ảnh chụp màn hình. Chỉ giữ cho đến khi bước 5 đặt nó vào cụm.
6. Tăng cường bảo mật (không bắt buộc), vẫn trong BotFather: `/setjoingroups` -> chọn bot -> **Disable** (không ai thêm được bot vào nhóm khác).

Nếu token bị lộ: BotFather `/revoke` -> chọn bot. Token cũ ngừng hoạt động ngay; sau đó làm lại bước 5 với token mới.

### Bước 2. Tạo chat

**Chat riêng:** mở liên kết `t.me/<username của bot>`, bấm **Start**. Bot không nhắn cho bạn được trước khi bạn làm việc này.

**Nhóm:** tạo nhóm mới, thêm bot, gửi một tin. Có thể bật **Topics** trong cài đặt nhóm (việc này biến nó thành supergroup).

### Bước 3. Tìm chat id

Gửi một tin bất kỳ trong chat (chat riêng: `hello`; nhóm: `/start@<username của bot>`). Rồi trong một terminal trên máy bạn (token được gõ mà không hiện ra và không vào lịch sử shell):

```bash
read -rs TELEGRAM_TOKEN          # dán token, bấm Enter; không có gì hiện ra
/usr/bin/curl -s "https://api.telegram.org/bot${TELEGRAM_TOKEN}/getUpdates" \
  | python3 -c 'import json,sys; d=json.load(sys.stdin); [print(u["message"]["chat"]) for u in d["result"] if "message" in u]'
```

Bạn nhận được một dòng cho mỗi chat đã nhắn cho bot. Số sau `id` là chat id; **chép đúng như in ra** và xem `type`:

- `'type': 'private'` (chat riêng): id là **số dương**, ví dụ `{'id': 123456789, 'first_name': '...', 'type': 'private'}`. **Không** thêm dấu trừ.
- `'type': 'group'` hoặc `'supergroup'` (nhóm): id là **số âm**, ví dụ `{'id': -1001234567890, 'title': 'AML Alerts', 'type': 'supergroup'}`; giữ dấu trừ (và `-100` của supergroup).

Lưu lại (tên biến phải đúng là `TELEGRAM_CHAT_ID`; gõ sai thì lệnh tiếp theo gửi đi với chat id rỗng):

```bash
TELEGRAM_CHAT_ID=123456789        # số của bạn, có hoặc không có dấu trừ đúng như kết quả in ra
```

Nếu kết quả rỗng (`"result": []`): bot chưa thấy tin nào. Gửi thêm một tin và lặp lại. Nếu thấy `"ok": false`: token sai (mục 8).

### Bước 4. Gửi một tin thử

```bash
/usr/bin/curl -s -X POST "https://api.telegram.org/bot${TELEGRAM_TOKEN}/sendMessage" \
  -d chat_id="${TELEGRAM_CHAT_ID}" -d parse_mode=HTML \
  --data-urlencode text="<b>AML alerts</b>: test message"
```

Chat hiện tin nhắn, và câu trả lời có `"ok":true`. Nếu không, xem mục 8. **Dừng ở đây** nếu stack giám sát chưa chạy; giữ terminal mở, hoặc lặp lại bước 3 và 4 sau (các biến mất khi đóng terminal).

### Bước 5. Đặt token vào cụm (một Secret)

Cần namespace `monitoring` (phase 1 tạo nó). Chạy trong cùng terminal với bước 3 và 4:

```bash
kubectl -n monitoring create secret generic alertmanager-telegram \
  --from-literal=bot_token="${TELEGRAM_TOKEN}" \
  --from-literal=chat_id="${TELEGRAM_CHAT_ID}"
unset TELEGRAM_TOKEN TELEGRAM_CHAT_ID
```

- Secret **không nằm trong Git**. Nếu cụm bị dựng lại, lặp lại bước 5: các Secret khác được `deploy/helm/platform-secrets` tạo ngay trong cụm, còn token này lấy từ BotFather.
- `--from-literal` ghi giá trị không có ký tự xuống dòng ở cuối, đúng thứ mà các tuỳ chọn `*_file` cần.
- Đừng bao giờ in nó ra: không chạy `kubectl get secret ... -o yaml` trên màn hình chia sẻ.

### Bước 6. Cấu hình Alertmanager

Trong `deploy/values/monitoring/values.yaml` (values của chart `kube-prometheus-stack`). Khối dưới đây là toàn bộ phần Telegram.

```yaml
alertmanager:
  alertmanagerSpec:
    secrets: [alertmanager-telegram]          # gắn tại /etc/alertmanager/secrets/alertmanager-telegram/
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
        - receiver: "null"                    # Watchdog luôn bật; gửi nó đi đâu cũng không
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
      - name: telegram-critical               # có âm báo
        telegram_configs:
          - bot_token_file: /etc/alertmanager/secrets/alertmanager-telegram/bot_token
            chat_id_file: /etc/alertmanager/secrets/alertmanager-telegram/chat_id
            parse_mode: HTML
            send_resolved: true
            message: '{{ template "aml.telegram.message" . }}'
      - name: telegram-warning                # im lặng
        telegram_configs:
          - bot_token_file: /etc/alertmanager/secrets/alertmanager-telegram/bot_token
            chat_id_file: /etc/alertmanager/secrets/alertmanager-telegram/chat_id
            parse_mode: HTML
            send_resolved: true
            disable_notifications: true
            message: '{{ template "aml.telegram.message" . }}'
    inhibit_rules:                            # một nguyên nhân, một tin (tài liệu 12, mục 7.4)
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

Ghi chú:

- Mọi quy tắc cảnh báo của tài liệu 12 cần nhãn `severity` (`critical` hoặc `warning`) và các chú thích `summary` (chuyện gì xảy ra), `description` (chi tiết) và `action` (một câu: cần làm gì). Chú thích `runbook` chỉ nằm ở trang Alertmanager và **không** có trong tin nhắn: link tới tệp không bấm được từ Telegram. Giữ văn bản ngắn: Telegram cắt tin nhắn ở 4096 ký tự.
- Với `parse_mode: HTML`, Alertmanager thoát ký tự cho đầu ra của template; đừng viết `<` hay `&` thô trong một tin viết tay.
- **Topic (chỉ nhóm):** thêm `message_thread_id: <số>` vào một receiver để nhắn vào một topic (một topic cho critical, một cho warning).
- **Phương án dự phòng nếu Alertmanager của bạn không có `chat_id_file`:** giữ `bot_token_file`, và viết chat id là `chat_id: -1001234567890` trong values. Riêng chat id không gửi được gì, nhưng nó nêu tên chat của bạn, nên ưu tiên dùng tệp. Nếu đến `bot_token_file` cũng thiếu (trước 0.26), đặt **toàn bộ** cấu hình Alertmanager vào một Secret và trỏ `alertmanager.alertmanagerSpec.configSecret` vào đó, và giữ token chỉ ở đó.
- Merge qua pull request như thường lệ; Argo CD tải lại Alertmanager.

### Bước 7. Thêm các quy tắc

Các quy tắc ở tài liệu 12, mục 7, đặt trong `deploy/k8s/monitoring/rules/` dưới dạng đối tượng `PrometheusRule`. Một ví dụ (quy tắc đĩa, cái đầu tiên cần viết):

```yaml
apiVersion: monitoring.coreos.com/v1
kind: PrometheusRule
metadata:
  name: aml-disk
  namespace: monitoring
  labels: {release: monitoring}         # Prometheus của chart chọn quy tắc theo nhãn này; xác nhận ở phase 1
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

### Bước 8. Thử toàn bộ chuỗi

1. Vào Alertmanager (nó không được mở ra ngoài):
   ```bash
   kubectl -n monitoring port-forward svc/monitoring-kube-prometheus-alertmanager 9093:9093   # release tên `monitoring`
   ```
2. Trong terminal thứ hai, gửi một cảnh báo thử:
   ```bash
   /usr/bin/curl -s -XPOST http://localhost:9093/api/v2/alerts -H 'Content-Type: application/json' -d '[
     {"labels":{"alertname":"TestAlert","severity":"critical"},
      "annotations":{"summary":"Test alert from the setup guide","description":"If you read this on Telegram, the chain works."}}]'
   ```
3. Trong khoảng 30 giây (`group_wait` của critical) một tin có âm báo đến. Một thử nghiệm `severity: warning` đến im lặng sau khoảng 5 phút.
4. Cảnh báo tự kết thúc sau `resolve_timeout` (5 phút) và tin thứ hai kèm dấu tích đến.

Nếu không có gì đến: mục 8.

### Bước 9. Chạy một bài diễn tập thật

Làm theo tài liệu 12, mục 10: scale scheduler về 0 trong 5 phút và xem `AirflowSchedulerDown` bật rồi tắt. Làm khi không có job lớn nào chạy. Rồi đánh dấu danh sách:

- [ ] Một tin critical thử đến với âm báo
- [ ] Một tin warning thử đến im lặng
- [ ] Một tin "đã hết" (resolved) đến
- [ ] Một bài diễn tập thật (scheduler) bật và tắt
- [ ] Token không nằm trong tệp nào của kho mã (`git grep -n "<10 ký tự đầu của token>"` không tìm thấy gì)

## 5. Giờ yên tĩnh, silence và tin "còn sống" hằng ngày

**Giờ yên tĩnh** (cảnh báo warning không gửi ban đêm; critical luôn gửi):

```yaml
alertmanager:
  config:
    time_intervals:
      - name: night
        time_intervals:
          - times: [{start_time: "23:00", end_time: "07:00"}]
            location: Asia/Ho_Chi_Minh        # xác nhận image biết múi giờ; nếu không thì dùng giờ UTC
    route:
      routes:
        - receiver: telegram-warning
          matchers: ['severity="warning"']
          mute_time_intervals: [night]
```

**Silence một cảnh báo** (ví dụ khi bạn đang làm việc với cụm): trong trang Alertmanager (port-forward như bước 8) bấm **Silence**, hoặc từ terminal trong pod `amtool silence add alertname=VmDiskLow --duration=2h --comment="working on disk"`. Telegram không có nút cho việc này.

**Tin "còn sống" hằng ngày** (không bắt buộc): cảnh báo `Watchdog` luôn bật. Gửi nó mỗi ngày một lần, để một ngày không có tin cho bạn biết cụm hoặc chuỗi đang ngừng:

```yaml
        - receiver: telegram-warning
          matchers: ['alertname="Watchdog"']
          repeat_interval: 24h
```

(Thay route `"null"` của Watchdog ở bước 6 bằng route này.)

## 6. Vận hành

| Việc                 | Cách làm                                                                                                                |
| --------------------- | ------------------------------------------------------------------------------------------------------------------------- |
| Đổi token           | BotFather `/revoke`; tạo lại Secret (bước 5, xoá cái cũ trước); xoá pod Alertmanager để nó đọc lại tệp |
| Chuyển sang nhóm    | Chat id mới (bước 3), rồi thay khoá `chat_id` của Secret; không đổi gì trong Git                              |
| Thêm một người    | Thêm họ vào nhóm (họ thấy mọi cảnh báo)                                                                          |
| Tắt tiếng một lúc | Một silence (mục 5)                                                                                                     |
| Dừng mọi tin nhắn  | `kubectl -n monitoring scale statefulset alertmanager-monitoring-kube-prometheus-alertmanager --replicas=0`; scale lại sau                              |

## 7. Tin nhắn trông thế nào

Tiêu đề là mức nghiêm trọng (`CRITICAL` có âm báo, `WARNING` im lặng), không phải trạng thái của cảnh báo. Mỗi cảnh báo có tên, chuyện gì xảy ra, chi tiết và một dòng cần làm gì. Không có link.

```
🔴 CRITICAL

VmDiskLow
VM disk almost full: 17.4% free
Pods are evicted below 15% free.
👉 Pause the IBM DAG and free disk space.
```

Khi nhiều cảnh báo cùng mức đến một lúc thì tiêu đề ghi số lượng (`🟠 WARNING · 3 alerts`). Khi một cảnh báo kết thúc:

```
✅ RESOLVED
• VmDiskLow: VM disk almost full: 17.4% free
```

## 8. Xử lý sự cố

| Bạn thấy                                                                     | Nguyên nhân                                                                                                                              | Cách sửa                                                                                                                                                                                    |
| ------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `401 Unauthorized` hoặc `"ok":false,"error_code":401`                     | Token sai hoặc đã bị thu hồi (thừa khoảng trắng, dán bị cắt)                                                                    | Dán lại bằng `read -rs`; nếu đã thu hồi, lấy token mới từ BotFather                                                                                                               |
| `400 Bad Request: chat not found`                                            | Sai chat id; bạn chưa bấm **Start**; bot không có trong nhóm; id của supergroup thiếu tiền tố `-100`                     | Lặp lại bước 2 và 3, gửi tin mới, đọc lại id                                                                                                                                        |
| `403 Forbidden: bot was blocked by the user` hoặc `kicked from the group` | Bạn đã chặn bot hoặc gỡ nó ra                                                                                                       | Bỏ chặn (Start lại) hoặc thêm lại                                                                                                                                                       |
| `400 can't parse entities`                                                   | `<` hay `&` thô trong một tin gửi bằng tay với `parse_mode=HTML`                                                                | Thoát ký tự (`&lt;`, `&amp;`) hoặc gửi văn bản thường                                                                                                                            |
| `429 Too Many Requests`                                                      | Hơn khoảng 20 tin một phút vào một nhóm                                                                                             | Gộp cảnh báo nhiều hơn (`group_by`, `group_interval` dài hơn)                                                                                                                      |
| Cảnh báo thử hiện trong Alertmanager nhưng không có tin                 | Không route nào khớp (thiếu hoặc sai chính tả nhãn `severity`); một ức chế hoặc silence đang bật; `group_wait` chưa qua | Mở Alertmanager, xem **Status** và **Alerts**, chờ 30 giây (critical) hoặc 5 phút (warning)                                                                                 |
| Log Alertmanager báo `no such file`                                         | Secret có tên khoá khác                                                                                                                | Khoá phải là `bot_token` và `chat_id`; tạo lại Secret (bước 5)                                                                                                                    |
| Alertmanager không khởi động sau một thay đổi                           | Lỗi cú pháp trong values                                                                                                                | `kubectl -n monitoring logs <pod alertmanager> -c config-reloader` và `-c alertmanager`; sửa rồi merge                                                                                 |
| Tin ngừng đến, không ai biết                                              | Telegram lỗi tự nó là một cảnh báo (`MonitoringBroken`, tài liệu 12) nhưng chỉ đến được bạn qua chính kênh đó       | Xem `alertmanager_notifications_failed_total{integration="telegram"}` trên dashboard 6 và trong log Alertmanager: `kubectl -n monitoring logs <pod> -c alertmanager \| grep -i telegram` |

## 9. Danh sách an toàn

- [ ] Token chỉ nằm trong Secret `alertmanager-telegram` (và một lúc ngắn trong một terminal).
- [ ] `git grep -n` phần đầu của token không thấy gì trong kho mã; không ảnh chụp nào hiện nó.
- [ ] Chỉ những người được phép thấy tên pod, DAG và bảng mới ở trong chat.
- [ ] `/setjoingroups` là **Disable** cho bot.
- [ ] Bạn biết `/revoke` ở đâu (BotFather) và cách lặp lại bước 5.
- [ ] Nội dung cảnh báo không có dữ liệu cá nhân hay tên khách hàng: chỉ có tên DAG, tên bảng, con số và tên pod (dữ liệu AML ở lại trong lakehouse).
