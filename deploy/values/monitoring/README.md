# Monitoring

Prometheus, Alertmanager (messages to Telegram), Grafana, kube-state-metrics and node-exporter for the local Docker Desktop cluster.
Plan, metrics and alerts: `docs/eng/12-aml-monitoring-plan-en.md`. Telegram setup: `docs/eng/13-aml-telegram-alerting-guide-en.md`.

| | |
|---|---|
| Chart | `prometheus-community/kube-prometheus-stack` 96.9.1 (operator v0.96.0, Alertmanager v0.35.1) from `https://prometheus-community.github.io/helm-charts` |
| Release / namespace | `monitoring` in `monitoring` |
| Applications | `monitoring` (the chart, wave 7) and `monitoring-config` (the rules and dashboards of `deploy/k8s/monitoring`, wave 8); both in the Argo CD project `platform` (the chart ships CRDs and ClusterRoles) |
| Files | `values.yaml` = our overrides; `upstream-values.yaml` = the untouched defaults (`/usr/local/bin/helm show values prometheus-community/kube-prometheus-stack --version 96.9.1`; CI checks they are identical) |

## Secrets (not in Git)

| Secret | Keys | How |
|---|---|---|
| `alertmanager-telegram` | `bot_token`, `chat_id` | by hand, `docs/eng/13`, step 5 |
| `grafana-admin` | `admin-user`, `admin-password` | `deploy/helm/platform-secrets` (idempotent; never rotates an existing key) |

Read the Grafana password when you need it, without printing it to a shared screen:
`kubectl -n monitoring get secret grafana-admin -o jsonpath='{.data.admin-password}' | base64 -d`.

## Reaching the tools

Grafana: **https://grafana.platform.localhost** (Traefik; the wildcard certificate of the local CA, so import `~/.config/aml/tls/ca.crt` in the browser once, as for the other hosts). Sign in as `admin`; the password is in the Secret `grafana-admin` (command above). The Keycloak login comes in phase 3.
Prometheus and Alertmanager are not exposed; use port-forward (Grafana too, if the ingress is down):

```bash
kubectl -n monitoring port-forward svc/monitoring-grafana 3000:80                              # Grafana  http://localhost:3000  (user admin)
kubectl -n monitoring port-forward svc/monitoring-kube-prometheus-prometheus 9090:9090         # Prometheus
kubectl -n monitoring port-forward svc/monitoring-kube-prometheus-alertmanager 9093:9093       # Alertmanager (test alert: docs/eng/13, step 8)
```

## What was changed from the chart defaults, and why

| Change | Why |
|---|---|
| etcd, scheduler, controller-manager, kube-proxy, API server, CoreDNS monitors off | The control plane of Docker Desktop is not scraped from a pod; CoreDNS and kube-dns would create Services in `kube-system`, which the project `platform` may not write |
| `kubelet.namespace: monitoring` and `serviceMonitor.insecureSkipVerify: true` | The Service of the kubelet is created in the project's own namespace; the kubelet certificate of Docker Desktop is self-signed |
| Only the recording rules, `general`, `alertmanager`, `prometheus`, `prometheusOperator`, `kubeStateMetrics` of the stock rules stay | The other stock alerts (CPU overcommit, volume fill on hostpath volumes, ...) are noise on one node; our alerts are in `deploy/k8s/monitoring/rules-*.yaml` |
| Operator webhook and TLS off | One operator on one node; no certificate job to fail under Argo CD |
| Prometheus: 7 days, 2 GB, 3 GiB volume, memory limit 1 Gi | The disk of the VM is the scarce resource (doc 12, section 4) |
| Grafana without a volume, with `testFramework` off | The dashboards are in Git; the chart's test Pod is a Helm `test` hook, which Argo CD does not run |
| Grafana: only the Prometheus and Alertmanager data sources, its own alerting off, no plugin download, no version checks nor usage statistics | Grafana starts one process for each data source plugin, 15 of them; without the unused ones it needs half the memory (28 Dec 2026, to make room for DataHub). To use another data source, take its plugin out of `disable_plugins` |
| The data sources are read once, by an init container (`initDatasources`, `watchMethod: LIST`) | The sidecar that watched them used 80 MiB for two entries that never change. After a change of the data sources, restart Grafana |

## First sync: what to check (doc 12, section 13)

1. All targets are `up` in Prometheus (Status > Targets). The kubelet target is the one most likely to need a change.
2. node-exporter reports the device `/dev/vda1`: query `node_filesystem_avail_bytes{device="/dev/vda1"}`. If it is empty, the alert `VmDiskMetricMissing` fires after 15 minutes and the label in `rules-disk.yaml` must be fixed.
3. Telegram: send the test alert of `docs/eng/13`, step 8.
