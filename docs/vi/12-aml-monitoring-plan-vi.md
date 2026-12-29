# Kế hoạch giám sát và cảnh báo: Prometheus, Grafana, Alertmanager

Viết ngày 21/12/2026. **Đây là kế hoạch: chưa có gì trong đây được dựng.** Các dữ kiện về kho mã và cụm được đọc vào ngày 20 và 21/12/2026. Chỗ nào tên metric hoặc tuỳ chọn của chart **chưa** được đối chiếu với hệ thống thật thì văn bản ghi rõ (cột "Check" = `C`), và phase 1 và 3 có bước xác nhận trước khi một quy tắc dựa vào nó.

Phần Telegram (bot, chat, secret, định tuyến, thử, xử lý sự cố) nằm ở tài liệu 13. Sao lưu **ngoài phạm vi** hiện tại (quyết định của chủ dự án, 21/12/2026).

## 1. Vì sao: hai ngày qua đã cho thấy điều gì

Tất cả những việc dưới đây đã hỏng trên cụm này vào 20 và 21/12/2026 mà không ai được báo. Thời gian là ước chừng.

| # | Chuyện gì xảy ra | Thời gian mất | Cảnh báo sẽ bắt được |
|---|---|---|---|
| 1 | Đĩa của máy ảo Docker còn dưới 15% trống. Kubelet **đuổi khoảng 940 pod** (Keycloak, Postgres, Unity Catalog, driver Spark, worker Airflow); 58 ngày giao dịch lỗi | khoảng 8 giờ | A01, A02, W01, W02 |
| 2 | Scheduler Airflow **crash lặp** (một task còn `running` trong cơ sở dữ liệu trong khi pod đã chết). Airflow không xếp lịch gì | khoảng 2 giờ | A04 |
| 3 | Một task có pod đã chết giữ **slot duy nhất của pool `spark`**; mọi DAG đứng yên | khoảng 1 giờ | A06 |
| 4 | Keycloak chưa sẵn sàng sau khi khởi động lại, nên một job không lấy được token và lỗi | 1 ngày | A09, A05 |
| 5 | Cổng chất lượng đóng trên cả 565 dòng `laundering_pattern` (nối sai khoá) | 1 lần chạy | A05 (task lỗi) |
| 6 | Sau một ngày lỗi, DAG dừng mà không có tiếng động | lặp lại | A05, A10 |
| 7 | Đĩa máy tính (`/`) ở mức 96%; `Docker.raw` vẫn còn lớn | rủi ro | A03, W03 |

Mục tiêu: **biết trong vòng 5 phút** khi nền tảng ngừng chạy, một pipeline dừng, hoặc một đĩa sắp đầy, và **thấy trên một màn hình** mỗi DAG đã đi đến đâu.

## 2. Phạm vi

Trong phạm vi: metric của Kubernetes, máy ảo và đĩa máy tính, Airflow, job Spark, MinIO, Keycloak, Postgres, Unity Catalog, OPA, Argo CD; Prometheus, Alertmanager, Grafana; các quy tắc cảnh báo; Telegram là kênh duy nhất; một dòng runbook cho mỗi cảnh báo.

Chưa nằm trong phạm vi: sao lưu dữ liệu (chủ dự án), gom log (Loki; Spark History Server đã giữ log job), tracing, tính sẵn sàng cao (một node, mỗi thứ một bản), giám sát DataHub/OpenLineage, giám sát chất lượng **mô hình** (tài liệu 07).

**Giới hạn đã biết:** khi Docker Desktop hoặc máy tính tắt, Prometheus cũng tắt và **không có gì cảnh báo**. Đó là chủ ý (tài liệu 08, mục 9: không cam kết khi máy tắt). Ngay sau khi bật, nhiều thứ khởi động lại; thời gian `for` ở mục 7 giữ cho chuyện đó không gây báo động.

## 3. Kiến trúc

```
laptop (host)                      Docker Desktop VM  /  Kubernetes node (14 CPU, 23.4 GiB)
  node_exporter (phase 4)  ─┐         namespace monitoring
  Docker.raw size (textfile)│           Prometheus ──scrape──> kube-state-metrics, node-exporter, kubelet/cAdvisor
                            │              │                    Airflow statsd-exporter, MinIO, Spark operator,
                            └──scrape──────┤                    Argo CD, OPA, Keycloak, pipeline exporter
                                           │
                                           ├── rules (PrometheusRule) ──> Alertmanager ──> Telegram (doc 13)
                                           └── Grafana (dashboard từ ConfigMap trong Git)
```

| Quyết định | Lựa chọn | Lý do |
|---|---|---|
| Bản phân phối | Helm chart `kube-prometheus-stack` từ `https://prometheus-community.github.io/helm-charts`, ghim phiên bản sau khi đọc changelog | Chart gộp sẵn operator, exporter của node và trạng thái, Grafana và các quy tắc Kubernetes có sẵn (tài liệu 08 đã nêu tên nó) |
| Namespace | `monitoring` mới | Namespace `aml` bị ràng bởi chính sách admission cho secret MinIO và bởi project Argo của AML |
| Project Argo CD | `platform` | Chart mang theo CRD và ClusterRole; project `aml` không có quyền cấp cluster (`deploy/argocd/bootstrap/project.yaml`). Thêm kho chart vào `sourceRepos` và `monitoring` vào `destinations` (tệp này được áp dụng bằng tay, xem `deploy/argocd/README.md`) |
| Đồng bộ Argo CD | `ServerSideApply=true` | CRD của operator quá lớn cho kiểu áp dụng phía client |
| Nơi đặt trong Git | `deploy/argocd/apps/monitoring.yaml`, `deploy/values/monitoring/values.yaml`, `deploy/k8s/monitoring/` (quy tắc, dashboard, ServiceMonitor) | Cùng bố cục với các ứng dụng khác |
| Truy cập | Grafana tại `https://grafana.platform.localhost` qua Traefik (chứng chỉ wildcard `aml-local-tls`), dùng mật khẩu admin từ Secret cho tới khi có đăng nhập Keycloak ở phase 3; Prometheus và Alertmanager chỉ qua `kubectl port-forward` | Ít cửa mở hơn; host theo quy tắc của các dịch vụ nền tảng khác (`argocd.platform.localhost`) |
| Bí mật | Mật khẩu admin Grafana và token Telegram chỉ nằm trong Kubernetes Secret; kho mã là công khai | Quy tắc của chủ dự án |

## 4. Ngân sách tài nguyên

Node có 23,4 GiB. (Viết khi một job Spark có 2 executor; với 1 executor, từ 28/12/2026, nó xin 7,0 GiB: tài liệu 08, mục 10.) Một job Spark yêu cầu khoảng 11,2 GiB, nền tảng khoảng 6,7 GiB, nên còn khoảng 5,7 GiB trống khi một job chạy (tài liệu 08 mục 10 và ghi chú ngày 20/12). Stack phải vừa trong khoảng 1,5 GiB và **không được tăng số slot của pool `spark`**.

| Pod | Request / limit (bộ nhớ) | Ghi chú |
|---|---|---|
| Prometheus | 512 Mi / 1 Gi | `retention: 7d`, `retentionSize: 2GB`, chu kỳ lấy mẫu 30 giây, một bản |
| Grafana, kèm sidecar dashboard | 352 Mi / 576 Mi (Grafana 256/384, sidecar 96/192) | cấp từ ConfigMap; không có volume bền. 64 Mi đã bị OOMKilled với sidecar ở lần đồng bộ đầu. Từ 28/12/2026, các plugin nguồn dữ liệu không dùng và sidecar của nguồn dữ liệu đã tắt (`deploy/values/monitoring/README.md`) |
| Alertmanager | 32 Mi / 64 Mi | |
| Operator | 64 Mi / 128 Mi | |
| kube-state-metrics | 64 Mi / 128 Mi | |
| node-exporter | 16 Mi / 64 Mi | một pod (một node) |
| Pipeline exporter (phase 3) | 32 Mi / 64 Mi | |
| **Tổng** | **khoảng 1,1 GiB request, 2,0 GiB limit** | **Ước tính, chưa đo**; đo sau phase 1 và chỉnh lại |

**Đĩa:** đĩa của máy ảo là tài nguyên khan hiếm (20 và 21/12). Prometheus được cấp volume 3 GiB với trần 2 GB, nên không phình thêm được. Cảnh báo đĩa máy ảo (A02) là quy tắc đầu tiên được viết.

## 5. Lấy số liệu từ đâu

`C` = tên metric hoặc tuỳ chọn chart chưa được đối chiếu với hệ thống thật. Phase 1 và 3 bắt đầu bằng việc mở từng `/metrics` và sửa lại văn bản quy tắc.

| Nguồn | Cách lấy | Hiện trạng | Check |
|---|---|---|---|
| Đối tượng Kubernetes (pod, deployment, statefulset, điều kiện node) | kube-state-metrics (có trong chart) | mới | không: tên chuẩn |
| Node: đĩa, bộ nhớ, CPU | node-exporter (có trong chart) trong máy ảo. Đĩa máy ảo là `/dev/vda1`, gắn ở `/var/lib`, `/var/lib/docker` và `/var/lib/kubelet` | mới | `C`: giá trị nhãn `mountpoint` và `device` |
| Container: bộ nhớ, khởi động lại | kubelet / cAdvisor (có trong chart) | mới | không |
| Airflow: nhịp scheduler, task lỗi, slot của pool, thời gian chạy DAG | tuỳ chọn chart `statsd.enabled: true` (exporter `statsd-exporter`, cổng 9102); **hiện là `false`** trong `deploy/values/airflow/values.yaml` | tắt | `C`: tên phụ thuộc bản ánh xạ của exporter đi kèm chart |
| Job Spark | kube-state-metrics trên pod driver (tên kết thúc bằng `-driver`, nhãn `spark-role`) và metric của Spark Operator (chart `spark-operator`, giá trị để bật) | một phần | `C` với operator |
| MinIO: ổ và node ngoại tuyến, dung lượng trống | `metrics.serviceMonitor` của chart MinIO; endpoint cụm cần `MINIO_PROMETHEUS_AUTH_TYPE=public` hoặc bearer token | tắt | `C`: tên đã đổi giữa các bản MinIO |
| Argo CD: sức khoẻ và đồng bộ ứng dụng | tuỳ chọn chart `controller.metrics.enabled` và ServiceMonitor của nó | tắt | `C` |
| OPA: độ trễ quyết định và số lần gọi bị từ chối | OPA có sẵn `/metrics` ở cổng chẩn đoán | bật từ 22/12/2026 (đổi chính sách trong `authz.rego`) | `C` |
| Keycloak | `KC_METRICS_ENABLED=true`; metric ở cổng quản lý (9000 trong Keycloak 26) | tắt | `C` |
| Postgres | `postgres-exporter` (dựng 22/12/2026; role `monitoring` có `pg_monitor`, do provisioner của chart Postgres tạo, mục `provision` trong `deploy/values/postgres/values.yaml`) | `pg_up`, `pg_stat_activity_count`, `pg_database_size_bytes`, khoá, deadlock | `C` |
| Máy chủ Unity Catalog | chưa biết endpoint metric nào; tính sẵn sàng từ kube-state-metrics và readiness probe | chưa | `C` |
| Tiến độ DAG ("số ngày đã xong", "chậm bao nhiêu ngày") | **pipeline exporter**: một dịch vụ Python nhỏ đọc REST API của Airflow và xuất `aml_dag_*` (mục 6.4) | mã mới | thiết kế ở 6.4 |
| Đĩa máy tính và `Docker.raw` | `node_exporter` cài trên máy chủ (cần `sudo`) với một textfile cho kích thước `Docker.raw`; Prometheus lấy qua địa chỉ host của máy ảo | mới | `C`: địa chỉ |

### 5.1 Hiện trạng ngày 22/12/2026 (đã mở endpoint, đã đọc tên metric)

| Ứng dụng | Cách thu | Tên metric | Bỏ qua, và lý do |
|---|---|---|---|
| Spark Operator | PodMonitor trên cổng `metrics` (8080); không đổi ứng dụng | `spark_application_count`, `_running_count`, `_submit_count`, `_success_count`, `_failure_count`, `_success_execution_time_seconds`, `_start_latency_seconds_histogram` (bộ đếm chỉ có nhãn `app_type`: không cho biết job nào) | |
| MinIO | ServiceMonitor với token Bearer ký bằng khoá root (Secret `minio-metrics-token`, hiệu lực 365 ngày, tạo bằng tay), hai endpoint `/cluster` và `/bucket`; không khởi động lại | `minio_cluster_health_status`, `minio_cluster_drive_online_total` / `offline_total`, `minio_cluster_nodes_online_total` / `offline_total`, `minio_cluster_capacity_usable_*`, `minio_cluster_usage_*`, `minio_s3_requests_*`, `minio_s3_traffic_*`, `minio_bucket_usage_*` | |
| Argo CD | PodMonitor trên các cổng `metrics` của controller (8082), server (8083) và repo server (8084) | `argocd_app_info` (nhãn `name`, `health_status`, `sync_status`), `argocd_app_sync_total`, `argocd_git_request_*` | |
| Traefik | PodMonitor trên cổng `metrics` (9100), vốn đã mở | `traefik_service_requests_total` (nhãn `service`, `code`), `traefik_service_request_duration_seconds_*`, `traefik_open_connections` | |
| Airflow | statsd-exporter, bật bằng `statsd.enabled` ngày 22/12/2026 (scheduler, api-server, dag-processor và triggerer khởi động lại khi các DAG đang tạm dừng) | 92 tên ngay lập tức, thêm 61 tên sau khi các task đầu tiên chạy: `airflow_scheduler_heartbeat`, `airflow_dag_processor_heartbeat`, `airflow_pool_open_slots{pool}` (và `_running_slots_spark`, `_queued_slots_spark`), `airflow_task_duration{dag_id,task_id}`, `airflow_operator_successes{operator}`, `airflow_scheduler_orphaned_tasks_*`, `airflow_dag_processing_import_errors`. Bộ đếm `airflow_ti_failures` và `airflow_operator_failures` xuất hiện sau lần lỗi đầu tiên | số ngày đã xong và còn lại (cần pipeline exporter) |
| OPA | PodMonitor `opa`, cổng `diag` (8282) | `authz.rego` cho phép `GET /metrics` (chủ dự án đã duyệt; quyền này không mở đường ghi và không lộ dữ liệu chính sách) | số request và độ trễ theo handler và mã (`http_request_duration_seconds`), Go runtime |
| Keycloak | không | | `metrics-enabled` là tuỳ chọn lúc build image: khởi động lại khi đang tải chính là điều đã làm hỏng job trước đây (R5); tính sẵn sàng lấy từ kube-state-metrics |
| Postgres | `postgres-exporter` | role `monitoring` (`pg_monitor`) | dựng 22/12/2026: kết nối, giao dịch nhàn rỗi, kích thước, deadlock |
| Unity Catalog | không | | máy chủ không có endpoint metric; tính sẵn sàng lấy từ kube-state-metrics |

## 6. Metric, theo thứ tự quan trọng

Thứ tự này là thứ tự đáng xây. Metric là **P1** nếu mất nó tốn hàng giờ công, **P2** nếu nó ngăn hoặc giải thích một sự kiện P1, **P3** nếu chỉ giúp tinh chỉnh.

### 6.1 P1: nền tảng và các đĩa

| Metric | Ý nghĩa | Vì sao quan trọng ở đây |
|---|---|---|
| `node_filesystem_avail_bytes`, `node_filesystem_size_bytes` cho `/dev/vda1` | Chỗ trống của đĩa máy ảo | Kubelet đuổi pod khi còn dưới **15%** trống (`imagefs.available`); đó là sự cố 1 |
| `kube_node_status_condition{condition="DiskPressure"}` | Kubelet đã đang đuổi pod | Cảnh báo cuối cùng trước khi pod chết |
| `node_filesystem_avail_bytes` của `/` trên máy tính | Chỗ trống nơi `Docker.raw` lớn lên | Tệp đã ở mức 168 GB trên đĩa 264 GB |
| `kube_deployment_status_replicas_available`, `kube_statefulset_status_replicas_ready` | Scheduler Airflow, api-server, Unity Catalog, Keycloak, Postgres, MinIO đang chạy | Một job lỗi khi bất kỳ thứ nào trong đó ngừng |
| `kube_pod_container_status_waiting_reason{reason="CrashLoopBackOff"}`, `kube_pod_status_reason{reason="Evicted"}` | Pod gặp sự cố | Sự cố 1 và 2 |
| `kube_pod_container_status_last_terminated_reason{reason="OOMKilled"}` | Một container hết bộ nhớ | Phép thử bộ nhớ Spark thật đầu tiên là các ngày IBM lớn (tài liệu 08 mục 10) |

### 6.2 P1: pipeline

| Metric | Ý nghĩa | Vì sao quan trọng ở đây |
|---|---|---|
| Task Airflow lỗi (`ti_failures`) theo từng DAG | Một ngày lỗi (và DAG có thể dừng) | Sự cố 4, 5, 6; cổng chất lượng đóng làm job thoát với mã 1, nên cổng đóng **chính là** một task lỗi |
| Pool `spark`: số slot trống (`pool.open_slots`) và các driver Spark đang chạy | Slot bị giữ mà không có gì chạy | Sự cố 3 |
| Nhịp (heartbeat) của scheduler Airflow | Scheduler còn sống và đang lặp | Sự cố 2 |
| `aml_dag_last_success_timestamp{dag_id}`, `aml_dag_runs{dag_id,state}` (pipeline exporter) | Tiến độ của từng DAG | Phát hiện một DAG đứng mà không có task lỗi |

### 6.3 P2: dung lượng, xu hướng và phụ thuộc

| Metric | Ý nghĩa |
|---|---|
| `predict_linear` của chỗ trống ở máy ảo và máy tính | Thời gian còn lại đến ngưỡng đuổi pod |
| Bộ nhớ còn trống của node, bộ nhớ container theo pod | Còn chỗ cho một job Spark (7,0 GiB) bên cạnh nền tảng |
| `kube_pod_container_status_restarts_total` | Một dịch vụ khởi động lại lặng lẽ |
| Thời gian chạy của driver Spark (`time() - kube_pod_start_time`) | Một ngày lâu hơn hẳn 3 đến 4 phút |
| MinIO: ổ và node ngoại tuyến, dung lượng trống, mức tăng mỗi bucket mỗi ngày | Sức khoẻ lưu trữ và chi phí mỗi ngày của silver IBM (khoảng 1,15 GB một ngày trên đĩa) |
| `argocd_app_info` (sức khoẻ và đồng bộ) của Argo CD | Một ứng dụng bị lệch hoặc không khoẻ |
| Độ trễ quyết định, tỉ lệ từ chối của OPA | Một thay đổi chính sách xấu |
| Target Prometheus `up == 0`, `notifications_failed_total` của Alertmanager | Chính hệ thống giám sát |

### 6.4 Pipeline exporter (đã dựng 22/12/2026)

Riêng Airflow không nói được "DAG này 6 giờ rồi chưa tiến thêm", và một ngày lỗi vẫn nằm đó trong khi DAG đi tiếp sang các ngày sau. Một script Python nhỏ (`deploy/k8s/monitoring/pipeline-exporter.yaml`, một Deployment trong `monitoring`, khoảng 150 dòng, có test trong `deploy/k8s/monitoring/tests`) đọc cơ sở dữ liệu metadata của Airflow bằng role Postgres chỉ đọc `monitoring` (chỉ SELECT trên `dag` và `dag_run`) và xuất mỗi phút:

| Metric | Nhãn | Ý nghĩa |
|---|---|---|
| `aml_dag_paused` | `dag_id` | 1 khi DAG đang tạm dừng (cảnh báo đứng bỏ qua DAG tạm dừng) |
| `aml_dag_days_done`, `aml_dag_days_total` | `dag_id` | Số ngày (logical date) có run thành công, và số ngày DAG phải phủ (AMLGentex 365, IBM 165) |
| `aml_dag_last_success_timestamp_seconds` | `dag_id` | Lúc kết thúc của run thành công gần nhất |
| `aml_dag_running_runs`, `aml_dag_oldest_running_start_timestamp_seconds` | `dag_id` | Số run đang chạy, và lúc run cũ nhất bắt đầu |
| `aml_dag_failed_runs`, `aml_dag_oldest_failed_end_timestamp_seconds` | `dag_id` | Số run lỗi mà ngày đó chưa thành công lại (ngày được clear và chạy lại sẽ rời khỏi số đếm; run chạy tay, hoặc run không có ngày, rời khỏi số đếm khi DAG đó có một run thành công sau nó) |
| `aml_pipeline_exporter_up` | | 1 khi cơ sở dữ liệu trả lời (bằng 0 thì cảnh báo PipelineExporterDown nổ) |

Nó đọc cơ sở dữ liệu chứ không đọc REST API của Airflow: không phải giữ token, chỉ cần một role chỉ đọc, và image Airflow đã có `psycopg2` nên không phải dựng image riêng. Chưa xuất (không có trong metadata của Airflow): số dòng mỗi ngày và kết quả cổng chất lượng; cổng đóng làm task lỗi nên `PipelineRunFailed` đã bao phủ.

### 6.5 P3: chỉ để tinh chỉnh (dashboard, không phải cảnh báo)

Thời gian chạy theo ngày và theo variant; dữ liệu ghi mỗi ngày (mức tăng bucket MinIO); bộ nhớ executor; tuổi image; tỉ lệ qua của cổng chất lượng theo thời gian (cần bảng tổng hợp `dq_result` mà tài liệu 08 dự định xuất sang Postgres; trước đó, task lỗi là tín hiệu); số ngày còn lại đến khi chứng chỉ `aml-local-tls` hết hạn.

## 7. Cảnh báo, theo thứ tự quan trọng

Mức nghiêm trọng quyết định kênh (tài liệu 13, bước 6 và mục 5): **critical** = tin nhắn có âm báo ngay; **warning** = tin nhắn im lặng, gộp nhóm; **info** = chỉ trên dashboard. `for` là thời gian điều kiện phải giữ nguyên, để một lần khởi động lại không gây báo động.

Các biểu thức là **đề xuất**; chỗ metric có `C` ở mục 5 thì xác nhận tên trước.

### 7.1 Critical (báo ngay)

| Id | Cảnh báo | Điều kiện (PromQL) | For | Việc cần làm |
|---|---|---|---|---|
| A01 | NodeDiskPressure | `kube_node_status_condition{condition="DiskPressure",status="true"} == 1` | 1m | Pod đang bị đuổi. Giải phóng đĩa ngay (runbook R1); tạm dừng DAG IBM |
| A02 | VmDiskLow | `node_filesystem_avail_bytes{device="/dev/vda1"} / node_filesystem_size_bytes{device="/dev/vda1"} < 0.18` | 5m | Đuổi pod bắt đầu ở 0,15. Tạm dừng IBM, giải phóng chỗ (R1) |
| A03 | HostDiskLow | laptop `node_filesystem_avail_bytes{job="host-node", mountpoint="/"} < 25e9` | 5m | `Docker.raw` có thể làm đầy đĩa máy chủ. Tạm dừng IBM; giải phóng chỗ trên `/` (R1) |
| A04 | AirflowSchedulerDown | `kube_deployment_status_replicas_available{deployment="airflow-scheduler"} < 1`, hoặc bộ đếm heartbeat không tăng trong 5 phút | 3m | Tìm task còn `running` mà pod đã chết (R2) |
| A05 | AirflowTaskFailed | tăng của `ti_failures` > 0 trong 15 phút, theo từng DAG | 0m | Một ngày lỗi và DAG có thể dừng. Đọc log; xoá SparkApplication cùng tên trước (R3) |
| A06 | SparkPoolStalled | số slot trống của pool `spark` `== 0` và không có driver Spark nào ở pha Running | 20m | Một task giữ slot với pod đã chết (R2) |
| A07 | PodCrashLooping | `kube_pod_container_status_waiting_reason{reason="CrashLoopBackOff",namespace=~"aml\|platform\|argocd"} == 1` | 5m | Đọc log của pod (R4) |
| A08 | PodEvicted | `sum(kube_pod_status_reason{reason="Evicted"}) > 0` | 5m | Áp lực đĩa hoặc bộ nhớ (R1) |
| A09 | DependencyDown | `kube_deployment_status_replicas_available{deployment=~"unitycatalog-server\|opa\|keycloak"} < 1` hoặc StatefulSet `postgres` sẵn sàng `< 1` hoặc StatefulSet `minio` sẵn sàng `< 3` (ba pod và parity EC:0: mất một là MinIO dừng) | 3m | Job cần các thành phần này để khởi động (R5) |
| A10 | PipelineStalled | `time() - aml_dag_last_success_timestamp{dag_id=~"silver_.*"} > 6*3600 and aml_dag_paused == 0` | 10m | Một DAG không tiến thêm trong 6 giờ (R6) |
| A11 | MonitoringBroken | `up == 0` của các target Prometheus trong `monitoring`, hoặc `increase(alertmanager_notifications_failed_total{integration="telegram"}[15m]) > 0` | 5m | Nếu Telegram lỗi thì không ai được báo: sửa trước (tài liệu 13, mục 8) |

### 7.2 Warning (tin nhắn im lặng)

| Id | Cảnh báo | Điều kiện | For | Ghi chú |
|---|---|---|---|---|
| W01 | VmDiskWarn | Chỗ trống đĩa máy ảo dưới 25% (khoảng 57 GB trên 228 GB) | 15m | Với khoảng 1,15 GB mỗi ngày IBM, 25% chỉ đủ cho dưới 25 ngày |
| W02 | VmDiskWillFill | `predict_linear(node_filesystem_avail_bytes{device="/dev/vda1"}[6h], 24*3600) < 0.15 * node_filesystem_size_bytes{device="/dev/vda1"}` | 30m | Sẽ chạm ngưỡng trong vòng 24 giờ |
| W03 | HostDiskWarn | đĩa `/` máy chủ trống dưới 40 GB | 15m | Còn `DockerRawSlack` (warning, 1h): `Docker.raw` giữ hơn 30 GB mà VM không còn dùng: thu gọn (R1); và `HostMetricMissing` (warning, 15m): node_exporter trên máy chủ chưa cài hoặc không chạy |
| W04 | SparkJobSlow | một driver chạy quá 15 phút (`time() - kube_pod_start_time{namespace="aml",pod=~".+-driver"} > 900`) | 0m | Một ngày thường mất 2,5 đến 4 phút; các ngày IBM lớn chưa được thử |
| W05 | PodRestarting | `increase(kube_pod_container_status_restarts_total{namespace=~"aml\|platform"}[30m]) > 3` | 0m | |
| W06 | NodeMemoryLow | `node_memory_MemAvailable_bytes / node_memory_MemTotal_bytes < 0.10` | 10m | Một job Spark xin 7,0 GiB |
| W07 | ContainerOOMKilled | `kube_pod_container_status_last_terminated_reason{reason="OOMKilled"} == 1` | 0m | Tăng `driver_memory` hoặc `executor_memory` của DAG đó |
| W08 | ArgoAppUnhealthy | `argocd_app_info{health_status!="Healthy"} == 1` hoặc `sync_status="OutOfSync"` | 15m | |
| W09 | MinIOCapacityLow | dung lượng trống khả dụng dưới 20% | 15m | |
| W10 | DagImportErrors | số lỗi nạp DAG của Airflow > 0 | 5m | Một DAG đã merge mà không phân tích được |
| W11 | OpaUnauthorizedCalls | `increase(http_request_duration_seconds_count{code="401"}[15m]) > 0` của OPA | 0m | Thay cho "OpaDenySpike": một quyết định bị từ chối là câu trả lời bình thường (HTTP 200) mà metric không đếm được, nhưng API của OPA trả 401 cho mọi người gọi trừ Unity Catalog, các probe và Prometheus, nên 401 là một pod đã thử việc khác. Còn có OpaServerErrors (5xx) và OpaSlow (p99 trên 0,5 giây) |
| W12 | RuleEvaluationBehind | một nhóm quy tắc chạy quá 80% chu kỳ của nó, hoặc bỏ lỡ hơn một nửa số lần đánh giá trong 15 phút | 15m | Thay `PrometheusMissingRuleEvaluations` của chart, vốn nổ chỉ vì một lần bỏ lỡ của nhóm 30 giây dù mọi nhóm chạy dưới 60 ms |
| W13 | DataHubDown | một deployment hoặc StatefulSet của DataHub không có replica sẵn sàng | 10m | Catalog không trả lời; pipeline không phụ thuộc vào nó (thêm 30/12/2026) |

### 7.5 Cảnh báo cho các ứng dụng (đã dựng ngày 22/12/2026, `deploy/k8s/monitoring/rules-apps.yaml`)

| Cảnh báo | Mức | Khi nào | Vì sao |
|---|---|---|---|
| SparkJobFailed | critical | pod driver ở pha Failed, hoặc Spark Operator đếm được một ứng dụng lỗi | một ngày lỗi làm DAG của nó dừng |
| SparkJobSlow (W04) | warning | một driver chạy quá 15 phút | một ngày thường mất 2,5 đến 4 phút |
| SparkOperatorDown | critical | deployment của controller không sẵn sàng trong 3 phút | không job nào khởi động |
| MinioUnhealthy | critical | `minio_cluster_health_status` dưới 1 trong 5 phút | dữ liệu có thể không đọc được |
| MinioDriveOffline | critical | một ổ ngoại tuyến 5 phút | parity EC:0: không đọc được gì cho tới khi ổ trở lại |
| MinioNodeOffline | warning | một node ngoại tuyến 5 phút | DependencyDown cũng báo |
| MinioCapacityLow | warning | dung lượng trống khả dụng dưới 20% trong 15 phút | trước khi đĩa máy ảo quyết định |
| MinioS3Errors | warning | lỗi S3 phía máy chủ trên 0,1 mỗi giây trong 10 phút | job đọc và ghi phải thử lại |
| ArgoAppUnhealthy | warning | một ứng dụng Degraded, Missing hoặc Suspended trong 15 phút | |
| ArgoAppOutOfSync | warning | một ứng dụng không Synced trong 30 phút | |
| IngressServerErrors | warning | từ 5 câu trả lời lỗi 5xx của một dịch vụ trong 10 phút | do Traefik thấy |

Airflow (`rules-airflow.yaml`): AirflowTaskFailed (A05, critical; bắt được cả bộ đếm mới xuất hiện), SparkPoolStalled (A06, critical: pool đầy mà không có job Spark nào chạy trong 20 phút), AirflowSchedulerStuck (critical: nhịp tim dừng), AirflowDagProcessorStuck, AirflowDagImportErrors và AirflowOrphanedTasks (warning). A10, một DAG đứng mà không có task lỗi, cần pipeline exporter.

Pipeline và Postgres (`rules-pipeline.yaml`): PipelineRunFailed (R3, critical: một ngày lỗi chưa ai sửa, 10 phút; cảnh báo task dừng sau 15), PipelineStalled (A10, critical: không tạm dừng, còn ngày, 4 giờ không có run thành công), PipelinePaused (warning: tạm dừng khi còn ngày, 6 giờ; chốt chặn đĩa tạm dừng IBM), PipelineExporterDown, PostgresDown (critical), PostgresConnectionsHigh, PostgresIdleInTransaction và PostgresDeadlocks (warning). Dashboard: AML: Pipeline progress (thư mục Pipeline) và AML: Postgres (thư mục Services).

### 7.3 Info (dashboard, không có tin nhắn)

Xu hướng thời gian chạy và lượng dữ liệu mỗi ngày; tuổi image; hạn chứng chỉ; cảnh báo `Watchdog` luôn bật (nó chứng minh chuỗi hoạt động; Alertmanager gửi nó đi đâu cũng không, hoặc mỗi ngày một lần lúc 09:00 như tin "còn sống" nếu chủ dự án muốn).

### 7.4 Ức chế (để một nguyên nhân không gửi hai mươi tin)

| Nếu cảnh báo này bật | Thì im lặng các cảnh báo này |
|---|---|
| A01 hoặc A02 hoặc A03 (đĩa) | A07, A08, A09, W05, W07 và mọi cảnh báo Spark |
| A04 (scheduler ngừng) | A05, A06, A10 |
| A09 cho MinIO hoặc Keycloak | A05 |
| A11 (giám sát hỏng) | không gì cả |

## 8. Dashboard (Grafana, cấp từ Git)

Các dashboard nằm trong bốn thư mục: **System**, **Pipeline**, **Services** và **Monitoring** (chú thích `grafana_folder` của từng ConfigMap trong `deploy/k8s/monitoring`). 23 dashboard có sẵn của chart đã được tắt (`grafana.defaultDashboardsEnabled: false`) và được rà soát ngày 22/12/2026: giữ 5 (chép nguyên vào kho mã), gộp 6 vào một dashboard của dự án, bỏ 12.

| Thư mục | Dashboard | Nguồn | Trạng thái |
|---|---|---|---|
| System | **AML: System overview**: đĩa kèm các vạch đuổi pod, DiskPressure, số pod bị đuổi, CPU, bộ nhớ và mạng của node, CPU và bộ nhớ theo namespace, top pod, số lần khởi động lại | của dự án (`dashboard-system-overview.yaml`) | đã dựng; thay cho "AML: platform and disks" |
| System | Node Exporter / Nodes | của chart, giữ | chi tiết một node (đĩa, I/O, bộ nhớ) |
| System | Kubernetes / Compute Resources / Namespace (Pods) | của chart, giữ | đào sâu theo namespace |
| System | Kubernetes / Compute Resources / Pod | của chart, giữ | đào sâu theo pod (ví dụ một driver Spark) |
| Pipeline | **AML: Airflow and pipeline progress**: scheduler còn sống, số run đang chạy, pool `spark` (trống, đang chạy, đang chờ), lỗi, số task Spark xong mỗi giờ và thời gian chạy theo DAG, nhịp tim, task mồ côi | của dự án (`dashboard-airflow-pipeline.yaml`) | đã dựng 22/12; số ngày đã xong và còn lại cần pipeline exporter |
| Pipeline | **AML: Spark jobs**: số ứng dụng đã bắt đầu, thành công và lỗi, thời gian chạy và thời gian khởi động, bộ nhớ của driver và executor | của dự án (`dashboard-spark-jobs.yaml`) | đã dựng 22/12 |
| Services | **AML: Storage (MinIO)**: sức khoẻ, ổ và node, dung lượng, dữ liệu và số object theo bucket, yêu cầu, lỗi và lưu lượng S3 | của dự án (`dashboard-minio.yaml`) | đã dựng 22/12 |
| Services | **AML: Platform services**: sức khoẻ và đồng bộ Argo CD, yêu cầu, lỗi và độ trễ của Traefik, số bản sao sẵn sàng của mọi deployment | của dự án (`dashboard-platform-services.yaml`) | đã dựng 22/12; OPA, Keycloak, Postgres và Unity Catalog không có metric (5.1) |
| Monitoring | Prometheus / Overview, Alertmanager / Overview | của chart, giữ | sức khoẻ của chính hệ thống giám sát |

**Đã gộp** vào "AML: System overview": Compute Resources / Cluster, Nodes Overview, Node (Pods), Node Exporter / USE Method / Cluster và / Node (các panel của chúng đã có trong đó).

**Đã bỏ:** Node Exporter / AIX và MacOS (hệ điều hành khác); Compute Resources / Multi-Cluster (chỉ một cluster); Namespace (Workloads) và Workload (cùng góc nhìn với Pods ở lab này); Kubernetes / Kubelet; Kubernetes / Persistent Volumes (volume hostpath không báo dung lượng thật); năm dashboard Kubernetes / Networking (ít giá trị trên một node; mạng là một panel của dashboard hệ thống); Grafana Overview.

## 9. Các phase

Mỗi phase kết thúc bằng một **phép thử mà chủ dự án xem được**. Mỗi thay đổi đến cụm chỉ qua pull request, merge và Argo CD (quy tắc của chủ dự án); chủ dự án duyệt từng lần merge.

| Phase | Sản phẩm | Tệp | Phép thử (nghiệm thu) | Hoàn tác |
|---|---|---|---|---|
| 0 (không đổi cụm) | Các quyết định (mục 11); bot Telegram và chat (tài liệu 13, bước 1 đến 4) | không | Một tin thử đến Telegram | xoá bot |
| 1 (làm cùng phase 2 trong một pull request, vì Secret chứa token Telegram đã có) | Prometheus, Alertmanager, Grafana, kube-state-metrics, node-exporter trong `monitoring`; dashboard 1 (dashboard 6 là các dashboard Prometheus và Alertmanager có sẵn của chart); quy tắc đĩa máy ảo A01, A02, W01, W02; nối Telegram; các quy tắc hạ tầng A04, A07, A08, A09, W05, W06, W07 (`rules-disk.yaml`, `rules-platform.yaml`) | `deploy/argocd/bootstrap/project.yaml` (bằng tay), `deploy/argocd/apps/monitoring.yaml`, `deploy/values/monitoring/values.yaml`, `deploy/k8s/monitoring/` | Mọi target `up`; % trống của máy ảo trên dashboard bằng `df` trong `minio-0`; vào được Grafana | xoá Application (CRD còn lại; xoá bằng tay) |
| 2 | Nối Telegram (tài liệu 13, bước 5 đến 9); các quy tắc hạ tầng A04, A07, A08, A09, W05, W06, W07 và các ức chế | `deploy/values/monitoring/values.yaml`, `deploy/k8s/monitoring/rules/` | Các bài diễn tập ở mục 10 gửi đúng tin | gỡ receiver |
| 3 | Bật `statsd` của Airflow; metric của MinIO, Spark Operator, Argo CD, OPA, Keycloak; pipeline exporter; các quy tắc pipeline A05, A06, A10, W04, W08 đến W11; dashboard 2 đến 5 | `deploy/values/airflow/values.yaml`, `deploy/values/minio/values.yaml`, chart của các thành phần khác, `monitoring/aml-pipeline-exporter/`, workflow image | Một DAG cố ý lỗi bật A05; dashboard hiện số ngày đã xong của bốn DAG silver | tắt tuỳ chọn |
| 4 | Đĩa máy chủ: `node_exporter` trên máy chủ (127.0.0.1:9100, chỉ collector filesystem và textfile) và kích thước `Docker.raw` (`aml_docker_raw_allocated_bytes`); A03, W03, `DockerRawSlack`, `HostMetricMissing` | `deploy/host/install-host-metrics.sh` (chủ dự án, `sudo`), `deploy/k8s/monitoring/monitors-host.yaml` (ScrapeConfig, đích 192.168.65.2:9100), `rules-host.yaml` | Dung lượng trống của `/` trên dashboard bằng `df` trên máy chủ | `sudo systemctl disable --now aml-docker-raw-metrics.timer prometheus-node-exporter` |
| 5 | Hai tuần tinh chỉnh: ngưỡng, `for`, silence; một trang runbook cho mỗi cảnh báo (R1 đến R6 bên dưới) | `docs/` | Một tuần không có cảnh báo nào bật mà không có nguyên nhân thật | |

Làm phase 1 trước và làm riêng: nó cho cảnh báo đĩa máy ảo, thứ sẽ tiết kiệm nhiều thời gian nhất.

## 10. Diễn tập (cách an toàn để chứng minh một cảnh báo hoạt động)

Chạy khi chủ dự án đang xem và không có job lớn nào chạy. Không bài nào xoá dữ liệu.

| Cảnh báo | Diễn tập | Kết quả mong đợi |
|---|---|---|
| bất kỳ | Gửi một cảnh báo thử vào Alertmanager (tài liệu 13, bước 8) | Một tin Telegram |
| A04 | `kubectl -n aml scale deploy/airflow-scheduler --replicas=0`, chờ 5 phút, scale lại | A04 bật rồi tắt |
| A05 | Chạy một DAG thoát với lỗi | A05 cho DAG đó |
| A07 | Một pod có image thoát ngay (trong namespace thử) | A07 |
| A02 | Không diễn tập bằng cách làm đầy đĩa. Hạ ngưỡng một phút trong một quy tắc thử | A02 bật |

## 11. Các quyết định thuộc về chủ dự án

1. **Chat:** chat riêng với bot, hay một nhóm có bot (nhóm cho phép người thứ hai và các topic). Tài liệu 13 nêu cả hai.
2. **Giờ yên tĩnh:** có tắt cảnh báo warning ban đêm không (quy tắc và `time_intervals` ở tài liệu 13).
3. **Ai cần `sudo`:** phase 4 (`node_exporter` trên máy chủ) do chủ dự án chạy.
4. **Thời gian lưu:** 7 ngày và 2 GB là phỏng đoán cho node này; chỉ tăng khi đĩa máy ảo cho phép.
5. **Đăng nhập Keycloak cho Grafana:** phase 3 hoặc sau; trước đó mật khẩu admin là cửa duy nhất và Grafana chỉ vào được trên máy tính.

## 12. Các dòng runbook (mỗi cái một trang, viết ở phase 5)

| Id | Vấn đề | Việc đầu tiên |
|---|---|---|
| R1 | Đĩa thấp hoặc áp lực đĩa | Tạm dừng các DAG IBM; liệt kê cái gì đã lớn (`du` trong MinIO, kích thước `Docker.raw`); giải phóng log và các tệp Delta cũ (chủ dự án duyệt từng lần xoá). **Đừng tăng giới hạn đĩa Docker**: `Docker.raw` là tệp thưa không bao giờ trả khối về (22/12/2026: 197 GiB trên máy chủ cho 147 GB dùng trong VM, và `fstrim` trong VM không đổi gì), còn hạ giới hạn thì xoá cả đĩa ảo. Muốn lấy lại chỗ: tạm dừng DAG, chờ job Spark đang chạy xong, tắt Docker Desktop (`pgrep -a qemu` phải trống), chạy `virt-sparsify --in-place ~/.docker/desktop/vms/0/data/Docker.raw` (gói `libguestfs-tools`; không cần thêm chỗ; 197 GiB về 145 GiB), bật lại Docker và làm theo quy trình khởi động lại. Làm khi cảnh báo `DockerRawSlack` nổ hoặc đĩa máy chủ còn dưới 30 GB. Chốt chặn đĩa (`deploy/k8s/monitoring/disk-guard.yaml`, mỗi 2 phút) đặt pool `spark` về 0 slot khi đĩa máy chủ còn dưới 25 GB hoặc đĩa máy ảo dưới 36,3 GiB (39e9 byte; kubelet đuổi pod ở 15% của 228 GiB, tức 34,2 GiB); không job Spark mới nào bắt đầu và `SparkPoolStalled` nổ. Nó không bao giờ trả slot lại: khi đĩa ổn, tự đặt pool `spark` về 1 slot. Danh tính của nó, client Keycloak `airflow-disk-guard`, chỉ có quyền Pool GET, LIST và PUT trong Airflow (PostSync Job của `deploy/helm/airflow`, `files/bootstrap.py`, bước 3); `DiskGuardFailing` báo khi nó không nhìn thấy hoặc không làm được |
| R2 | Scheduler crash hoặc một task giữ pool | Tìm các task ở `queued`, `running`, `restarting` mà pod đã mất; đặt trạng thái của chúng về trống trong cơ sở dữ liệu Airflow (không dùng `tasks clear` vì nó thành `restarting`); xoá SparkApplication `FAILED` cũ cùng tên; khởi động lại pod scheduler |
| R3 | Một ngày lỗi | Đọc log driver (Spark History Server); xoá SparkApplication `FAILED` của ngày đó; xoá trạng thái task; ngày đó tự ghi đè |
| R4 | Crash lặp | `kubectl describe` và log của lần chạy trước; kiểm tra đĩa, bộ nhớ, Secret bị thiếu |
| R5 | Một phụ thuộc ngừng chạy | Chờ vài phút sau khi khởi động lại (Keycloak và Postgres chậm); một job khởi động trước đó lỗi với lỗi kết nối và phải chạy lại |
| R6 | Một DAG đứng | DAG có đang tạm dừng không? Pool có đầy không? Cảm biến có đang chờ DAG giao dịch không? Có run tay nào chặn run theo lịch của cùng ngày không? |

## 13. Chưa kiểm chứng

| Mục | Hậu quả nếu sai | Cách kiểm tra |
|---|---|---|
| Node-exporter trong máy ảo Docker Desktop báo `/dev/vda1` với các điểm gắn nêu trên | A01 đến A03 đọc nhầm đĩa | Mở `/metrics` của node-exporter ở phase 1 |
| Bản ánh xạ statsd của chart Airflow cho `ti_failures`, heartbeat và slot của pool đúng tên dùng ở đây | Quy tắc A04 đến A06 không bao giờ bật | Bật `statsd` và đọc `/metrics` ở phase 3 |
| Chart Spark Operator xuất metric SparkApplication với một giá trị trong phiên bản chart này | W04 và A06 dùng metric của pod thay thế | Đọc values của chart ở phase 3 |
| Tên metric của MinIO trong phiên bản chart này (5.4.0) | A09 và W09 | Đọc `/minio/v2/metrics/cluster` ở phase 3 |
| Prometheus vừa trong 1 Gi với số chuỗi của stack này | Prometheus bị OOM | Đo sau phase 1 |
| Máy chủ lấy được từ máy ảo (một địa chỉ host) | A03 và W03 | Phase 4 |
| ~~Alertmanager 0.26 trở lên có trong phiên bản chart đã chọn~~ **Đã kiểm tra 21/12/2026:** chart 96.9.1 dùng Alertmanager v0.35.1, có `bot_token_file` và `chat_id_file` | | |
