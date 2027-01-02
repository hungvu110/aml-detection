# AML: Kiến trúc dữ liệu tổng thể

Tài liệu 08. Gom các quyết định đã chốt ở tài liệu 02–07 thành một kiến trúc hoàn chỉnh, đi từ tổng thể xuống chi tiết từng module, và thêm module mới **quản trị dữ liệu và chất lượng dữ liệu** (DataHub + Great Expectations). Các bảng, bucket và công cụ mới được đánh dấu "(mới)"; tất cả đã được duyệt và áp dụng vào các tài liệu khác ngày 10/12/2026 (mục 12).

Cách đọc: mục 1 là bức tranh chung; mục 2–8 là từng module; mục 9–10 là những phần còn thiếu mà tôi bổ sung và ngân sách tài nguyên; mục 11–12 là việc chưa kiểm chứng và các đề xuất đã duyệt.

## 1. Tổng thể

### 1.1 Bài toán và ràng buộc

| Ràng buộc | Hệ quả cho kiến trúc |
|---|---|
| Một laptop: 16 core, 32 GB RAM, khoảng 300 GB SSD | Mọi thứ batch; tối đa một job Spark lớn chạy cùng lúc; mỗi dịch vụ phải có giới hạn tài nguyên (mục 10) |
| Không có máy chạy 24/7 | Airflow `catchup=True`: tắt máy vài ngày, bật lại thì các ngày bị lỡ tự chạy bù theo thứ tự |
| Dữ liệu là file tĩnh (AMLGentex, IBM, OpenSanctions) | Cần một bộ "phát lại" (replayer) để giả lập nguồn gửi file mỗi ngày (mục 2) |
| Chỉ dùng mã nguồn mở, chạy trên k8s Docker Desktop | Không có dịch vụ quản lý; mọi thành phần tự chạy trong cụm một node |
| Phải mang sang Databricks Free Edition để trình diễn | Giữ đúng mô hình ba cấp catalog.schema.table và Delta; không phụ thuộc tính năng riêng của UC OSS |
| AML: nhãn là quyền nhạy cảm nhất; điều tra viên không vào lakehouse | Nhãn nằm ở catalog riêng; điều tra viên chỉ làm việc qua Case API |

### 1.2 Sáu nguyên tắc kiến trúc

1. **Một ngày nghiệp vụ là đơn vị xử lý.** Mọi job nhận `business_date` và ghi đè đúng partition đó (`replaceWhere`). Chạy lại một ngày luôn cho cùng kết quả; đây là điều kiện để UC6 backtest được.
2. **Nguồn ở cấp catalog, tầng ở cấp schema** (tài liệu 03). Code chỉ gọi bảng qua hàm `tbl(source, layer, name)`.
3. **Không có đường nào để nhãn đi vào feature.** Nhãn tách ra khỏi bronze ngay khi chuẩn hoá sang silver, rồi nằm ở `aml_labels`; chỉ các danh tính đo lường và huấn luyện được đọc.
4. **Kiểm tra trước khi công bố.** Mỗi bảng được kiểm bằng GX trước khi ghi đè partition; lỗi mức chặn thì bản cũ vẫn giữ nguyên (write–audit–publish).
5. **Mọi thứ khai báo trong Git.** Chính sách quyền (`policy.yaml`), data contract, DAG, cấu hình hạ tầng đều ở hai repo `aml-app` và `aml-gitops`; Argo CD đồng bộ vào cụm.
6. **Batch là đủ.** Không có online serving, streaming hay online store. Điểm mô hình tính trong DAG và lưu ở gold.

### 1.3 Sơ đồ tổng thể

![kiến trúc tổng thể](../images/arch-01-tong-the.png)

*Hình: kiến trúc tổng thể · luồng dữ liệu ở giữa, bảo mật bên trái, MLOps và governance bên phải, nền tảng ở dưới*

### 1.4 Danh mục thành phần

| Module | Thành phần | Vai trò | Trạng thái |
|---|---|---|---|
| Ingestion | Replayer (job Spark), Airflow sensor | Giả lập nguồn gửi file theo ngày; nạp landing → bronze | Mới (thiết kế ở đây) |
| Lưu trữ | MinIO, Delta Lake 3.2.x, Unity Catalog OSS | Object storage, định dạng bảng, catalog | Đã chốt; phiên bản UC xem mục 3.5 |
| Xử lý | Spark 3.5.2 trên k8s (Kubeflow Spark Operator), Airflow (KubernetesExecutor) | Tính toán batch, điều phối | Đã chốt; bộ phiên bản ở mục 3.5 |
| Giám sát Spark | Spark History Server (+ oauth2-proxy) | Xem lại các job Spark đã chạy xong từ event log trong MinIO | Mới (đề xuất 12/12/2026, mục 3.6) |
| Serving | Case API + Postgres, Kyuubi, Superset, bảng gold | Hàng đợi điều tra, SQL, dashboard | Superset là đề xuất mới |
| MLOps | Feast, MLflow, Postgres `model_gov` | Feature, huấn luyện, đăng ký, kiểm định, scoring | Đã chốt (tài liệu 07) |
| Bảo mật | Keycloak, OPA, extension Spark, policy MinIO, Postgres RLS | Xác thực, phân quyền | Đã chốt (tài liệu 06) |
| Governance + DQ | DataHub, GX Core 1.x, data contract ODCS v3, Data Contract CLI | Catalog nghiệp vụ, lineage, contract, chất lượng | Mới |
| Nền tảng | k8s Docker Desktop, Argo CD, GitHub Actions + GHCR, Sealed Secrets | Triển khai | Đã chốt |
| Vận hành | kube-prometheus-stack, Grafana, sao lưu | Giám sát, khôi phục | Bổ sung (mục 9) |

### 1.5 Code nằm ở đâu (repo `aml-app`)

Mỗi thành phần một thư mục. Thành phần Python nào cũng có `pyproject.toml`, `src/`, `tests/` riêng và, nếu được triển khai, một `Dockerfile`; tất cả dùng chung một `uv.lock` (uv workspace).

| Module | Thư mục | Trạng thái |
|---|---|---|
| Phía nguồn: sinh dữ liệu, cấy tên, replayer (tài liệu 09) | `datagen/` (package `aml_datagen`: `sources/`, `naming/`, `landing/`), CLI `aml-gen` | Đã làm |
| Hàm dùng chung (chuẩn hoá tên và tính điểm) | `libs/common/` (`aml_common`) | Đã làm |
| Ingestion: landing → bronze | `ingestion/` | Chỗ trống |
| Xử lý: bronze → silver → gold, features | `processing/` | Chỗ trống |
| Serving: Case API (FastAPI) | `serving/`, package và Docker image riêng | Mới có endpoint health |
| MLOps: Feast, huấn luyện, `model_gov`, chấm điểm | `mlops/` | Chỗ trống |
| Governance: bộ chuyển ODCS → GX, quality gate | `governance/` | Chỗ trống |
| DAG Airflow (mỏng, gọi các thành phần), data contract | `dags/`, `contracts/` | Chỗ trống |
| Helm chart, manifest Kubernetes, Argo CD application | `deploy/helm/`, `deploy/values/`, `deploy/k8s/`, `deploy/argocd/` | Làm một phần: Argo CD, Traefik, MinIO, serving; phần còn lại khi từng thành phần được xây |

`ingestion/`, `processing/` và `governance/` chạy trong một Spark image chung (mục 3.2): bước build image cài các package này cùng `aml_common`, nên chúng vẫn là các package tách riêng với test riêng nhưng đóng gói thành một artifact. Việc `deploy/` ở lại repo này hay chuyển sang repo `aml-gitops` riêng như nguyên tắc 5 vẫn chưa chốt; trước mắt manifest nằm ở đây.

## 2. Ingestion từ nguồn

![ingestion](../images/arch-02-ingestion.png)

*Hình: ingestion · bốn nguồn, ba đường vào*

### 2.1 Nguồn và cách vào

| Nguồn | Định dạng | Nhịp | Đường vào | Danh tính |
|---|---|---|---|---|
| AMLGentex | Parquet (`tx_log`, `accounts`, `alert_models`, `normal_models`) | Sinh một lần, phát lại theo ngày | Replayer → `aml-landing` → bronze | `svc-pipeline` |
| IBM AMLworld (HI-Large, LI-Large, HI-Small) | CSV (`trans`, `patterns`, `accounts`) | Có sẵn một lần, phát lại theo ngày | Replayer → `aml-landing` → bronze | `svc-pipeline` |
| OpenSanctions | Bulk JSON/CSV | Hằng tuần | DAG tải → `aml-landing` → `aml_shared.reference` | `svc-pipeline` |
| Postgres `case_mgmt` | Bảng vận hành | Hằng ngày | Trích xuất tăng dần qua JDBC → gold | `svc-case` |

### 2.2 Replayer: ranh giới giữa "hệ thống nguồn" và nền tảng

Một ngân hàng thật nhận file cuối ngày từ core banking. Ở đây dữ liệu đã có sẵn cho cả năm, nên nếu job bronze đọc thẳng file gốc thì không còn khái niệm "dữ liệu đến": không thử được sensor, file đến trễ, chạy bù hay kiểm số dòng. Replayer tách vai đó ra:

- Là một DAG riêng `source_replayer`, chạy mỗi ngày lịch, **đại diện cho hệ thống nguồn**. Nó cắt file gốc theo `business_date` (AMLGentex theo bước ngày mô phỏng; IBM theo ngày của `Timestamp`) và thả vào `aml-landing/<src>/<dataset>/business_date=D/`.
- Kèm theo một file `_manifest.json`: số dòng, sha256 từng file, phiên bản schema, thời điểm thả. Manifest được ghi **sau cùng**, nên có manifest nghĩa là đủ file.
- DAG xử lý `aml_daily` không biết replayer tồn tại; nó chỉ chờ manifest. Muốn thử "file đến trễ" thì dừng replayer một ngày.
- Tên khách hàng cũng thuộc phía nguồn: một job chạy một lần, seed cố định, sinh tên Faker cho AMLGentex và cấy khoảng 500 tên từ snapshot OpenSanctions S0 vào mỗi nguồn (`customer_name_seed`, `entity_name_seed`). Hai bảng này chứa đáp án của UC2, nên được thả vào landing cùng danh mục tài khoản và tách sang `aml_labels.screening_truth` ở bước silver (tài liệu 02, UC2).
- `aml-landing` bất biến: không ai ghi đè file đã thả. Thả lại một ngày thì ghi vào thư mục mới có hậu tố lần thả, và manifest mới trỏ tới đó.

### 2.3 Landing → bronze

- Đọc đúng thư mục ngày D theo manifest, **với schema khai báo trong data contract**, không suy luận schema. Cột lạ hoặc thiếu cột thì gate bronze chặn.
- Giữ nguyên cấu trúc file gốc (tài liệu 03), thêm cột `ingest_date`, `run_id`, `source_file`, `loaded_at`.
- Ghi đè partition `ingest_date = D` (`replaceWhere`), không append. Chạy lại một ngày không nhân đôi dòng.
- Gate bronze: số dòng khớp manifest, hash khớp, schema khớp, ngày trong file nằm đúng D.

### 2.4 Bronze → silver

Đã thiết kế ở tài liệu 03: tạo `txn_id` (sha256), `account_key`, chuẩn hoá tiền về `DECIMAL(18,4)`, quy đổi tỷ giá, tách bảng lõi và `_ext`. Điểm kiến trúc cần nhắc lại: **nhãn được tách sang `aml_labels` ngay ở bước này**, và đây là job duy nhất đọc bronze (D3 ở tài liệu 06).

### 2.5 Postgres → lakehouse (ghi ngược quyết định điều tra)

- `svc-case` đọc các dòng có `updated_at` lớn hơn mốc của lần chạy trước, `MERGE` vào `gold.aml_case` và `gold.case_decision` theo `case_id`. Mốc lưu trong bảng nhỏ `aml_shared.config.ingest_watermark` (mới).
- Không dùng CDC (Debezium, Kafka): khối lượng vài trăm case mỗi ngày, và thêm Kafka cho việc này tốn RAM hơn giá trị nó mang lại.
- Chiều ngược lại (gold → Postgres: đẩy case mới vào hàng đợi) do UC5 làm trong DAG ngày.

### 2.6 Cái không làm

Streaming (Kafka, Spark Structured Streaming), CDC, kéo API từ hệ thống ngoài. Nếu muốn thêm luồng thời gian thực sau này, điểm cắm là landing: một consumer ghi file vào cùng cấu trúc thư mục, phần sau không đổi.

## 3. Xử lý dữ liệu

![DAG hằng ngày](../images/arch-03-dag.png)

*Hình: DAG hằng ngày và các DAG phụ · ◆ là GX gate*

### 3.1 Điều phối

| DAG | Lịch | Việc |
|---|---|---|
| `source_replayer` | Ngày | Thả file ngày D vào landing (đóng vai nguồn) |
| `aml_daily` | Ngày, `catchup=True`, `max_active_runs=1` | Bronze → silver → features → UC1–UC5 → đồng bộ |
| `aml_weekly` | Tuần | UC6, tải OpenSanctions và sàng lọc lại toàn bộ, OPTIMIZE và VACUUM |
| `model_train_submit` | Tháng hoặc tay | Train, gate tự động, nộp (tài liệu 07) |
| `model_promote` | Bấm tay, sau khi có bản `VALIDATED` | Chuyển bản đó sang `ACTIVE` trong `model_gov` và gán alias `champion` (tài liệu 07) |
| `score_transfers_ibm` | Ngày, trước mắt từ 30/10 đến 05/11/2022 | Bản `champion` chấm điểm giao dịch ACH của IBM ở chế độ chạy thử: cảnh báo trong `gold.alert_raw` được đánh dấu và không ai xử lý |
| `access_sync` | (dự định, chưa bao giờ được viết) | Lẽ ra sinh và kiểm lệch cấu hình quyền; AML Access Console (tài liệu 14) và các chart trong Git làm thay |
| `metadata_sync` | Ngày | Đẩy bảng, owner, mức phân loại, lineage, kết quả kiểm tra và thuật ngữ vào DataHub (mục 8.7) |

`max_active_runs=1` không chỉ để tiết kiệm RAM: cửa sổ 30 ngày của ngày D cần partition D−1 đã xong, nên các ngày phải chạy tuần tự.

### 3.2 Thực thi Spark

- Mỗi task là một `SparkApplication` do Airflow gửi lên Kubeflow Spark Operator, dùng **một image** chung (Spark 3.5.2) có Delta, connector UC, S3A, jar extension OPA, plugin lineage DataHub, thư viện GX. Phiên bản các jar này phải khớp nhau; đây là chỗ dễ vỡ nhất của cả hệ thống (mục 3.5).
- **Đã triển khai ngày 13/12/2026** (`deploy/values/airflow/README.md`): Airflow 3.2.2 từ chart chính thức với `KubernetesExecutor`, đăng nhập qua Keycloak, DAG đồng bộ bằng git-sync từ `dags/`. Job Spark được gửi bằng **`SparkKubernetesOperator`** và dựng bởi một hàm duy nhất (`dags/aml_common/spark_app.py`), hàm này tự thêm event log và khoá MinIO của danh tính; chính sách admission `spark-identity` từ chối danh tính job gửi job dưới tài khoản khác. Hiện mới có một DAG thử (SparkPi); các DAG ở mục 3.1 và image dùng chung chưa được xây.
- Cấu hình mặc định cho laptop: driver 1 core 2 GB, 1 executor 2 core 3 GB (trước 28/12/2026 là 2 executor; `EXECUTORS` trong `dags/aml_common/spark_app.py` đặt cho mọi job, mục 10). Một Airflow pool `spark` với 1 slot đảm bảo không có hai job Spark lớn cùng chạy. Job nhỏ (đọc Postgres, metadata) chạy dạng pod Python thường, không qua Spark.
- Mỗi job theo cùng một khuôn: đọc đầu vào theo cửa sổ → tính → **GX validate** → `replaceWhere` partition D → ghi số đo chạy (số dòng, thời gian) vào `aml_analysis.dq.dq_result`. Ngoại lệ là job không chạy bằng `svc-pipeline`, như các rule của UC3: chỉ danh tính đó được ghi bảng này, nên cổng kiểm tra vẫn chặn, nhưng kết quả nằm trong log của job và DataHub hiện chúng là chưa từng chạy.
- Danh tính job: mỗi DAG chạy bằng service account k8s riêng, ánh xạ sang danh tính máy (`svc-pipeline`, `svc-detect`, `svc-screen`, `svc-case`, `svc-eval`, `svc-mlops`); khoá MinIO và client secret Keycloak gắn theo danh tính đó. Sáu tài khoản này đã có từ ngày 13/12/2026 (`deploy/values/job-identities/README.md`); mối liên kết giữa tài khoản và khoá MinIO của nó được cưỡng chế bằng một `ValidatingAdmissionPolicy` (`deploy/k8s/admission-policies`): pod chạy bằng `svc-X` chỉ dùng được khoá `X`.
- Event log: mỗi job còn ghi event log của Spark vào bucket `aml-sparklogs`, nơi Spark History Server đọc (mục 3.6). Cấu hình này nằm trong một template `SparkApplication` gốc duy nhất, nên job không thể quên.
- Log ứng dụng (chốt 15/12/2026): không job nào dùng log4j mặc định của Spark. `deploy/images/spark/log4j2.properties` nằm trong image tại `/opt/aml/conf/`, và `spark_application` đặt `-Dlog4j2.configurationFile` cho driver và mọi executor, nên job không thể quên hay thay nó (`java_options` thêm được tuỳ chọn JVM nhưng không được chứa `log4j`). File không để ở `/opt/spark/conf` vì Spark trên Kubernetes che thư mục đó bằng ConfigMap của chính nó. Mọi log bằng tiếng Anh, một dòng một sự kiện, cùng các trường: `<giờ UTC, ms> <LEVEL> [job=<tên SparkApplication> id=<identity> role=<driver|executor> thread=<thread> task=<task Spark>] <logger>: <nội dung>`, stack trace đầy đủ nằm ngay sau dòng của nó. Các logger ồn để ở WARN: Delta (in cả schema bảng ở mỗi snapshot) và scheduler của Spark (mỗi task và mỗi stage một dòng; 360 trên 502 dòng của một job chỉ nạp 11 dòng dữ liệu). Thời gian của từng stage và task vẫn có trong History Server; muốn thấy lại các dòng đó, đặt mức của logger trong `log4j2.properties` về `info`. Các job của ta chia log thành từng phần: một dòng 80 dấu `=` rồi đầu mục viết hoa (`1/6 JOB`, `2/6 FIND THE MANIFEST`, ... `RESULT: FINISHED` hoặc `RESULT: FAILED`), để vài dòng của job nổi lên giữa log của Spark. Code của ta ghi log qua logger của JVM (`aml_ingestion.log`) dạng `message: key=value ...`: dataset, ngày, variant, run id, drop id, số dòng và sha256 từng file, từng vấn đề của gate, điều kiện partition, thời gian chạy, và `landing to bronze failed: error_type=... error=...` khi có exception.
- Spark Operator: đã triển khai (chart 2.2.1, namespace `spark-operator`, chỉ phục vụ namespace `aml`, nơi mỗi driver chạy bằng ServiceAccount của danh tính của nó). Một `SparkApplication` thử chạy qua nó, driver và executor là hai pod riêng và dùng các cấu hình event log của mục 3.6, hoàn tất trong khoảng 25 giây và log của nó hiện trong History Server. Chi tiết: `deploy/values/spark-operator/README.md`.

### 3.3 Chạy bù và chạy lại

- Chạy bù: bật máy là Airflow tự chạy các ngày lỡ, tuần tự.
- Chạy lại một khoảng ngày (đổi logic, sửa lỗi): `airflow dags backfill` với `--reset-dagruns`. Vì mọi job ghi đè partition nên không cần dọn dữ liệu trước.
- Thử ngưỡng UC6: một DAG riêng, `try_thresholds`, chạy lại các rule của UC3 và mẫu của UC4 trên một khoảng ngày với tham số khác, và chỉ ghi số tổng hợp vào `gold.threshold_experiment`, không bao giờ ghi alert (tài liệu 02).

### 3.4 Bảo trì bảng

`OPTIMIZE` theo partition, kích thước file đích khoảng 128 MB, và `VACUUM` giữ 7 ngày, chạy trong `aml_weekly` theo từng catalog nguồn. Giữ 7 ngày nghĩa là time travel chỉ lùi được 7 ngày; tính tái lập của tập train dựa vào `trainset_manifest` (bảng được dựng lại và lưu riêng), không dựa vào time travel.

Các job ghi một ngày (`bronze_to_silver_transaction.py`, `silver_to_daily.py`) đặt `spark.sql.shuffle.partitions` bằng 4 (`FEW_FILES_CONF` trong `dags/aml_common/spark_app.py`). DataFrame `base` của chúng được persist, điều này làm adaptive execution không gộp được phân vùng, nên mặc định 200 phân vùng ghi khoảng 166 tệp 1 MB mỗi ngày IBM và 230 tệp 8 KB mỗi ngày AMLGentex, tức 280.000 tệp nhỏ tính đến 22/12/2026 (đo bằng Spark cục bộ: 196 tệp so với 4 tệp cho cùng dữ liệu). Các ngày đã ghi trước thay đổi này giữ nguyên tệp nhỏ cho đến khi được gộp, vài ngày một lần, có tính tới đĩa.

Ngày 23/12/2026 các ngày AMLGentex vẫn ra 4 tệp 50 KB, mỗi phân vùng shuffle một tệp, nên `replace_day` (dùng chung cho job transaction, daily và features) nay cũng đặt số tệp theo số dòng, và sắp lại các dòng `transaction` theo tài khoản khi gộp phân vùng (một ngày IBM lớn vẫn giữ 4 tệp và không bị sắp hai lần). Các job ghi khác cũng tự đặt số tệp. Các job tĩnh (`static_job.write_table`) ghi một tệp cho mỗi triệu dòng, tối đa bốn tệp (`files_for` trong `ingestion/src/aml_ingestion/file_count.py`): `silver.bank` của IBM từng ra 200 tệp 40 KB. `dq_result` nhận vài dòng từ mỗi lần chạy, nên `write_dq` ghi đúng một tệp, và bảng không phân vùng, có thuộc tính `delta.autoOptimize.autoCompact` (lấy từ contract, `customProperties.tableProperties`): khi đủ 50 tệp nhỏ, lần ghi kế tiếp gộp chúng lại. Khi còn phân vùng theo ngày, bảng có 9.123 tệp cho 62 MiB vào ngày 23/12/2026, và `OPTIMIZE` không thể gộp xuống dưới một tệp mỗi ngày. Log Delta của bảng giữ 7 ngày (`delta.logRetentionDuration`), như `VACUUM`.

**Codec và thứ tự trong một tệp.** Mọi job ghi Parquet bằng ZSTD (`spark.sql.parquet.compression.codec` trong `dags/aml_common/spark_app.py`), và hai bảng lớn nhất xếp các dòng của cùng một tài khoản cạnh nhau trong mỗi tệp: `silver.transaction` theo `from_account_key` (`SORT_WITHIN_FILES` trong `processing/src/aml_processing/transaction_job.py`), bronze `trans` theo `from_account_raw` (`sort_within_files` trong `ingestion/src/aml_ingestion/datasets.py`). Mỗi tệp được sắp xếp riêng nên không tốn shuffle, và cột phân vùng đứng đầu để bộ ghi không sắp xếp lại. Đo trên một ngày IBM (2022-09-15, 3,8 triệu dòng) ngày 23/12/2026, so với Snappy theo thứ tự đến: `silver.transaction` 284 MiB còn 137 MiB, `transaction_ext` 141 còn 84, `txn_label` 118 còn 67, bronze `trans` 111 còn 63. Lưu `txn_id` thành 16 byte thay vì 32 ký tự hex chỉ bớt thêm 3 đến 4 điểm mà phải sửa mọi bảng, nên nó vẫn là chuỗi. Tệp ghi trước thay đổi này giữ Snappy cho tới khi được ghi lại.

`OPTIMIZE` có một ngân sách (`MAX_REWRITE_BYTES`, 2 GiB cho một lần chạy của job, dùng chung cho các bảng của nó, trong `ingestion/src/aml_ingestion/maintain.py`), vì bản ghi lại nằm trên đĩa đúng 7 ngày như bản cũ nên đĩa máy tính trả hai lần. Bảng có một cột phân vùng được gộp 5 ngày một đợt (`BATCH_PARTITIONS`), ngày cũ nhất trước, và lần chạy dừng sau đợt làm vượt ngân sách; ngày đã gộp không tốn gì, nên mỗi lần chạy hằng tuần đi tiếp chỗ lần trước dừng và các tệp nhỏ cũ mất dần trong vài tuần. Bảng không chia được chỉ được gộp cả bảng khi các tệp nhỏ của nó vừa phần còn lại. Bảng để lần sau không phải là lỗi: dòng log mang `optimize_rewritten_bytes` và `optimize_deferred`, và bảng vẫn được `VACUUM`. Lý do: ngày 22/12/2026 một lần chạy hằng tuần đã gộp một lượt hai bảng nhãn IBM lớn (24 000 tệp nhỏ) và tốn khoảng 30 GB.

### 3.5 Bộ phiên bản cho Spark 3.5

Bộ phiên bản đã chốt cho Spark 3.5, theo bảng tương thích chính thức của Delta Lake.

| Thành phần | Phiên bản | Lý do |
|---|---|---|
| Spark | **3.5.2** (Scala 2.12, Java 17) | Delta 3.3.x không chạy trên 3.5.1; chọn 3.5.2 để còn đường lên Delta 3.3 |
| Delta Lake | 3.2.1 | Chạy được trên cả 3.5.1 và 3.5.2; Delta 3.3 được build trên Spark 3.5.3 |
| Connector UC cho Spark (`unitycatalog-spark`) | 0.2.0 | Theo bảng của Delta, đây là bản UC đi cùng Delta 3.2.x |
| hadoop-aws (S3A) | 3.3.4 | Khớp Hadoop mà Spark 3.5 được build cùng |
| Spark Operator | Kubeflow Spark Operator **2.2.1** (đã triển khai 13/12/2026) | Apache Spark Kubernetes Operator 1.0 đã bỏ hỗ trợ Spark 3.5 (tìm ở phần trước). Operator chạy `spark-submit` của chính image của nó; dòng 2.2.x là dòng cuối cùng có image Spark 3.5 (3.5.5), còn 2.3 trở lên là Spark 4 (kiểm tra trên `Dockerfile` của từng tag). Khi nền tảng chuyển sang Spark 4 thì nâng lên 2.6 cùng với các job |
| Kyuubi, GX, Feast, plugin DataHub | Bản hỗ trợ Spark 3.5 / PySpark 3.5 | Chưa chọn số cụ thể; chốt khi dựng image |

**Xung đột phiên bản: Spark 3.5 và UC OSS 0.8.** Bảng tương thích của Delta cho thấy dòng Delta 3.x (Spark 3.5) chỉ đi cùng UC đến 0.2.1; từ UC 0.3 trở đi là Delta 4 và Spark 4. Trong khi đó quyết định D4 ở tài liệu 06 dựa vào **máy chủ** UC 0.8, vì provider OPA chỉ có từ 0.8. Như vậy hệ thống sẽ chạy connector 0.2.x (phía Spark) nói chuyện với máy chủ 0.8. Phần OPA nằm ở máy chủ nên không bị ảnh hưởng trực tiếp, nhưng việc connector cũ đọc, ghi và nhận khoá tạm từ máy chủ mới **chưa ai xác nhận là chạy được**. Ba hướng:

| Hướng | Được | Mất |
|---|---|---|
| A. Spark 3.5.2 + connector 0.2.x + máy chủ UC 0.8 | Giữ Spark 3.5 và D4 | Rủi ro chưa kiểm; nếu hỏng thì phải đổi sang B hoặc C |
| B. Spark 3.5.2 + máy chủ UC 0.2.x | Bộ phiên bản đã được công bố đi cùng nhau | Mất provider OPA trong UC; D4 phải sửa, quyền catalog chỉ còn ở extension Spark và MinIO |
| C. Spark 4.x + bộ Delta 4 và UC mới | Khớp với máy chủ 0.8, gần với Databricks Free Edition | Bỏ lựa chọn Spark 3.5 |

**Đã chốt (10/12/2026): hướng A.** Việc đầu tiên khi dựng image là chạy một job đọc và ghi một bảng qua UC 0.8, có cấp khoá tạm. Nếu hỏng thì quay lại chọn giữa B và C. D4 ở tài liệu 06 giữ nguyên.

Ghi chú thêm: Databricks Free Edition là serverless với runtime mới, theo tôi biết là Spark 4 (chưa kiểm lại), nên code PySpark viết cho 3.5 cần tránh API đã bị bỏ ở Spark 4 để mang sang được.

**Đã thử ngày 13/12/2026: phương án A thất bại với cấu hình hiện tại.** Spark 3.5.2, Delta 3.2.1, connector 0.2.0 (jar tải bằng `spark.jars.packages`, image `apache/spark:3.5.2-...-python3`, không build image), danh tính job `svc-pipeline`, server 0.8.0:

| Bước | Kết quả |
|---|---|
| Ghi và đọc bảng Delta trên MinIO theo đường dẫn (không qua UC) | chạy được |
| Liệt kê schema qua UC, quyền do OPA quyết định | chạy được |
| Đọc hoặc ghi bảng qua UC | **lỗi**: `NullPointerException ... awsCredentials is null` trong `UCSingleCatalog.generateCredentialProps` |

Nguyên nhân: với đường dẫn có scheme `s3`, connector luôn xin UC khoá S3 tạm và dùng luôn mà không kiểm tra; server của ta chỉ trả endpoint, không trả khoá (`static-key-vending=endpoint-only`), để mỗi job dùng khoá MinIO của chính nó. Mã của 0.2.0 và 0.2.1 giống nhau ở chỗ này, và server từ chối đường dẫn scheme `s3a` (loại mà connector sẽ không đụng tới). Các hướng còn lại (**chưa quyết**):

| Hướng | Được | Mất |
|---|---|---|
| 1. UC cấp khoá tạm qua MinIO STS (storage credential có `role_arn`) | Không sửa connector; đúng cách UC được thiết kế; khoá ngắn hạn, giới hạn theo bảng | Khoá đứng sau UC phải đọc ghi được các bucket dữ liệu, và với truy cập qua UC thì rào chắn là UC cùng OPA thay cho policy MinIO của danh tính job (D4, tài liệu 06). Chưa thử với MinIO |
| 2. Vá nhỏ connector: không có khoá tạm trong câu trả lời thì không đặt thuộc tính khoá | Thiết kế bảo mật giữ nguyên | Phải tự build và bảo trì jar connector. Chưa thử |
| 3. Spark 4 với connector mới hơn (phương án C ở trên) | Phiên bản hiện hành | Bỏ Spark 3.5. Chưa thử connector mới có chấp nhận câu trả lời không có khoá hay không |
| 4. Không dùng bảng theo tên: job dùng đường dẫn, UC chỉ làm danh mục metadata | Chạy được ngay | UC không quyết định gì về dữ liệu job đọc |

**Đã chọn hướng 2 và kiểm chứng ngày 13/12/2026: phương án A chạy được với connector đã vá.** Image `deploy/images/spark` gồm Spark 3.5.2, Delta 3.2.1, `hadoop-aws` 3.3.4 và connector 0.2.0 thêm hai dòng: câu trả lời không có khoá tạm thì không đặt thuộc tính khoá, nên job dùng khoá MinIO của chính nó. Mọi bước ở trên đều đạt khi chạy bằng `svc-pipeline` (kể cả đọc ghi qua UC); khi chạy bằng `svc-detect`, danh tính không có quyền trên `bronze`, MinIO từ chối đường dẫn và UC (OPA) từ chối tên bảng. **Đăng nhập của job (13/12/2026):** bản vá thứ hai để connector tự lấy token khi không được cấp: client credentials của danh tính tại Keycloak, rồi đổi token ở UC. Client secret nằm trong Secret `uc-clients`, mỗi danh tính một key, và admission policy chỉ cho pod đọc key trùng ServiceAccount của nó. Sáu bước đều đạt với job dựng bằng `spark_application(catalogs=...)`, spec không chứa token nào.

**Ai tạo bảng (13/12/2026).** Job không tạo. Bảng được định nghĩa bằng contract (mục 8.2); `governance/ddl.py` sinh định nghĩa và DAG `schema_apply` đăng ký những bảng còn thiếu bằng danh tính `svc-schema`: tạo Delta log rỗng trước (job không ghi theo tên được vào thư mục chưa có log, đã kiểm), rồi đăng ký. `svc-schema` được tạo và xem bảng, không có `SELECT` hay `MODIFY`, và trong MinIO chỉ ghi được commit đầu tiên của log. Bảng khác contract thì được báo, không bao giờ bị sửa. Đường dẫn suy ra từ catalog, schema và tên bảng (bronze: `s3://aml-bronze/<bảng>/<nguồn>`), nên policy MinIO vẫn áp dụng. Hiện có hai contract: `bronze.tx_log` và `bronze.trans`.

### 3.6 Theo dõi job Spark: Spark History Server

*Mới, đề xuất ngày 12/12/2026.*

Giao diện Spark UI của một job chỉ tồn tại khi pod driver còn sống, mà các job hằng ngày chỉ chạy vài phút. **Spark History Server** (SHS) dựng lại giao diện đó sau khi job kết thúc, từ **event log** của job, nên câu hỏi kiểu "vì sao UC3 hết RAM hôm 14/3" vẫn trả lời được sau nhiều ngày: stage, task, lệch dữ liệu (skew), spill, kế hoạch SQL, bộ nhớ executor. Nó không thay kube-prometheus-stack (mục 9), thứ cho số liệu đang chạy và xu hướng; SHS cho biết chuyện gì đã xảy ra bên trong một job đã xong.

| Bước | Điều xảy ra |
|---|---|
| 1 | Mỗi driver ghi event log vào `s3a://aml-sparklogs/events/` khi đang chạy, bằng khoá MinIO của chính job |
| 2 | Một pod History Server liệt kê thư mục đó mỗi 60 giây và dựng UI cho từng ứng dụng |
| 3 | `analyst` và `admin` mở `https://spark-history.aml.localhost`; phía trước có một proxy đăng nhập Keycloak, vì History Server không có đăng nhập riêng |
| 4 | Thông báo Airflow khi một task Spark lỗi kèm đường link `https://spark-history.aml.localhost/history/<app id>/`, app id lấy từ trạng thái của `SparkApplication` |

**Cấu hình trong mọi job** (nằm trong template `SparkApplication` gốc; các dòng S3A là phần để chạm tới MinIO trong cụm):

| Cấu hình | Giá trị | Vì sao |
|---|---|---|
| `spark.eventLog.enabled` | `true` | |
| `spark.eventLog.dir` | `s3a://aml-sparklogs/events` | Một thư mục cho mọi job, vì History Server chỉ đọc một thư mục |
| `spark.eventLog.rolling.enabled`, `spark.eventLog.rolling.maxFileSize` | `true`, `32m` | S3A không ghi nối thêm vào file được, nên một log chỉ hiện trong MinIO khi đã đóng; rolling đóng một đoạn mỗi 32 MB, nhờ vậy job dài vẫn thấy được trước khi kết thúc |
| `spark.eventLog.compress`, `spark.eventLog.compression.codec` | `true`, `zstd` | File nhỏ hơn, ít lưu lượng MinIO hơn |
| `spark.sql.parquet.compression.codec` | `zstd` | Mọi tệp Parquet, kể cả bảng Delta. Snappy mặc định của Spark gần như không nén được 32 ký tự hex của `txn_id`; một ngày IBM của silver, nhãn và bronze nhỏ đi 40% với ZSTD (mục 3.4) |
| `spark.eventLog.logStageExecutorMetrics` | `true` | Thêm bộ nhớ executor theo stage; đây là thứ phân biệt "hết RAM" với "dữ liệu lệch" (sổ tay vận hành, mục 9) |
| `spark.hadoop.fs.s3a.endpoint` | `http://minio.aml.svc:9000` | Địa chỉ trong cụm; ingress chỉ dành cho người |
| `spark.hadoop.fs.s3a.path.style.access` | `true` | MinIO không có tên host riêng cho từng bucket |
| `spark.hadoop.fs.s3a.connection.ssl.enabled` | `false` | HTTP thường bên trong cụm |
| `spark.hadoop.fs.s3a.aws.credentials.provider` | `com.amazonaws.auth.EnvironmentVariableCredentialsProvider` | Khoá MinIO của job lấy từ biến môi trường, điền từ Secret của nó. **Không bao giờ đặt khoá trong cấu hình Spark**: cấu hình được ghi vào event log |
| Tên `SparkApplication` | `<dag>-<task>-<ds_nodash>` | Ô tìm kiếm của History Server khớp theo tên ứng dụng, nên tìm được job từ lần chạy DAG |

**Pod History Server** (một Deployment 1 replica, dựng từ image dùng chung khi nó có, để phiên bản Spark của nó, 3.5.2, không bao giờ cũ hơn các job đã ghi log; cho tới lúc đó dùng một image tối thiểu ở `deploy/images/spark-history`: Spark 3.5.2 chính thức cộng `hadoop-aws` 3.3.4):

| Cấu hình | Giá trị | Vì sao |
|---|---|---|
| `spark.history.fs.logDirectory` | `s3a://aml-sparklogs/events` | Thư mục mà các job ghi vào |
| `spark.history.fs.update.interval` | `60s` | Mặc định 10 giây liệt kê bucket quá dày cho một laptop |
| `spark.history.store.path` | `/var/lib/spark-history` (một `emptyDir`) | Giữ ứng dụng đã phân tích trên đĩa thay vì trong heap; dựng lại được từ log, nên mất cũng không sao |
| `spark.history.fs.cleaner.enabled` | `false` (mặc định) | History Server chỉ đọc; một lifecycle rule của MinIO xoá log sau 3 ngày (mục 4.4) |
| `SPARK_DAEMON_MEMORY` | `512m` | Giới hạn pod 768 Mi |
| `SPARK_LOCAL_IP` | `127.0.0.1` | Chỉ nghe trên loopback, nên proxy trong cùng pod là đường vào duy nhất |
| Cấu hình S3A | như bảng của job, với khoá của `svc-history` | Danh tính chỉ đọc (tài liệu 06) |

Proxy là `oauth2-proxy`, một container thứ hai trong cùng pod (yêu cầu 64 Mi, giới hạn 128 Mi). Nó cho người dùng đăng nhập qua Keycloak và chỉ cho nhóm `grp_analyst` và `grp_admin` đi qua. Ingress `spark-history.aml.localhost` dùng cùng chứng chỉ wildcard với các host khác.

**Event log chứa gì, và các quy tắc rút ra.** Nó chứa metadata của job: thời gian stage và task, câu SQL và kế hoạch vật lý, đường dẫn file, cấu hình Spark. Nó **không chứa dòng kết quả**. Nhưng vẫn có thứ cần canh: một giá trị gõ vào mệnh đề `WHERE` là một phần của câu SQL, và mỗi đường dẫn cho biết job đã chạm vào bảng nào. Vì vậy log xếp loại C2 (tài liệu 06, mục 3), không phải C1, và:

- khoá và mật khẩu không đặt trong cấu hình Spark (xem bảng của job); `spark.redaction.regex` mặc định của Spark giữ lại làm lớp thứ hai;
- code không dựng câu SQL từ tên khách hàng: bước sàng lọc ghép DataFrame và không bao giờ đưa tên vào chuỗi (test G18);
- chỉ `analyst` và `admin` được mở UI, và chỉ `svc-history` đọc bucket cho nó (tài liệu 06, test G17 và G19);
- các engine Kyuubi tương tác **chưa** ghi event log: chúng mang câu SQL của chính analyst, và bật việc đó là một quyết định riêng.

**Chi phí và triển khai.** Khoảng 0,5 đến 1 GB RAM kể cả proxy (mục 10). Có thể dừng bất cứ lúc nào mà không mất gì, vì log vẫn nằm trong MinIO (`replicaCount: 0` trong values; Argo CD hoàn lại nếu dùng `kubectl scale`). Cài giống `serving`: một chart nhỏ của chính mình, `deploy/helm/spark-history`, cộng một Application Argo CD, kèm luôn proxy đăng nhập, Service và Ingress. Dung lượng log, từ một trường hợp đã đo: 400 task cho 812 sự kiện, 1,2 MB thô và 54 KB sau khi nén (khoảng 135 byte mỗi task), nên một job 50 000 task nên ở mức khoảng 7 MB và 14 ngày DAG hằng ngày còn xa mới tới 1 GB (ước lượng từ đúng một trường hợp đó).

**Hiện trạng và điều lần chạy thật đầu tiên đã đổi (12/12/2026).** Đã triển khai và kiểm thử: bucket, `svc-history`, các policy, image, chart và Application, và từ ngày 13/12/2026 cả Keycloak với PostgreSQL, đăng nhập `oauth2-proxy` và Ingress `https://spark-history.aml.localhost`. Đăng nhập bằng từng người trong chín user ở tài liệu 06 mục 2.4 cho `analyst1`, `analyst2`, `admin1` và `admin2` vào UI, còn năm người kia nhận 403; mật khẩu sai và truy cập ẩn danh không nhận được gì. Chưa dựng: template `SparkApplication` mà Airflow điền (Spark Operator đã triển khai và một `SparkApplication` thử đã chạy với các cấu hình này, nhưng chưa có job thật nào chạy). Một job `SparkPi` thật, chạy bằng `svc-pipeline` và bằng `svc-detect` với các cấu hình ở trên, đã ghi event log, và History Server liệt kê nó là đã hoàn tất trong vòng một phút. Lần chạy đã đổi bốn điều trong thiết kế, và lúc thử đăng nhập thêm điều thứ năm:

- Thư mục log phải tồn tại trước khi History Server khởi động, mà trên S3 một thư mục rỗng thì không tồn tại. Application `minio` ghi một object rỗng `events/.keep` (máy chủ bỏ qua các tên bắt đầu bằng dấu chấm), và rule 14 ngày chỉ áp cho `events/eventlog_v2_*` nên marker không bao giờ hết hạn.
- S3A gửi `HEAD events` (không có dấu gạch chéo cuối). Thiếu `GetObject` trên đúng key đó thì MinIO trả 403 thay vì 404 và S3A bỏ cuộc, nên các policy ghi `events` cùng với `events/*` (tài liệu 06, mục 6.2).
- Các job cần `DeleteObject` dưới `events/`. Cuối job Spark đổi tên `appstatus_<id>.inprogress`, và trên S3 đổi tên là sao chép rồi xóa; thiếu quyền này job báo AccessDenied và log của nó mắc kẹt ở trạng thái đang chạy (tài liệu 06, mục 6.2).
- Một job gọi `appName(...)` trong code sẽ ghi đè `spark.app.name`, và History Server khi đó hiện tên ấy: lần thử hiện "Spark Pi" cho cả hai job. Job không được tự đặt tên nếu muốn tên `<dag>-<task>-<ds_nodash>` tìm kiếm được.
- `aml-sparklogs` phải giữ **không bật versioning**. Chart MinIO mặc định tạm dừng versioning trên mọi bucket, và trong bucket ở trạng thái tạm dừng một lệnh xóa chỉ để lại delete marker, nên MinIO vẫn liệt kê một thư mục mà log bên trong đã bị xóa hết. History Server liệt kê thư mục ma đó, không mở được, và cả lần quét thất bại: không ứng dụng nào hiện nữa. Rule lifecycle 14 ngày xóa cả thư mục theo cùng cách, nên sau hai tuần máy chủ sẽ hỏng. Bucket được tạo với `versioning: unchanged` (phát hiện ngày 13/12/2026).

### 3.7 Unity Catalog và module phân quyền

*Triển khai ngày 13/12/2026.* Unity Catalog OSS **0.8.0** (ra ngày 10/12/2026) chạy trong namespace `aml` từ chart chính thức (Docker Hub, OCI), metadata nằm trong database PostgreSQL `unitycatalog`, đăng nhập qua Keycloak (realm `aml`, client `unity-catalog`) và quyền do OPA quyết định (tài liệu 06 mục 3). OPA là chart do ta viết (`deploy/helm/opa`): gói Rego `aml.uc`, một `data.json` với role và grant của tài liệu 06 mục 4 ở mức schema, 24 test chính sách do CI chạy, và một chính sách thứ hai để API của OPA chỉ nhận đúng một câu hỏi mà UC gửi. API của UC ở `https://unity-catalog.aml.localhost/api`; UI của chart tắt (phần đăng nhập Keycloak của nó chỉ là khung), thay bằng image UI tự build. Chi tiết và các bẫy đã gặp nằm trong `deploy/values/unity-catalog/README.md` và `deploy/values/opa/README.md`.

- **Người dùng.** UC phải biết một người dùng trước khi họ đăng nhập được: chín người và tám danh tính máy được đăng ký theo email (`<tên>@aml.local`). Danh tính máy dùng client credentials của client `svc-*` riêng; service account của client đó mang email.
- **Pod và tên công khai của Keycloak.** `keycloak.platform.localhost` chính là pod đó nếu CoreDNS không đưa `*.aml.localhost` và `*.platform.localhost` về Traefik (`deploy/scripts/patch-coredns.sh`, chạy một lần cho mỗi cluster); job sau này cũng cần điều này để xin token từ Keycloak.
- **Catalog, lưu trữ và UI.** Các catalog ở mục 4.3 và schema của chúng đã được tạo (PostSync Job của `deploy/helm/uc-bootstrap`, đọc từ `files/catalog.json` của nó); các bucket `aml-bronze`, `aml-lake`, `aml-labels`, `aml-config` được đăng ký làm external location với endpoint của MinIO và một khoá (`svc-uc`) không đọc được object nào, nên mỗi job vẫn dùng khoá MinIO riêng. Web UI đăng nhập bằng Keycloak chạy cùng host (image tự build, `deploy/images/unity-catalog-ui`).
- **Chưa làm.** Chưa có bảng nào, và phép thử connector Spark 0.2.x với máy chủ này (mục 3.5, phương án A) chờ có image Spark.

## 4. Lưu trữ

![lưu trữ](../images/arch-04-storage.png)

*Hình: bucket MinIO, catalog Unity Catalog và các kho khác*

### 4.1 Ba loại kho

| Kho | Chứa | Lý do |
|---|---|---|
| MinIO + Delta + UC OSS | Toàn bộ dữ liệu phân tích, nhãn, cấu hình, artifact mô hình, bằng chứng | Lakehouse; cùng mô hình với Databricks |
| Postgres (một instance, nhiều database) | Metadata của Airflow, MLflow, Keycloak, UC, Feast registry; `case_mgmt`; `model_gov` | Dữ liệu vận hành cần giao dịch, RLS, bốn mắt |
| Kho nội bộ của DataHub | Một PostgreSQL riêng (metadata và hàng đợi), OpenSearch (tìm kiếm, lineage) | DataHub cần; không chứa dữ liệu nghiệp vụ. Không có Kafka: từ bản 1.7, DataHub giữ được hàng đợi trong PostgreSQL. PostgreSQL riêng, vì hàng đợi cần extension `pg_partman` và tải của nó không được ảnh hưởng tới Keycloak hay Airflow (`deploy/helm/datahub-store`, 30/12/2026) |

### 4.2 Bucket

| Bucket | Nội dung | Ghi |
|---|---|---|
| `aml-landing` | File nguồn thô, bất biến | Replayer, DAG OpenSanctions |
| `aml-bronze` | Schema `bronze` của hai catalog nguồn | `svc-pipeline` |
| `aml-lake` | `silver`, `features`, `gold`, `ml`, `aml_analysis` | Theo ma trận tài liệu 06 |
| `aml-labels` | `aml_labels.*`, gồm holdout 8 tuần | `svc-pipeline`; đọc: đo lường, huấn luyện, validator |
| `aml-config` | `aml_shared.*` | chưa có (`access_sync` dự định chưa bao giờ được viết; user MinIO của nó đã bị gỡ ngày 25/12/2026) |
| `aml-audit` | Nhật ký truy cập, object lock | Các nguồn nhật ký |
| `aml-mlflow` (mới) | Artifact MLflow | `svc-mlops`, `analyst` (dev) |
| `aml-evidence` (mới) | Báo cáo kiểm định, bật versioning (tài liệu 07) | `validator` |
| `aml-sparklogs` (mới) | Event log của Spark, thư mục `events/` (mục 3.6) | Sáu danh tính job (`svc-pipeline`, `svc-detect`, `svc-screen`, `svc-case`, `svc-eval`, `svc-mlops`); đọc: `svc-history` |

Tách bucket theo mức nhạy cảm, không theo tầng: lý do là policy MinIO cấp ở mức bucket và prefix, và "chặn cứng nhãn bằng 403" (tài liệu 06) chỉ đáng tin khi nhãn ở bucket riêng. Hình trên được vẽ trước khi có `aml-sparklogs` nên chưa thể hiện bucket này.

### 4.3 Catalog

Giữ nguyên tài liệu 03: `aml_amlgentex`, `aml_ibm` (mỗi cái có `bronze`, `silver`, `features`, `gold`, `ml`), `aml_labels`, `aml_shared` (`config`, `reference`), `aml_analysis` (`reporting`, `evaluation`). Thêm vào `aml_analysis` hai schema mới: `dq` (kết quả chất lượng, mục 8) và `audit` (đã đề xuất ở tài liệu 06).

### 4.4 Vòng đời dữ liệu

| Dữ liệu | Giữ | Cách xoá |
|---|---|---|
| `aml-landing` | 30 ngày sau khi bronze nạp thành công | Lifecycle rule của MinIO |
| Bronze | Toàn bộ (dữ liệu tổng hợp, không có người thật) | — |
| Phiên bản Delta cũ | 7 ngày | `VACUUM` |
| Artifact MLflow | Bản `ACTIVE` và `RETIRED` giữ vĩnh viễn; bản `REJECTED` 90 ngày | Script dọn theo `model_gov` |
| Nhật ký (`aml-audit`) | Theo object lock | Không xoá được trong hạn khoá |
| Event log Spark (`aml-sparklogs`) | 3 ngày (14 ngày đến 23/12/2026: khoảng 1,6 GB mỗi ngày làm đầy đĩa máy ảo) | Lifecycle rule của MinIO |

Dữ liệu là tổng hợp nên không có nghĩa vụ xoá theo Luật 14/2022; nhưng thiết kế vẫn giữ chỗ cho việc đó (PII chỉ ở cột tên trong `silver.account_ext`, theo D2), để khi thay bằng dữ liệu thật thì biết phải xoá ở đâu.

## 5. Serving

![serving](../images/arch-05-serving.png)

*Hình: bốn đường phục vụ từ gold*

| Đường | Người dùng | Cách hoạt động | Kiểm soát quyền |
|---|---|---|---|
| Case API (FastAPI) + Postgres `case_mgmt` | `investigator`, `mlro` | UC5 đẩy case mới sang Postgres; điều tra viên đọc và ghi qua API; quyết định chảy ngược về gold (mục 2.5) | RLS + hàm `transition` (tài liệu 06) |
| Kyuubi → Spark | `analyst`, `auditor` | SQL tương tác trên lakehouse | OPA + extension Spark: che cột, lọc dòng |
| Superset (đề xuất mới) | `mlro`, `auditor` | Dashboard UC6, phân bố hạng rủi ro, chất lượng dữ liệu | Đăng nhập Keycloak; truy vấn đi qua Kyuubi nên extension vẫn áp dụng |
| Bảng gold đọc trực tiếp | Job khác, Databricks Free Edition | Delta mẫu xuất ra để trình diễn | Danh tính máy |

Hai điểm thiết kế:

- **Superset phải đi qua Kyuubi, không đọc thẳng Delta.** Nếu Superset có khoá MinIO thì mọi che cột của OPA bị đi vòng. Kyuubi chạy Spark engine theo từng người dùng, nên tên người dùng của Superset phải được truyền xuống (impersonation). Khả năng này của kết nối Superset–Kyuubi **chưa kiểm chứng**; nếu không được, dashboard chỉ dùng bảng tổng hợp C6 qua một danh tính chung chỉ thấy C6.
- **Không có API scoring.** Mô hình giao dịch của IBM chấm điểm trong một job Spark mỗi ngày (mục 3.1). Điểm của M1 được tính trong UC5 bằng bản `champion` và lưu cùng case. KServe đã được hoãn (P3).

## 6. MLOps

![MLOps](../images/arch-06-mlops.png)

*Hình: từ feature đến scoring và giám sát*

| Bước | Thành phần | Chi tiết |
|---|---|---|
| Feature | Bảng Delta `features.*` | Spark tính trong DAG ngày; Feast **không** tính feature |
| Định nghĩa feature | Feast (registry ở Postgres, offline store Spark) | `feast apply` trong CI; không có feature server, không có online store |
| Tập train | `get_historical_features` trong job Spark | Point-in-time join với độ trễ 1 ngày; ghi `ml.trainset_<model>_<version>` và dòng `trainset_manifest` |
| Huấn luyện | Pod Python (LightGBM hoặc XGBoost) | Đọc tập train đã dựng; log run, metric, artifact vào MLflow |
| Gate tự động | Task trong `model_train_submit` | PR-AUC tối thiểu, kiểm rò nhãn (T13), test dữ liệu |
| Kiểm định và kích hoạt | Postgres `model_gov` (tài liệu 07) | `SUBMITTED` → `VALIDATED` (validator, holdout 8 tuần) → `ACTIVE` (alias `champion`) |
| Chấm điểm giao dịch | DAG `score_transfers_ibm`, danh tính `svc-detect` | Mô hình giao dịch của IBM tự tạo cảnh báo, nên chạy cùng khối phát hiện chứ không nằm trong UC5: tải bản `champion`, so file với hash lúc đăng ký, chấm mọi giao dịch ACH trong ngày, ghi các cảnh báo luôn mang cờ `is_shadow` |
| Chấm điểm alert (M1, chưa có) | UC5, danh tính `svc-case` | Tải mô hình theo alias `champion`, chấm điểm alert, lưu điểm và phiên bản mô hình cùng case |
| Giám sát | DAG ngày | PSI từng feature (từ `features.feature_stats_daily`), phân bố điểm, alert rate → `gold.model_monitoring` |
| Đánh giá chéo | UC6 | M1–M4 → `aml_analysis.evaluation.cross_domain_eval` |

Ranh giới cần giữ: MLflow là **nơi lưu** mô hình và alias; **trạng thái quản trị** nằm ở `model_gov`. Nếu ai đó đặt alias bằng tay mà không qua `model_gov`, test G12 (tài liệu 07) phải bắt được.

## 7. Xác thực và phân quyền

Đã thiết kế đầy đủ ở tài liệu 06 và 07. Phần này chỉ tóm lại và nêu những gì module mới cần thêm.

![kiến trúc phân quyền](../images/access-01-kien-truc.png)

*Hình: kiến trúc phân quyền (từ tài liệu 06)*

| Lớp | Thành phần | Quyết định gì |
|---|---|---|
| Danh tính | Keycloak (OIDC) | Người dùng đăng nhập; danh tính máy dùng client credentials; nhóm theo vai |
| Quyết định dữ liệu | OPA | Bảng, cột, dòng, che cột; một nguồn cho cả UC và extension Spark |
| Rào cứng | Policy MinIO, Postgres RLS | Danh tính máy chạm bucket nào; ai thấy case nào, bốn mắt |
| Ứng dụng | Airflow, MLflow, Superset, DataHub, Spark History Server (sau proxy đăng nhập) | Quyền lấy từ nhóm Keycloak |
| Nguồn sự thật | Dự định: `policy.yaml` trong Git → DAG `access_sync`. Đã xây: grant của OPA trong AML Access Console (phiên bản, audit), còn Keycloak, MinIO và Postgres từ các chart trong Git (tài liệu 14) | Kiểm lệch của console là kiểm thử T17 của tài liệu 06 |

Việc module mới cần thêm vào `policy.yaml`:

- **DataHub:** đăng nhập OIDC Keycloak; `analyst`, `mlro`, `auditor` đọc; `admin` sửa owner, tag, glossary; `investigator` không có quyền. Client ingestion là một danh tính máy riêng `svc-metadata` (mới), chỉ ghi metadata, không đọc dữ liệu.
- **Superset:** nhóm `mlro`, `auditor` xem dashboard; không ai có quyền SQL Lab trừ `analyst`.
- **GX:** chạy trong job Spark bằng chính danh tính của job, nên không cần quyền riêng.
- **Spark History Server:** không có đăng nhập, nên một `oauth2-proxy` trong cùng pod cho người dùng đăng nhập qua OIDC Keycloak và chỉ cho `analyst` và `admin` đi qua. Máy chủ đọc event log bằng một danh tính máy mới, `svc-history` (chỉ đọc `aml-sparklogs`). Sáu danh tính job được ghi vào cùng bucket đó (tài liệu 06, mục 6.2).
- **Argo CD:** đăng nhập qua Keycloak, realm `platform` (không phải `aml`): `grp_platform_admin` có vai quản trị, `grp_platform_viewer` chỉ đọc, không ai khác có quyền. Tài khoản `admin` cục bộ được giữ làm đường vào khi Keycloak, thứ mà chính Argo CD triển khai, hỏng. Các dịch vụ nền tảng dùng chung nằm ở namespace `platform` và project `platform`; một dự án khác sẽ có project, namespace và realm riêng.

Một rủi ro dễ bị bỏ qua: **DataHub có thể làm rò dữ liệu qua profiling**. Nguồn ingestion của DataHub có tuỳ chọn thu giá trị mẫu và thống kê cột. Nếu bật cho `aml_labels` hoặc cột tên khách hàng, DataHub trở thành một đường đọc nhãn và PII không qua OPA. Quy tắc: **tắt profiling và giá trị mẫu cho mọi nguồn**; DataHub chỉ chứa tên, schema, mô tả, lineage, kết quả kiểm tra. Thêm test G13 (mục 8.7).

## 8. Quản trị dữ liệu và chất lượng dữ liệu

![governance và DQ](../images/arch-07-dq-gov.png)

*Hình: contract ODCS được lint trong CI và chuyển thành suite GX; kết quả và metadata đổ về DataHub*

### 8.1 Phân vai giữa các công cụ

| Câu hỏi | Công cụ |
|---|---|
| Schema, quy tắc chất lượng và metadata của bảng được định nghĩa ở đâu | Data contract theo chuẩn **ODCS v3** (Open Data Contract Standard), file YAML trong repo `aml-app`. Đây là nguồn duy nhất: DDL, `TableSpec`, suite GX, metadata DataHub, ERD và Excel đều sinh từ đây (chốt ngày 10/12/2026; chi tiết ở tài liệu 03) |
| Contract có hợp lệ không, lần sửa này có phá vỡ người dùng không | **Data Contract CLI** chạy trong CI (`lint`, `changelog`) |
| Dữ liệu ngày D có đúng không, có được công bố không | **GX Core**, chạy bên trong job Spark, với suite do **bộ chuyển ODCS → GX** sinh ra |
| Bảng này là gì, ai sở hữu, nhạy cảm mức nào, đến từ đâu, chất lượng gần đây thế nào | **DataHub** |

Contract là chỗ duy nhất người ta sửa, kể cả khi đổi cột của bảng. Data Contract CLI chỉ kiểm contract, không kiểm dữ liệu; GX kiểm dữ liệu nhưng không phải nơi định nghĩa quy tắc; DataHub chỉ hiển thị, không chặn pipeline.

Vì sao dùng ODCS thay vì định dạng YAML tự đặt: ODCS là chuẩn mở của dự án Bitol thuộc Linux Foundation AI & Data, giấy phép Apache 2.0, nên có sẵn JSON Schema để lint, có công cụ đọc được (Data Contract CLI, nguồn `odcs` của DataHub), và người đọc portfolio nhận ra ngay định dạng. Vì sao vẫn giữ GX: đây là lựa chọn ban đầu, và DataHub có sẵn action nhận kết quả GX. Cái giá là phải tự viết bộ chuyển ODCS → GX (mục 8.3).

### 8.2 Data contract theo ODCS v3

Mỗi bảng, ở mọi tầng, có một file contract. Bảng lõi dùng chung cho hai nguồn có **một** file `contracts/<schema>/<table>.odcs.yaml`, khai báo cả hai catalog; bảng `_ext` và bảng chỉ một nguồn có file riêng `contracts/<schema>/<table>.<nguồn>.odcs.yaml`. Phiên bản ODCS hiện tại là v3.2.0. Ví dụ rút gọn cho bảng lõi `silver.transaction`:

```yaml
apiVersion: v3.2.0
kind: DataContract
id: silver.transaction
name: silver_transaction
version: 1.0.0                    # phiên bản contract; đổi phá vỡ thì tăng số chính
status: active
domain: aml-core
description:
  purpose: Giao dịch đã chuẩn hoá, một dòng là một giao dịch, không có nhãn.
  usage: Đầu vào cho features và UC1–UC4.
team:
  name: aml-platform
  members:
    - username: svc-pipeline
      role: producer
slaProperties:
  - property: latency
    value: 1
    unit: d
    element: transaction.business_date
customProperties:
  - property: catalogs          # sinh DDL cho cả hai catalog từ một contract
    value: [aml_amlgentex, aml_ibm]
  - property: kind
    value: core
  - property: zorder_by
    value: [shard_id, from_account_key]
  - property: gx_suite_name
    value: silver_transaction
schema:
  - name: transaction
    physicalName: transaction     # catalog lấy từ customProperties.catalogs
    physicalType: table
    logicalType: object
    dataGranularityDescription: Một giao dịch
    quality:
      - id: rows_match_manifest
        type: custom
        engine: aml                # kiểm tra đặc thù của dự án, xem mục 8.3
        implementation: |
          check: row_count_vs_manifest
          tolerance: 0
        severity: error
      - id: volume_vs_7d
        type: custom
        engine: aml
        implementation: |
          check: volume_vs_avg_7d
          max_change_pct: 50
        severity: warning
      - id: no_label_columns       # T13
        type: custom
        engine: aml
        implementation: |
          check: no_label_columns
        severity: error
    properties:
      - name: txn_id
        logicalType: string
        physicalType: string
        required: true
        unique: true
        primaryKey: true
        primaryKeyPosition: 1
        classification: C2
      - name: business_date
        logicalType: date
        physicalType: date
        required: true
        partitioned: true
        partitionKeyPosition: 1
        classification: C2
      - name: amount
        logicalType: number
        physicalType: decimal(18,4)
        required: true
        classification: C2
        quality:
          - id: amount_non_negative
            type: sql
            query: SELECT COUNT(*) FROM {object} WHERE {property} < 0
            mustBe: 0
            severity: error
      - name: payment_type
        logicalType: string
        physicalType: string
        required: true
        classification: C2
        quality:
          - id: payment_type_valid
            metric: invalidValues
            arguments:
              validValues: [CASH, WIRE, ACH, CARD, CHEQUE, CRYPTO, REINVEST]
            mustBe: 0
            unit: rows
            dimension: conformity
            severity: error
```

Ghi chú về ví dụ:

- Các trường `apiVersion`, `kind`, `team`, `slaProperties`, `customProperties`, `schema`, `properties`, `quality` với `metric`, `type: sql`, `type: custom` kèm `engine` và `implementation` đều lấy theo tài liệu chuẩn ODCS. Danh sách `validValues` của `payment_type` chỉ là ví dụ minh hoạ; danh sách thật lấy từ tài liệu 03.
- `classification` trong ODCS là chuỗi tự do; dự án dùng đúng mã C0–C6 của tài liệu 06 để bộ sinh `policy.yaml` và DataHub đọc chung một giá trị.
- `severity: error` nghĩa là **chặn**, giá trị khác nghĩa là **cảnh báo**. Đây là quy ước của dự án, không phải quy định của ODCS.
- `engine: aml` là tên tự đặt cho các kiểm tra đặc thù. Tôi chưa xác nhận JSON Schema của ODCS có giới hạn giá trị `engine` hay không; `datacontract lint` sẽ cho biết ngay lần chạy đầu. Nếu bị giới hạn thì đổi sang `type: custom`, `engine: greatExpectations` với một expectation tự viết.

**Trong CI (GitHub Actions, repo `aml-app`):**

1. `datacontract lint` cho mọi file `.odcs.yaml` thay đổi: sai cấu trúc thì pull request không merge được.
2. `datacontract changelog <bản trên main> <bản trong PR>`: liệt kê thay đổi. Nếu có thay đổi phá vỡ (bỏ cột, đổi kiểu, nới `required`) mà số phiên bản chính không tăng, CI fail.
3. Chạy các bộ sinh từ contract: DDL Unity Catalog, `TableSpec`, suite GX; kiểm các file sinh ra khớp với bản đã commit (để review được trong PR).
4. Kiểm DDL thật trong UC khớp phần `schema` của contract (tầng B của CI, trên Docker Compose).
5. `datacontract export --format html`: trang tài liệu cho từng bảng, tuỳ chọn.

Data Contract CLI **không** dùng lệnh `test` ở dự án này: việc kiểm dữ liệu là của GX.

### 8.3 Bộ chuyển ODCS → GX (tự viết)

Một module Python nhỏ trong `aml-app` (`governance/`): đọc file ODCS, sinh một `ExpectationSuite` của GX 1.x cho mỗi bảng, lưu thành JSON cạnh contract. Job Spark nạp suite đã sinh, không đọc ODCS lúc chạy, nên lỗi của bộ chuyển lộ ra ở CI chứ không ở pipeline.

| ODCS | Expectation GX | Ghi chú |
|---|---|---|
| Danh sách `properties` | `ExpectTableColumnsToMatchSet` | Thêm cột lạ hay thiếu cột đều chặn |
| `physicalType` | `ExpectColumnValuesToBeOfType` | Đối chiếu kiểu Spark (`decimal(18,4)`, `date`…) |
| `required: true` | `ExpectColumnValuesToNotBeNull` | |
| `unique: true` hoặc khoá chính một cột | `ExpectColumnValuesToBeUnique` | Delta không thực thi khoá, nên đây là nơi duy nhất kiểm khoá |
| Khoá chính nhiều cột, hoặc `metric: duplicateValues` với `arguments.properties` | `ExpectCompoundColumnsToBeUnique` | |
| `metric: nullValues`, `unit: percent` | `ExpectColumnValuesToNotBeNull` với `mostly` | `mostly = 1 − ngưỡng/100` |
| `metric: invalidValues` + `arguments.validValues` | `ExpectColumnValuesToBeInSet` | |
| `metric: invalidValues` + `arguments.pattern` | `ExpectColumnValuesToMatchRegex` | |
| `metric: rowCount` + `mustBeBetween` | `ExpectTableRowCountToBeBetween` | |
| `type: sql` | `UnexpectedRowsExpectation` với câu truy vấn đã thay `{object}`, `{property}` | Chỉ nhận dạng "đếm dòng sai phải bằng 0"; dạng khác thì bộ chuyển báo lỗi |
| `type: custom`, `engine: greatExpectations` | Đưa thẳng `implementation` vào suite | |
| `type: custom`, `engine: aml` | Hàm Python của dự án (khớp manifest, khối lượng 7 ngày, rò nhãn) | Chạy cạnh suite GX, kết quả ghi cùng vào `dq_result` |
| `type: text` | Bỏ qua | Chỉ là mô tả cho người đọc |
| `severity` | Mức chặn hoặc cảnh báo | Lưu trong `meta` của từng expectation |
| `id` của quy tắc | `meta.rule_id` | Để `dq_result` và DataHub truy ngược về contract |

Quy tắc của bộ chuyển: **gặp thứ không hiểu thì báo lỗi, không bỏ qua**. Một quy tắc trong contract mà âm thầm không được kiểm là tệ hơn không có quy tắc, vì ai đọc contract cũng tưởng nó đang được kiểm.

Tên lớp expectation ở bảng trên là theo GX 1.x như tôi biết; `UnexpectedRowsExpectation` và cách GX 1.x xử lý `mostly` cần kiểm lại khi viết bộ chuyển.

### 8.4 Các loại kiểm tra

| Loại | Ví dụ | Mức mặc định |
|---|---|---|
| Schema | Cột, kiểu khớp `properties` của contract | Chặn |
| Đầy đủ | Không null ở khoá, số tiền | Chặn |
| Duy nhất | Khoá chính (Delta không thực thi khoá) | Chặn |
| Miền giá trị | `CHECK` của danh mục, tiền ≥ 0 | Chặn |
| Tham chiếu | `account_key` trong transaction có trong account | Cảnh báo |
| Đối soát | Bronze ↔ silver: số dòng; landing ↔ bronze: khớp manifest | Chặn |
| Khối lượng | Số dòng so với trung bình 7 ngày | Cảnh báo |
| Độ tươi | Partition D tồn tại trước giờ đã hẹn | Cảnh báo (chạy riêng hằng ngày) |
| Rò nhãn | Bảng features, gold khối phát hiện không có cột nhãn (T13) | Chặn |
| Phân phối | PSI feature (dùng lại `feature_stats_daily`) | Cảnh báo; thuộc giám sát mô hình |

Nguyên tắc chọn mức: **chặn** khi dữ liệu sai sẽ làm sai số đo của UC6 hoặc quyết định điều tra; **cảnh báo** khi chỉ là bất thường cần người xem.

### 8.5 Cổng chất lượng trong job

*Đã xây cho các job nạp bronze ngày 17/12/2026 (`governance/` và `ingestion/`): các check lấy từ quy tắc của contract (đọc lúc chạy từ `/opt/aml/contracts`, không phải suite sinh sẵn trong CI; một test CI chuyển đổi mọi contract), kết quả ghi vào `aml_analysis.dq.dq_result`, và một lỗi mức chặn thì không ghi gì. Chưa có: quarantine, GX cho silver và các tầng sau.*

1. Job tính DataFrame kết quả cho ngày D.
2. Chạy suite GX trên DataFrame đó (chưa ghi gì).
3. Có lỗi mức chặn: task fail, **partition D cũ giữ nguyên**, kết quả lỗi vẫn ghi vào `dq_result`. Các task sau không chạy vì phụ thuộc.
4. Chỉ có cảnh báo: ghi đè partition D, ghi cảnh báo.
5. Với bảng có tuỳ chọn quarantine (ví dụ giao dịch thiếu `account_key`): dòng lỗi tách sang `aml_analysis.dq.dq_quarantine_<table>`, phần còn lại đi tiếp. Mặc định **không** bật quarantine, vì dữ liệu AML thiếu một phần dễ dẫn đến bỏ sót alert mà không ai biết; chỉ bật cho bảng nào bạn chấp nhận điều đó.

Validate trên DataFrame trước khi ghi đơn giản hơn ghi vào bảng tạm rồi đổi tên, và đủ cho `replaceWhere`. Cái giá: DataFrame được tính hai lần (một lần validate, một lần ghi) nếu không `cache`; với bảng lớn của IBM nên `persist` trước khi validate.

### 8.6 Bảng kết quả chất lượng (mới)

`aml_analysis.dq.dq_result`, grain: một kiểm tra trên một bảng trong một lần chạy.

| Cột | Ý nghĩa |
|---|---|
| `table_name`, `business_date`, `run_id` | Bảng, ngày, lần chạy |
| `check_type`, `engine`, `level` | Loại kiểm tra, công cụ chạy (`gx` hoặc `aml`), mức chặn hay cảnh báo |
| `success`, `observed_value`, `expected`, `unexpected_count`, `published` | Kết quả, và partition có được ghi sau cổng hay không |
| `contract_id`, `contract_version`, `rule_id` | Contract, phiên bản, và `id` của quy tắc trong contract (truy ngược được quy tắc nào sinh ra kiểm tra này) |
| `checked_at` | Thời điểm |

Bảng này phục vụ dashboard chất lượng trên Superset và là nguồn cho DataHub nếu action của GX không dùng được (mục 8.8).

### 8.7 DataHub: lấy metadata từ đâu

*Từ 30/12/2026 (`deploy/values/datahub/README.md`): DataHub 1.10.0 không dùng Kafka, đăng nhập qua Keycloak cho bốn nhóm. DAG `metadata_sync` (`dags/aml_common/metadata_sync.py`) nạp dữ liệu cho nó mỗi ngày qua REST API của DataHub (OpenAPI v3), trong một task, không dùng Spark. Chưa làm: lịch sử chạy của Airflow và MLflow.*

| Loại metadata | Nguồn | Cách |
|---|---|---|
| Dataset, schema | UC OSS | `metadata_sync` đọc REST API của UC OSS. Bảng không còn trong UC OSS thì bị ẩn trong DataHub, không bị xoá |
| Owner, domain, mô tả, tag C0–C6 | Contract ODCS (`team`, `description`, `classification`) | Cùng DAG, đọc file trong Git |
| Bản thân contract | File ODCS | Nguồn `odcs` của DataHub, **chỉ khi** nó ra khỏi beta (mục 8.8) |
| Lineage bảng | `governance/lineage.yaml` | Khai báo, mỗi job một mục; một test so nó với mã của các job (`processing/tests/test_lineage.py`) |
| Lineage cột | `governance/column_lineage.json` | Không khai báo tay mà sinh ra từ code: CI chạy các job với OpenLineage trên bảng trống (`processing/tools/column_lineage.py`) và báo lỗi khi file đã commit không khớp với code. DataHub hiện mỗi cột được tạo từ cột nào và bằng cách nào; join, lọc và nhóm, vốn ảnh hưởng mọi cột như nhau, nằm trong thuộc tính `rows_decided_by`. OpenLineage không chạy trong cụm: nó chỉ hiểu Unity Catalog mã nguồn mở trên Spark 4, và ở đó không job nào phụ thuộc DataHub |
| Pipeline, task, lần chạy | Airflow | Làm sau: plugin Airflow của DataHub. Hiện mỗi bảng chỉ ghi tên DAG ghi ra nó |
| Kết quả kiểm tra | `dq_result` | Mỗi rule một trạng thái: đỏ khi kết quả mới nhất của một lần nạp nào đó (một ngày, một biến thể IBM) là lỗi. Mỗi rule có một câu mô tả, logic viết dạng SQL, lý do tồn tại, hậu quả khi sai, các cột liên quan nếu có, và số liệu: số dòng đạt trên số dòng được kiểm tra, của lần nạp mới nhất và của mọi lần nạp; hoặc hai con số của một phép so sánh; hoặc số khoá không tìm thấy. Kiểm tra tên và kiểu cột không đọc dòng nào nên không có số liệu. Câu chữ lấy từ contract; rule viết bằng SQL lấy từ `governance/rule_notes.yaml`. Chỉ có số dòng, không bao giờ có giá trị quan sát được (G13); bảng mà mỗi dòng là một đáp án (nhãn, tên được cài của IBM) chỉ có tỷ lệ phần trăm, vì số dòng của nó cho biết có bao nhiêu nhãn |
| Data contract của bảng (trang Quality, Data Contract) | `contracts/` | Các cột, được so với Unity Catalog ở mỗi lần chạy, và mọi rule trong file kèm trạng thái. Rule chưa từng chạy hiện ra mà không có kết quả. Nội dung file được lưu kèm |
| Mô hình | MLflow | Nguồn MLflow của DataHub (tuỳ chọn) |
| Thuật ngữ nghiệp vụ | `governance/glossary.yaml` (24 thuật ngữ) | Alert, case, STR, typology, structuring, money mule… lấy từ tài liệu 02 |

**Chủ sở hữu và mức phân loại (duyệt ngày 30/12/2026).** Mỗi contract ghi chủ sở hữu và bên ghi dữ liệu trong `team`, và mức phân loại của bảng trong `customProperties.classification`:

| Bảng | Chủ sở hữu | Mức của bảng |
|---|---|---|
| Bronze | `grp_admin` | C5: niêm phong cả bảng, vì có nhãn lẫn vào |
| Silver, features | `grp_admin` | C2; các cột tên của `account_ext` là C3 |
| `aml_labels.*` | `grp_validator`: độc lập, và được đọc mọi nhãn, điều mà `grp_admin` không được | C5 |
| `dq_result` | `grp_admin` | C6 |

Bên ghi dữ liệu luôn là `svc-pipeline`. Các trường này chỉ để hiển thị, không cấp quyền; một test kiểm tra chúng (`governance/tests/test_metadata.py`).

Vì sao dự án tự viết DAG thay vì dùng ingestion có sẵn của DataHub (kiểm tra ngày 30/12/2026):

- Nguồn `unity-catalog` được viết cho Databricks: nó dùng SDK của Databricks và cần `workspace_url` của một workspace. Chúng ta **chưa thử** nó với UC OSS. Khi chuyển lên Databricks Free Edition thì dùng chính nguồn này.
- Nguồn `odcs` chưa ổn định (mục 8.8).
- Nguồn Delta Lake đọc file của bảng, nên danh tính chạy nó phải có quyền đọc dữ liệu. `svc-metadata` không được có quyền đó (G15).
- Không nguồn nào biết `dq_result`, `governance/lineage.yaml` hay bảng thuật ngữ, nên đằng nào cũng phải có script.

Rủi ro lớn nhất của module này là **tên định danh (URN) không khớp**: hai công cụ gọi cùng một bảng bằng hai tên sẽ tạo ra hai dataset, và lineage bị đứt. Vì vậy chỉ một chương trình ghi tất cả, với một tên duy nhất là `catalog.schema.table`. Plugin Spark của DataHub có thể gọi bảng theo đường dẫn S3 (`s3a://aml-lake/...`); ai thêm plugin này sau này phải kiểm tra trước xem DataHub nhận URN gì từ nó.

Kiểm thử âm thêm cho module này:

| # | Danh tính | Hành động | Kết quả đúng |
|---|---|---|---|
| G13 | Người dùng DataHub bất kỳ | Xem giá trị mẫu hoặc thống kê cột của `aml_labels.*` hoặc `customer_name` | Không có dữ liệu (profiling tắt) |
| G14 | `investigator` | Đăng nhập DataHub | Từ chối |
| G15 | `svc-metadata` | Đọc một bảng dữ liệu qua Spark hoặc MinIO | Từ chối |
| G16 | Job bất kỳ | Ghi partition khi GX báo lỗi mức chặn | Partition cũ giữ nguyên |

Kết quả ngày 30/12/2026, sau lần chạy đầu của `metadata_sync` trên cụm (35 bảng, 916 rule):

- **G13 đạt.** DataHub không có thống kê cột, không có dữ liệu mẫu, và kết quả kiểm tra chỉ mang số đếm. Từ 30/12/2026, số dòng được lấy từ `observed_value` và `expected`, và chỉ khi toàn bộ nội dung đúng là một con số như vậy; mọi nội dung khác bị giữ lại, và có test kiểm tra điều đó.
- **G14 đạt.** `investigator1` bị từ chối, `admin1` vào được.
- **G15 đạt.** Với khoá của `svc-metadata`, MinIO và Unity Catalog từ chối cả 34 bảng còn lại; chỉ mở được `dq_result`. Đã thử trực tiếp trên hai nơi đó, không qua Spark; Spark dùng cùng hai khoá này.

### 8.8 Tình trạng tích hợp GX với DataHub

Tài liệu DataHub ghi plugin `acryl-datahub-gx-plugin` có lớp `DataHubValidationAction` riêng cho GX 1.x (`datahub_gx_plugin.action_v1`) và hỗ trợ engine Spark; nhưng phần ghi chú về Spark nói việc kiểm thử với Spark là trên GX 0.18. Nghĩa là tổ hợp GX 1.x + Spark DataFrame + DataHub **chưa chắc chạy**. Phương án dự phòng đã nằm sẵn trong thiết kế: GX luôn ghi `dq_result`, và `metadata_sync` đọc bảng này rồi đẩy assertion vào DataHub. **Dự án dùng phương án dự phòng này**; action của GX không được cài.

Về việc đưa chính contract vào DataHub: DataHub có nguồn `odcs` đọc file ODCS v3.0–v3.2, nhưng mô hình hoá mỗi contract thành một dataset logic, và loại dataset này chỉ hiện trên giao diện khi bật cờ `LOGICAL_MODELS_ENABLED` (mặc định tắt, đang beta). API tạo data contract của DataHub chỉ có ở bản Cloud. Vì vậy ở bản Core, dự án chỉ đẩy **metadata lấy từ contract** (owner, mô tả, phân loại) và **kết quả kiểm tra**, không đẩy bản thân contract; khi nguồn `odcs` ổn định thì thêm sau.

## 9. Những phần còn thiếu mà tôi bổ sung

| Phần | Vì sao cần | Đề xuất tối thiểu |
|---|---|---|
| Giám sát hệ thống | Không biết job chết vì hết RAM hay vì dữ liệu | kube-prometheus-stack (đã ở P2); thêm dashboard: thời gian chạy DAG, số ngày đang tụt lại, bộ nhớ executor, kết quả GX; Spark History Server (mục 3.6) cho chi tiết theo stage của một job đã xong |
| Cảnh báo | Bạn không ngồi canh | Airflow gửi thông báo khi DAG fail (email hoặc Telegram); chỉ cảnh báo khi task fail và khi ngày tụt quá 2 ngày |
| Sao lưu và khôi phục | Một node, một ổ đĩa; hỏng là mất hết | `mc mirror` MinIO (trừ `aml-landing`) và `pg_dump` mọi database (Postgres dùng chung và Postgres của DataHub) ra ổ ngoài cụm, hằng ngày; thử khôi phục một lần |
| Quản lý secret | Khoá MinIO, client secret Keycloak nằm trong repo gitops | Sealed Secrets (đã chốt); xoay khoá MinIO theo danh tính máy khi thu hồi |
| Môi trường dev | Không thử code trên prod | Docker Compose với dữ liệu mẫu nhỏ (tầng B của CI); chỉ `analyst` có quyền ở dev |
| Data contract | DQ và catalog cần một nguồn định nghĩa chung | ODCS v3 + Data Contract CLI, mục 8.2 |
| Cam kết thời gian | "Xong lúc nào" quyết định cảnh báo độ tươi | Gold của ngày D có trước 9 giờ sáng D+1 khi máy bật; không cam kết khi máy tắt |
| Sổ tay vận hành | Khi lỗi cần biết làm gì | Một trang cho mỗi lỗi hay gặp: gate chặn, Spark hết RAM, OPA không trả lời, DataHub không nhận lineage |
| Tài liệu kiến trúc quyết định (ADR) | Nhiều quyết định đã đổi qua lại (Ranger → OPA, tự động → kiểm định) | Mỗi quyết định một file ngắn trong repo; bảng D1–D6, Q1–Q4 hiện có là điểm bắt đầu |

## 10. Ngân sách tài nguyên

**Đo ngày 28/12/2026** (Prometheus, 7 tới 12 ngày, node 21,5 GiB), khi chưa có DataHub:

| Phần | Bộ nhớ |
|---|---|
| Nền tảng lúc rảnh, sau khi làm nhẹ Grafana, Keycloak và Unity Catalog | 7,5 GiB (trước đó 8,4) |
| Nền tảng khi một job chạy (MinIO và Airflow tăng lên) | khoảng 10 GiB |
| Một job, dùng thật: driver 2,0 GiB, mỗi executor 4,0 GiB | 6 GiB với 1 executor, 10 GiB với 2 |
| Một job, xin cấp (phần scheduler giữ chỗ): driver 2,8 GiB, mỗi executor 4,2 GiB | 7,0 GiB với 1 executor, 11,2 GiB với 2 |
| DataHub (GMS, frontend, OpenSearch, Postgres riêng, không Kafka) | 2,3 GiB ngay sau khi khởi động, đo ngoài cụm |

Vì vậy DataHub và một job 2 executor không cùng chạy được. Lựa chọn (28/12/2026): **DataHub bật thường trực và mỗi job có 1 executor**. Khi chạy bù IBM nhiều ngày, một pull request tắt DataHub và đặt `EXECUTORS = 2`; một pull request khác chuyển lại.

Laptop là giới hạn thứ hai: nó có 31,4 GiB, máy ảo được lấy tới 22 GiB và không trả lại. Ngày 28/12/2026, trình duyệt và máy ảo cùng làm đầy bộ nhớ và kernel đã kill máy ảo. Laptop nay có 16 GB swap; hãy giữ trình duyệt nhẹ khi job chạy.

Các con số dưới đây là **ước lượng ban đầu**, giữ lại cho những phần chưa có (Superset, MLflow, Kyuubi).

| Nhóm | RAM ước lượng |
|---|---|
| Nền: Postgres, MinIO, Keycloak, UC OSS, OPA | 3–4 GB |
| Airflow (scheduler, API server, triggerer) | 2 GB |
| MLflow (0,5 GB khi tắt các tiến trình job, 2,7 GB khi bật; đo ngày 02/01/2027), Kyuubi server (engine tính vào Spark) | 1,3 GB |
| Spark History Server và proxy đăng nhập | 0,5–1 GB |
| Spark Operator (controller và webhook) | 0,2–0,5 GB |
| Giám sát (Prometheus, Grafana) | 1,5–2 GB |
| Superset | 1 GB |
| DataHub (GMS, frontend, OpenSearch, và Kafka, nay không dùng nữa) | 5–8 GB |
| Một job Spark (driver + 2 executor; từ 28/12/2026 là 1) | 8 GB |
| **Tổng** | **khoảng 22–27 GB** |

Về DataHub: trang hỗ trợ của DataHub khuyến nghị tối thiểu 8 GB RAM cho Docker khi chạy bản quickstart, và một người dùng báo bản 0.12.1 dùng hơn 5 GB một chút. Đây là thành phần nặng nhất sau Spark.

Hệ quả: 32 GB còn phải chia cho Windows và WSL2, nên hệ thống **vừa đủ, không dư**. Ba cách giữ an toàn:

1. Đặt `.wslconfig` giới hạn bộ nhớ WSL2 rõ ràng (ví dụ 26 GB) và đặt `requests`/`limits` cho mọi pod.
2. Khi chạy backfill lớn trên IBM, hạ DataHub và Superset về 0 replica. Không mất gì cả: lineage được khai báo trong Git, không phải do job gửi, nên lần chạy `metadata_sync` kế tiếp sẽ cập nhật lại catalog. Tạm dừng DAG này khi DataHub tắt, nếu không lần chạy đó sẽ lỗi.
3. Nếu vẫn thiếu, bỏ Superset trước (Grafana đọc `dq_result` và `rule_performance` qua Postgres xuất bản tổng hợp), rồi mới cân nhắc DataHub.

## 11. Chưa kiểm chứng

| Điểm | Ảnh hưởng nếu sai | Cách kiểm |
|---|---|---|
| Nguồn `unity-catalog` của DataHub chạy với UC OSS | Không sao: đã có script tự viết | Thử một recipe trỏ vào UC OSS |
| URN của plugin Spark khớp tên trong catalog | Lineage đứt | Chạy một job, xem URN |
| GX 1.x + Spark + action DataHub | Mất hiển thị kết quả trên DataHub | Dùng phương án `dq_result`. **Đã kiểm chứng 17/12/2026: GX 1.25.0 chạy được trên Spark 3.5.2 của image `aml-spark`** (sáu expectation trên một DataFrame cho đúng kết quả, khoảng 3 giây); action DataHub vẫn chưa thử. GX gửi thống kê sử dụng ra ngoài nếu không đặt `GX_ANALYTICS_ENABLED=false`; gate đã đặt biến này |
| `engine: aml` hợp lệ theo JSON Schema của ODCS | Phải đổi cách khai báo kiểm tra đặc thù | Chạy `datacontract lint` với file mẫu |
| Data Contract CLI chạy được trong CI với ODCS v3.2 | Mất lint và bắt thay đổi phá vỡ | Chạy trên một contract mẫu |
| Superset → Kyuubi truyền đúng người dùng | Dashboard đi vòng OPA | Test với `auditor` và một cột bị che |
| Connector UC 0.2.x (Spark 3.5) làm việc với máy chủ UC 0.8 | Phải đổi hướng B hoặc C ở mục 3.5 | Job đọc–ghi một bảng qua UC, có cấp khoá tạm |
| Bộ jar Spark 3.5.2 + Delta 3.2.1 + connector UC + OPA extension + plugin DataHub cùng chạy | Không chạy được gì | Dựng image trước tiên |
| Hình dạng input OPA của UC OSS 0.8, quyền alias của MLflow OSS | Đã nêu ở tài liệu 06, 07 | Như tài liệu đó |
| Ngân sách RAM ở mục 10 | Pod bị OOM | Đo bằng Prometheus sau khi dựng nền |
| ~~Job đang chạy không hiện gì cho tới khi đoạn rolling đầu tiên đóng~~ **Đã kiểm chứng 15/12/2026, và đây là quy luật chứ không phải rủi ro:** job chạy 1 đến 3 phút (khoảng 150 KB log) chỉ có `appstatus_<id>.inprogress` trong `aml-sparklogs/events/` khi đang chạy, và xuất hiện trong History Server khoảng một phút sau khi kết thúc; giá trị nhỏ nhất của `spark.eventLog.rolling.maxFileSize` là 10 MiB nên không chỉnh được cho job ngắn | Job đang chạy không có trong "incomplete applications" | Muốn xem job đang chạy, mở UI của driver: `kubectl -n aml port-forward <tên>-driver 4040:4040`, rồi `http://localhost:4040` |
| History Server Spark 3.5.2 phát lại được log có sự kiện từ extension OPA và plugin DataHub | Ứng dụng hiện rỗng hoặc không nạp được | Mở UI của một job hằng ngày |
| Callback khi lỗi của Airflow dựng được link History Server từ trạng thái `SparkApplication` | Cảnh báo không có link; phải mở UI bằng tay | Cho một task lỗi cố ý |

## 12. Các đề xuất đã duyệt (10/12/2026)

| Đề xuất | Đã áp dụng vào |
|---|---|
| Bucket mới `aml-mlflow`, `aml-evidence` | Tài liệu 06 (bảng bucket) |
| Schema `aml_analysis.dq` (`dq_result`, `dq_quarantine_<table>` khi bật), bảng `aml_shared.config.ingest_watermark` | Tài liệu 03, 04, hai file Excel, hai file SQL |
| Danh tính máy `svc-metadata`, `svc-mlops` | Tài liệu 06 (mục 2.2, ma trận máy) |
| Công cụ mới: DataHub, GX Core, Data Contract CLI (chỉ trong CI), Superset | Tài liệu này; quyền ở tài liệu 06 |
| Phiên bản: hướng A | Mục 3.5 |
| Quyền DataHub, Superset, `svc-metadata`; test G13–G16 | Tài liệu 06 |
| Từ tài liệu 07: vai `validator`, holdout 8 tuần vào C5 và cách chặn, dòng "lên `champion`" ở bảng bốn mắt, G1–G12, schema Postgres `model_gov` | Tài liệu 06, 07, 03, 04 |
| Contract ODCS là nguồn gốc của schema bảng | Mục 8.2, tài liệu 03, 04 |
| Sửa khoá ngoại tham chiếu khoá chính nhiều cột | Hai file SQL |

## 13. Các đề xuất chờ duyệt (12/12/2026)

| Đề xuất | Đã áp dụng vào |
|---|---|
| Spark History Server với `oauth2-proxy` đứng trước (`spark-history.aml.localhost`) | Tài liệu này (mục 1.4, 3.2, 3.6, 7, 9, 10, 11) |
| Bucket mới `aml-sparklogs`, lifecycle 14 ngày | Tài liệu này (4.2, 4.4); tài liệu 06 (bảng bucket) |
| Danh tính máy mới `svc-history`; quyền ghi `aml-sparklogs` cho sáu danh tính job | Tài liệu 06 (2.2, 4.2, 6.2, 6.3, 6.4, 7.1, 7.2) |
| Test G17–G19 | Tài liệu 06 (8.1) |

Đã dựng và kiểm thử ngày 12 và 13/12/2026: bucket, danh tính, các policy, image, chart, Application, Keycloak với PostgreSQL, proxy đăng nhập và Ingress (mục 3.6). Chưa dựng: template job Spark. Test G17 và G19 cùng phần khóa bí mật của G18 đã chạy thật (tài liệu 06, mục 8.1).

## Nguồn

- Open Data Contract Standard (ODCS), bản v3.2.0: https://bitol-io.github.io/open-data-contract-standard/latest/home
- ODCS: schema, chất lượng dữ liệu, ví dụ đầy đủ: https://bitol-io.github.io/open-data-contract-standard/latest/data-quality/
- Data Contract CLI: https://github.com/datacontract/datacontract-cli
- DataHub nguồn ODCS (beta, cần cờ `LOGICAL_MODELS_ENABLED`): https://docs.datahub.com/docs/generated/ingestion/sources/odcs

- Bảng tương thích Delta Lake với Spark và Unity Catalog: https://docs.delta.io/releases/
- Delta Lake 3.3 build trên Spark 3.5.3: https://delta.io/blog/delta-lake-3-3
- Delta 3.3 với Spark 3.5.1 (lỗi NoClassDefFoundError): https://docs.acceldata.io/odp/documentation/delta-lake-with-spark
- Kubeflow Spark Operator: https://github.com/kubeflow/spark-operator
- Giám sát Spark và History Server (3.5.2): https://spark.apache.org/docs/3.5.2/monitoring.html
- Hadoop S3A (3.3.4): https://hadoop.apache.org/docs/r3.3.4/hadoop-aws/tools/hadoop-aws/index.html

- DataHub Great Expectations plugin: https://docs.datahub.com/docs/metadata-ingestion-modules/gx-plugin
- DataHub tích hợp Great Expectations (ghi chú phiên bản Spark): https://docs.datahub.com/docs/metadata-ingestion/integration_docs/great-expectations
- DataHub nguồn Databricks / Unity Catalog: https://docs.datahub.com/docs/generated/ingestion/sources/databricks
- DataHub nguồn Delta Lake (có `aws_endpoint_url` cho MinIO): https://docs.datahub.com/docs/generated/ingestion/sources/delta-lake
- DataHub và OpenLineage, plugin Spark: https://docs.datahub.com/docs/lineage/openlineage
- DataHub: yêu cầu tài nguyên Docker: https://support.datahub.com/hc/en-us/articles/41912048523163-Docker-Compose-Deployment-Issues
- Diễn đàn DataHub, RAM thực tế bản quickstart: https://forum.datahubproject.io/t/recommended-vm-specs-for-deploying-datahub-for-a-poc/755
