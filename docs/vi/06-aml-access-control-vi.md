# AML Platform — Tác nhân và thiết kế phân quyền

Tài liệu này trả lời ba câu hỏi: hệ thống có những tác nhân nào, mỗi tác nhân được phép làm gì trên dữ liệu nào, và việc cho phép/từ chối đó được thực thi ở đâu. Nó bám sát data model hiện có (5 catalog, 52 định nghĩa bảng, Postgres làm kho case) và stack local (Spark, Delta, Unity Catalog OSS, Airflow, MinIO, Postgres, MLflow), cùng Keycloak làm nơi quản lý danh tính và Open Policy Agent (OPA) làm nơi quyết định quyền: máy chủ Unity Catalog hỏi OPA, và một extension Spark hỏi OPA để che cột và lọc dòng; đồng thời chỉ ra cách chuyển sang Databricks.

Đọc nhanh: phần 1 là nguyên tắc, phần 2–3 là tác nhân và dữ liệu, phần 4–5 là ma trận quyền, phần 6 là kiến trúc thực thi (6.6 là thiết kế extension Spark), phần 7 là các đoạn cấu hình mẫu, phần 8 là kiểm thử, phần 9 là các quyết định đã chốt, các hướng đã cân nhắc và việc còn phải kiểm chứng.

## 1. Bài toán và nguyên tắc

Hệ thống AML có ba rủi ro đặc thù mà một lakehouse thông thường không có.

1. **Rò rỉ nhãn.** `aml_labels` là đáp án. Nếu job phát hiện đọc được nó, mọi số đo ở UC6 đều vô nghĩa. Đây là ranh giới kỹ thuật quan trọng nhất của dự án.
2. **Tiết lộ việc báo cáo (tipping-off).** Luật Phòng, chống rửa tiền 2022 cấm tổ chức báo cáo, người quản lý và nhân viên tiết lộ việc đã báo cáo giao dịch đáng ngờ hoặc thông tin liên quan (Điều 40 khoản 2; xem lưu ý về nguồn ở cuối tài liệu). Vì vậy trạng thái `STR_FILED` và nội dung hồ sơ chỉ được thấy theo nguyên tắc cần-biết.
3. **Tự duyệt việc của chính mình.** Người viết rule, người đổi ngưỡng, người đóng case và người duyệt STR phải là những người khác nhau, nếu không thì kiểm soát nội bộ chỉ còn trên giấy.

Mười nguyên tắc rút ra từ đó:

| # | Nguyên tắc | Hệ quả thiết kế |
|---|---|---|
| P1 | Từ chối mặc định | Không có quyền nào ngoài những gì ma trận ghi rõ |
| P2 | Quyền tối thiểu | Mỗi job một danh tính riêng, chỉ đúng bảng nó cần |
| P3 | Tách nhiệm vụ (SoD) | Viết rule ≠ duyệt rule; xử lý case ≠ duyệt case; quản trị hạ tầng ≠ đọc dữ liệu |
| P4 | Niêm phong nhãn | Chỉ `svc-eval`, `svc-mlops`, vai `analyst` và vai `validator` đọc được `aml_labels`; 8 tuần holdout chỉ `validator` (và `svc-eval` cho số đo UC6) đọc; chỉ `svc-pipeline` ghi (phần 4) |
| P5 | Cần-biết với STR | Chỉ vài vai trò thấy case đã nộp STR |
| P6 | Bốn mắt | Đổi ngưỡng rule và duyệt STR cần người thứ hai |
| P7 | Người điều tra không vào lakehouse | Họ chỉ làm việc qua Case API và Postgres, nơi có row-level security |
| P8 | Người và máy dùng danh tính riêng | Không ai đăng nhập bằng tài khoản của job, và ngược lại |
| P9 | Chính sách là code | Rego, admin khẩn cấp và các rào cứng (MinIO) là code trong Git; dữ liệu grant của OPA được quản lý trực tiếp trong AML Access Console (tài liệu 14), có phiên bản và audit; phần còn lại sinh từ một file YAML trong Git, có kiểm tra lệch |
| P10 | Cùng một mô hình logic ở local và Databricks | Đổi công cụ thực thi, không đổi vai trò và ma trận |

## 2. Tác nhân

### 2.1 Con người

Sáu vai là mức tối thiểu để giữ ba ràng buộc cứng của hệ thống: niêm phong nhãn, bốn mắt, và kiểm định mô hình độc lập (vai `validator` thêm ngày 10/12/2026 theo tài liệu 07). Mỗi vai gộp các nhiệm vụ cùng tính chất. Việc tách "người đề xuất" khỏi "người duyệt" được giữ bằng quy tắc về danh tính (hai user khác nhau), không bằng số vai.

| Vai | Gộp từ (bản trước) | Việc chính | Không được làm |
|---|---|---|---|
| `investigator` | điều tra viên cấp 1 và cấp 2 | Xử lý case được giao qua Postgres; soát case của người khác | Soát case do chính mình xử lý; đọc lakehouse; thấy nhãn |
| `mlro` | giữ nguyên | Duyệt nộp STR; duyệt rule lên ACTIVE | Duyệt việc mình đã đề xuất, xử lý hoặc soát |
| `analyst` | kỹ sư rule, chuyên viên đo hiệu quả, kỹ sư mô hình | Viết và thử rule trên dev; đọc nhãn để đo; huấn luyện và nộp mô hình (developer ở tài liệu 07); đề xuất ngưỡng ở trạng thái PROPOSED/SHADOW | Chuyển rule sang ACTIVE; đọc tên khách hàng; đọc nhãn trong 8 tuần holdout; kiểm định hay kích hoạt mô hình |
| `validator` | mới (tài liệu 07) | Kiểm định độc lập mô hình: tái tạo kết quả, chấm trên holdout 8 tuần, kết luận `VALIDATED` hoặc `REJECTED` kèm báo cáo | Kiểm định mô hình mình làm ra; sửa code mô hình; tự kích hoạt mô hình |
| `admin` | kỹ sư pipeline, quản trị hạ tầng, quản trị IAM, người sở hữu dữ liệu | Vận hành dịch vụ, sửa DAG, duyệt pull request chính sách, phân loại dữ liệu | Đọc dữ liệu prod; tự duyệt quyền cho chính mình |
| `auditor` | kiểm toán nội bộ, người xem dashboard | Chỉ đọc nhật ký, lịch sử cấu hình, quyết định case, số tổng hợp | Sửa bất cứ thứ gì |

Hai nhóm không phải người dùng của hệ thống nhưng ảnh hưởng đến thiết kế:

- **Khách hàng** là chủ thể dữ liệu, không bao giờ có tài khoản. Thiết kế đảm bảo không kênh nào (thông báo, dashboard, email) đưa thông tin STR về phía khách hàng hay nhân viên giao dịch.
- **Nhân viên giao dịch, quan hệ khách hàng (frontline/RM)** cố ý **không có vai trò nào** trong hệ thống. Đây là một quyết định chủ động để chặn tipping-off: người tiếp xúc khách hàng không được có đường nào thấy case.

Bên ngoài hệ thống, có hai đối tác dữ liệu: **Cục Phòng, chống rửa tiền / Ngân hàng Nhà nước** (nhận STR, chỉ là giao diện xuất ra, không đăng nhập) và **OpenSanctions** (nguồn danh sách, chỉ tải về).

### 2.2 Máy (service principal)

Tám danh tính, mỗi danh tính ứng với một ranh giới dữ liệu khác nhau. `svc-mlops` và `svc-metadata` được thêm ngày 10/12/2026 theo tài liệu 07 và 08; `svc-history` được thêm ngày 12/12/2026 theo tài liệu 08 (mục 3.6). Tên dùng ở đây là tên user trong MinIO, Postgres, UC và IdP.

| Danh tính | Việc chạy | Đọc | Ghi |
|---|---|---|---|
| `svc-pipeline` | Nạp nguồn, tách nhãn, bronze → silver → features | landing, `bronze`, `reference`, `config` | `bronze`, `silver` (gồm cột PII), `features`, `aml_labels` |
| `svc-detect` | UC1, UC3, UC4 và mô hình giao dịch chạy thử | `silver` (trừ `account_ext`, bảng chứa tên), `features`, `config`, `reference`, MLflow (đọc bản `champion`; từ 02/01/2027) | `gold.alert_raw`, `graph_pattern_hit`, `customer_risk_daily` |
| `svc-screen` | UC2 sàng lọc | `silver` (cột PII không che), `reference`, `config` | `gold.screening_hit` |
| `svc-case` | UC5 gộp case, xếp hạng; là danh tính duy nhất kết nối Postgres cho Case API | `gold` (khối phát hiện), `silver.transaction`, mô hình `champion` | `gold.aml_case`, `case_alert`, Postgres |
| `svc-eval` | UC6 đo hiệu quả; đánh giá chéo M1–M4; mô phỏng điều tra viên (chỉ lab) | `gold`, `features`, `aml_labels`, `config`, các giao dịch của `silver` (thử ngưỡng), MLflow (đọc mô hình) | `gold` (khối đo), `aml_analysis`; quyết định `decision_source = 'SIMULATOR'` qua Case API |
| `svc-mlops` | Dựng tập train, huấn luyện M1–M4 theo lịch, gate tự động, kích hoạt bản đã kiểm định (alias `champion`), giám sát mô hình (tài liệu 07) | `features`, `ml`, `aml_labels` (để dựng tập train), `config` | `ml`, MLflow (run, artifact, alias), `gold.model_monitoring`, `aml_analysis.dq` |
| `svc-metadata` | Đẩy metadata vào DataHub: schema từ UC OSS, owner và phân loại từ contract ODCS, kết quả `dq_result` (tài liệu 08) | REST API metadata của UC OSS, `aml_analysis.dq` | Chỉ DataHub (metadata); không ghi bảng dữ liệu nào |
| `svc-history` | Phục vụ Spark History Server: đọc event log của Spark để xem lại các job đã chạy xong (tài liệu 08, mục 3.6) | chỉ `aml-sparklogs` | Không ghi gì |

Mọi danh tính có chạy Spark còn ghi event log của chính nó vào `aml-sparklogs` (mục 6.2). Đó là ghi vào một bucket giám sát, không phải vào một vùng dữ liệu, nên không có cột trong ma trận ở mục 4.2.

Ba chức năng trước có danh tính riêng nay chỉ là cấu hình: scheduler Airflow (không đọc dữ liệu), DAG `access_sync` lẽ ra áp chính sách (chỉ có quyền IAM; chưa bao giờ được viết, và user của nó đã bị gỡ ngày 25/12/2026: AML Access Console và chart MinIO làm thay việc đó, tài liệu 14), và DAG đưa mô hình lên `champion` (nay chạy bằng `svc-mlops`; quy trình duyệt trước khi lên `champion` nằm ở tài liệu 07).

Nhãn: chỉ `svc-pipeline` ghi `aml_labels`; chỉ `svc-eval`, `svc-mlops` và vai `analyst` đọc nó. Trước đây `svc-eval` vừa huấn luyện vừa đo, nên một lỗi trong code huấn luyện có thể ảnh hưởng số đo; tách huấn luyện sang `svc-mlops` bỏ được rủi ro đó. Đổi lại có thêm một danh tính đọc nhãn, nên T13 và việc chia train/val/test theo thời gian vẫn cần.

### 2.3 Điểm khác thường: bronze chứa nhãn

Đọc lại DDL cho thấy ranh giới "nhãn nằm ở `aml_labels`" chưa đủ, vì **bronze mang nhãn lẫn trong dữ liệu thô**:

| Bảng bronze | Cột hoặc nội dung mang nhãn |
|---|---|
| `aml_amlgentex.bronze.tx_log` | `is_sar`, `pattern_id`, `model_type` |
| `aml_ibm.bronze.trans` | `is_laundering` |
| `aml_amlgentex.bronze.alert_models`, `normal_models` | toàn bộ bảng là nhãn vụ |
| `aml_ibm.bronze.patterns` | toàn bộ bảng là nhãn vụ |
| `aml_amlgentex.bronze.customer_name_seed` | cột `planted_entity_id` là đáp án UC2 |

Hệ quả: nếu một danh tính phát hiện có `USE SCHEMA` trên `bronze`, nó đọc được nhãn dù không đụng `aml_labels`. Quy tắc: **bronze cũng là vùng niêm phong**, chỉ `svc-pipeline` chạm vào. Mọi danh tính phát hiện bắt đầu từ silver. Cái giá của việc gộp: `svc-pipeline` đọc được nhãn lẫn trong bronze. Cách xử lý chặt hơn (tách nhãn ngay lúc nạp) nằm ở quyết định D3.

### 2.4 Một người đóng nhiều vai

Dự án là của một người, nên không thể có từng ấy con người thật. Cách làm cho bài học vẫn có giá trị:

- Tạo **9 user** trong IdP: hai user cho mỗi vai `investigator`, `analyst`, `admin` (để thực hiện bốn mắt), một user cho `mlro`, một cho `auditor`, một cho `validator`. Khi làm việc, anh đăng nhập đúng user cho việc đó.
- Chín user đã triển khai ngày 13/12/2026 là `investigator1`, `investigator2`, `analyst1`, `analyst2`, `admin1`, `admin2`, `mlro1`, `auditor1` và `validator1`, mỗi người trong nhóm `grp_<vai>` (tên do dự án tự đặt; xem `deploy/values/keycloak/README.md`).
- Một realm thứ hai, `platform`, chứa hai người vận hành nền tảng: `platformadmin1` (nhóm `grp_platform_admin`) và `platformviewer1` (`grp_platform_viewer`). Tách riêng vì Argo CD chỉ tin một nhà cung cấp danh tính, và vì người vận hành nền tảng không phải các vai dữ liệu của một dự án.
- Bộ **kiểm thử âm** ở phần 8 chạy bằng đúng các danh tính này, và đây là phần chứng minh thiết kế hoạt động: "đăng nhập `hung.detect`, thử đọc nhãn, bị từ chối".
- Ràng buộc bốn mắt vẫn được thực thi bằng mã: hai user khác nhau, dù cùng một người thật ngồi sau, vì ràng buộc kiểm tra danh tính chứ không kiểm tra con người.

## 3. Phân loại dữ liệu

Phân loại là cơ sở để gắn thẻ (ABAC trên Databricks) và để quyết định ranh giới lưu trữ.

| Mức | Tên | Nội dung | Vị trí trong data model |
|---|---|---|---|
| C0 | Công khai | Danh sách cấm vận và PEP, tỷ giá | `aml_shared.reference.*` |
| C1 | Nội bộ | Cấu hình, danh mục feature, metadata nguồn | `aml_shared.config.*` |
| C2 | Bảo mật | Giao dịch, tài khoản, feature, điểm rủi ro (khoá đã giả danh); KYC dạng số như tuổi và lương; event log Spark (metadata job và câu SQL, không có dòng dữ liệu) | `silver`, `features`, `gold.customer_risk_daily`, `aml-sparklogs` |
| C3 | PII | Tên khách hàng và tên thực thể | `silver.account_ext` (cột `customer_name`, `entity_name`), `bronze.customer_name_seed`, `gold.screening_hit.name_matched` |
| C4 | Nhạy cảm AML | Alert, case, quyết định, STR | `gold.alert_raw`, `aml_case`, `case_alert`, `case_decision`, `graph_pattern_hit`, `screening_hit`; Postgres `case_mgmt.*` |
| C5 | Niêm phong (nhãn) | Đáp án và nhãn nằm lẫn trong bronze; holdout 8 tuần của validator là phần chặt nhất | `aml_labels.*`, và các bảng/cột ở mục 2.3 |
| C6 | Số đo tổng hợp | Precision, recall, so sánh chéo miền | `gold.rule_performance`, `typology_coverage`, `threshold_experiment`, `fp_by_normal_pattern`, `model_monitoring`, `aml_analysis.*` |

Tuổi và lương xếp C2 chứ không phải C3 vì UC1 cần chúng làm đầu vào; chúng vẫn là định danh gián tiếp nên chỉ danh tính phát hiện và đo lường được đọc, và bronze (nơi chúng nằm cùng nhãn) vẫn niêm phong. Lưu ý: C6 suy ra từ C5 nên cũng cần kiểm soát, nhưng ở dạng tổng hợp nên lộ ít hơn. Vì vậy `analyst` được xem C6 (đây chính là vòng phản hồi UC6) nhưng không được xem từng dòng nhãn.

## 4. Ma trận quyền

Ký hiệu: **R** đọc, **W** ghi, **RW** cả hai, **P** chỉ đề xuất (ghi ở trạng thái chưa hiệu lực), **A** duyệt, **—** không có quyền. "PG" là kho case trên Postgres. Cột phát hiện là `alert_raw`, `graph_pattern_hit`, `screening_hit`, `customer_risk_daily`; cột case là `aml_case`, `case_alert`, `case_decision`.

### 4.1 Con người

| Vai | Bronze | Silver | PII | Features | Gold: phát hiện | Gold: case | Gold: số đo | Nhãn | Config | PG | MLflow |
|---|---|---|---|---|---|---|---|---|---|---|---|
| `investigator` | — | — | — | — | — | — | — | — | — | R case được giao và case chờ soát của nhóm; ghi qua hàm `transition` | — |
| `mlro` | — | — | — | — | — | R | R | — | A | R mọi case, A STR | R |
| `analyst` | — | R (dev) | — | RW (dev) | RW (dev) | R | R | R (trừ holdout) | P | — | EDIT experiment của mình, R mô hình |
| `validator` | — | — | — | R | — | — | R | R (gồm holdout) | R | W (`model_gov` qua `transition`) | READ |
| `admin` | — | — | — | — | — | — | — | — | sửa qua pull request | — | — |
| `auditor` | — | — | — | — | R | R | R | — | R | R | R |

Ghi chú:
- "(dev)" nghĩa là chỉ trên môi trường dev với dữ liệu mẫu; prod do danh tính máy chạy.
- `admin` cố ý không đọc dữ liệu prod, kể cả PII và nhãn. Người xây pipeline không cần thấy dữ liệu để xây nó: dùng dữ liệu mẫu hoặc tổng hợp. Đây giống cách MinIO tách vai `infraAdmin` và `iamAdmin` khỏi quyền dữ liệu.
- `investigator` không có cột nào ở lakehouse: toàn bộ việc điều tra diễn ra trên Postgres qua Case API.
- Cột PII: `—` nghĩa là không thấy giá trị rõ. Từ 28/12/2026, đó là từ chối cả bảng `silver.account_ext` (deny cố định `customer-names`, mục 4.2); sau này phép che cột của extension Spark có thể thay thế, để `analyst` đọc được các cột còn lại.

### 4.2 Máy

| Danh tính | Landing | Bronze | Silver | PII | Features | Gold: phát hiện | Gold: case | Gold: số đo | Nhãn | Config | PG | MLflow |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| `svc-pipeline` | R | RW | W | W | RW | — | — | — | W | R | — | — |
| `svc-detect` | — | — | R (trừ `account_ext`) | **—** | RW | W | — | — | **— (che)** | R | — | READ (champion) |
| `svc-screen` | — | — | R | R | — | W (`screening_hit`) | — | — | — | R | — | — |
| `svc-case` | — | — | R (transaction) | — | — | R | W | — | — | R | W | READ (champion; chưa có) |
| `svc-eval` | — | — | — | — | R | R | R | W | R | R | qua API | READ (chưa có) |
| `svc-mlops` | — | — | — | — | R | — | — | W (`model_monitoring`) | R (trừ holdout) | R | W (`model_gov` qua `transition`) | EDIT + alias |
| `svc-metadata` | — | — | — | — | — | — | — | — | — | — | — | — |
| `svc-history` | — | — | — | — | — | — | — | — | — | — | — | — |

`svc-metadata` không có ô nào: nó chỉ đọc metadata qua API của UC OSS và bảng `aml_analysis.dq` (C6), không đọc bảng dữ liệu nào; ghi duy nhất vào DataHub. `validator` ghi kết luận kiểm định vào `model_gov` qua hàm `transition`, trên trang Model approval của AML Access Console (từ 02/01/2027); kết luận được đặt ở bucket `aml-evidence` bằng user MinIO của chính console, và địa chỉ của nó ghi vào `model_gov`. `svc-history` cũng không có ô nào: nó chỉ đọc event log của Spark trong `aml-sparklogs`, không thuộc vùng dữ liệu nào, và không ghi gì.

`svc-detect` còn đọc những gì chính nó ghi, `gold.alert_raw` (30/12/2026) và `gold.graph_pattern_hit` (31/12/2026): Delta đọc log của bảng trước mỗi lần ghi, và Unity Catalog chỉ cho ghi bảng khi có đủ SELECT và MODIFY. Nó vẫn không được ghi `dq_result`, nên kết quả kiểm tra của các job này chỉ nằm trong log của job.

Cho UC2 (30/12/2026), `svc-pipeline` ghi đúng một bảng của catalog dùng chung là `aml_shared.reference.watchlist_entity`, và `svc-screen` đọc thêm bảng `gold.screening_hit` do chính nó ghi, vì cùng lý do. `svc-screen` vẫn không đọc được nhãn, nên không bao giờ thấy `screening_truth`, bảng chứa đáp án.

Cho UC6 (01/01/2027), `svc-eval` đọc nhãn, `gold` và `features.account_daily_agg`, và ghi bốn bảng số tổng hợp (C6): `gold.rule_performance`, `typology_coverage`, `fp_by_normal_pattern` và `screening_performance`. Nó không ghi bảng nào mà job phát hiện hay UC5 đọc, nên nhãn không thể quay lại qua đường này. Để thử ngưỡng, nó còn đọc `silver.transaction`, `silver.account_edge_daily` và `features.account_counterparty`, và ghi `gold.threshold_experiment`: nó chạy lại các rule, còn `svc-detect` không làm được việc này vì phải có nhãn mới biết bộ nào tốt hơn. Trong số đó không có bảng nào chứa khách hàng. Một test trên lineage theo cột cho phép bốn bảng này đếm nhãn, và từ chối mọi cột chứa thẳng một nhãn.

AML Access Console có một danh tính Unity Catalog riêng, `access-console@aml.local` (service account của client Keycloak của nó). Đây không phải role và cũng không có ô nào: `uc.rego` chỉ cho nó BROWSE tên catalog, schema và bảng, cho trang Resource của console, ngoài ra không gì cả. Nó được đặt trong Git (`data.console_lookup`, cạnh `bootstrap_admin`), nên console không nới được (tài liệu 14, phần 9).

Hai ô in đậm là điều kiện cứng của dự án: **`svc-detect` không đọc được nhãn và không thấy cột tên khách hàng dạng rõ**. Cả hai đều là rào cứng. Nhãn bị chặn ở MinIO (403, không cách nào đi vòng). Tên bị chặn ở cùng hai nơi đó từ 28/12/2026: deny cố định `customer-names` trong Git từ chối SELECT trên `silver.account_ext` với mọi người trừ `svc-pipeline` và `svc-screen`, dù console cấp quyền gì, và policy MinIO của `svc-detect` chặn file của bảng đó. Bảng không bị tách (D2): nó bị đóng cả bảng, vì Unity Catalog quyết định theo bảng, còn extension Spark để che cột thì chưa có (và job tự viết có thể tắt nó, xem 6.4).

Cái giá của việc đóng bảng: `account_ext` của AMLGentex còn chứa tuổi, lương, số dư ban đầu và thành phố mà UC1 cần, còn bảng của IBM chứa loại thực thể. Các cột này không phải tên (C2), nên `svc-pipeline` chép những cột mà use case cần sang `features`, và `svc-detect` đọc ở đó. Từ 01/01/2027, `features.account_profile` chứa tuổi, lương và số dư ban đầu cho UC1.

CI kiểm cả hai điều kiện mỗi khi contract, dữ liệu OPA hoặc policy MinIO thay đổi (`access-console/tests/test_classified_readers.py`, tài liệu 14, mục 16.3).

### 4.3 Quy tắc tách nhiệm và bốn mắt

| Hành động | Người đề xuất | Người duyệt | Ràng buộc |
|---|---|---|---|
| Rule PROPOSED → SHADOW | `analyst` | `analyst` khác | Người duyệt ≠ người đề xuất |
| Rule SHADOW → ACTIVE | — | `mlro` | `approved_by` ≠ người đề xuất; có `evidence_experiment_id` |
| Đóng case không nộp STR | `investigator` xử lý | `investigator` khác | `reviewed_by` ≠ `decided_by` |
| Nộp STR | `investigator` soát đề xuất | `mlro` | `mlro` khác cả người xử lý lẫn người soát |
| Mô hình lên `champion` | `analyst` nộp (`SUBMITTED`) | `validator` kết luận `VALIDATED`; `svc-mlops` kích hoạt | `validator` ≠ người nộp; hash khớp bản đã nộp; thực thi ở hàm `transition` của `model_gov` (tài liệu 07) |
| Đổi chính sách truy cập | `admin` tạo pull request | `admin` khác | Không tự duyệt pull request của mình |

Data model hiện có chưa đủ cột để thực thi các ràng buộc này; xem mục 9.2.

## 5. Vòng đời case và ai được chuyển trạng thái

`aml_case.status` có bốn giá trị (`NEW`, `IN_REVIEW`, `CLOSED`, `STR_FILED`). Để thực thi bốn mắt, Postgres thêm hai trạng thái trung gian và trạng thái chỉ đổi qua một hàm duy nhất, không cho `UPDATE` trực tiếp.

![vòng đời case](../images/access-02-vong-doi-case.png)

*Hình: vòng đời case · ai được chuyển trạng thái nào*


Quy tắc kèm theo:

- Người chuyển bước soát phải khác người xử lý (`decided_by`); `mlro` phải khác cả người xử lý lẫn người soát.
- `PENDING_REVIEW` và `PENDING_MLRO` chỉ có ở Postgres. Khi đẩy ngược về lakehouse (`case_decision`), chỉ mang trạng thái cuối `CLOSED` hoặc `STR_FILED`.
- Từ `PENDING_MLRO` trở đi, case ẩn khỏi người xử lý ban đầu; chỉ người soát, `mlro` và `auditor` thấy (RLS ở mục 7.3).

## 6. Kiến trúc thực thi

### 6.1 Sơ đồ

![kiến trúc thực thi phân quyền](../images/access-01-kien-truc.png)

*Hình: kiến trúc thực thi phân quyền · chính sách trong Git sinh ra cấu hình cho từng lớp; OPA là điểm quyết định duy nhất, được máy chủ UC và extension Spark hỏi*

### 6.2 Phân công: mỗi lớp quyết định một loại quyền

Nguyên tắc: **OPA là nơi duy nhất quyết định quyền trên dữ liệu và danh mục**, với hai nơi áp quyết định: máy chủ Unity Catalog (quyền catalog, cấp khoá tạm) và một extension Spark (bảng, cột, dòng, che cột). Các quyền còn lại dùng cơ chế gốc của từng công cụ. Tất cả đều sinh từ một file `policy.yaml` trong Git, nên vẫn chỉ có một nguồn sự thật dù có năm nơi thực thi.

| Lớp | Quyết định gì | Cơ chế | Ngăn được truy cập trái phép không |
|---|---|---|---|
| OPA + extension Spark | Ai đọc hoặc ghi bảng nào, cột nào, dòng nào, cột nào bị che, qua Spark SQL/DataFrame | Policy Rego trong OPA; extension (tự viết, mục 6.6) chạy trong Spark và hỏi OPA mỗi bảng | Có với người dùng đi qua Kyuubi hoặc Spark Connect có khoá cấu hình; chưa với code job tự viết (xem 6.4) |
| MinIO policy tĩnh | Danh tính máy nào chạm bucket nào | Access key gắn policy theo bucket và prefix | Có: trả 403 dù client dùng công cụ nào |
| Postgres role + RLS | Điều tra viên thấy case nào; bốn mắt | Role, row-level security, hàm `transition` | Có |
| Keycloak | Ai là ai, thuộc nhóm nào; vai trên Airflow và MLflow | OIDC, nhóm, role | Với ứng dụng tôn trọng token |
| UC OSS 0.8 | Quyền trên danh mục (catalog, schema, bảng) và việc cấp khoá tạm (D4: bật, provider OPA) | Máy chủ UC hỏi OPA qua `decision-url`; grant gốc bị bỏ qua | Chỉ với client đi qua UC |

Vì sao MinIO, Airflow, MLflow và Postgres không hỏi OPA:

- **MinIO.** MinIO chỉ cần biết danh tính máy nào chạm bucket nào, và người dùng không cần chạm MinIO: mọi truy cập của người đi qua Kyuubi, khoá MinIO chỉ cấp cho danh tính máy. Quyền của máy là tĩnh theo từng danh tính, nên policy MinIO sinh từ `policy.yaml` là đủ, không cần quyết định theo từng request. Extension Spark cũng không đứng trước MinIO: nó chỉ chạy trong Spark.
- **Airflow và MLflow.** Quyền của chúng là "ai được bấm chạy, ai được xem hoặc đổi mô hình", không phải quyền trên dữ liệu, nên dùng nhóm Keycloak. Riêng artifact của MLflow: máy chủ MLflow chạy ở chế độ proxy artifact (`--serve-artifacts`), nên client không cần khoá MinIO; đổi lại, proxy cho người dùng quyền của máy chủ trên mọi artifact máy chủ chạm được, vì vậy quyền artifact phụ thuộc hoàn toàn vào quyền của MLflow.
- **Postgres.** Bốn mắt phụ thuộc trạng thái từng dòng; hỏi OPA từng dòng không thay được row-level security gốc.

Ba điều kiện để mô hình này đứng vững; mỗi điều kiện có một bản test ở mục 8.1:

1. Không người dùng nào có access key MinIO (T16).
2. Người dùng chỉ truy cập dữ liệu qua Kyuubi hoặc Spark Connect, và người dùng không đổi được cấu hình tắt extension (T15).
3. Job của danh tính máy là code đã qua review trong Git, và rào cứng cho chúng là MinIO (T1, T3).

Ba sự thật về UC OSS vẫn quyết định thiết kế:

1. Máy chủ chỉ kiểm tra quyền khi bật `server.authorization=enable`. Backend mặc định là Casbin; từ 0.8 có thể đặt `server.authorization.provider=opa` cùng `server.authorization.opa.decision-url`.
2. Với provider OPA, các API grant/revoke gốc vẫn ghi dữ liệu của chúng nhưng không ảnh hưởng quyết định và UC không quay lại dùng chúng. OPA phải trả về `result.allow` kiểu boolean; hook này chỉ trả được "được hay không", nên không mang được bộ lọc hay mask. Vì thế che cột và lọc dòng nằm ở extension Spark (6.6), không ở UC.
3. Quyền trên catalog **không ngăn** client đang giữ credential đọc thẳng vào storage.

Điểm 3 là lý do MinIO vẫn phải là ranh giới cứng cho danh tính máy, và lý do không dựa riêng vào quyết định của UC. UC 0.8 mới ở bản RC1 (mục 9.3).

Quy ước bố trí lưu trữ: **một bucket cho mỗi nhóm bảo mật**, để chính sách MinIO viết đơn giản và kiểm tra được.

| Bucket | Chứa | Ai ghi | Ai đọc |
|---|---|---|---|
| `aml-landing` | File nguồn thô | `svc-pipeline` | `svc-pipeline` |
| `aml-bronze` | Schema bronze của cả hai nguồn | `svc-pipeline` | `svc-pipeline` |
| `aml-labels` | Catalog `aml_labels` | `svc-pipeline` | `svc-eval`, `svc-mlops` |
| `aml-lake` | Silver (gồm cột PII, theo D2), features, gold, ml | theo ma trận | theo ma trận |
| `aml-config` | `aml_shared.*` | chưa có: một danh tính nạp dữ liệu khi `aml_shared` có dữ liệu (DAG `access_sync` dự định ở đây chưa bao giờ được viết, và user của nó đã bị gỡ ngày 25/12/2026) | mọi danh tính máy |
| `aml-audit` | Nhật ký truy cập, bật khoá đối tượng (object lock) | các nguồn nhật ký | `auditor` |
| `aml-evidence` | Báo cáo kiểm định mô hình (tài liệu 07), bật versioning | `validator` (qua ứng dụng, người không có khoá MinIO) | `auditor` (trên trang Model approval), `svc-mlops` (chỉ kiểm đường dẫn tồn tại) |
| `aml-mlflow` | Artifact của MLflow (đổi tên từ `mlflow-artifacts` cho cùng quy ước `aml-*`) | máy chủ MLflow, bằng một khoá riêng chỉ cho bucket này (client đi qua proxy) | theo quyền MLflow |
| `aml-sparklogs` | Event log của Spark, thư mục `events/` (tài liệu 08, mục 3.6); lifecycle 14 ngày | sáu danh tính job (`svc-pipeline`, `svc-detect`, `svc-screen`, `svc-case`, `svc-eval`, `svc-mlops`), dưới `events/` | `svc-history` |

Event log: mỗi danh tính job được ghi dưới `aml-sparklogs/events/` (`PutObject`, `AbortMultipartUpload`) và cũng có `GetObject`, `ListBucket` ở đó, vì S3A kiểm tra một đường dẫn bằng HEAD và LIST trước khi ghi, kể cả HEAD trên chính key `events` (nên policy ghi `events` cùng với `events/*`; thiếu thì MinIO trả 403 thay vì 404 và S3A bỏ cuộc; phát hiện khi triển khai History Server lần đầu). Mỗi danh tính cũng có `DeleteObject` ở đó, vì Spark đổi tên `appstatus_<id>.inprogress` khi job kết thúc và trên S3 đổi tên là sao chép rồi xóa (thiếu quyền này job báo lỗi AccessDenied lúc tắt và log của nó mắc kẹt ở trạng thái `.inprogress`; phát hiện ở lần chạy thử đầu-cuối đầu tiên, 12/12/2026). Vì vậy một danh tính job đọc và xóa được event log của job khác. Điều này được chấp nhận: log chỉ chứa thời gian, kế hoạch, đường dẫn và cấu hình, không có dòng dữ liệu, khoá được giữ ngoài cấu hình Spark, và G18 kiểm tra điều đó. `svc-history` chỉ đọc bucket này và bị Deny cứng ở các bucket còn lại.

Vai `analyst` đọc nhãn qua OPA và extension (Spark SQL), không qua khoá MinIO. Với MinIO, mỗi danh tính máy có một access key gắn policy riêng; policy dùng cùng cú pháp với AWS IAM và Deny luôn thắng Allow, nên có thể thêm một câu Deny cứng cho `aml-labels` và `aml-bronze` lên mọi danh tính phát hiện làm lớp bảo hiểm thứ hai.

### 6.3 Danh tính

Người dùng và máy cùng đi qua Keycloak theo OIDC (quyết định D1).

| Thành phần | Xác thực người | Xác thực máy |
|---|---|---|
| Keycloak | Realm `aml`: 9 user, nhóm theo vai (`grp_investigator`, `grp_analyst`...). Realm `platform`: những người vận hành nền tảng (`grp_platform_admin`, `grp_platform_viewer`) | Một client riêng cho mỗi `svc-*` (client credentials), trong realm `aml` |
| OPA | OPA không có người dùng riêng: bộ sinh đưa danh sách user theo vai (từ nhóm Keycloak) vào dữ liệu của bundle; extension gửi tên user của phiên Kyuubi hoặc Spark Connect trong mỗi lời gọi | Tên các user `svc-*` nằm trong cùng danh sách |
| UC OSS | Đăng nhập IdP, đổi token IdP lấy token UC ở `/auth/tokens`; người dùng phải được đăng ký trước. Cách UC gửi danh tính tới OPA cần xem lại khi 0.8 ra bản chính | Token của một user đại diện cho máy (OSS không có service principal) |
| MinIO | Người không có khoá | Access key gắn policy |
| Postgres | Qua Case API, truyền danh tính người dùng vào phiên | Role riêng cho từng máy |
| Airflow | Provider Keycloak (auth manager) | Không áp dụng (scheduler không đọc dữ liệu) |
| MLflow | Plugin `mlflow-oidc-auth` (nhóm Keycloak) | Token của client Keycloak của máy đó, có audience `mlflow` (đã kiểm chứng 02/01/2027). Mỗi máy là một tài khoản ghi trong file quyền |
| DataHub | OIDC Keycloak; `analyst`, `mlro`, `auditor` đọc; `admin` sửa owner, tag, glossary; `investigator` không có quyền | `svc-metadata` dùng khoá hệ thống của DataHub (`datahub-auth-secrets`), chỉ ghi metadata. Khoá này làm được mọi việc bên trong DataHub, không làm được gì bên ngoài, nên `ValidatingAdmissionPolicy` `datahub-key` chỉ cho pod chạy bằng ServiceAccount của chính DataHub và `svc-metadata` dùng nó |
| Superset | OIDC Keycloak; `mlro`, `auditor` xem dashboard; chỉ `analyst` có SQL Lab | Không có danh tính máy riêng: truy vấn đi qua Kyuubi bằng tên người dùng đăng nhập (impersonation, chưa kiểm chứng) |
| Spark History Server | Không có đăng nhập riêng: một `oauth2-proxy` trong cùng pod cho người dùng đăng nhập qua OIDC Keycloak; chỉ `grp_analyst` và `grp_admin` đi qua | `svc-history`: khoá MinIO gắn policy chỉ đọc trên `aml-sparklogs` |
| Kubernetes (pod của job) | không áp dụng | Một ServiceAccount cho mỗi danh tính máy chạy job, trong namespace `aml`, đặt tên giống danh tính (`svc-pipeline` đến `svc-mlops`); driver và executor của job chạy bằng nó. Khoá MinIO của danh tính là một khoá Secret mà spec của job nêu tên, nên một `ValidatingAdmissionPolicy` cưỡng chế mối liên kết: pod chạy bằng `svc-X` chỉ đọc được khoá `X` của Secret `minio-users`, không bao giờ cả Secret, và `minio-root` chỉ dành cho pod MinIO. Một luật thứ hai, `job-pods`, chỉ cho job tạo hoặc sửa pod chạy bằng chính danh tính của nó |
| Argo CD | Keycloak realm `platform` (OIDC với PKCE): `grp_platform_admin` là `role:admin`, `grp_platform_viewer` là `role:readonly`, không ai khác có quyền; tài khoản `admin` cục bộ được giữ làm đường vào khi Keycloak hỏng | Không có: không job nào gọi Argo CD, CI chỉ commit vào Git |

### 6.4 Giới hạn từng thành phần

Phần này nói thẳng những chỗ mà công cụ **không** làm được, để không tin nhầm vào một lớp bảo vệ không có thật.

| Thành phần | Làm được | Không làm được | Cách bù |
|---|---|---|---|
| OPA + extension Spark (tự viết) | Quyết định bảng, cột, dòng, che cột theo user và **theo catalog** (input có `catalog`); decision log mọi quyết định; một nguồn cho cả UC và Spark | Ép buộc với code tự viết: người dùng có thể đổi cấu hình để tắt extension trong phiên Spark của chính mình; không kiểm tra đường đọc không đi qua kế hoạch SQL; extension phải tự phủ mọi dạng truy vấn và tự bảo trì theo từng bản Spark và Delta | Người dùng chỉ qua Kyuubi hoặc Spark Connect với danh sách cấu hình bị khoá, dùng bản Kyuubi đã vá lỗi bỏ qua danh sách khoá; job máy chịu rào MinIO; T15, T16, T20–T24 |
| UC OSS 0.8 (provider OPA) | Hỏi OPA cho quyết định trên danh mục; có `BROWSE`, `READ METADATA`, `MANAGE`; cấp khoá tạm cho lưu trữ tương thích S3 (thử nghiệm) | Mang mask hay bộ lọc (OPA chỉ trả `allow`); chặn đọc thẳng storage; cache quyết định (mỗi mục khi liệt kê là một lời gọi OPA); còn ở bản RC1 | Mask và lọc dòng ở extension; rào cứng ở MinIO; OPA đặt gần UC, timeout ngắn |
| MinIO | Policy theo bucket và prefix; Deny thắng; STS; khoá đối tượng | Mask cột trong file Parquet; quyết định theo người dùng cuối | Che cột ở extension Spark; người không có khoá |
| Postgres | RLS theo dòng, `SECURITY DEFINER`, role riêng; bốn mắt | Không dùng cho lakehouse | Dùng cho kho case |
| Airflow (provider Keycloak) | User, vai, nhóm và quyền quản trị ngay trong Keycloak; phân quyền theo team | Cô lập bí mật giữa các DAG; provider còn trẻ (bản đầu ghi là alpha) | Mỗi task chạy bằng danh tính riêng; khoá phiên bản provider; kiểm tra trên phiên bản Airflow anh dùng |
| DataHub | Hiển thị metadata, lineage, kết quả kiểm tra; quyền theo nhóm | Ngăn rò dữ liệu nếu bật profiling hoặc giá trị mẫu: DataHub trở thành đường đọc nhãn và PII không qua OPA | Tắt profiling và giá trị mẫu cho mọi nguồn (G13) |
| Spark History Server | Hiển thị mọi job đã xong: stage, câu SQL và kế hoạch, cấu hình, bộ nhớ executor | Không có người dùng hay quyền theo từng ứng dụng: ai chạm được cổng là thấy mọi ứng dụng, nên không ẩn được một job khỏi người xem; câu SQL có thể chứa một giá trị gõ vào | Máy chủ chỉ nghe trên loopback, sau một proxy OIDC kiểm tra nhóm; khoá giữ ngoài cấu hình Spark và không dựng SQL từ tên khách hàng (G17–G19) |
| MLflow (`mlflow-oidc-auth`) | Quyền theo nhóm và theo regex; các mức READ, EDIT, MANAGE, NO_PERMISSIONS | Plugin do cộng đồng duy trì. Đã kiểm chứng 02/01/2027 (11.18.1 với MLflow 3.19.0): đăng ký phiên bản và đổi alias cần cùng một quyền, `EDIT` trên mô hình | Chỉ `svc-mlops` có `EDIT` trên mô hình; `analyst` có `EDIT` trên experiment và chỉ đọc mô hình. Không ai là quản trị viên: quyền là một file trong Git (`deploy/helm/mlflow/values.yaml`). `champion` chỉ được đặt cho bản `VALIDATED` trong `model_gov` |

Một điểm tôi chỉ phát hiện khi rà lại Airflow: **quyền của DAG là quyền của danh tính máy chạy nó**. Ai sửa được code của DAG chạy bằng `svc-pipeline` thì thừa hưởng quyền đọc nhãn trong bronze. Vì vậy repo DAG phải được bảo vệ như một lớp quyền: nhánh chính khoá, mọi thay đổi qua pull request, `CODEOWNERS` yêu cầu một `admin` khác duyệt, và danh sách người được sửa DAG của máy nhạy cảm tách khỏi danh sách còn lại.

Một hệ quả cho vai `admin` (đóng vai người sở hữu dữ liệu): ở UC OSS 0.7 không có `BROWSE` hay `MANAGE`; bản 0.8 RC1 thêm `BROWSE`, `READ METADATA` và `MANAGE`, nhưng với provider OPA mọi quyền này là do Rego quyết định chứ không do grant gốc. Ở local, `admin` sửa phân loại qua pull request vào Git, và bộ sinh biến thay đổi đó thành dữ liệu của bundle. Trên Databricks đã có đủ `MANAGE`, `BROWSE`, `APPLY TAG`.

### 6.5 Kiểm soát chi tiết hơn mức bảng

Row filter và column mask là tính năng của Databricks Unity Catalog; UC OSS không có. Ở local, extension Spark làm phần việc đó theo quyết định của OPA, nên mô hình bảng giữ nguyên ở cả hai môi trường.

| Nhu cầu | Local | Databricks |
|---|---|---|
| Che tên khách hàng với `analyst` (`svc-detect` bị từ chối cả bảng, mục 4.2) | Hiện nay cả bảng bị từ chối. Khi có extension: OPA trả mask `HASH` cho `customer_name`, `entity_name` của `silver.account_ext`; extension áp; giữ một bảng (D2) | Column mask gắn qua thẻ quản trị |
| Lọc dòng theo nhóm hoặc thuộc tính user trong lakehouse | OPA trả danh sách điều kiện `(cột, toán tử, giá trị)` mà extension thêm vào kế hoạch | Row filter |
| Holdout 8 tuần chỉ `validator` đọc (tài liệu 07) | `analyst`: OPA trả điều kiện `business_date < holdout_start` trên bảng nhãn có partition theo ngày; người dùng đi qua Kyuubi nên không tắt được (T15). `svc-mlops`: Deny của MinIO trên các prefix partition trong khoảng holdout, sinh từ `holdout_start` trong `policy.yaml` (rào cứng, vì job tự viết có thể tắt extension). `svc-mlops` không được đọc bảng nhãn không partition theo ngày (`laundering_pattern`, `screening_truth`), vì không chặn theo prefix được. `svc-eval` không bị lọc vì UC6 cần cả dòng thời gian; đầu ra của nó chỉ là số tổng hợp C6. Cần rà lại từng bảng nhãn khi viết Rego | Row filter theo nhóm |
| Điều tra viên chỉ thấy case được giao | RLS trên Postgres | Row filter trên bảng case |
| Ẩn case đã nộp STR | RLS trên Postgres | Row filter (hoặc bảng riêng có quyền hẹp) |
| Che số liệu nhóm nhỏ cho `auditor` | Chỉ xuất bảng tổng hợp đã gộp, loại nhóm dưới ngưỡng | Cùng cách, hoặc view |

### 6.6 Extension Spark gọi OPA

Đây là phần duy nhất phải tự viết. Thiết kế dưới đây là đặc tả để triển khai và thử ở giai đoạn 4, chưa có mã.

**Cách hoạt động.** Extension đăng ký một rule vào bước phân tích của Spark (qua `spark.sql.extensions`), chạy trong driver. Khi một truy vấn tham chiếu bảng, extension gọi OPA **một lần cho mỗi bảng**, gửi toàn bộ cột cần đọc. OPA trả về cho phép hay không, cột nào bị che, và điều kiện lọc dòng. Extension chèn phép chiếu che cột ngay trên nguồn đọc của bảng, rồi bộ lọc dòng, rồi mới đến phần còn lại của truy vấn.

| Lời gọi | Nội dung |
|---|---|
| Gửi tới OPA | `user`, `action` (`read` hoặc `write`), `catalog`, `schema`, `table`, `columns[]` |
| OPA trả về | `allow`; `masks` (cột → kiểu che); `row_filters` (danh sách điều kiện) |

**Từ vựng cố định, không phải SQL tự do.** Kiểu che nằm trong một tập đóng: `HASH` (HMAC có muối giữ bí mật, để không dò ngược bằng từ điển được), `NULL`, `LAST4`, `REDACT`. Điều kiện lọc có dạng `(cột, toán tử, giá trị)` với toán tử `eq`, `ne`, `in`, `not_in`, `lt`, `le`, `gt`, `ge`. Trino cho OPA trả về biểu thức SQL để bao quanh giá trị cột; cách đó mạnh hơn nhưng bắt extension phân tích và kiểm tra SQL từ policy. Tập đóng nhỏ hơn, kiểm thử được từng giá trị, và cũng là hướng Iceberg chọn cho đặc tả đọc có hạn chế: tập chín kiểu che xác định để hai engine ra cùng kết quả.

**Yêu cầu bắt buộc**, mỗi yêu cầu có một bản test ở mục 8.1:
- **Từ chối khi lỗi.** OPA không trả lời, hết thời gian, hoặc trả về xung đột (hai grant che cùng một cột bằng hai kiểu khác nhau) thì extension từ chối truy vấn, như máy chủ UC trả 503 (T20).
- **Che trước khi lọc.** Phép che áp trước bộ lọc của người dùng, để `WHERE customer_name = 'X'` không suy ra được giá trị bị che (T21).
- **Phủ mọi đường đọc.** CTE, subquery, join, view, DataFrame, streaming, đọc theo phiên bản cũ của Delta đều qua cùng rule (T23).
- **Ghi vào bảng có mask.** `UPDATE`, `DELETE`, `MERGE` bị từ chối với người dùng có mask trên bảng đó, nếu không dữ liệu bị che có thể bị ghi đè ngược (T22).
- **Một lời gọi mỗi bảng.** Trino từng gọi OPA theo từng cột rồi phải thêm bản gọi theo lô; extension làm theo lô ngay từ đầu (T24). Có thể cache ngắn hạn trong phiên; cái giá là việc thu hồi quyền chậm nhất bằng thời gian cache.

**Giới hạn.** Đây là rào mềm với code job tự viết (T15), cùng mức với D2. Extension phải tự theo kịp mỗi bản Spark và Delta; Kyuubi AuthZ là mã tham khảo cho cấu trúc rule (chưa đọc). OPA được đặt gần Spark và UC, vì mỗi truy vấn và mỗi mục khi liệt kê đều phải qua nó.

## 7. Cấu hình mẫu

Các đoạn dưới đây là mẫu để dựng bộ kiểm thử; tên bảng và cột lấy từ data model. Đoạn Postgres đã chạy thử trên Postgres 16 với bộ dữ liệu giả (kết quả ở mục 8.1); đoạn MinIO mới kiểm tra được là JSON hợp lệ, chưa chạy trên MinIO thật; đoạn dữ liệu OPA mới kiểm tra được là JSON hợp lệ, và đoạn Rego chưa chạy lần nào (môi trường này không cài được OPA nên chưa có `opa test`); đoạn Databricks chưa chạy.

### 7.1 Chính sách dạng code (nguồn duy nhất)

Từ 24/12/2026, dữ liệu của OPA (role, grant, location grant) không còn sinh từ file này. Nó nằm trong AML Access Console (tài liệu 14), dưới dạng các phiên bản bất biến có người sửa và lý do, được phục vụ cho OPA thành bundle có chữ ký; Rego và `bootstrap_admin` vẫn ở trong Git. File bên dưới vẫn mô tả các lớp còn lại. Các mẫu trong phần này che tên với `svc-detect` (ở đây và trong dữ liệu OPA) có trước deny cố định `customer-names`: `svc-detect` bị từ chối cả bảng `silver.account_ext` (mục 4.2).

```yaml
# access/policy.yaml — nguồn sự thật; các cấu hình khác đều sinh từ đây
roles:
  svc_detect:
    kind: service
    identity: svc-detect
    grants:
      - { zone: silver,    catalogs: [aml_amlgentex, aml_ibm], schemas: [silver],   access: read,
          mask: { customer_name: HASH, entity_name: HASH } }   # sinh dữ liệu mask cho OPA
      - { zone: features,  catalogs: [aml_amlgentex, aml_ibm], schemas: [features], access: readwrite }
      - { zone: gold_detect, catalogs: [aml_amlgentex, aml_ibm], schemas: [gold],
          tables: [alert_raw, graph_pattern_hit, customer_risk_daily], access: write }
      - { zone: config,    catalogs: [aml_shared], schemas: [config, reference], access: read }
      - { zone: spark_logs, prefix: events/, access: eventlog }   # Put + Get + Delete + List; mọi danh tính chạy Spark đều có dòng này
    deny:
      - { zone: labels }          # bảo hiểm thứ hai: Deny ở MinIO, thắng mọi Allow
      - { zone: bronze }
  analyst:
    kind: human
    keycloak_group: grp_analyst
    grants:
      - { zone: silver,   catalogs: [aml_amlgentex, aml_ibm], schemas: [silver], access: read,
          env: dev, mask: { customer_name: HASH, entity_name: HASH } }
      - { zone: labels,   catalogs: [aml_labels], access: read }
  investigator:
    kind: human
    keycloak_group: grp_investigator
    grants:
      - { zone: case_store, access: read, row_scope: assigned_or_pending_review }
  svc_mlops:
    kind: service
    identity: svc-mlops
    grants:
      - { zone: features, catalogs: [aml_amlgentex, aml_ibm], schemas: [features], access: read }
      - { zone: ml,       catalogs: [aml_amlgentex, aml_ibm], schemas: [ml],       access: readwrite }
      - { zone: labels,   catalogs: [aml_labels], access: read }
      - { zone: gold_measure, catalogs: [aml_amlgentex, aml_ibm], schemas: [gold], tables: [model_monitoring], access: write }
  svc_metadata:
    kind: service
    identity: svc-metadata
    grants:
      - { zone: uc_metadata, access: browse }      # chỉ metadata, không đọc dữ liệu
      - { zone: dq, catalogs: [aml_analysis], schemas: [dq], access: read }
    deny:
      - { zone: labels }
      - { zone: bronze }
  svc_history:
    kind: service
    identity: svc-history
    grants:
      - { zone: spark_logs, prefix: events/, access: read }   # chỉ event log; không catalog, không vùng dữ liệu
    deny:
      - { zone: labels }
      - { zone: bronze }
      - { zone: lake }
separation_of_duties:
  - { action: rule_activate,  proposer: analyst,      approver: mlro,         distinct: true }
  - { action: case_close,     proposer: investigator, approver: investigator, distinct: true }
  - { action: str_file,       proposer: investigator, approver: mlro,         distinct: true }
  - { action: model_champion, proposer: analyst,      approver: validator,    distinct: true }
holdout:
  start: 2026-xx-xx              # 8 tuần cuối; sinh lọc dòng OPA cho analyst và Deny MinIO cho svc-mlops
  readers: [validator, svc_eval]
```

Bộ sinh đọc file này và phát ra năm thứ: policy MinIO (chỉ cho danh tính máy), bundle OPA (dữ liệu `data.policy` kèm các file Rego cố định, đẩy lên nơi OPA nạp), nhóm và vai ở Keycloak (kèm quyền Airflow, MLflow, DataHub, Superset, Spark History Server; danh sách nhóm `grp_analyst`, `grp_admin` của proxy lấy từ đây), cấu hình UC (trỏ `decision-url` tới OPA ở OSS; grant theo group ở Databricks), và role cùng RLS cho Postgres. Một DAG so sánh trạng thái thật với Git và báo khi lệch.

### 7.2 MinIO: danh tính phát hiện

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ReadSilverAndFeatures",
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:ListBucket"],
      "Resource": [
        "arn:aws:s3:::aml-lake",
        "arn:aws:s3:::aml-lake/silver/*",
        "arn:aws:s3:::aml-lake/features/*"
      ]
    },
    {
      "Sid": "WriteFeaturesAndDetectionGold",
      "Effect": "Allow",
      "Action": ["s3:PutObject", "s3:DeleteObject"],
      "Resource": [
        "arn:aws:s3:::aml-lake/features/*",
        "arn:aws:s3:::aml-lake/gold/alert_raw/*",
        "arn:aws:s3:::aml-lake/gold/graph_pattern_hit/*",
        "arn:aws:s3:::aml-lake/gold/customer_risk_daily/*"
      ]
    },
    {
      "Sid": "NoCustomerNames",
      "Effect": "Deny",
      "Action": "s3:*",
      "Resource": ["arn:aws:s3:::aml-lake/silver/account_ext", "arn:aws:s3:::aml-lake/silver/account_ext/*"]
    },
    {
      "Sid": "WriteOwnSparkEventLog",
      "Effect": "Allow",
      "Action": ["s3:PutObject", "s3:GetObject", "s3:DeleteObject", "s3:AbortMultipartUpload"],
      "Resource": ["arn:aws:s3:::aml-sparklogs/events", "arn:aws:s3:::aml-sparklogs/events/*"]
    },
    {
      "Sid": "ListSparkEventLogFolder",
      "Effect": "Allow",
      "Action": ["s3:ListBucket"],
      "Resource": ["arn:aws:s3:::aml-sparklogs"],
      "Condition": { "StringLike": { "s3:prefix": ["events", "events/*"] } }
    },
    {
      "Sid": "HardDenySealedZones",
      "Effect": "Deny",
      "Action": ["s3:*"],
      "Resource": [
        "arn:aws:s3:::aml-labels", "arn:aws:s3:::aml-labels/*",
        "arn:aws:s3:::aml-bronze", "arn:aws:s3:::aml-bronze/*"
      ]
    }
  ]
}
```

Lưu ý: cho `ListBucket` ở cấp bucket `aml-lake` thì danh tính này liệt kê được tên các thư mục khác trong bucket, dù không đọc được nội dung. Nếu tên bảng cũng nhạy cảm, thêm điều kiện `s3:prefix` vào câu Allow. Policy này cho phép đọc cả cột tên khách hàng ở mức file (silver nằm chung `aml-lake`); phần che cột là việc của extension Spark, vì vậy đây là rào mềm với job tự viết, đúng như đã nêu ở mục 4.2.

Hai câu `aml-sparklogs` này giống nhau cho mọi danh tính có chạy Spark. `svc-history` có policy chỉ đọc riêng:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ReadSparkEventLogs",
      "Effect": "Allow",
      "Action": ["s3:GetObject"],
      "Resource": ["arn:aws:s3:::aml-sparklogs/events", "arn:aws:s3:::aml-sparklogs/events/*"]
    },
    {
      "Sid": "ListSparkEventLogs",
      "Effect": "Allow",
      "Action": ["s3:ListBucket"],
      "Resource": ["arn:aws:s3:::aml-sparklogs"],
      "Condition": { "StringLike": { "s3:prefix": ["events", "events/*"] } }
    },
    {
      "Sid": "HardDenyDataBuckets",
      "Effect": "Deny",
      "Action": ["s3:*"],
      "Resource": [
        "arn:aws:s3:::aml-labels", "arn:aws:s3:::aml-labels/*",
        "arn:aws:s3:::aml-bronze", "arn:aws:s3:::aml-bronze/*",
        "arn:aws:s3:::aml-lake", "arn:aws:s3:::aml-lake/*"
      ]
    }
  ]
}
```

`svc-history` không có quyền ghi hay xóa. Policy của job chỉ có `DeleteObject` vì việc đổi tên đã nêu ở mục 6.2; việc dọn sau 14 ngày vẫn là một lifecycle rule của MinIO, không phải việc của client. Giống policy phía trên, cả hai mới chỉ được kiểm tra là JSON hợp lệ.

### 7.3 Postgres: kho case với row-level security

```sql
CREATE SCHEMA IF NOT EXISTS case_mgmt;

CREATE TABLE IF NOT EXISTS case_mgmt.aml_case (
    case_id        text PRIMARY KEY,
    opened_date    date        NOT NULL,
    status         text        NOT NULL
        CHECK (status IN ('NEW','IN_REVIEW','PENDING_REVIEW','PENDING_MLRO','CLOSED','STR_FILED')),
    assigned_to    text        NOT NULL,
    team           text        NOT NULL,
    decided_by     text,
    reviewed_by    text,
    approved_by    text,
    CONSTRAINT four_eyes_close CHECK (reviewed_by IS NULL OR reviewed_by <> decided_by)
);

-- Chủ bảng (role chạy migration) không đăng nhập hằng ngày; nó bỏ qua RLS và là chủ của hàm bên dưới.
ALTER TABLE case_mgmt.aml_case ENABLE ROW LEVEL SECURITY;

-- Ba role vai trò không đăng nhập được. Chỉ svc_case đăng nhập, rồi SET LOCAL ROLE cho từng yêu cầu.
CREATE ROLE role_investigator NOLOGIN;
CREATE ROLE role_mlro         NOLOGIN;
CREATE ROLE role_auditor      NOLOGIN;
CREATE ROLE svc_case          LOGIN IN ROLE role_investigator, role_mlro, role_auditor;

GRANT USAGE ON SCHEMA case_mgmt TO role_investigator, role_mlro, role_auditor;
GRANT SELECT ON case_mgmt.aml_case TO role_investigator, role_mlro, role_auditor;

-- Mỗi yêu cầu, Case API mở một giao dịch và đặt: SET LOCAL ROLE role_investigator; SET LOCAL app.user_id = '...'; SET LOCAL app.team = '...';
CREATE POLICY investigator_visible ON case_mgmt.aml_case
    FOR SELECT TO role_investigator
    USING (
        (assigned_to = current_setting('app.user_id', true)
            AND status NOT IN ('PENDING_MLRO','STR_FILED'))
        OR (team = current_setting('app.team', true)
            AND status = 'PENDING_REVIEW'
            AND assigned_to <> current_setting('app.user_id', true))
        OR reviewed_by = current_setting('app.user_id', true)
    );

CREATE POLICY mlro_all ON case_mgmt.aml_case
    FOR SELECT TO role_mlro USING (true);

CREATE POLICY auditor_all ON case_mgmt.aml_case
    FOR SELECT TO role_auditor USING (true);

-- Các role trên chỉ có SELECT, nên không ai UPDATE trực tiếp được; trạng thái chỉ đổi qua hàm dưới.
CREATE OR REPLACE FUNCTION case_mgmt.transition(p_case text, p_to text)
RETURNS void
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = case_mgmt, pg_temp
AS $$
DECLARE
    v_from     text;
    v_assigned text;
    v_dec      text;
    v_rev      text;
    v_actor    text := current_setting('app.user_id');
    v_role     text := replace(current_setting('role'), 'role_', '');  -- role đang có hiệu lực, cùng role mà RLS nhìn thấy
BEGIN
    SELECT status, assigned_to, decided_by, reviewed_by INTO v_from, v_assigned, v_dec, v_rev
      FROM aml_case WHERE case_id = p_case FOR UPDATE;
    IF v_from IS NULL THEN RAISE EXCEPTION 'case % not found', p_case; END IF;
    IF NOT (
        (v_role = 'investigator' AND v_from = 'NEW'       AND p_to = 'IN_REVIEW'     AND v_actor = v_assigned) OR
        (v_role = 'investigator' AND v_from = 'IN_REVIEW' AND p_to = 'PENDING_REVIEW' AND v_actor = v_assigned) OR
        (v_role = 'investigator' AND v_from = 'PENDING_REVIEW' AND p_to IN ('CLOSED','PENDING_MLRO')
                                 AND v_actor IS DISTINCT FROM v_dec AND v_actor IS DISTINCT FROM v_assigned) OR
        (v_role = 'mlro' AND v_from = 'PENDING_MLRO' AND p_to IN ('STR_FILED','IN_REVIEW')
                         AND v_actor IS DISTINCT FROM v_dec AND v_actor IS DISTINCT FROM v_rev
                         AND v_actor IS DISTINCT FROM v_assigned)
    ) THEN
        RAISE EXCEPTION 'transition % -> % not allowed for role % (actor %)', v_from, p_to, v_role, v_actor;
    END IF;
    UPDATE aml_case
       SET status      = p_to,
           decided_by  = CASE WHEN v_from IN ('NEW','IN_REVIEW') THEN v_actor ELSE decided_by END,
           reviewed_by = CASE WHEN v_from = 'PENDING_REVIEW' THEN v_actor ELSE reviewed_by END,
           approved_by = CASE WHEN v_from = 'PENDING_MLRO'   THEN v_actor ELSE approved_by END
     WHERE case_id = p_case;
END;
$$;

REVOKE ALL ON FUNCTION case_mgmt.transition(text, text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION case_mgmt.transition(text, text) TO role_investigator, role_mlro;
```

Hàm này là chỗ thực thi bốn mắt: người soát không thể trùng người xử lý, và `mlro` không thể trùng cả người xử lý lẫn người soát. Hai điểm dễ sai khi tự viết: `FORCE ROW LEVEL SECURITY` sẽ bắt luôn chủ bảng chịu RLS và làm hàm `SECURITY DEFINER` không thấy dòng nào; và RLS chỉ lọc dòng, các role vẫn cần `GRANT SELECT` ở cấp bảng.

### 7.4 OPA: quyết định cho extension Spark

Hai phần: file Rego cố định (một lần), và dữ liệu `data.policy` do bộ sinh tạo từ `policy.yaml` mỗi khi chính sách đổi. Extension gọi `POST /v1/data/aml/spark/decision`. Đoạn Rego dưới đây là bản nháp, **chưa chạy lần nào**: môi trường soạn tài liệu không cài được OPA. Việc đầu tiên ở giai đoạn 4 là viết `opa test` cho nó.

```rego
package aml.spark

import rego.v1

# Dữ liệu: data.policy do bộ sinh tạo từ policy.yaml (bên dưới).
# Mặc định từ chối. Mọi lỗi đánh giá (kể cả xung đột mask) cũng bị extension coi là từ chối.
default decision := {"allow": false}

user_roles contains r if {
	some r, members in data.policy.members
	input.user in members
}

action_ok(g) if {
	input.action == "read"
	g.access in {"read", "readwrite"}
}

action_ok(g) if {
	input.action == "write"
	g.access in {"write", "readwrite"}
}

matching contains g if {
	some r in user_roles
	some g in data.policy.roles[r].grants
	input.catalog in g.catalogs
	input.schema in g.schemas
	input.table in object.get(g, "tables", [input.table])
	action_ok(g)
}

denied if {
	some r in user_roles
	some d in data.policy.roles[r].deny
	input.catalog in d.catalogs
	input.schema in object.get(d, "schemas", [input.schema])
}

# Ghi vào bảng đang bị che: từ chối, để dữ liệu che không bị ghi đè ngược.
write_with_mask if {
	input.action == "write"
	some g in matching
	count(object.get(g, "mask", {})) > 0
}

# Hai grant che cùng một cột bằng hai kiểu khác nhau làm phép gộp lỗi → từ chối.
masks := {col: kind |
	some g in matching
	some col, kind in object.get(g, "mask", {})
	col in input.columns
}

# Các điều kiện của nhiều grant được nối bằng AND (chặt nhất).
row_filters := [f |
	some g in matching
	some f in object.get(g, "row_filters", [])
]

decision := {"allow": true, "masks": masks, "row_filters": row_filters} if {
	count(matching) > 0
	not denied
	not write_with_mask
}
```

Dữ liệu mẫu (rút gọn: hai vai):

```json
{
  "policy": {
    "members": {
      "svc_detect": [
        "svc-detect"
      ],
      "analyst": [
        "analyst1",
        "analyst2"
      ]
    },
    "roles": {
      "svc_detect": {
        "grants": [
          {
            "catalogs": [
              "aml_amlgentex",
              "aml_ibm"
            ],
            "schemas": [
              "silver"
            ],
            "access": "read",
            "mask": {
              "customer_name": "HASH",
              "entity_name": "HASH"
            }
          },
          {
            "catalogs": [
              "aml_amlgentex",
              "aml_ibm"
            ],
            "schemas": [
              "features"
            ],
            "access": "readwrite"
          },
          {
            "catalogs": [
              "aml_amlgentex",
              "aml_ibm"
            ],
            "schemas": [
              "gold"
            ],
            "tables": [
              "alert_raw",
              "graph_pattern_hit",
              "customer_risk_daily"
            ],
            "access": "write"
          }
        ],
        "deny": [
          {
            "catalogs": [
              "aml_labels"
            ]
          },
          {
            "catalogs": [
              "aml_amlgentex",
              "aml_ibm"
            ],
            "schemas": [
              "bronze"
            ]
          }
        ]
      },
      "analyst": {
        "grants": [
          {
            "catalogs": [
              "aml_labels"
            ],
            "schemas": [
              "amlgentex",
              "ibm"
            ],
            "access": "read"
          },
          {
            "catalogs": [
              "aml_amlgentex",
              "aml_ibm"
            ],
            "schemas": [
              "silver"
            ],
            "access": "read",
            "mask": {
              "customer_name": "HASH",
              "entity_name": "HASH"
            }
          }
        ],
        "deny": []
      }
    }
  }
}
```

Một lời gọi mẫu:

```json
{
  "user": "svc-detect",
  "action": "read",
  "catalog": "aml_ibm",
  "schema": "silver",
  "table": "account_ext",
  "columns": [
    "account_id",
    "customer_name",
    "entity_name"
  ]
}
```

đáng ra trả về:

```json
{
  "allow": true,
  "masks": {
    "customer_name": "HASH",
    "entity_name": "HASH"
  },
  "row_filters": []
}
```

Ghi chú:
- `catalog` nằm trong input nên `aml_ibm` và `aml_amlgentex` có thể có quyền khác nhau; đây là chỗ khác với bản dùng Ranger (T19 giờ kiểm tra thật).
- Phía UC dùng một gói Rego khác (`aml.uc`) cho `decision-url`. Gói đã viết và triển khai từ 13/12/2026 (`deploy/helm/opa/files/uc.rego`, với các grant của mục 4 trong `data.json`, theo group và user Keycloak từ doc 14 mục 16.7 (bước C), tới mức bảng, 24 test); bản thân API của OPA chỉ nhận đúng câu hỏi đó (`authz.rego`).
- Tên `analyst1`, `analyst2` là giữ chỗ.

### 7.5 Grant ở Unity Catalog

Trên Databricks, quyền gán cho group và cần ba lớp (catalog, schema, bảng):

```sql
-- Databricks. Cần USE CATALOG + USE SCHEMA + SELECT cùng lúc.
GRANT USE CATALOG ON CATALOG aml_ibm            TO `grp_aml_detect`;
GRANT USE SCHEMA  ON SCHEMA  aml_ibm.silver     TO `grp_aml_detect`;
GRANT SELECT      ON SCHEMA  aml_ibm.silver     TO `grp_aml_detect`;
-- grp_aml_detect KHÔNG có quyền gì trên catalog aml_labels
```

Ở OSS (quyết định D4: bật `server.authorization`), từ 0.8 máy chủ được cấu hình như sau; không có lệnh grant nào, vì grant gốc bị bỏ qua khi provider là OPA:

```properties
server.authorization=enable
server.authorization.provider=opa
server.authorization.opa.decision-url=http://opa:8181/v1/data/aml/uc/decision
```

Quyền ở cấp catalog và schema nằm trong cùng bundle OPA với phần Spark. Quyền cột và dòng thuộc extension. Nếu 0.8 chưa ra bản chính khi anh bắt đầu, bản 0.7 vẫn dùng được với backend mặc định: bộ sinh in grant cho từng user qua API quyền, chỉ ở cấp catalog và schema, và phần Spark vẫn như trên.

## 8. Kiểm thử và nhật ký

### 8.1 Bộ kiểm thử âm

Chạy mỗi khi đổi chính sách, và nên đưa vào pipeline kiểm tra. Mỗi dòng là một bản test tự động, bằng đúng danh tính nêu ở cột đầu. Các dòng T5–T8 và T12 tôi đã chạy thật trên Postgres 16 với mẫu ở mục 7.3 và cho kết quả đúng như cột cuối; các dòng còn lại là đặc tả cho bước triển khai. T15, T16 và T20–T24 phụ thuộc vào cấu hình Kyuubi và extension thật nên chưa chạy được ở đây.

| # | Danh tính | Hành động | Kết quả đúng |
|---|---|---|---|
| T1 | `svc-detect` | Đọc `aml-labels` bằng S3 (đi vòng qua Spark và UC) | 403 |
| T2 | `svc-detect` | `SELECT` trên `aml_labels.*` qua Spark SQL | Từ chối (OPA) |
| T3 | `svc-detect` | Đọc `aml-bronze` | 403 |
| T4 | `svc-detect` | Đọc `silver.account_ext` (`customer_name`) qua SQL, và file của bảng qua S3 | Bị từ chối (OPA); 403 (MinIO) |
| T5 | `investigator` | Đọc case của người khác | 0 dòng |
| T6 | `investigator` | `UPDATE` trực tiếp trạng thái case | Từ chối |
| T7 | `investigator` | Soát case do chính mình xử lý | Lỗi `transition` |
| T8 | `mlro` | Duyệt STR của case mình đã soát | Lỗi `transition` |
| T9 | `analyst` | Đặt rule sang ACTIVE | Từ chối |
| T10 | `auditor` | Ghi vào bất kỳ bảng nào | Từ chối |
| T11 | `admin` | Đọc bất kỳ bảng nào | Từ chối |
| T12 | Người xử lý ban đầu và mọi vai ngoài người soát, `mlro`, `auditor` | Thấy case `PENDING_MLRO` hoặc `STR_FILED` | 0 dòng |
| T13 | Kiểm tra cấu trúc | Bảng trong `silver`, `features`, `gold` (khối phát hiện) không có cột nhãn | Đạt |
| T14 | Danh tính đã thu hồi | Đổi token và gọi API | Từ chối |
| T15 | Người dùng thường | Đặt `spark.sql.optimizer.excludedRules` hoặc các khoá cấu hình khác (kể cả dạng viết tắt không tiền tố) để tắt extension OPA hoặc bật đọc đường dẫn trực tiếp | Bị từ chối |
| T16 | Người dùng thường | Đọc thẳng đường dẫn S3 hoặc dùng access key MinIO | Không có khoá; đường dẫn bị từ chối |
| T17 | Kiểm tra cấu hình | Revision bundle đang chạy trong OPA là phiên bản đang chạy của console (tài liệu 14); Keycloak, MinIO, Postgres khớp `policy.yaml` | Không lệch |
| T18 | `analyst` | Đọc `customer_name` trong silver qua Kyuubi | Bị từ chối (OPA) cho tới khi có extension, sau đó giá trị bị che |
| T19 | Người dùng chỉ có quyền ở `aml_ibm.silver` | Đọc `aml_amlgentex.silver` | Từ chối (OPA phân biệt catalog) |
| T20 | Mọi người dùng | Tắt OPA hoặc làm nó quá hạn, rồi đọc bảng qua Spark và qua UC | Spark từ chối; UC trả 503; không có đường nào mở ngầm |
| T21 | `analyst` | `WHERE customer_name = '<tên thật>'` trên bảng bị che | 0 dòng |
| T22 | Người dùng có mask trên bảng | `UPDATE`, `DELETE`, `MERGE` vào bảng đó | Từ chối |
| T23 | `analyst` | Đọc cột bị che qua CTE, subquery, join, view, DataFrame, streaming và đọc theo phiên bản cũ | Luôn bị che |
| T24 | Kiểm tra hiệu năng | Số lời gọi OPA cho một truy vấn đọc N bảng | Bằng N (một lời gọi mỗi bảng) |
| T25 | Pod job của danh tính X | Tham chiếu khoá của danh tính khác, cả Secret `minio-users`, hoặc `minio-root` | Bị admission từ chối; pod không được tạo |
| T26 | Pod bất kỳ trong `aml` không phải của DataHub | Tham chiếu Secret `datahub-auth-secrets`; với `svc-metadata` là khoá khác `system_client_secret` hoặc cả Secret. Tương tự với `datahub-db`, mà `svc-metadata` không được dùng chút nào | Bị admission từ chối; pod không được tạo |
| T27 | Code trong job của danh tính X | Tạo pod chạy bằng ServiceAccount của danh tính khác, hoặc đổi image của pod như vậy | Bị admission từ chối |

Kiểm thử cho quản trị mô hình (G1–G12, tài liệu 07; G1–G10 đã chạy thật trên Postgres 16) và cho DataHub, cổng chất lượng (G13–G16, tài liệu 08). Thêm ngày 10/12/2026. Các test cho Spark History Server (G17–G19, tài liệu 08, mục 3.6) thêm ngày 12/12/2026.

| # | Danh tính | Hành động | Kết quả đúng |
|---|---|---|---|
| G1 | Developer (`analyst`) | Tự kiểm định mô hình mình nộp | Lỗi `transition` |
| G2 | Developer (`analyst`) | `UPDATE` trực tiếp trạng thái | Từ chối |
| G3 | `validator` | Kiểm định bản chưa nộp (`DRAFT`) | Lỗi `transition` |
| G4 | `svc-mlops` | Kích hoạt với hash khác bản đã nộp | Lỗi `transition` |
| G5 | `svc-mlops` | Kích hoạt bản chưa kiểm định | Lỗi `transition` |
| G6 | `validator` | Kết luận không kèm báo cáo | Lỗi `transition` |
| G7 | `validator` | Tự kích hoạt mô hình | Lỗi `transition` |
| G8 | `svc-mlops` | Rollback về bản đã kiểm định | Thành công |
| G9 | `svc-mlops` | Kích hoạt bản `DRAFT` hoặc `REJECTED` | Lỗi `transition` |
| G10 | `svc-mlops` | Gỡ bản quá hạn kiểm định lại | Thành công; cờ chỉ hiện ở view |
| G11 | `analyst`, `svc-mlops` | Đọc nhãn trong 8 tuần holdout | `analyst`: 0 dòng (lọc dòng OPA); `svc-mlops`: 403 (MinIO) |
| G12 | Người dùng thường | Ghi alias `champion` trên MLflow | Từ chối |
| G13 | Người dùng DataHub bất kỳ | Xem giá trị mẫu hoặc thống kê cột của `aml_labels.*` hoặc `customer_name` | Không có dữ liệu (profiling tắt) |
| G14 | `investigator` | Đăng nhập DataHub | Từ chối |
| G15 | `svc-metadata` | Đọc một bảng dữ liệu qua Spark hoặc MinIO | Từ chối |
| G16 | Job bất kỳ | Ghi partition khi GX báo lỗi mức chặn | Partition cũ giữ nguyên |
| G17 | `svc-history` | Đọc `aml-lake`, `aml-labels` hoặc `aml-bronze` qua S3; ghi hoặc xoá bất cứ gì trong `aml-sparklogs` | 403 |
| G18 | Kiểm tra cấu trúc | Sau một job sàng lọc và một job dùng khoá MinIO, tìm trong `aml-sparklogs/events/` khoá bí mật MinIO, client secret Keycloak và một tên khách hàng đã cấy (tài liệu 09) | Không thấy |
| G19 | `investigator`, `mlro`, `auditor`, `validator`, và người chưa đăng nhập | Mở `https://spark-history.aml.localhost`, hoặc chạm cổng 18080 của pod từ một pod khác | Bắt đăng nhập, sau đó 403; cổng từ chối kết nối |

G17, phần khóa bí mật của G18 và nửa mạng của G19 đã chạy thật ngày 12/12/2026 trên MinIO và History Server đã triển khai: `svc-history` bị 403 ở `aml-lake`, `aml-labels` và `aml-bronze` và không ghi hay xóa được trong `aml-sparklogs`; một event log 812 sự kiện không chứa khóa của ba job, khóa của `svc-history` hay mật khẩu root; và pod khác không kết nối được cổng 18080 của pod History Server. Ngày 13/12/2026 nửa đăng nhập của G19 cũng đã chạy thật: đăng nhập bằng từng người trong chín user qua Keycloak và `oauth2-proxy`, chỉ `analyst1`, `analyst2`, `admin1` và `admin2` vào được UI, năm người kia nhận 403, mật khẩu sai bị từ chối và truy cập ẩn danh bị chuyển sang trang đăng nhập Keycloak. Phần tên khách hàng đã cấy của G18 chờ một job sàng lọc.

T13 đáng chú ý vì nó chặn lỗi kiểu "ai đó thêm `is_sar` vào bảng feature". Nó cần so với danh sách cột nhãn đã biết (`is_sar`, `is_laundering`, `pattern_id`, `model_type`, `planted_entity_id`, `typology`, `label_semantics`). Từ 30/12/2026 nó còn xét mỗi cột được tạo từ đâu (`governance/tests/test_column_lineage.py`): nhãn hoặc tên khách hàng đi vào một giá trị, một điều kiện, một phép join hay một phép lọc đều làm CI báo lỗi, dù cột mới tên là gì. Vài chỗ có dùng cột nhãn mà không để lộ điều gì được liệt kê ở đó, kèm cách dùng duy nhất được phép và lý do. Nó không thấy được giá trị mà job lấy về driver rồi ghi lại thành hằng số; hiện không job nào làm vậy.

### 8.2 Nhật ký truy cập

Pháp luật yêu cầu lưu hồ sơ, báo cáo và kết quả phân tích **05 năm** (Điều 38), nên nhật ký cần chống sửa.

| Nguồn | Ghi gì | Nơi lưu |
|---|---|---|
| OPA decision log | Mọi quyết định cho hoặc từ chối của UC và extension, theo user, bảng, cột, kiểu che | Gửi về AML Access Console (90 ngày), console sao mỗi giờ sang `aml-audit/access-console/` cùng các phiên bản chính sách và sự kiện của chúng; object lock chế độ GOVERNANCE, 5 năm (tài liệu 14 mục 8) |
| MinIO audit | Mọi lần đọc/ghi đối tượng, theo danh tính máy | Webhook tới `aml-audit` có khoá đối tượng |
| Postgres | Mọi lần đổi trạng thái case, ai làm, từ đâu sang đâu | Bảng `case_mgmt.audit_log`, chỉ cho phép `INSERT`, bổ sung `pgaudit` nếu cần |
| Keycloak | Đăng nhập, đăng nhập lỗi, thu hồi, đổi nhóm | Xuất định kỳ sang `aml-audit` |
| Airflow | Ai kích hoạt, xoá, sửa DAG | Audit log của Airflow, xuất định kỳ |
| AML Access Console (thay cho `access-sync`) | Mọi phiên bản chính sách, apply, rollback, sync và review | Postgres riêng của nó (`change_event`), sao mỗi giờ sang `aml-audit` (tài liệu 14 mục 8) |

Hai điều kiện để nhật ký có giá trị: nhật ký **không thuộc quyền ghi của người bị theo dõi**, và có một truy vấn mẫu cho `auditor` trả lời "ai đã đọc dữ liệu của tài khoản X trong 30 ngày qua".

## 9. Quyết định đã chốt, các hướng đã cân nhắc, và đề xuất sửa data model

### 9.1 Sáu quyết định đã chốt

| # | Câu hỏi | Quyết định | Hệ quả cho thiết kế |
|---|---|---|---|
| D1 | Danh tính người dùng | Keycloak | Realm `aml`: 9 user, nhóm theo vai; Airflow và MLflow lấy quyền từ nhóm; bộ sinh đưa danh sách user theo vai vào dữ liệu OPA. Realm `platform` (thêm ngày 13/12/2026): những người vận hành nền tảng, dùng cho Argo CD và các công cụ nền tảng khác, tách riêng để dự án khác có thể có realm của mình |
| D2 | Tách PII khỏi `silver.account_ext` | Giữ nguyên (không tách bảng) | Không có `account_pii` và bucket `aml-pii`; cả bảng bị đóng với mọi người trừ `svc-pipeline` và `svc-screen` (từ 28/12/2026, mục 4.2), là rào cứng. Hệ quả: các cột còn lại tới use case qua `features`. Chỉ che riêng cột tên thì cần extension Spark |
| D3 | Bronze chứa nhãn | Phương án a: coi `svc-pipeline` là tin cậy, kiểm bằng T13 | `svc-pipeline` vẫn đọc được nhãn lẫn trong bronze; cách tách nhãn ngay lúc nạp để dành cho bước làm chặt về sau |
| D4 | Bật `server.authorization` ở UC OSS | Bật, dùng thêm công cụ bên thứ ba | Công cụ là OPA: UC 0.8 hỏi OPA qua `decision-url` cho quyền catalog và cấp khoá tạm; Ranger bị loại (không phân biệt catalog, thêm ba dịch vụ nặng) |
| D5 | Giao diện điều tra | Phương án a: Postgres và Case API (RLS) | Có rào cứng và bốn mắt; điều tra viên không có đường vào lakehouse |
| D6 | Che cột và lọc dòng ở local | Extension Spark tự viết hỏi OPA (hướng 3); chưa dùng OpenFGA | OPA là điểm quyết định duy nhất cho cả UC và Spark; chi phí chính là tự viết và bảo trì extension (mục 6.6); OpenFGA để dành cho khi quan hệ phức tạp lên (9.4) |

### 9.2 Cột và bảng đề xuất thêm (chưa áp dụng vào data model)

Để thực thi các ràng buộc ở mục 4.3 và 8 cần thêm:

| Bảng | Thêm | Lý do |
|---|---|---|
| `aml_shared.config.rule_config` | `proposed_by`, `proposed_at` | Hiện chỉ có `approved_by`; không kiểm được "người duyệt ≠ người đề xuất" |
| `gold.case_decision` | `reviewed_by`, `reviewed_at` | Hiện chỉ có `decided_by`; không ghi được người soát |
| Postgres `case_mgmt.aml_case` | `assigned_to`, `team`, `approved_by`, trạng thái trung gian | Cần cho RLS; bảng `gold.aml_case` trên lakehouse không cần các cột này |
| Postgres `case_mgmt.audit_log` | Bảng mới | Nhật ký đổi trạng thái |
| Postgres `case_mgmt.str_report` | Bảng mới | Nơi lưu nội dung STR, RLS chặt hơn bảng case |
| `aml_analysis.audit.access_event` | Bảng mới | Hội tụ nhật ký từ các nguồn |

Vì D2 là giữ nguyên, danh sách này không còn bảng `silver.account_pii`. Tôi chưa động vào data model, Excel hay SQL; các thay đổi trên chưa được duyệt, và khi anh duyệt tôi sẽ cập nhật các file đó theo đúng quy trình đã làm.

### 9.3 Kết quả kiểm chứng và việc còn lại

Tôi đã tra cứu tài liệu và các kho mã nguồn. Cột "Kết quả" là điều tìm thấy; cột "Còn lại" là điều chỉ chạy thử mới trả lời được. Tôi không chạy được OPA, Kyuubi hay UC OSS trong môi trường này.

| # | Câu hỏi | Kết quả | Còn lại |
|---|---|---|---|
| 1 | UC OSS 0.8 hỏi OPA thế nào, khi nào ra bản chính? | UC OSS 0.8.0 đã ra ngày 10/12/2026 và có provider OPA. Cấu hình `provider=opa` và `decision-url`; OPA trả `result.allow` boolean; lỗi OPA thành HTTP 503; không cache; mỗi mục khi liệt kê là một lời gọi; grant gốc bị bỏ qua. Đã đọc hướng dẫn và cấu trúc input trong tài liệu 0.8.0: `principal {id, email}`, `privilege` (`USE_CATALOG`, `SELECT`, ...), `resource {id, type, name, parents}` với parents đi từ schema lên catalog; UC không gửi group, nên role lấy từ dữ liệu của OPA. Gói `aml.uc` đã viết và triển khai (13/12/2026, `deploy/helm/opa`) | Connector Spark 0.2.x chạy thế nào với máy chủ này (mục 3.5 của tài liệu 08, phương án A) |
| 2 | OPA trả mask và bộ lọc có cần partial evaluation không? | Không với thiết kế này: Rego chạy với `user` đã biết và trả cấu trúc cố định. Partial evaluation sinh `WHERE` có trong tài liệu OPA, và Styra mô tả phần sinh bộ lọc và mask trong Enterprise OPA, chưa xác nhận phần nào có ở bản OSS | Không cần cho bản đầu |
| 3 | Extension chạy với bảng Delta đi qua catalog của UC OSS? | Chưa tìm thấy tài liệu hay báo cáo nào về Kyuubi AuthZ (mã tham khảo) chạy cùng catalog UC OSS; Kyuubi hỗ trợ DataSourceV2 từ 1.6.0 và Delta từ 1.9.0 | Chưa kiểm chứng; cần bản thử |
| 4 | Phạm vi rule Catalyst (view, CTE, ghi, time travel)? | Chưa kiểm chứng. Trino cho thấy giao thức OPA có thể mang row filter và mask, và đã phải thêm bản gọi theo lô cho mask | Viết T21–T24 trước khi viết rule |
| 5 | Khoá được việc tắt extension? | Tài liệu Kyuubi nêu rõ người dùng có thể tắt plugin bằng cấu hình, và có cơ chế cấm: danh sách ignore và restrict ở mức phiên, danh sách khoá ở mức engine; `spark.sql.runSQLOnFiles` và `spark.sql.extensions` mặc định bị khoá; `SET` đổi `excludedRules` chứa luật authz bị chặn. Đã có lỗ hổng bỏ qua danh sách khoá qua tên cấu hình viết tắt không tiền tố (CVE-2026-62391, cho một khoá khác) | Dùng bản Kyuubi đã vá; T15 thử nhiều cách viết khoá; kiểm tra extension tự viết bị khoá cùng cách |
| 6 | UC OSS đăng nhập qua Keycloak? | Cấu hình dùng authorization-url, token-url, client-id, client-secret chung; người dùng đổi token IdP lấy token UC và phải đăng ký trước. Gói Nebari đăng nhập giao diện UC qua Keycloak (PKCE) rồi đổi token | Người dùng: khả thi. Danh tính máy (client credentials): chưa thấy; dự phòng là token của user đại diện |
| 7 | Tài nguyên cho OPA so với bộ ba Ranger? | Phương án Ranger cần Ranger Admin (tối thiểu khoảng 1,5 GB), Solr cho audit và Postgres; phương án này bỏ cả ba. Tài nguyên của OPA chưa đo | Đo trên laptop |
| 8 | Airflow và MLflow chạy được với Keycloak? | Provider Keycloak của Airflow ở bản 0.13.0 (2026-11-23), ủy quyền mọi quyết định cho Keycloak (có cache), hỗ trợ nhiều team. `mlflow-oidc-auth` là plugin cộng đồng, có phân quyền theo nhóm lấy từ OIDC | Phiên bản Airflow tối thiểu chưa thấy ghi rõ; chưa thấy ai chạy `mlflow-oidc-auth` với Keycloak ở bản MLflow anh chọn |
| 9 | MLflow phục vụ artifact qua proxy? | Có: `--serve-artifacts` cùng `--artifacts-destination`; client không cần khoá storage. Proxy cho người dùng quyền của máy chủ trên mọi artifact máy chủ chạm được | Quyền artifact chỉ còn dựa vào quyền của MLflow; kiểm tra plugin phân quyền có chặn cả đường artifact |
| 10 | OpenFGA đáng thêm không? | Chưa cần: xem 9.4 | Xem lại khi số quan hệ lớn lên |

Một hướng làm cứng cho job tự viết, chưa kiểm chứng: thay vì cấp khoá MinIO cho job, cho Spark lấy khoá tạm qua catalog (credential vending) để quyền catalog quyết định job lấy được khoá nào. UC 0.8 đã có phần cấp khoá cho lưu trữ tương thích S3 (MinIO, Ceph, Garage) ở dạng thử nghiệm, và quyết định cấp khoá đi qua OPA như mọi quyết định khác; nhưng tôi chưa thấy ai chạy cách này với MinIO, nên chỉ ghi lại như một hướng để thử sau khi bản thử nhỏ chạy được.

### 9.4 Các hướng đã cân nhắc cho che cột và lọc dòng

| Hướng | Ưu | Nhược | Kết luận |
|---|---|---|---|
| Ranger + Kyuubi AuthZ | Có sẵn che cột, lọc dòng, audit | Không phân biệt catalog; thêm Ranger Admin, Solr, Postgres; không dùng được hook OPA của UC; hai điểm quyết định | Không chọn |
| Trino làm engine đọc, plugin OPA | Plugin OPA chính thức có `row-filters-uri` và `column-masking-uri` | Đổi engine của người dùng; chưa kiểm chứng đọc Delta qua UC OSS | Không chọn |
| OPA + OpenFGA | OpenFGA lưu quan hệ, kế thừa theo thứ bậc, truy vấn ngược; Lakekeeper dùng cách này cho Iceberg | Thêm một dịch vụ có trạng thái và một lượt gọi mỗi quyết định; không áp được mask hay bộ lọc; dự án có 8 user, 10 vai trò, ba cấp thứ bậc | Hoãn; thêm khi quan hệ phức tạp lên |
| Cổng viết lại SQL trước Spark | Cứng với người dùng | Viết lại SQL dễ sai với CTE và subquery; job máy không đi qua | Không chọn; có thể dùng để làm cứng sau |
| **Extension Spark gọi OPA** | Một điểm quyết định cho UC và Spark; input có catalog; ít thành phần nhất | Phải tự viết và bảo trì theo từng bản Spark và Delta; rào mềm với job tự viết | **Chọn (D6)** |

## 10. Lộ trình triển khai

| Giai đoạn | Việc | Kết quả kiểm tra được |
|---|---|---|
| 0 | Gắn mức phân loại C0–C6 cho từng bảng, lưu ở một file; viết T13 | Test cấu trúc chạy xanh |
| 1 | Tạo bucket, access key và policy MinIO cho từng danh tính máy; role và RLS Postgres | T1, T3, T5, T6 |
| 2 | Hàm `transition` và bốn mắt; hai user khác nhau cho một case | T7, T8, T12 |
| 3 | Keycloak và đăng nhập OIDC cho Airflow, MLflow, UC; nhóm theo vai; dựng OPA với bundle rỗng, nối UC 0.8 vào `decision-url` | T14 |
| 4 | Rego `aml.spark` và `opa test`; extension Spark (mục 6.6) cho vài bảng; khoá cấu hình Kyuubi; trả lời mục 9.3 | T2, T4, T15, T16, T18–T24 |
| 5 | `policy.yaml` và bộ sinh (MinIO, bundle OPA, Keycloak, UC, Postgres); DAG kiểm tra lệch | T17; sửa tay cấu hình thật, DAG báo lệch |
| 6 | Nhật ký tập trung và truy vấn mẫu cho auditor | Trả lời được "ai đọc tài khoản X" |
| 7 | Ánh xạ sang Databricks: group, ABAC bằng thẻ quản trị, row filter, column mask thay cho OPA và extension | Cùng bộ test T1–T24 chạy trên Free Edition (T25 đến T27 là về Kubernetes) |

Giai đoạn 1 và 2 cho giá trị lớn nhất với công sức nhỏ nhất, vì chúng thực thi hai ranh giới cứng (niêm phong nhãn và bốn mắt). Giai đoạn 4 là rủi ro kỹ thuật lớn nhất, vì extension là mã tự viết; nên làm bản thử nhỏ trước khi viết bộ sinh ở giai đoạn 5.

## Nguồn

Pháp lý (đối chiếu bản gốc trước khi dùng; Luật 14/2022/QH15 đã có văn bản sửa đổi năm 2026 nên cần xem bản hợp nhất để chắc về số điều):
- [Luật Phòng, chống rửa tiền 2022, bản chữ — caselaw.vn](https://caselaw.vn/van-ban-phap-luat/411476-luat-phong-chong-rua-tien-so-14-2022-qh15-ngay-15-11-2022-cua-quoc-hoi) (Điều 38 về lưu trữ 05 năm, Điều 40 về bảo mật và cấm tiết lộ việc báo cáo; trang này ghi đối tượng của lệnh cấm có vẻ ngược nghĩa nên cần soát lại bản gốc)
- [PwC Việt Nam, điểm mới của Luật PCRT 2022](https://www.pwc.com/vn/vn/publications/vietnam-publications/new-anti-money-laundering-law-2023.html) (thời hạn báo cáo STR)

Công cụ:
- [Unity Catalog OSS, khái niệm cơ bản và kiểm soát truy cập](https://unitycatalog.io/docs/explanation/uc-basics/) (quyền, giới hạn, xác thực)
- [Unity Catalog OSS, cấu hình xác thực](https://uc-docs-beta.netlify.app/server/auth)
- [Databricks, mô hình quyền Unity Catalog](https://docs.databricks.com/aws/en/data-governance/unity-catalog/access-control/permissions-concepts)
- [Databricks, ABAC](https://docs.databricks.com/aws/en/data-governance/unity-catalog/abac/index.md) và [bài thông báo GA](https://www.databricks.com/blog/abac-row-filtering-and-column-masking-policies-governed-tags-and-data-classification-are-now)
- [Kyuubi, AuthZ plugin cho Spark SQL](https://kyuubi.readthedocs.io/en/master/security/authorization/spark/overview.html) và [cài đặt](https://kyuubi.readthedocs.io/en/master/security/authorization/spark/install.html)
- [Kyuubi 1.9.0, ghi chú phát hành](https://kyuubi.apache.org/release/1.9.0.html) (hỗ trợ Delta Lake)
- [Apache Ranger trên Docker Hub](https://hub.docker.com/r/apache/ranger) (cần Solr và Postgres; phương án đã loại, mục 9.4)
- [Đồng bộ user, nhóm từ Keycloak sang Ranger](https://docs.ezmeral.hpe.com/datafabric-customer-managed/80/Ranger/Syncing_the_Keycloak_User_and_Groups_for_Ranger.html)
- [MinIO, plugin phân quyền ngoài](https://docs.min.io/community/minio-object-store/administration/identity-access-management/pluggable-authorization.html)
- [Airflow, provider Keycloak (changelog)](https://airflow.apache.org/docs/apache-airflow-providers-keycloak/stable/changelog.html)
- [mlflow-oidc-auth](https://pypi.org/project/mlflow-oidc-auth/) và [MLflow, SSO](https://mlflow.org/docs/3.5.1/self-hosting/security/sso)
- [MLflow, xác thực và quyền](https://mlflow.org/docs/latest/self-hosting/security/basic-http-auth/)
- [Kyuubi, đề xuất quyền cấp catalog (issue 6715)](https://github.com/apache/kyuubi/issues/6715), [multi-catalog trong SparkRangerAdminPlugin (PR 4055)](https://github.com/apache/kyuubi/pull/4055), [lọc dòng cho DataSourceV2 (issue 3186)](https://github.com/apache/kyuubi/issues/3186)
- [Kyuubi, ghi chú phát hành 1.6.0](https://kyuubi.apache.org/release/1.6.0-incubating.html), [CVE-2026-62391](https://security.apache.org/projects/kyuubi/CVE-2026-62391.osv.json)
- [Unity Catalog OSS, khái niệm cốt lõi](https://docs.unitycatalog.io/server/auth), [gói Nebari triển khai UC OSS với Keycloak](https://github.com/nebari-dev/unity-catalog-pack), [unitycatalog-rs](https://github.com/open-lakehouse/unitycatalog-rs)
- [Yêu cầu phần cứng của Ranger (Arenadata)](https://docs.arenadata.io/en/ADPS/current/planning/hardware_requirements.html), [Ranger Usersync](https://docs.cloudera.com/runtime/7.3.3/security-ranger-user-management/topics/security-ranger-authentication-ad-integration-usersync.html)
- [Airflow, cấu hình auth manager Keycloak](https://airflow.apache.org/docs/apache-airflow-providers-keycloak/stable/auth-manager/setup/config.html)
- [MLflow Tracking Server, proxy artifact](https://mlflow.org/docs/latest/ml/tracking/server)
- [Cloudera, kiểm soát truy cập chi tiết với Spark Connect, Ranger và Polaris](https://docs.cloudera.com/cloudera-data-engineering/2.0/user-access-management/topics/cde-fine-grained-access-control.html)
- [Unity Catalog 0.8.0 RC1 (issue 2453)](https://github.com/unitycatalog/unitycatalog/issues/2453), [cấu hình OPA trong máy chủ UC (PR 2078)](https://github.com/unitycatalog/unitycatalog/pull/2078)
- [OPA, lọc dữ liệu](https://openpolicyagent.org/docs/filtering) và [che cột](https://openpolicyagent.org/docs/filtering/column-masks); [Styra, API sinh bộ lọc và mask](https://docs.styra.com/enterprise-opa/reference/api-reference/partial-evaluation-api)
- [Trino, plugin OPA](https://trino.io/docs/current/security/opa-access-control.html) (row filter, column mask, gọi theo lô)
- [OpenFGA, so sánh với policy engine](https://openfga.dev/docs/learn/policy-engine) và [ABAC so với ReBAC](https://openfga.dev/docs/learn/abac-vs-rebac); [Lakekeeper, OpenFGA](https://docs.lakekeeper.io/docs/latest/authorization-openfga/) và [cầu OPA](https://docs.lakekeeper.io/docs/0.12.x/opa/)
- [Databricks, đọc có hạn chế qua Iceberg REST](https://databricks.com/blog/unifying-governance-across-engines-and-catalogs-open-lakehouse), [Snowflake, Read Restrictions](https://www.snowflake.com/en/blog/engineering/apache-iceberg-read-restrictions-governance0/)
