<!--
Xuat tu Claude Docs. Cong thuc da doi sang dang $$...$$ nen hien duoc o
GitHub, VS Code (Markdown Preview Enhanced), Obsidian, Typora.

Muon ra PDF hoac HTML co cong thuc va anh:
  pandoc "03-aml-data-model-vi.md" -o out.pdf --pdf-engine=xelatex -V mainfont="Arial" --toc
  (neu bao thieu font: doi Arial thanh "DejaVu Sans" hoac "Segoe UI")
  pandoc "03-aml-data-model-vi.md" -o out.html --mathjax --standalone --toc
Chay lenh trong dung thu muc chua ca file md lan thu muc images/.
-->

# AML platform — Data model

Dec 6, 2026 · @Hung Vu

## Quyết định thiết kế và quy ước

Mỗi nguồn dữ liệu (AMLGentex, IBM HI-Large) có một bộ schema riêng. Trong mỗi bộ, các bảng lõi có **schema giống hệt nhau** giữa các nguồn, còn cột chỉ một nguồn có thì nằm ở **bảng mở rộng `_ext`**. Code dùng chung chỉ đọc bảng lõi; job nào cần cột riêng phải join bảng `_ext` một cách tường minh.

### Tổ chức catalog

Unity Catalog có ba cấp: catalog, schema, bảng. **Nguồn nằm ở cấp catalog, tầng nằm ở cấp schema.** Nhờ vậy tên bảng không phải mang hậu tố nguồn, các schema đọc theo đúng thứ tự bronze → silver → gold, và phân quyền theo nguồn chỉ cần một lệnh GRANT ở cấp catalog.

| Catalog | Nội dung |
| --- | --- |
| `aml_amlgentex` | Toàn bộ dữ liệu nguồn AMLGentex |
| `aml_ibm` | Toàn bộ dữ liệu nguồn IBM HI-Large |
| `aml_labels` | Đáp án (nhãn) của cả hai nguồn, mỗi nguồn một schema |
| `aml_shared` | Cấu hình và dữ liệu tham chiếu không thuộc nguồn nào |
| `aml_analysis` | View hợp nguồn và kết quả so sánh, chỉ để đọc |

`aml_labels` tách riêng vì phân quyền nhãn là quyền quan trọng nhất của cả hệ thống: nhãn rò vào feature làm sai mọi con số đo được sau đó. Nếu nhãn nằm trong từng catalog nguồn thì mỗi lần thêm nguồn lại phải nhớ `REVOKE` thêm một lần, và quên một lần là rò; gom về một catalog thì một lệnh `REVOKE USE CATALOG ON aml_labels` là xong.

Tách ra còn được thêm một thứ: vì catalog này nằm ngoài catalog mà job đang `USE`, mọi lần đọc nhãn đều buộc phải gọi tên `aml_labels` ra. Nghĩa là đọc diff là thấy ngay job nào chạm vào đáp án, không lẫn vào đâu được.

Hai catalog nguồn có **danh sách schema giống hệt nhau**:

| Schema | Nội dung | Ai được đọc |
| --- | --- | --- |
| `bronze` | Dữ liệu thô, giữ nguyên cấu trúc file gốc (còn chứa cột nhãn) | Chỉ job chuẩn hoá bronze → silver |
| `silver` | Bảng lõi chuẩn hoá + bảng `_ext` riêng nguồn, không có nhãn | Mọi job |
| `features` | Feature store offline, bảng trung gian và bảng feature | UC3–UC6 |
| `gold` | Risk, screening, alert, case, bảng đo lường | UC5, UC6, serving |
| `ml` | Tập train, val, test cố định theo phiên bản | Job train và đánh giá |

`aml_shared` có hai schema: `config` (source\_registry, rule\_definition, rule\_config, feature\_registry, ingest\_watermark) và `reference` (fx\_rate, opensanctions\_raw, watchlist\_entity). `aml_analysis` có `reporting` (view hợp nguồn), `evaluation` (cross\_domain\_eval) và `dq` (kết quả cổng chất lượng, thêm ngày 10/12/2026 theo tài liệu 08).

Ví dụ tên đầy đủ: `aml_amlgentex.silver.transaction`, `aml_ibm.features.account_txn_window_daily`, `aml_labels.amlgentex.txn_label`, `aml_shared.config.rule_config`.

Code không bao giờ ghép tên bảng tại chỗ, mà gọi qua một hàm duy nhất `tbl(source, layer, name)` trả về `aml_<prefix>.<layer>.<name>`, với `prefix` tra từ `aml_shared.config.source_registry`.

Nếu bản Unity Catalog OSS bạn dùng khó tạo nhiều catalog, phương án thay thế là một catalog `aml` với schema `<src>_<layer>` (ví dụ `aml.amlgentex_silver`). Toàn bộ thiết kế bên dưới giữ nguyên, chỉ đổi thân hàm `tbl()`.

### Khoá

| Khoá | Cách tạo | Ví dụ |
| --- | --- | --- |
| `account_key` | `<src>\|<partition>\|<bank>\|<account_id>`; partition là shard với AMLGentex và variant với IBM; bank là số, bỏ số 0 ở đầu | `amlgentex\|s17\|bank_b\|4521`, `ibm\|HI-Large\|10\|8000EBD30` |
| `txn_id` | Hash SHA-256 (rút 32 ký tự) của các cột định danh giao dịch trong file gốc, vì cả hai nguồn không có mã giao dịch | — |
| `alert_id`, `case_id` | UUID sinh khi ghi | — |
| Khoá thời gian | `business_date` (DATE) là ngày nghiệp vụ, dùng cho partition và cửa sổ | `2026-03-04` |

`shard_id` trong các bảng bronze của AMLGentex là **STRING**, chứa tên mà bộ sinh đặt cho shard (`s00`, `s01`, ...), giữ nguyên như trong file (chốt 15/12/2026: bronze giữ nguyên những gì nguồn gửi). Ở silver (`transaction`, `account`) `shard_id` cũng là **STRING**: tên shard do nguồn đặt, và `'0'` với IBM vì IBM không có shard (chốt 19/12/2026; contract nằm trong `contracts/silver/`).

### Partition và kiểu dữ liệu

- **Partition chỉ theo `business_date`.** Không partition thêm theo `shard_id`: 100 shard × 365 ngày sẽ thành 36.500 partition rất nhỏ, và đọc cửa sổ 30 ngày phải mở hàng nghìn file. `shard_id` là cột thường, dùng để Z-order trong partition.
- **Tiền: `DECIMAL(18,4)`.** Spark lưu và tính decimal bằng số nguyên 64 bit khi độ chính xác không quá 18 chữ số; từ 19 chữ số trở lên chuyển sang BigDecimal, chậm và tốn bộ nhớ hơn. 18 chữ số đủ cho mọi số tiền ở đây.
- **Danh mục giá trị** (payment\_type, status, risk\_tier…) lưu `STRING` kèm ràng buộc `CHECK`, không dùng số mã.
- **OPTIMIZE hằng tuần** theo partition, nhắm kích thước file khoảng 128 MB. Mỗi catalog nguồn có lịch bảo trì riêng, nên bảo trì IBM không ảnh hưởng tới AMLGentex.

### Cột kiểm soát có ở mọi bảng silver, features, gold

| Cột | Kiểu | Ý nghĩa |
| --- | --- | --- |
| `source_system` | STRING | `AMLGENTEX` hoặc `IBM`; dư thừa trong phương án B nhưng giúp view hợp nguồn và kiểm tra |
| `run_id` | STRING | Mã lần chạy Airflow đã ghi dòng này |
| `loaded_at` | TIMESTAMP | Thời điểm ghi |
| `schema_version` | STRING | Phiên bản định nghĩa bảng trong code |

Mọi job ghi theo kiểu ghi đè partition (`replaceWhere` theo `business_date`), nên chạy lại hay catchup một ngày luôn cho cùng kết quả.

## Sơ đồ quan hệ giữa các bảng chính

Sơ đồ áp dụng cho mỗi nguồn; mỗi bảng nằm trong schema tương ứng của catalog nguồn đó, trừ `rule_config` thuộc `aml_shared.config`.

![quan hệ giữa các bảng chính · 15 bảng, 3 tầng](../images/datamodel-01-quan-he.png)

*Hình: quan hệ giữa các bảng chính · 15 bảng, 3 tầng*

Bảng tô màu là bảng mở rộng riêng nguồn, viền nét đứt là bảng nhãn. Mũi tên bên trái cột Silver là `from_account_key` và `to_account_key` của giao dịch trỏ tới `account`; mũi tên từ `account_txn_window_daily` tới `alert_raw` là UC3 đọc feature để sinh alert, và mũi tên bên phải là mỗi alert trỏ tới đúng phiên bản rule đã sinh ra nó. `alert_features`, `graph_pattern_hit` và các bảng đo lường không vẽ để sơ đồ gọn; quan hệ của chúng nằm trong các phần bên dưới.

## Lineage: dữ liệu chạy qua các tầng

Hai catalog nguồn có lineage giống hệt nhau vì dùng chung một bộ code, nên sơ đồ chỉ vẽ một catalog.

![lineage · từ file nguồn đến gold, 21 bảng](../images/datamodel-02-lineage.png)

*Hình: lineage · từ file nguồn đến gold, 21 bảng*

Đường nét đứt bên phải là đường duy nhất mà nhãn được phép đi: từ `aml_labels` thẳng xuống các bảng đo lường của UC6. Không có mũi tên nào từ `aml_labels` sang `features` hay sang `alert_raw`.

Ba quan hệ không vẽ để sơ đồ gọn: `customer_risk_daily` hạ ngưỡng cho rule R5 trong `alert_raw`; `alert_raw` cấp danh sách alert cho `alert_features`; chuỗi UC2 là `aml_shared.reference.watchlist_entity` cộng `silver.account` cho ra `gold.screening_hit` rồi vào `alert_raw`.

Mỗi mũi tên là một job Spark trong DAG hằng ngày, chạy theo `business_date` và ghi đè đúng partition của ngày đó.

## Danh mục bảng và grain

Grain là câu trả lời cho "một dòng của bảng này là gì". Mọi bảng dưới đây có grain đơn, không trộn hai mức độ chi tiết trong cùng một bảng. Mô tả đầy đủ từng bảng và từng cột nằm trong file Excel đi kèm: sheet Từ điển cột có 455 dòng, phủ đủ mọi cột của cả 57 bảng ở đây. Sheet Bảng & grain có cột Số cột đếm sang sheet đó, nên bảng nào còn thiếu mô tả là nhìn thấy ngay.

### `bronze`

| Bảng | Grain: một dòng là | Khoá | Partition | Nguồn |
| --- | --- | --- | --- | --- |
| `tx_log` | Một giao dịch thô | không có khoá tự nhiên | ingest\_date | AMLGentex |
| `accounts` | Một tài khoản thô | ACCOUNT\_ID, shard\_id | không | AMLGentex |
| `alert_models` | Một tài khoản trong một vụ rửa tiền | modelID, accountID, shard\_id | không | AMLGentex |
| `normal_models` | Một tài khoản trong một pattern hợp pháp | modelID, accountID, shard\_id | không | AMLGentex |
| `customer_name_seed` | Một tài khoản và tên tự sinh của nó | ACCOUNT\_ID, shard\_id | không | AMLGentex |
| `run_config` | Một lần sinh dữ liệu (một shard) | shard\_id | không | AMLGentex |
| `trans` | Một giao dịch thô | không có khoá tự nhiên | ingest\_date, variant | IBM |
| `patterns` | Một giao dịch trong một vụ rửa tiền | variant, attempt\_id, số thứ tự dòng | không | IBM |
| `accounts` | Một tài khoản thô | variant, bank\_id, account\_number | ingest\_date | IBM |
| `entity_name_seed` | Một thực thể IBM bị thay tên bằng tên cấm vận đã cấy | variant, entity\_id | không | IBM |

**Những gì lần nạp đầu của các tập tĩnh đã thay đổi (17/12/2026).** Mười bảng bronze do `contracts/bronze/*.odcs.yaml` định nghĩa, và contract là thứ duy nhất người ta sửa. Với tám tập tĩnh, từ điển cột của tài liệu này được viết trước khi có bộ sinh dữ liệu và đã khác với file mà bộ sinh tạo ra; chỗ nào khác thì file và contract là đúng. Hai file Excel và hai file SQL đã được đưa về khớp với contract ngày 18/12/2026 (mười bảng bronze, sinh từ contract; các tầng khác không đụng tới). Bronze giữ nguyên những gì nguồn gửi:

- **Kiểu dữ liệu theo file.** Các id là int64 thì là `BIGINT`, không phải `INT` (`account_id`, `age`, `model_id`, `phase`, `random_seed`, `total_steps`, `n_accounts`). Ngày viết dạng chữ giữ nguyên `STRING` (`planted_snapshot_date`, và `start_date` của `run_config`). `bank_id` của IBM là `BIGINT`, không phải `STRING`; còn `From Bank` của `trans` là chuỗi có số 0 đứng đầu (`001`), nên silver phải chuẩn hóa hai bên trước khi nối.
- **Tên khác và cột thêm.** `run_config` có `start_date` (không phải `base_date`) và thêm `n_accounts`, `amlgentex_commit`. `patterns` có `row_number` (không phải `line_no`), `pattern_detail` (không phải `max_param`) và các cột tiền tệ, định dạng, nhãn của một giao dịch. Từ điển ghi hai khối khác nhau cho `accounts` của IBM; bảng thật có `variant`, `bank_name`, `bank_id`, `account_number`, `entity_id`, `entity_name`.
- **Không partition.** Một tập tĩnh là một file của một ngày nên không partition theo `ingest_date` (từ điển có partition cho `accounts` của IBM). Mọi bảng bronze vẫn có `source_file`, `run_id`, `loaded_at` và `ingest_date` như cột thường.
- Các khóa đã được kiểm tra trên file thật, gồm cả `HI-Large` và `LI-Large`: `(variant, bank_id, account_number)` của `accounts` IBM là duy nhất (2.126.855 và 2.079.627 dòng).

### `silver`

| Bảng | Loại | Grain: một dòng là | Khoá chính | Partition | Nguồn |
| --- | --- | --- | --- | --- | --- |
| `transaction` | lõi | Một giao dịch | txn\_id | business\_date | Cả hai |
| `account` | lõi | Một tài khoản | account\_key | không | Cả hai |
| `account_edge_daily` | lõi | Một cặp tài khoản trong một ngày | business\_date, src\_account\_key, dst\_account\_key | business\_date | Cả hai |
| `transaction_ext` | mở rộng | Một giao dịch (1–1 với lõi) | txn\_id | business\_date | Mỗi nguồn một bản khác nhau |
| `account_ext` | mở rộng | Một tài khoản (1–1 với lõi) | account\_key | không | Mỗi nguồn một bản khác nhau |
| `bank` | lõi | Một ngân hàng | variant, bank\_id | không | IBM |

### `aml_labels`

| Bảng | Grain: một dòng là | Khoá chính | Partition | Nguồn |
| --- | --- | --- | --- | --- |
| `txn_label` | Một giao dịch và nhãn của nó | txn\_id | business\_date | Cả hai |
| `laundering_pattern` | Một tài khoản trong một vụ rửa tiền | pattern\_id, account\_key | không | Cả hai |
| `normal_pattern` | Một tài khoản trong một pattern hợp pháp | pattern\_id, account\_key | không | AMLGentex |
| `account_label_daily` | Một tài khoản trong một ngày | account\_key, business\_date | business\_date | Cả hai |
| `screening_truth` | Một tài khoản đã bị cấy tên từ danh sách cấm vận | account\_key | không | Cả hai |

### `features`

| Bảng | Loại | Grain: một dòng là | Khoá chính | Partition | Nguồn |
| --- | --- | --- | --- | --- | --- |
| `account_daily_agg` | lõi | Một tài khoản trong một ngày | account\_key, business\_date | business\_date | Cả hai |
| `account_daily_agg_ext` | mở rộng | Một tài khoản trong một ngày | account\_key, business\_date | business\_date | AMLGentex |
| `account_counterparty_daily` | lõi | Một cặp tài khoản và chiều tiền trong một ngày: không lưu, đọc từ `silver.account_edge_daily` | account\_key, cpty\_account\_key, direction, business\_date | (view) | Cả hai |
| `account_counterparty` | lõi | Một cặp tài khoản và chiều tiền: ngày lần đầu gặp | account\_key, cpty\_account\_key, direction | first\_date | Cả hai |
| `account_txn_window_daily` | lõi | Một tài khoản trong một ngày | account\_key, business\_date | business\_date | Cả hai |
| `account_graph_daily` | lõi | Một tài khoản trong một ngày | account\_key, business\_date | business\_date | Cả hai |
| `account_profile_daily_ext` | mở rộng | Một tài khoản trong một ngày | account\_key, business\_date | business\_date | AMLGentex |
| `account_profile` | mở rộng | Một tài khoản (1-1 với bảng account) | account\_key | không | AMLGentex |
| `alert_features` | lõi | Một alert | alert\_id | business\_date | Cả hai |
| `feature_stats_daily` | lõi | Một feature trong một ngày | feature\_name, business\_date | business\_date | Cả hai |

### `gold`

| Bảng | UC | Grain: một dòng là | Khoá chính | Partition | Nguồn |
| --- | --- | --- | --- | --- | --- |
| `customer_risk_daily` | UC1 | Một tài khoản trong một ngày | account\_key, business\_date | không, mỗi tháng một file | AMLGentex |
| `screening_hit` | UC2 | Một lần khớp giữa tài khoản và thực thể trong danh sách | hit\_id | (không: mỗi lần sàng lọc vài nghìn dòng) | Cả hai |
| `alert_raw` | UC2–UC4 | Một alert: một rule khớp một tài khoản trong một ngày, hoặc một pattern đồ thị, hoặc một tài khoản gửi mà mô hình giao dịch của IBM chỉ ra trong một ngày | alert\_id | (không: mỗi ngày chỉ có vài alert) | Cả hai |
| `graph_pattern_hit` | UC4 | Một pattern đồ thị, vào ngày của lần chuyển cuối cùng | hit\_id | (không: mỗi tháng chỉ có khoảng chục dòng) | AMLGentex, IBM sau |
| `aml_case` | UC5 | Một hồ sơ điều tra | case\_id | opened\_date | AMLGentex |
| `case_alert` | UC5 | Một alert thuộc một case | case\_id, alert\_id | không | AMLGentex |
| `case_decision` | UC5 | Một kết luận điều tra của một case | case\_id | không | AMLGentex |
| `rule_performance` | UC6 | Một phiên bản rule trong một kỳ (một tháng, hoặc cả khoảng), ở một cấp đo: ALERT, TXN hoặc ACCOUNT | rule\_id, rule\_version, period\_start, period\_end, level; với IBM thêm variant | không | Cả hai |
| `typology_coverage` | UC6 | Một typology trong một kỳ; `detected_by` là map từ mỗi rule tới số vụ nó bắt được | period\_start, period\_end, typology; với IBM thêm variant | không | Cả hai |
| `threshold_experiment` | UC6 | Một bộ tham số của một rule, trong một phần của thí nghiệm: DEV hoặc HOLDOUT | experiment\_id, split, rule\_id, param\_set\_id | không | AMLGentex (IBM khi có rule) |
| `fp_by_normal_pattern` | UC6 | Một phiên bản rule và một loại hành vi hợp pháp trong một kỳ | rule\_id, rule\_version, period\_start, period\_end, normal\_pattern\_type | không | AMLGentex |
| `screening_performance` | UC6 | Một kiểu biến đổi tên được cấy, trong một ngày sàng lọc | business\_date, perturbation\_type | không | Cả hai |
| `model_monitoring` | UC6 | Một phiên bản mô hình trong một ngày | model\_name, model\_version, business\_date | business\_date | Cả hai |

### `ml`, `aml_shared`, `aml_analysis`

| Bảng | Grain: một dòng là | Khoá chính |
| --- | --- | --- |
| `ml.trainset_manifest` | Một tập dữ liệu train đã dựng | trainset\_name |
| `ml.trainset_<model>_<version>` | Một mẫu huấn luyện (tài khoản-ngày hoặc alert) | account\_key, business\_date hoặc alert\_id |
| `shared.config.source_registry` | Một nguồn dữ liệu | source\_system |
| `shared.config.rule_definition` | Một rule (phần không đổi theo nguồn) | rule\_id |
| `shared.config.rule_config` | Một phiên bản tham số của một rule cho một nguồn | rule\_id, source\_system, version |
| `shared.config.feature_registry` | Một feature ở một phiên bản | feature\_name, version |
| `shared.config.ingest_watermark` | Một lần trích xuất tăng dần (một đối tượng nguồn vào một bảng đích) | source\_object, target\_table |
| `shared.reference.fx_rate` | Một loại tiền từ một ngày hiệu lực | currency, valid\_from |
| `shared.reference.opensanctions_raw` (không dựng, 30/12/2026: danh sách làm thẳng từ file) | Một thực thể trong một bản tải | entity\_id, snapshot\_date |
| `shared.reference.watchlist_entity` | Một thực thể đã chuẩn hoá trong một bản tải | entity\_id, snapshot\_date |
| `analysis.evaluation.cross_domain_eval` | Một mô hình đánh giá trên một cặp nguồn train và test | model\_name, train\_source, test\_source, feature\_set |
| `analysis.dq.dq_result` | Một kiểm tra trên một bảng trong một lần chạy | table\_name, business\_date, run\_id, rule\_id |
| `analysis.dq.dq_quarantine_<table>` | Một dòng bị tách khỏi một lần ghi (chỉ khi contract bật quarantine) | (không) |
| `analysis.reporting.v_*` | View `UNION ALL` hai nguồn, giữ nguyên grain của bảng gốc kèm `source_system` | theo bảng gốc |

### Ba grain hay bị nhầm

- `account_counterparty_daily` có grain **cặp tài khoản × chiều × ngày**, còn `account_daily_agg` có grain **tài khoản × ngày**. Cái đầu lớn hơn nhiều, chỉ dùng để đếm số đối tác khác nhau, và không được lưu: nó được đọc từ `silver.account_edge_daily`.
- `alert_raw` có grain **alert**, không phải giao dịch. Một alert tham chiếu nhiều giao dịch qua mảng `txn_ids`.
- `rule_performance` có thêm cột `level` trong khoá vì cùng một rule được đo ở ba cấp: alert, giao dịch và tài khoản. Thiếu cột này thì các con số khác nhau sẽ đè lên nhau.
- Bảng nào có dòng ở ngày nào: `account_label_daily` là bảng thưa, một tài khoản chỉ có dòng ở ngày nó tham gia giao dịch bị gắn nhãn (ở bên gửi hoặc bên nhận), nên mô hình coi thiếu dòng là không có nhãn. `account_edge_daily` giữ giao dịch tự chuyển (Reinvestment của IBM) và không có cạnh cho giao dịch có một đầu nằm ngoài hệ thống. Với IBM, `screening_truth` có dòng cho mọi tài khoản của thực thể bị cấy tên, vì việc cấy tên tính theo thực thể.

## Schema dữ liệu nguồn

Cột và kiểu của AMLGentex lấy từ một lần sinh thử (10.000 tài khoản, 2 ngân hàng, 100 ngày). Cột của IBM lấy từ mô tả bộ dữ liệu; bạn nên kiểm tra lại header file sau khi tải.

### AMLGentex · `temporal/tx_log.parquet`

Một dòng là một giao dịch. Bản thử sinh 678.984 dòng, trong đó 111.377 là chuyển khoản giữa tài khoản, còn lại là thu nhập, chi tiêu và số dư đầu kỳ.

| Cột | Kiểu | Ý nghĩa |
| --- | --- | --- |
| `step` | int32 | Số thứ tự ngày, tính từ 0 |
| `type` | category | TRANSFER, CASH, thu nhập, chi tiêu, số dư đầu kỳ |
| `amount` | float64 | Số tiền, một đơn vị tiền duy nhất |
| `nameOrig`, `nameDest` | int32 | Mã tài khoản gửi và nhận |
| `bankOrig`, `bankDest` | category | Mã ngân hàng; giá trị `source` và `sink` nghĩa là ngoài hệ thống |
| `daysInBankOrig`, `daysInBankDest` | int32 | Số ngày tài khoản đã mở |
| `phoneChangesOrig`, `phoneChangesDest` | int16 | Số lần đổi số điện thoại |
| `oldbalanceOrig`, `newbalanceOrig` | float64 | Số dư bên gửi trước và sau giao dịch |
| `oldbalanceDest`, `newbalanceDest` | float64 | Số dư bên nhận trước và sau |
| `isSAR` | int8 | **Nhãn.** 1 là giao dịch thuộc một vụ rửa tiền |
| `patternID` | int32 | **Nhãn.** Mã vụ rửa tiền |
| `modelType` | int16 | **Nhãn.** 1–8 là pattern rửa tiền, 10–15 là pattern hợp pháp |

Bản thử có 884 giao dịch SAR thuộc 7 loại pattern: fan\_out, fan\_in, cycle, bipartite, stack, scatter\_gather, gather\_scatter.

### AMLGentex · các file `spatial/`

| File | Cột | Ghi chú |
| --- | --- | --- |
| `accounts.csv` | ACCOUNT\_ID, CUSTOMER\_ID, INIT\_BALANCE, SALARY, AGE, CITY, IS\_SAR, BANK\_ID | CITY là tên tổng hợp như `city_4`, không phải quốc gia. IS\_SAR là nhãn |
| `alert_models.csv` | modelID, type, accountID, isMain, sourceType, phase | Đáp án cấp pattern, có cả vai trò và giai đoạn rửa tiền |
| `normal_models.csv` | modelID, type, accountID, isMain | Nhãn hành vi **hợp pháp** (single, fan\_out trả lương, định kỳ…). IBM không có thứ này |
| `config/*.yaml`, `*.csv` | random\_seed, total\_steps, base\_date, accounts, normalModels, alertPatterns | Giữ lại để tái tạo được dữ liệu |

### IBM HI-Large

| File | Cột | Ghi chú |
| --- | --- | --- |
| `HI-Large_Trans.csv` | Timestamp, From Bank, Account, To Bank, Account, Amount Received, Receiving Currency, Amount Paid, Payment Currency, Payment Format, Is Laundering | Hai cột cùng tên `Account`, phải đổi tên ngay khi đọc. Timestamp chi tiết đến phút. Nhiều loại tiền. `Is Laundering` là nhãn, có tính bắc cầu |
| `HI-Large_Patterns.txt` | Mỗi vụ bắt đầu bằng dòng ghi loại pattern, sau đó là các dòng giao dịch cùng định dạng file Trans | Đáp án cấp pattern, không có vai trò hay giai đoạn |
| `<rate>-<size>_accounts.csv` | Bank Name, Bank ID, Account Number, Entity ID, Entity Name | Mỗi biến thể một file. HI-Large: 2.126.855 tài khoản, 670.231 thực thể, 122.333 ngân hàng mang 80.180 tên. `Entity ID` là tầng khách hàng của IBM; `Bank ID` là chiều ngân hàng |

**IBM HI-Large — `HI-Large_accounts.csv`**

| Cột gốc | Kiểu | Là gì |
| --- | --- | --- |
| `Bank Name` | string | Tên ngân hàng, 80.180 giá trị khác nhau — ít hơn số Bank ID, nên tên không định danh được ngân hàng. Tính theo số tài khoản: 59,9% mang tên một trong 31 quốc gia (Portugal Bank #500, China Bank #561), 37,8% theo kiểu Mỹ (Savings Bank of Seattle, Acme Federal Bank), 2,3% là Crytpo Bank — viết sai chính tả đúng như trong file gốc. |
| `Bank ID` | int | Mã ngân hàng dạng số, nối với From Bank và To Bank ở file giao dịch. 122.333 giá trị khác nhau ở HI-Large; đây mới là khóa của ngân hàng, không phải tên. |
| `Account Number` | string | Số tài khoản, nối với hai cột Account ở file giao dịch. HI-Large có 2.126.855 dòng nhưng chỉ 2.110.228 số khác nhau, nên khóa phải là cặp (bank_id, account_number). |
| `Entity ID` | string | Mã thực thể sở hữu tài khoản, 670.231 giá trị khác nhau. So với 2,1 triệu tài khoản thì trung bình một thực thể giữ khoảng 3 tài khoản — đây chính là tầng khách hàng của IBM. |
| `Entity Name` | string | Tên thực thể, cũng 670.231 giá trị nên là 1-1 với Entity ID. Dạng <loại hình> #<số>, sáu loại: Partnership, Corporation, Sole Proprietorship, và ba loại hiếm Direct, Country, Individual. Không phải tên người thật, nên muốn làm UC2 vẫn phải cấy tên từ OpenSanctions vào như bên AMLGentex. |

### Hai nguồn lệch nhau ở đâu

| Đặc điểm | AMLGentex | IBM |
| --- | --- | --- |
| Độ chi tiết thời gian | Ngày | Phút |
| Tiền tệ | Một loại | Nhiều loại, cần quy đổi |
| Số dư tài khoản | Có, trước và sau mỗi giao dịch | Không |
| Số biến thể | Chia theo shard | 6 biến thể rời nhau, variant nằm trong khóa |
| Tỷ lệ nhãn dương | Theo cấu hình | 0,1255% (HI-Large), 0,0571% (LI-Large) |
| Tầng khách hàng | CUSTOMER\_ID trong file accounts | Entity ID: 670.231 thực thể trên 2.126.855 tài khoản |
| KYC (tuổi, lương) | Có | Chỉ có loại hình pháp lý, sáu giá trị gồm cả Individual |
| Quốc gia | Không (chỉ có thành phố tổng hợp) | 97,7% số tài khoản, suy từ tên ngân hàng |
| Nhãn hành vi hợp pháp | Có | Không |
| Tính bắc cầu của nhãn | Không | Có |
| Giao dịch thu nhập và chi tiêu ra ngoài | Có, chiếm khoảng 95% số dòng | Không |

Bảng này giải thích vì sao lớp lõi chỉ gồm phần giao nhau, và vì sao có bảng `_ext`.

## Bronze: dữ liệu thô theo từng nguồn

Bronze giữ nguyên tên và kiểu cột của file gốc, chỉ thêm cột nạp. Đây là tầng duy nhất mà hai nguồn có schema khác hẳn nhau; việc chuẩn hoá làm ở bước bronze → silver, mỗi nguồn một bộ chuyển đổi.

Cột nạp có ở mọi bảng bronze: `source_file`, `shard_id` (IBM là 0), `ingest_date`, `run_id`, `loaded_at`.

### `aml_amlgentex.bronze`

| Bảng | File gốc | Cột gốc chính | Cách nạp |
| --- | --- | --- | --- |
| `tx_log` | `temporal/tx_log.parquet` mỗi shard | step, type, amount, nameOrig, nameDest, bankOrig, bankDest, daysInBankOrig/Dest, phoneChangesOrig/Dest, oldbalanceOrig/Dest, newbalanceOrig/Dest, isSAR, patternID, modelType | Replay theo `step`: mỗi ngày nghiệp vụ nạp các dòng có `base_date + step` bằng ngày đó. Partition `ingest_date`, `shard_id` |
| `accounts` | `spatial/accounts.csv` | ACCOUNT\_ID, CUSTOMER\_ID, INIT\_BALANCE, SALARY, AGE, CITY, IS\_SAR, BANK\_ID | Nạp một lần mỗi shard |
| `alert_models` | `spatial/alert_models.csv` | modelID, type, accountID, isMain, sourceType, phase | Nạp một lần; là đáp án |
| `normal_models` | `spatial/normal_models.csv` | modelID, type, accountID, isMain | Nạp một lần; nhãn hành vi hợp pháp |
| `customer_name_seed` | Tự sinh bằng Faker, cấy khoảng 500 tên từ snapshot OpenSanctions S0 | shard\_id, ACCOUNT\_ID, customer\_name, planted\_entity\_id, planted\_snapshot\_date, perturbation\_type | Sinh một lần với seed cố định |
| `run_config` | `config/*.yaml`, `*.csv` mỗi shard | shard\_id, random\_seed, total\_steps, base\_date, nội dung config dạng JSON | Lưu để tái tạo được dữ liệu |

### `aml_ibm.bronze`

| Bảng | File gốc | Cột gốc chính | Cách nạp |
| --- | --- | --- | --- |
| `trans` | `HI-Large_Trans.csv` | Timestamp, From Bank, Account, To Bank, Account, Amount Received, Receiving Currency, Amount Paid, Payment Currency, Payment Format, Is Laundering | Replay theo ngày của Timestamp. Hai cột cùng tên `Account` đổi thành `from_account_raw`, `to_account_raw` ngay khi đọc. Partition `(ingest_date, variant)`: mỗi variant là một vũ trụ riêng nên job ghi đè đúng cặp của nó |
| `patterns` | `HI-Large_Patterns.txt` | Mỗi vụ: dòng mở đầu ghi loại pattern, sau đó các dòng giao dịch cùng định dạng file trans | Parse thành dòng: attempt\_id, pattern\_type, các cột giao dịch. Nạp một lần |
| `accounts` | `HI-Large_accounts.csv` | Bank Name, Bank ID, Account Number, Entity ID, Entity Name | Overwrite theo `ingest_date`. Từ đây tách ra ba hướng ở silver: `bank_id` + `bank_name` sang `bank`, `entity_id` thành `customer_key` của `account`, `entity_name` + `entity_type` sang `account_ext` |
| `entity_name_seed` | Sinh một lần, cấy khoảng 500 tên từ snapshot OpenSanctions S0 | variant, entity\_id, entity\_name, planted\_entity\_id, planted\_snapshot\_date, perturbation\_type | Sinh một lần với seed cố định. Job silver dùng bảng này ghi đè `entity_name` của thực thể được chọn, và tách `planted_entity_id` sang `screening_truth` |

Cột `isSAR`, `patternID`, `modelType` (AMLGentex) và `Is Laundering` (IBM) vẫn nằm trong bronze vì đó là file gốc. Schema bronze cũng được phân quyền như catalog aml\_labels: job phát hiện chỉ đọc silver trở đi.

## Silver: lõi giống hệt và bảng mở rộng

Ba bảng lõi (`transaction`, `account`, `account_edge_daily`) có schema giống hệt ở `aml_amlgentex.silver` và `aml_ibm.silver`, sinh từ cùng một contract ODCS. Bảng `_ext` thuộc riêng từng nguồn và nối với lõi bằng `txn_id` hoặc `account_key`.

### Lõi: `transaction`

**Grain:** một dòng là một giao dịch. Partition theo `business_date`, Z-order theo `shard_id` và `from_account_key`.

| Cột | Kiểu | Ràng buộc | AMLGentex lấy từ | IBM lấy từ |
| --- | --- | --- | --- | --- |
| `txn_id` | STRING | Khoá chính | Hash của shard, step, nameOrig, nameDest, amount, số thứ tự dòng | Hash của Timestamp, hai tài khoản, Amount Paid, số thứ tự dòng |
| `business_date` | DATE | NOT NULL | base\_date + step | Ngày của Timestamp |
| `txn_ts` | TIMESTAMP | NOT NULL | business\_date 00:00 | Timestamp |
| `ts_granularity` | STRING | `DAY` hoặc `MINUTE` | `DAY` | `MINUTE` |
| `shard_id` | STRING | NOT NULL | shard (`s00`, ...) | `0` |
| `source_partition` | STRING | NOT NULL | shard dạng chuỗi | variant, ví dụ `HI-Large` |
| `from_account_key` | STRING | NULL khi bên gửi nằm ngoài hệ thống | nameOrig, bankOrig | From Bank, from\_account\_raw |
| `to_account_key` | STRING | NULL khi bên nhận nằm ngoài hệ thống | nameDest, bankDest | To Bank, to\_account\_raw |
| `from_bank`, `to_bank` | STRING |  | bankOrig, bankDest | From Bank, To Bank |
| `is_external` | BOOLEAN | NOT NULL | true với dòng thu nhập ("source") và chi tiêu ("sink") | false |
| `is_cross_bank` | BOOLEAN | NOT NULL | from\_bank ≠ to\_bank, cả hai trong hệ thống | From Bank ≠ To Bank |
| `is_self_transfer` | BOOLEAN | NOT NULL | hai đầu cùng một tài khoản | như bên trái; luôn true với Reinvestment |
| `amount` | DECIMAL(20,4) | > 0 | amount | Amount Paid |
| `currency` | STRING |  | Hằng số của bộ sinh | Payment Currency |
| `amount_base` | DECIMAL(20,4) | > 0 | Bằng amount | Amount Paid × tỷ giá trong `shared.fx_rate` |
| `payment_type` | STRING | CHECK trong danh mục bên dưới | Ánh xạ từ type và source/sink | Ánh xạ từ Payment Format |
| `payment_type_raw` | STRING |  | type | Payment Format |

Danh mục `payment_type`: TRANSFER, CASH\_IN, CASH\_OUT, CARD, CHEQUE, ACH, WIRE, CRYPTO, REINVESTMENT, INCOME, SPENDING, OPENING\_BALANCE, OTHER.

Bên ngoài hệ thống để `account_key` là NULL, không dùng một mã giả như "sink". Nếu dùng mã giả, hàng trăm triệu dòng chi tiêu dồn về cùng một khoá và gây lệch dữ liệu nặng khi group hay join theo tài khoản.

### Lõi: `account`

Mỗi dòng là một tài khoản trong hệ thống. Cập nhật hằng ngày bằng MERGE.

| Cột | Kiểu | AMLGentex | IBM |
| --- | --- | --- | --- |
| `account_key` | STRING, khoá chính | từ ACCOUNT\_ID | từ bank + số tài khoản |
| `shard_id`, `bank`, `account_id_raw` | STRING, STRING, STRING |  |  |
| `source_partition` | STRING, NOT NULL | shard dạng chuỗi | variant, ví dụ `HI-Large` |
| `customer_key` | STRING, nullable | CUSTOMER\_ID | Entity ID; 670.231 thực thể ở HI-Large. Chỉ duy nhất trong phạm vi một `source_partition` |
| `first_seen_date`, `last_seen_date` | DATE | Ngày giao dịch đầu và cuối | Như bên trái |

### Lõi: `account_edge_daily`

Mỗi dòng là tổng hợp chuyển tiền giữa một cặp tài khoản trong một ngày, chỉ gồm giao dịch có cả hai bên trong hệ thống. Đầu vào của UC4 và feature đồ thị. Khoá: `business_date`, `src_account_key`, `dst_account_key`.

| Cột | Kiểu |
| --- | --- |
| `business_date` | DATE |
| `src_account_key`, `dst_account_key` | STRING |
| `n_tx` | INT |
| `amount_base_sum` | DECIMAL(20,4) |
| `first_ts`, `last_ts` | TIMESTAMP |
| `is_cross_bank` | BOOLEAN |

### Mở rộng: `aml_amlgentex.silver.transaction_ext`

**Grain:** một dòng là một giao dịch, quan hệ 1–1 với `transaction` theo `txn_id`. Partition theo `business_date` như bảng lõi.

| Cột | Kiểu | Nguồn |
| --- | --- | --- |
| `txn_id`, `business_date`, `shard_id` |  | Khoá nối |
| `from_balance_before`, `from_balance_after` | DECIMAL(20,4) | oldbalanceOrig, newbalanceOrig |
| `to_balance_before`, `to_balance_after` | DECIMAL(20,4) | oldbalanceDest, newbalanceDest |
| `from_days_in_bank`, `to_days_in_bank` | INT | daysInBankOrig, daysInBankDest |
| `from_phone_changes`, `to_phone_changes` | INT | phoneChangesOrig, phoneChangesDest |
| `flow_kind` | STRING | TRANSFER, CASH, INCOME, SPENDING, OPENING\_BALANCE |

Quy tắc góc nhìn ngân hàng: khi tính feature cho một tài khoản, chỉ được dùng các cột **phía tài khoản đó** (`from_*` cho giao dịch ra, `to_*` cho giao dịch vào). Cột phía đối tác tồn tại để mỗi giao dịch chỉ lưu một lần, không phải để dùng.

### Mở rộng: `aml_amlgentex.silver.account_ext`

Khoá `account_key`, quan hệ 1–1 với `account`.

| Cột | Kiểu | Nguồn |
| --- | --- | --- |
| `account_key` | STRING |  |
| `age` | INT | AGE |
| `salary` | DECIMAL(20,4) | SALARY |
| `init_balance` | DECIMAL(20,4) | INIT\_BALANCE |
| `city` | STRING | CITY |
| `customer_name` | STRING | customer\_name\_seed |

### Mở rộng: `aml_ibm.silver.transaction_ext`

Khoá `txn_id`, quan hệ 1–1 với `transaction`.

| Cột | Kiểu | Nguồn |
| --- | --- | --- |
| `txn_id`, `business_date` |  | Khoá nối |
| `amount_received` | DECIMAL(20,4) | Amount Received |
| `receiving_currency` | STRING | Receiving Currency |
| `is_fx` | BOOLEAN | Payment Currency ≠ Receiving Currency |

### Mở rộng: `aml_ibm.silver.account_ext`

Khoá `account_key`, quan hệ 1–1 với `account`. Đọc từ `HI-Large_accounts.csv`.

| Cột | Kiểu | Nguồn |
| --- | --- | --- |
| `account_key` | STRING, khoá chính | Khoá nối |
| `entity_name` | STRING | Entity Name |
| `entity_type` | STRING, CHECK | tách từ Entity Name |

`entity_type` nhận bảy giá trị, sáu trong đó có thật trong file: `PARTNERSHIP` (34,8%), `CORPORATION` (33,1%), `SOLE_PROPRIETORSHIP` (31,5%), rồi ba loại hiếm `DIRECT` (0,25%), `COUNTRY` (0,18%) và `INDIVIDUAL` (0,15%), cộng `OTHER` dự phòng. `INDIVIDUAL` là thể nhân duy nhất, ba loại đầu đều là pháp nhân. Đây là thứ gần KYC nhất mà IBM có — không phải tuổi và thu nhập như AMLGentex, nhưng đủ để chấm điểm theo loại hình khách hàng. Hai bản `account_ext` của hai nguồn khác cột nhau hoàn toàn, nên đúng như `transaction_ext`: code dùng chung không được đọc chúng, job nào cần thì join tường minh.

### `aml_ibm.silver.bank`

Khoá `(variant, bank_id)`, grain một ngân hàng. HI-Large có **122.333 ngân hàng** nhưng chỉ **80.180 tên khác nhau** — nhiều ngân hàng trùng tên, nên tên không định danh được ngân hàng, phải dùng `bank_id`. Đây là bảng lõi riêng của IBM chứ không phải bảng mở rộng, vì grain của nó là ngân hàng, không phải tài khoản.

| Cột | Kiểu | Nguồn |
| --- | --- | --- |
| `variant` | STRING, khoá chính | biến thể đang nạp |
| `bank_id` | STRING, khoá chính | Bank ID |
| `bank_name` | STRING | Bank Name |
| `bank_country` | STRING, nullable | tách từ Bank Name |
| `bank_country_source` | STRING, CHECK | `EXPLICIT` / `INFERRED_US` / `NONE` |
| `bank_category` | STRING, CHECK | `BANK` / `CRYPTO_EXCHANGE` |

Độ phủ đo trên file thật, tính theo **số tài khoản** chứ không theo số tên:

| Nhóm | Tài khoản | Tỷ lệ | `bank_country_source` |
| --- | ---: | ---: | --- |
| Tên mang tên một trong 31 quốc gia (`Portugal Bank #500`, `China Bank #561`) | 5.725.440 | 59,9% | `EXPLICIT` |
| Tên kiểu Mỹ (`Savings Bank of Seattle`, `Acme Federal Bank`, `Bank of Butte`) | 3.620.585 | 37,8% | `INFERRED_US` |
| `Crytpo Bank` | 220.335 | 2,3% | `NONE`, `bank_category = CRYPTO_EXCHANGE` |

Cột `bank_country_source` tồn tại chính vì nhóm thứ hai: gán `US` cho `Savings Bank of Seattle` là **suy luận từ cách đặt tên**, không phải dữ liệu khai báo. Tầng dưới tự chọn mức tin cậy — chỉ `EXPLICIT` thì phủ 59,9%, thêm `INFERRED_US` thì phủ 97,7%.

Hai lỗi chính tả trong dữ liệu gốc phải khớp đúng từng chữ: **`Crytpo`** (không phải Crypto) và **`Tuscon`** (không phải Tucson).

Một lưu ý quan trọng cho rule R4: 31 quốc gia xuất hiện ở đây gần như toàn nền kinh tế lớn — China, Germany, France, Italy, Spain, Canada, Israel, India, Australia, UK, Switzerland, Japan, Russia, Brazil, Mexico, Saudi Arabia, Netherlands, Belgium, Portugal, Greece, Austria, Finland, Ireland, Slovakia, Lithuania, Croatia, Estonia, Latvia, Slovenia, Cyprus, Luxembourg. Không có nước nào thuộc danh sách đen FATF. Nên R4 hiểu theo nghĩa địa lý sẽ gần như không bắn alert nào, và nhánh `CRYPTO_EXCHANGE` mới là tín hiệu thật sự có trong dữ liệu này.

## Labels: đáp án, phân quyền riêng

Catalog `aml_labels` chỉ cấp quyền đọc cho ba loại job: mô phỏng điều tra viên (UC5), đo lường và tinh chỉnh (UC6), dựng tập train. Job UC1–UC4, job tính feature và job chấm điểm UC5 chạy bằng tài khoản không có `USE CATALOG` trên catalog này, nên chúng không nhìn thấy đáp án của bất kỳ nguồn nào.

| Bảng | Khoá | Cột | AMLGentex | IBM |
| --- | --- | --- | --- | --- |
| `txn_label` | `txn_id` | business\_date, is\_sar, typology, pattern\_id, label\_semantics | is\_sar, patternID; typology ánh xạ từ modelType 1–8; label\_semantics = `IN_PATTERN` | Is Laundering; typology và pattern\_id từ file pattern, `UNKNOWN` nếu giao dịch không thuộc vụ nào; label\_semantics = `TRANSITIVE` |
| `laundering_pattern` | `pattern_id`, `account_key` | pattern\_type, is\_main, phase, first\_date, last\_date | alert\_models: có is\_main và phase | File pattern: is\_main, phase để NULL |
| `normal_pattern` | `pattern_id`, `account_key` | pattern\_type, is\_main | normal\_models (hành vi hợp pháp: trả lương, định kỳ…) | Không có |
| `account_label_daily` | `account_key`, `business_date` | is\_sar\_day, typologies (ARRAY), n\_sar\_tx | Dựng từ txn\_label | Dựng từ txn\_label |
| `screening_truth` | `account_key` | planted\_entity\_id, planted\_snapshot\_date, perturbation\_type | Tên đã cấy từ OpenSanctions (`customer_name_seed`) | Tên đã cấy ở cấp thực thể (`entity_name_seed`); mọi tài khoản của thực thể đó có một dòng |

Cột `label_semantics` ghi rõ nhãn IBM có tính bắc cầu, để mọi báo cáo ở UC6 hiển thị kèm định nghĩa nhãn và không ai so precision của hai nguồn như thể cùng một thước đo.

`account_label_daily` là nhãn dùng khi train mô hình cấp tài khoản-ngày, join với feature theo `(account_key, business_date)`.

## Feature store: schema `features`

Feature store áp dụng cùng nguyên tắc lõi và mở rộng: bảng lõi chỉ tính từ silver lõi và có ở cả hai nguồn; bảng có hậu tố `_ext` tính từ silver `_ext` và chỉ AMLGentex có. Grain chung là `account_key` × `business_date`; chỉ lưu dòng của tài khoản có giao dịch trong 30 ngày gần nhất, dòng vắng mặt hiểu là bằng 0. Mọi bảng có thêm cột `feature_version`.

### Bảng trung gian

| Bảng | Loại | Khoá | Cột | Nguồn |
| --- | --- | --- | --- | --- |
| `account_daily_agg` | Lõi | account\_key, business\_date | n\_in, n\_out, amt\_in, amt\_out, n\_cash\_in, n\_cash\_out, amt\_cash\_in, amt\_cash\_out, n\_cross\_bank\_in, n\_cross\_bank\_out, n\_cpty\_in, n\_cpty\_out, n\_new\_cpty\_in, n\_new\_cpty\_out | Cả hai |
| `account_daily_agg_ext` | Mở rộng | account\_key, business\_date | balance\_open, balance\_close, balance\_min, amt\_income, amt\_spending, days\_in\_bank, phone\_changes | AMLGentex |
| `account_counterparty_daily` | Lõi, không lưu (đọc từ `silver.account_edge_daily`) | account\_key, cpty\_account\_key, direction, business\_date | n\_tx, amt\_base | Cả hai |
| `account_counterparty` | Lõi, chỉ ghi thêm | account\_key, cpty\_account\_key, direction | first\_date | Cả hai |

`account_counterparty` chỉ ghi ngày lần đầu gặp mỗi cặp (`first_date`, mỗi ngày một phân vùng, chạy lại ngày đó thì thay đúng phân vùng đó, không bao giờ cập nhật) và cho biết đối tác nào là mới: một cặp là mới ở ngày D khi không có dòng nào trước D.

**Đối tác được đọc từ các cạnh (quyết định ngày 23/12/2026).** `account_counterparty_daily` không được lưu. Job features đọc `silver.account_edge_daily` (một dòng cho mỗi cặp tài khoản mỗi ngày, có thời điểm giao dịch đầu và cuối mà UC4 cần) thành một dòng OUT cho bên gửi và một dòng IN cho bên nhận. Lưu thêm một bản sẽ tốn gấp đôi số dòng của các cạnh. Giao dịch tự chuyển cho chính mình và giao dịch có một đầu ở ngoài hệ thống được tính vào các tổng tiền của `account_daily_agg` (`n_*`, `amt_*`) nhưng không tính là đối tác, nên không bao giờ làm một đối tác thành "mới" cho luật R3. MERGE hằng ngày các cột `last_date` và tổng sẽ ghi lại gần hết bảng mỗi ngày, vì các cặp của một ngày nằm rải trong mọi tệp; các cột đó được tính từ `account_edge_daily` khi cần.


### Bảng feature

| Bảng | Loại | Feature chính | Nguồn |
| --- | --- | --- | --- |
| `account_txn_window_daily` | Lõi | Với cửa sổ 1, 7, 30 ngày: n\_in, n\_out, amt\_in, amt\_out, uniq\_cpty\_in, uniq\_cpty\_out, new\_cpty\_in, new\_cpty\_out, pass\_through (amt\_out / amt\_in), cross\_bank\_share, cash\_share; cờ window\_complete\_30d | Cả hai |
| `account_graph_daily` | Lõi | in\_deg\_7d, out\_deg\_7d, two\_hop\_out\_7d, in\_cycle\_7d, n\_pattern\_hits\_7d | Cả hai |
| `account_profile_daily_ext` | Mở rộng | age, salary, init\_balance, days\_in\_bank, phone\_changes\_30d, avg\_balance\_30d, min\_balance\_7d, balance\_after\_ratio\_1d (số dư cuối ngày / tiền vào), spend\_income\_ratio\_30d | AMLGentex |
| `account_profile` | Mở rộng | age, salary, init\_balance: chép từ bronze, không có tên, để UC1 đọc (01/01/2027) | AMLGentex |
| `alert_features` | Lõi | Khoá alert\_id. account\_key, business\_date, rule\_id, n\_rules\_distinct\_7d, n\_typology\_rules\_7d, amount\_total, risk\_tier (NULL với IBM) | Cả hai |
| `feature_stats_daily` | Lõi | Khoá feature\_name, business\_date. n\_rows, null\_rate, mean, p01, p50, p99, histogram (ARRAY), feature\_version | Cả hai |

Khi train, feature của tài khoản tại ngày alert được join vào `alert_features` theo `(account_key, business_date)`. `alert_features` không chép lại feature tài khoản, để mỗi feature chỉ được tính và lưu một lần.

`n_typology_rules_7d` là số nhóm rule khác nhau đã bắt tài khoản, tính từ `rule_id`, không tính từ nhãn typology, để không rò rỉ nhãn.

## Gold: schema `gold`

Gold chia ba nhóm: kết quả phát hiện (UC1–UC4), case (UC5) và đo lường (UC6). Bảng phát hiện và đo lường có ở cả hai nguồn; risk, screening và case chỉ AMLGentex có.

### Kết quả phát hiện

| Bảng | UC | Khoá | Cột | Nguồn |
| --- | --- | --- | --- | --- |
| `customer_risk_daily` | UC1 | account\_key, business\_date | score\_profile, score\_channel, score\_behavior, risk\_score, risk\_tier (LOW, MEDIUM, HIGH), scorecard\_version | AMLGentex |
| `screening_hit` | UC2 | hit\_id | business\_date, account\_key, entity\_id, name\_matched, match\_score, list\_snapshot\_date, status (PENDING, CONFIRMED, DISMISSED) | Cả hai |
| `alert_raw` | UC2, UC3, UC4 | alert\_id | business\_date, account\_key, detector (SCREENING, RULE, GRAPH, ML), rule\_id, rule\_version, variant, observed\_value (MAP), threshold (MAP), txn\_ids (ARRAY), is\_shadow | Cả hai |
| `graph_pattern_hit` | UC4 | hit\_id | business\_date, pattern\_type (CYCLE, SCATTER\_GATHER), pattern\_version, account\_key, account\_keys (ARRAY), first\_day, amount\_sent, amount\_arrived, txn\_ids (ARRAY), is\_shadow | AMLGentex, IBM sau |

`alert_raw` không sửa từng dòng: chạy lại một kỳ thì thay các alert của bộ phát hiện đó trong kỳ, và mã alert suy ra từ rule, phiên bản, tài khoản và ngày nên không đổi (30/12/2026); alert của đồ thị mang mã của dòng tương ứng trong `graph_pattern_hit`. Các cạnh của pattern không lưu riêng: `txn_ids` trỏ tới giao dịch, nơi có đủ người gửi, người nhận, số tiền và thời gian. Mỗi alert giữ đủ rule, phiên bản, variant, giá trị đo được, ngưỡng và danh sách giao dịch, đủ để giải trình mà không phải chạy lại. Alert của phiên bản rule đang chạy shadow có `is_shadow = true` và không được UC5 đọc.

### Case (UC5, chỉ AMLGentex)

| Bảng | Khoá | Cột |
| --- | --- | --- |
| `aml_case` | case\_id | opened\_date, account\_keys (ARRAY), n\_alerts, rule\_score, ml\_score, model\_version, priority\_rank, status (NEW, IN\_REVIEW, CLOSED, STR\_FILED), sla\_due\_date |
| `case_alert` | case\_id, alert\_id | Bảng nối: một case gồm nhiều alert |
| `case_decision` | case\_id | decision (STR\_FILED, CLOSED\_NO\_ACTION), reason, decided\_at, decided\_by, decision\_source (SIMULATOR hoặc HUMAN) |

Hàng đợi điều tra chạy trên Postgres (`ops.case`, `ops.case_event` lưu mọi lần đổi trạng thái). Gold đẩy case mới sang Postgres mỗi ngày; quyết định từ Postgres được nạp ngược vào `case_decision`.

### Đo lường (UC6)

| Bảng | Khoá | Cột | Nguồn |
| --- | --- | --- | --- |
| `rule_performance` | rule\_id, rule\_version, period\_start, period\_end, level (IBM thêm variant) | level (ALERT, TXN, ACCOUNT), n\_alerts, tp, fp, n\_true, n\_population, precision, recall, base\_rate, unique\_tp | Cả hai |
| `typology_coverage` | period\_start, period\_end, typology (IBM thêm variant) | n\_true, n\_detected, recall, detected\_by (MAP rule\_id → số vụ) | Cả hai |
| `threshold_experiment` | experiment\_id, split, rule\_id, param\_set\_id | params (MAP), eval\_start, eval\_end, is\_in\_use, is\_suggested, n\_alerts, alerts\_per\_day, tp, precision, recall, n\_cases\_found, n\_cases, case\_recall, n\_cases\_only\_it | AMLGentex |
| `fp_by_normal_pattern` | rule\_id, rule\_version, period\_start, period\_end, normal\_pattern\_type | n\_fp, share\_of\_fp, share\_of\_accounts | AMLGentex |
| `screening_performance` | business\_date, perturbation\_type | n\_true, n\_match, n\_review, n\_missed, recall\_match, recall\_any, n\_accounts\_match, precision\_match | Cả hai |
| `model_monitoring` | model\_name, model\_version, business\_date | n\_scored, psi\_score, top\_drift\_features (ARRAY), precision\_at\_k (điền khi nhãn đã về) | Cả hai |

`fp_by_normal_pattern` là phân tích riêng của AMLGentex: alert sai rơi vào loại hành vi hợp pháp nào (trả lương, định kỳ…), dựa trên `aml_labels.amlgentex.normal_pattern`.

## Shared, ML và analysis

### `aml_shared`: cấu hình và dữ liệu tham chiếu

| Bảng | Khoá | Cột | Dùng bởi |
| --- | --- | --- | --- |
| `source_registry` | source\_system | schema\_prefix, ts\_granularity, has\_balance, has\_kyc, label\_semantics, base\_currency, enabled | Hàm `tbl()`, kiểm tra tương thích, DAG sinh theo nguồn |
| `rule_definition` | rule\_id | name, target\_typology, variants (ARRAY), required\_tables (ARRAY), required\_columns (ARRAY) | Kiểm tra trước khi UC3 chạy |
| `rule_config` | rule\_id, source\_system, version | variant, enabled, params (JSON), status (PROPOSED, SHADOW, ACTIVE, RETIRED), valid\_from, valid\_to, approved\_by, approved\_at, evidence\_experiment\_id, reason | UC3 đọc; UC6 ghi phiên bản mới |
| `feature_registry` | feature\_name, version | table\_name, entity, window\_days, sources (ARRAY), description | Dựng tập train, chọn feature chung cho chéo miền |
| `fx_rate` | currency, valid\_from | base\_currency, rate | Chuyển IBM sang `amount_base` |
| `opensanctions_raw` | entity\_id, snapshot\_date | Bản tải nguyên trạng của OpenSanctions | Nạp định kỳ |
| `watchlist_entity` | entity\_id, snapshot\_date | entity\_type, name, name\_norm, aliases (ARRAY), countries (ARRAY), topics (ARRAY: sanction, pep…) | UC2 |
| `ingest_watermark` | source\_object, target\_table | watermark\_column, watermark\_value, last\_run\_id, rows\_loaded, updated\_at | Trích xuất tăng dần case\_mgmt từ Postgres sang gold; mốc chỉ đẩy lên sau khi MERGE thành công |
| `cross_domain_eval` | model\_name, train\_source, test\_source, feature\_set | eval\_start, eval\_end, pr\_auc, k, precision\_at\_k, mlflow\_run\_id | UC6, ma trận 2×2 |

`rule_config` chỉ có một phiên bản `ACTIVE` cho mỗi cặp `(rule_id, source_system)` tại một ngày. UC3 ngày D đọc phiên bản có `valid_from ≤ D` và (`valid_to` là NULL hoặc `≥ D`), cộng với các phiên bản `SHADOW` đang trong giai đoạn chạy thử.

### Schema `ml`: tập dữ liệu train cố định

| Bảng | Khoá | Cột |
| --- | --- | --- |
| `trainset_manifest` | trainset\_name | model\_name, source\_system, feature\_set, feature\_versions (MAP), label\_table, train/val/test date ranges, gap\_days, input\_table\_versions (MAP tên bảng → phiên bản Delta), created\_at |
| `trainset_<model>_<version>` | account\_key, business\_date (hoặc alert\_id) | split (TRAIN, VAL, TEST), label, sample\_weight, các cột feature theo manifest |

Mỗi lần train ghi `trainset_name` vào MLflow. Nhờ `input_table_versions`, luôn dựng lại được đúng tập train của bất kỳ mô hình nào bằng Delta time travel.

Model Registry trong MLflow: mô hình `aml_alert_rank` (M1) với alias `champion` và `challenger`. M2, M3, M4 chỉ lưu dưới dạng run.

### `aml_analysis`: view hợp nguồn và kết quả chất lượng

View `UNION ALL` giữa hai nguồn, có cột `source_system`: `rule_performance`, `typology_coverage`, `model_monitoring`, `alert_volume_daily`. Chỉ dashboard và phân tích đọc schema này; job xử lý không bao giờ đọc từ đây.

Schema `dq` (thêm ngày 10/12/2026, thiết kế ở tài liệu 08, mục 8):

| Bảng | Khoá | Partition | Cột |
| --- | --- | --- | --- |
| `dq_result` | table\_name, business\_date, run\_id, rule\_id | (không: mỗi lần chạy chỉ thêm vài dòng, nên phân vùng theo ngày đã sinh hàng nghìn tệp 5 KB; thay bằng auto compaction, tài liệu 08 mục 3.4) | source\_system, contract\_id, contract\_version, check\_type, engine (`gx`, `aml`), level (`BLOCK`, `WARN`), success, observed\_value, expected, unexpected\_count, published, checked\_at |
| `dq_quarantine_<table>` | (không) | business\_date | Mọi cột của bảng gốc, cộng run\_id, failed\_rule\_ids (ARRAY), quarantined\_at |

`dq_result` ghi một dòng cho mỗi quy tắc của contract ODCS ở mỗi lần chạy, kể cả khi đạt; job ghi bảng này rồi mới quyết định có ghi partition hay không (cột `published`). `dq_quarantine_<table>` chỉ tạo cho bảng nào bật quarantine trong contract; mặc định không bật.

## Kho vận hành trên Postgres (ngoài lakehouse)

Hai schema nằm trên Postgres chứ không trên Delta, vì cần giao dịch, row-level security và bốn mắt. Chúng không có trong file ERD lakehouse; định nghĩa đầy đủ nằm ở tài liệu gốc.

| Schema | Bảng | Định nghĩa | Nối với lakehouse |
| --- | --- | --- | --- |
| `case_mgmt` | `aml_case` (và bảng liên quan) | Tài liệu 06, mục 7.3 | UC5 đẩy case mới sang; quyết định chép ngược về `gold.aml_case`, `case_decision` qua `aml_shared.config.ingest_watermark` |
| `model_gov` | `model_version` (và view `v_revalidation_overdue`) | Tài liệu 07, mục 4 | `artifact_sha256` và `report_uri` trỏ sang MLflow và bucket `aml-evidence`; `gold.model_monitoring` vẫn ở lakehouse |

## Ràng buộc và kiểm tra

Phương án B đổi rủi ro trộn nhầm dữ liệu lấy rủi ro hai nguồn lệch schema, nên các kiểm tra dưới đây là bắt buộc, không phải tuỳ chọn.

| Kiểm tra | Chạy khi nào | Thất bại thì |
| --- | --- | --- |
| Schema bảng thật trong UC khớp contract ODCS (tên cột, kiểu, thứ tự); hai nguồn giống hệt vì dùng chung một contract | CI và bước đầu mỗi DAG | Dừng DAG |
| Mọi dòng `_ext` có dòng lõi tương ứng (join 1–1 theo khoá) | Sau khi ghi silver | Dừng, không ghi partition |
| `source_system` của mọi dòng đúng với schema chứa nó | Sau mỗi job | Dừng |
| Rule bật cho một nguồn có đủ `required_tables`, `required_columns` (tra `source_registry`, `rule_definition`) | Trước UC3 | Dừng, báo rõ rule và cột thiếu |
| Không có hai phiên bản `ACTIVE` chồng ngày hiệu lực cho cùng `(rule_id, source_system)` | Khi ghi `rule_config` | Từ chối ghi |
| Khoá chính không trùng, cột NOT NULL không null, `amount > 0`, `payment_type` trong danh mục | Quality gate (Great Expectations) trước khi ghi silver | Không ghi partition, giữ bản cũ; chỉ tách dòng lỗi sang quarantine nếu contract bật (tài liệu 08) |
| Feature chỉ dùng cột phía tài khoản đang tính | Unit test cho từng hàm feature | CI thất bại |
| Service account của job phát hiện không đọc được `catalog aml_labels`, `bronze của catalog nguồn` | Test phân quyền trong CI | CI thất bại |

### Nguồn định nghĩa schema: contract ODCS (chốt ngày 10/12/2026)

Mỗi bảng được định nghĩa **đúng một lần**, trong một file contract theo chuẩn ODCS v3 (Open Data Contract Standard) ở repo `aml-app`. Mọi thứ khác đều sinh ra từ contract, không ai viết tay:

| Sinh ra | Từ phần nào của contract | Dùng ở đâu |
| --- | --- | --- |
| DDL Unity Catalog (`CREATE TABLE`, `PARTITIONED BY`, PK, `CHECK`) | `schema[].properties` (tên, `physicalType`, `required`, `primaryKey`, `partitioned`), quy tắc `quality` dạng miền giá trị | Job tạo bảng |
| `TableSpec` trong Python (đối tượng chạy, không phải file nguồn) | Như trên, cộng `customProperties` (`kind`, `catalogs`, `extends`, `join_key`, `zorder_by`) | Code job: tên cột, partition, Z-order |
| Suite GX | `quality` và các trường `required`, `unique`, `primaryKey` | Cổng chất lượng (tài liệu 08, mục 8.3) |
| Metadata DataHub | `team`, `description`, `classification`, `domain` | `metadata_sync` |
| File ERD Postgres, file Excel | Toàn bộ | Tài liệu, tra cứu |

**Bảng lõi dùng chung cho hai nguồn có một contract duy nhất.** Contract `silver/transaction.odcs.yaml` khai báo `customProperties: catalogs: [aml_amlgentex, aml_ibm]`, nên DDL của hai catalog sinh từ cùng một file và giống hệt nhau theo cách dựng, không cần kiểm tra so sánh hai catalog. Bảng `_ext` có contract riêng cho từng nguồn (`silver/transaction_ext.amlgentex.odcs.yaml`), với `kind: ext`, `extends: transaction`, `join_key: [txn_id]`.

Một số thông tin ODCS không có trường riêng nên đặt trong `customProperties`: `kind` (core, ext), `catalogs`, `extends`, `join_key`, `zorder_by`. Khoá ngoại dùng trường `relationships` có từ ODCS v3.1; tôi chưa đối chiếu cú pháp cụ thể của trường này, cần kiểm khi viết bộ sinh.

Phần định nghĩa trong code chỉ còn hàm `tbl()` và việc nạp contract:

```python
# aml/schema.py
SPECS = load_contracts("contracts/")        # đọc mọi *.odcs.yaml, trả về dict tên bảng -> TableSpec

def tbl(source: str, layer: str, name: str) -> str:
    prefix = SOURCE_REGISTRY[source].catalog_prefix     # "amlgentex" | "ibm"
    if layer == "labels":                               # nhãn ở catalog riêng
        return f"aml_labels.{prefix}.{name}"
    return f"aml_{prefix}.{layer}.{name}"
```

Job tạo bảng duyệt mọi contract: contract có `catalogs` gồm cả hai nguồn thì tạo bảng ở cả hai catalog, contract `_ext` chỉ tạo ở catalog của nó. CI kiểm thêm một chiều ngược lại: DDL thật trong UC phải khớp contract (tài liệu 08, mục 8.2).

**Chuyển đổi.** Hiện file SQL và Excel vẫn sinh từ bộ định nghĩa Python (`gen_sql.py`). Bước đầu tiên khi triển khai là một script chuyển một lần bộ định nghĩa đó thành các file `.odcs.yaml`, rồi đổi bộ sinh SQL và Excel sang đọc contract. Sau bước này `gen_sql.py` bị xoá, để không còn hai nguồn.

## File đi kèm

Bốn file được sinh từ cùng một định nghĩa model, nên luôn khớp nhau. Hiện định nghĩa đó là `gen_sql.py`; sau bước chuyển đổi ở mục trên, nó là các contract ODCS.

| File | Nội dung | Dùng để |
| --- | --- | --- |
| `AML_data_model_VI.xlsx` | 5 sheet: Đọc trước, Catalog & schema, Bảng & grain (61 bảng), Từ điển cột (531 dòng, phủ đủ mọi cột của cả 61 bảng), Schema nguồn (54 cột gốc) | Tra cứu, chia sẻ, bổ sung mô tả |
| `AML_data_model_EN.xlsx` | Bản tiếng Anh, cùng 4 sheet và cùng nội dung; hai file sinh ra từ một nguồn duy nhất nên không lệch nhau | Chia sẻ với người không đọc tiếng Việt |
| `aml_erd_postgres.sql` | 55 bảng dạng PostgreSQL, kèm `PRIMARY KEY`, `FOREIGN KEY`, `COMMENT ON TABLE` và `COMMENT ON COLUMN` | Import để sinh ERD |
| `aml_unity_catalog_ddl.sql` | Cùng 55 bảng dạng Databricks SQL: `USING DELTA`, `PARTITIONED BY`, `COMMENT`, PK/FK thông tin, `CHECK` qua `ALTER TABLE` | Tạo bảng thật trên Unity Catalog |

### Sinh ERD từ file PostgreSQL

- **dbdiagram.io:** Import → PostgreSQL → dán nội dung file. Tự vẽ quan hệ từ các khoá ngoại.
- **DBeaver:** tạo một database PostgreSQL rỗng, chạy file, rồi mở tab ER Diagram của schema.
- **SchemaSpy, pgModeler, Azure Data Studio** đều đọc được file này.

File ERD trải một catalog nguồn thành các schema `silver`, `features`, `gold`, `ml`, cộng `bronze_amlgentex`, `bronze_ibm`, `labels`, `shared`, `analysis`. Catalog nguồn còn lại có cùng hình dạng, trừ các bảng có hậu tố `_amlgentex`. Riêng `labels` ở file ERD là một schema phẳng cho dễ vẽ; trên Unity Catalog các bảng nhãn nằm ở catalog riêng `aml_labels` với schema là tên nguồn. Bốn cột kiểm soát được lược bỏ trong file ERD cho dễ nhìn, nhưng có đủ trong file Unity Catalog.

### Chạy file Unity Catalog

File dùng biến `${src}`. Chạy hai lượt, thay bằng `amlgentex` rồi `ibm`:

```bash
sed 's/\${src}/amlgentex/g' aml_unity_catalog_ddl.sql > ddl_amlgentex.sql
sed 's/\${src}/ibm/g'       aml_unity_catalog_ddl.sql > ddl_ibm.sql
```

Không cần bỏ câu lệnh nào bằng tay. Bảng chỉ tồn tại ở một nguồn đã tự ghi thẳng catalog của nó trong DDL (`customer_risk_daily`, `aml_case`, `case_alert`, `case_decision`, `fp_by_normal_pattern` của UC1 và UC5, nhãn `normal_pattern`, cùng các bảng đuôi `_ext`), nên chạy file với `src=ibm` không sinh ra bảng rỗng nào. Các câu lệnh `aml_shared` và `aml_analysis` cũng ghi thẳng catalog nên chạy hai lượt vẫn an toàn nhờ `IF NOT EXISTS`.

55 định nghĩa bảng trong model nở ra thành **77 bảng vật lý**, vì bảng dùng chung schema được tạo một bản ở mỗi catalog nguồn: 33 bảng chỉ tồn tại một bản (bronze đã gắn nguồn trong tên, bảng `_ext`, 5 bảng gold của UC1 và UC5, nhãn `normal_pattern`, cùng `aml_shared` và `aml_analysis`), 22 bảng còn lại nhân đôi. Lưu ý đây là nhân đôi **đối tượng bảng**, không phải nhân đôi dữ liệu: mỗi bảng chỉ giữ dữ liệu của nguồn nó, tổng dung lượng vẫn đúng bằng dữ liệu hai nguồn cộng lại.

Khi dựng thật, đừng chạy file này bằng tay: nó là bản tham chiếu. Job tạo bảng sinh DDL từ contract ODCS, như mô tả ở mục "Nguồn định nghĩa schema", để contract và schema trong catalog không bao giờ lệch nhau.
