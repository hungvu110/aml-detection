# Engine truy vấn SQL cho người dùng: Spark qua Kyuubi

Trạng thái: **chủ dự án đã duyệt ngày 31/12/2026** (bản thứ hai, các quyết định D1 đến D4 theo đúng khuyến nghị). Đã chạy trên cụm từ ngày 31/12/2026; mục 5 mô tả đúng bản đã xây. Cách kết nối: `deploy/values/sql-engine/README.md`. Bản đầu khuyên dùng Trino; mục 3.3 ghi bản đó sai ở đâu.

## 1. Khuyến nghị

Chủ dự án muốn một engine làm việc **trực tiếp với Unity Catalog (UC) và các bảng Delta của ta**. Đó là **Spark**, được **Kyuubi** đưa ra cho người dùng qua JDBC.

- Spark đọc Delta qua UC bằng chính connector mà các job đang dùng. Không cần danh sách bảng thứ hai, không sao chép, không chuyển đổi.
- Mỗi kết nối mang token UC của đúng người đó, nên UC hỏi OPA cho đúng người đó. Quyền trong Access Console được áp dụng nguyên vẹn.
- Kyuubi dùng cùng giao thức với Spark Thrift Server (JDBC `hive2`), và tự tắt engine khi không ai dùng.

Điều này mới được đọc từ mã nguồn, chưa chạy thử. Bước 0 sẽ thử trước khi xây bất cứ thứ gì.

## 2. Engine phải làm được gì

| # | Yêu cầu |
|---|---|
| N1 | Tìm bảng trong Unity Catalog và đọc dưới dạng Delta, không qua lớp trung gian nào |
| N2 | Biết ai đang hỏi, và áp đúng quyền của Access Console |
| N3 | Chạy được trên laptop này, tốt nhất là cùng lúc với một job Spark (khi đó còn khoảng 3,7 GiB có thể đặt trước) |
| N4 | Dùng được từ DBeaver và Python |
| N5 | Triển khai qua Helm, CI và Argo CD |

## 3. So sánh

### 3.1 Trino có làm được không?

Trino đọc **bảng Delta** tốt, và làm việc được với **các Iceberg REST catalog**, kể cả của UC. Điều nó không làm được là cả hai cùng lúc: đọc một bảng *Delta* *thông qua UC*.

| Cách | Kết quả |
|---|---|
| Connector Delta của Trino với UC | Không được. Connector này có ba loại metastore: Thrift (Hive), Glue và dạng file [1]. Phần nối với Unity Catalog của Databricks đã bị gỡ tháng 3/2025 [2] |
| Connector Iceberg của Trino với địa chỉ Iceberg REST của UC | Được với bảng Iceberg và bảng Delta có bật **UniForm** (Delta ghi kèm metadata Iceberg) [3]. Bảng của ta không có UniForm |
| Bật UniForm cho các bảng của ta | Với Delta 3.2 của ta, cần Hive metastore làm catalog và cần column mapping, thứ đã bật thì không tắt được [4]. Mọi bảng và job đều phải đổi |
| Connector Delta của Trino với danh sách bảng riêng | Được, nhưng không qua UC. Đây là bản đầu của kế hoạch này, và nó không đạt N1 |

Nếu bảng của ta là Iceberg thì Trino sẽ là lựa chọn tự nhiên.

### 3.2 Các engine đọc được Delta qua UC

| | Spark + Kyuubi | Spark Thrift Server | ClickHouse | DuckDB | Trino |
|---|---|---|---|---|---|
| Đọc Delta qua UC (N1) | **Có**, đang dùng hằng ngày ở đây | **Có**, như bên trái | Có [5] | Có [6] | Không |
| Chạy được với UC như ta đang cấu hình | **Có** | **Có** | Không: cần UC cấp khóa lưu trữ [5], mà UC của ta cố ý không cấp | Chưa kiểm tra; hướng dẫn của nó cũng dựa vào khóa do UC cấp | – |
| Quyền của từng người (N2) | Mỗi kết nối một token | Mỗi kết nối một token, nhưng người dùng phải tự ghi nó vào địa chỉ kết nối | Một token cho cả database | Mỗi người tự chạy một bản riêng | – |
| Thấy bảng trong cây của DBeaver | Có, với các catalog đang dùng | Không, chỉ thấy catalog có sẵn của Spark | Có | Có | – |
| RAM khi không ai truy vấn | Chỉ có server; engine tự tắt | Luôn giữ cả engine | Luôn bật | Không tốn, chạy ở máy người dùng | – |
| SQL | Giống trong các job | Giống trong các job | Cú pháp riêng | Cú pháp riêng | – |

StarRocks không có trong bảng: tài liệu bản mã nguồn mở của nó chỉ có metastore Hive, Glue và dạng file cho Delta, không có UC.

**Vì sao chọn Kyuubi mà không dùng Spark Thrift Server.** Cả hai đều đạt N1. Kyuubi có sẵn chỗ để gắn phần đăng nhập và token của từng người [7], cho DBeaver thấy các catalog, và trả lại RAM của engine. Tài liệu 06 và 08 vốn đã chọn nó cho vị trí này.

### 3.3 Hai điểm sai của bản đầu

- "Spark Thrift Server đọc mọi thứ bằng một tài khoản chung." Đúng với tầng lưu trữ, không đúng với UC: mỗi kết nối có một phiên Spark riêng, và connector của ta lấy token từ cấu hình của phiên [8].
- "Kyuubi cần mỗi người một engine Spark." Đó chỉ là mặc định. Với mức chia sẻ `SERVER`, một engine phục vụ tất cả, và mỗi kết nối vẫn có phiên riêng [7].

Vì vậy phần mở rộng ở tài liệu 06, mục 6.6, **không** cần cho quyền trên bảng. Nó chỉ cần cho che cột và lọc dòng, mà hiện chưa ai cần: các bảng có tên khách hàng đã đóng với mọi người dùng.

## 4. Điều đã biết và chưa biết

| Sự thật | Kiểm tra bằng cách nào |
|---|---|
| UC từ chối một job Spark không có quyền trên bảng | Đang chạy thật: `svc-detect` bị từ chối ở bronze (tài liệu 08, mục 3.5) |
| Mỗi phiên có token riêng | Đọc mã nguồn Spark 3.5.2 và connector 0.2.0. **Chưa chạy thử** |
| Kyuubi 1.13 chạy với Spark 3.5 | Có cấu hình build cho Spark 3.5. **Chưa chạy với image của ta** |
| RAM của laptop | **Chật**: trong lúc nạp dữ liệu ngày 31/12 còn khoảng 4 GiB |

**Điểm yếu.** Engine giữ một khóa MinIO. UC canh các bảng theo tên, nhưng Spark cũng đọc được file theo đường dẫn, tức là đi vòng qua UC. Hai lớp khóa chặn việc này:

1. Khóa của engine không đọc được bronze, `account_ext` (tên khách hàng) và nhãn. MinIO từ chối, dù câu SQL viết thế nào.
2. Một phần mở rộng Spark nhỏ chỉ chấp nhận đọc bảng của UC. Nó từ chối đường dẫn, lệnh ghi, `ADD JAR` và các hàm gọi Java.

Nếu thiếu lớp thứ hai, MLRO có thể đọc silver bằng đường dẫn.

## 5. Thiết kế

```
DBeaver / Python
     |  tài khoản và mật khẩu Keycloak
     v
Kyuubi server (một pod, luôn chạy)  -- kiểm tra người dùng ở Keycloak, lấy token UC của họ
     |  dựng engine nếu chưa có, mở phiên với token đó (đã niêm phong)
     v
Engine Spark (một pod driver và một pod executor, tự biến mất sau 15 phút không có kết nối)
     |-- "bảng gold.alert_raw?" --> Unity Catalog --> OPA (luật trong Git + quyền của console)
     +-- đọc các file Delta ------> MinIO, tài khoản chỉ đọc svc-sql
```

- **Image:** image Spark của ta (Spark 3.5.2, Delta 3.2.1, connector đã vá) cộng Kyuubi 1.13.0 và ba lớp nhỏ: đăng nhập, token của phiên, và khóa đường đọc.
- **Pod:** ba pod trong namespace `aml`. Server do một chart nhỏ của ta tạo ra: đặt trước 512 MiB, giới hạn 1,25 GiB. Server xin Kubernetes hai pod của engine: driver chiếm 1,5 GiB và executor 1,6 GiB, dùng 2 core. Đây là Spark trên Kubernetes ở chế độ cluster, và cả ba pod dùng chung một image.
- **Vì sao engine không nằm trong pod của server** (chủ dự án chọn ngày 31/12/2026; bản đầu chỉ có một pod): truy vấn dùng quá nhiều RAM chỉ làm chết engine, không làm chết server, và người kết nối sau có engine mới. RAM của engine chỉ bị giữ khi có người kết nối.
- **Giữa các pod:** server và engine nhận ra nhau bằng một khóa lấy từ Secret, và Spark mã hóa những gì các pod của nó gửi cho nhau. Token của người dùng được niêm phong bằng khóa mà chỉ server và driver có. Server ghi địa chỉ của engine trong một ZooKeeper nhỏ của chính nó; pod khác đọc được nhưng không ghi được.
- **Giới hạn:** 2 truy vấn cùng lúc, mỗi truy vấn 10 phút, kết quả tối đa 100.000 dòng.
- **Catalog:** `aml_amlgentex`, `aml_ibm`, `aml_shared`, `aml_analysis`, trùng tên trong UC. Bảng mới thấy được ngay khi `schema_apply` tạo xong.
- **Kiểm toán:** các câu hỏi của UC vốn đã vào trang Decision audit của console, kèm tên người hỏi.

## 6. Các bước

| Bước | Làm gì | Xong khi |
|---|---|---|
| 0 | **Thử nghiệm** bằng container tạm, không đổi gì trên cụm: Kyuubi với image Spark của ta, một UC server kèm OPA, một MinIO, hai người dùng có quyền khác nhau | Trả lời được năm câu hỏi bên dưới |
| 1 | PR 1, ba lớp nhỏ và image, kèm test trong CI | CI xanh |
| 2 | PR 2, danh tính: tài khoản MinIO `svc-sql`, client Keycloak `kyuubi` | Chưa có gì dùng đến |
| 3 | PR 3, chart và Application của Argo CD | Các test T1 đến T9 đạt |
| 4 | PR 4, tài liệu: cách kết nối bằng DBeaver và Python; cập nhật tài liệu 06 và 08 | Tài liệu khớp với cụm |

**Câu hỏi của bước 0**

1. Hai người kết nối cùng lúc có nhận được câu trả lời khác nhau từ UC không? **Câu này quyết định cả kế hoạch.**
2. Khóa đường đọc có chặn được mọi cách đi vòng qua UC mà ta nghĩ ra không?
3. Token UC sống bao lâu, và khi hết hạn thì người dùng thấy gì?
4. Truy vấn đầu tiên phải đợi engine khởi động bao lâu?
5. Server và engine tốn bao nhiêu RAM, khi rảnh và khi truy vấn một ngày giao dịch của IBM?

**Kiểm thử nghiệm thu**

| Test | Kết quả mong đợi |
|---|---|
| T1 `analyst1` đọc `gold.alert_raw` và `silver.transaction` | Có dữ liệu |
| T2 `mlro1` đọc gold, rồi silver, trong lúc `analyst1` cũng đang kết nối | Có dữ liệu, rồi bị từ chối |
| T3 `investigator1` | Không đọc được gì |
| T4 Bất kỳ ai đọc bronze hoặc `account_ext`, theo tên hoặc theo đường dẫn | Bị từ chối |
| T5 `mlro1` đọc một bảng silver bằng đường dẫn | Bị từ chối |
| T6 Mọi câu lệnh ghi, tạo hoặc xóa | Bị từ chối |
| T7 Thu hồi một quyền trong console | Truy vấn tiếp theo bị từ chối trong vòng 15 giây |
| T8 Số dòng của từng bảng, so với một job Spark | Bằng nhau |
| T9 Một tháng giao dịch IBM trong lúc có job Spark chạy | Job chạy xong, pod không khởi động lại, laptop còn ít nhất 1,5 GiB |

**Quay lui:** gỡ Application khỏi Argo CD. Không có dữ liệu hay ứng dụng nào khác phụ thuộc vào nó.

## 7. Rủi ro

| Rủi ro | Cách xử lý |
|---|---|
| Token của phiên không tách được người dùng | Dừng sau bước 0. Khi đó chọn một engine cho mỗi nhóm người, hoặc Trino với danh sách bảng riêng |
| Có cách vượt khóa đường đọc | Khóa MinIO vẫn không đọc được tên khách hàng, bronze và nhãn. Phần còn hở là silver và features với những người chỉ được xem gold |
| Không đủ RAM | Engine tự tắt khi rảnh. Nếu T9 không đạt, tắt engine trong lúc nạp dữ liệu lớn |
| Truy vấn đầu tiên sau một lúc nghỉ sẽ chậm | Chấp nhận; có thể tăng thời gian chờ trước khi tắt |
| Các lớp tự viết phải theo phiên bản Spark và Kyuubi | Chúng nhỏ, và CI thử chúng với mỗi image |

## 8. Khi nào làm

Sau khi #139, #142 và #143 được merge và đã chạy: trước lúc đó tầng gold chưa có gì để truy vấn. PR 1 build một image riêng, nên Airflow và các job không phải khởi động lại.

## 9. Quyết định của chủ dự án

| # | Câu hỏi | Đã chốt ngày 31/12/2026 |
|---|---|---|
| D1 | Chọn engine nào | **Spark với Kyuubi** |
| D2 | Bắt đầu khi nào | **Bước 0 ngay sau khi ba PR đã chạy**, trước UC6 |
| D3 | Có đưa nhãn (`aml_labels`) vào không | **Chưa, ở bản đầu tiên**; thêm cùng UC6 nếu cần |
| D4 | Người dùng đăng nhập thế nào | **Tài khoản và mật khẩu Keycloak trong DBeaver.** Đơn giản, nhưng Kyuubi nhìn thấy mật khẩu. Cách còn lại là mỗi lần tự lấy một token rồi dán vào |

## 10. Nguồn

Đọc ngày 31/12/2026.

1. Trino, [connector Delta Lake](https://trino.io/docs/current/connector/delta-lake.html) và [mã nguồn các metastore của nó](https://github.com/trinodb/trino/tree/master/plugin/trino-delta-lake/src/main/java/io/trino/plugin/deltalake/metastore)
2. Trino, [Remove Databricks unity catalog integration](https://github.com/trinodb/trino/pull/25250)
3. Unity Catalog 0.8, [Iceberg REST API](https://github.com/unitycatalog/unitycatalog/blob/v0.8.0/docs/usage/api/iceberg.md): "native Iceberg tables and UniForm tables"
4. Delta Lake 3.2.1, [UniForm, điều kiện](https://github.com/delta-io/delta/blob/v3.2.1/docs/source/delta-uniform.md)
5. ClickHouse, [Unity Catalog](https://clickhouse.com/docs/use-cases/data-lake/unity-catalog): "ClickHouse relies on credential vending"
6. DuckDB, [extension unity_catalog](https://github.com/duckdb/unity_catalog)
7. Kyuubi 1.13, [cấu hình](https://github.com/apache/kyuubi/blob/v1.13.0/docs/configuration/settings.md) (`kyuubi.engine.share.level`, `kyuubi.session.conf.advisor`, `kyuubi.authentication.custom.class`) và [mức chia sẻ](https://github.com/apache/kyuubi/blob/v1.13.0/docs/deployment/engine_share_level.md)
8. Unity Catalog, [connector Spark 0.2.0](https://github.com/unitycatalog/unitycatalog/blob/v0.2.0/connectors/spark/src/main/scala/io/unitycatalog/spark/UCSingleCatalog.scala), và Spark 3.5.2, [CatalogManager](https://github.com/apache/spark/blob/v3.5.2/sql/catalyst/src/main/scala/org/apache/spark/sql/connector/catalog/CatalogManager.scala)
