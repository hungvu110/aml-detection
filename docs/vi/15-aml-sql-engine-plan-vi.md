# Engine truy vấn SQL: Trino hay Spark Thrift Server

Trạng thái: **đề xuất** (31/12/2026). Chưa triển khai gì. Mục 1 là khuyến nghị, mục 2 đến 4 là lý do, mục 5 đến 8 là kế hoạch, mục 9 là các quyết định của chủ dự án.

## 1. Khuyến nghị

Chọn **Trino**: một pod, chỉ đọc, phục vụ người dùng truy vấn lakehouse bằng SQL. Spark vẫn là engine duy nhất được ghi.

- Mỗi người đăng nhập bằng Keycloak và có đúng các quyền đã cấp trong Access Console. Spark Thrift Server thì đọc mọi thứ bằng một tài khoản chung.
- Dự kiến vừa phần RAM còn lại khi có một job Spark đang chạy (mục 4).
- Cái giá phải trả: Trino không dùng được Unity Catalog cho các bảng Delta của ta, nên cần một danh sách bảng riêng. Danh sách này được điền từ data contract (mục 5.2). Đây là rủi ro chính, và bước 0 sẽ thử nó trước khi xây bất cứ thứ gì.

Nếu bước 0 thất bại, mục 7 ghi phương án thay thế.

## 2. Engine phải làm được gì

| # | Yêu cầu | Lý do |
|---|---|---|
| N1 | Đọc các bảng Delta trên MinIO: silver, features, gold | Analyst xem cảnh báo, kết quả khớp và giao dịch |
| N2 | Biết ai đang hỏi, và áp đúng quyền của Access Console | Tài liệu 06: MLRO đọc gold nhưng không đọc silver, không ai đọc tên khách hàng, investigator không được vào |
| N3 | Chạy được cùng lúc với một job Spark trên laptop này | Khi có job chạy, còn khoảng 3,7 GiB có thể đặt trước |
| N4 | Trả lời trong vài giây, dùng được từ DBeaver, Python và sau này là dashboard | Dùng tương tác |
| N5 | Triển khai qua Helm, CI và Argo CD | Quy tắc của dự án |

## 3. So sánh

Kyuubi có trong bảng vì tài liệu 06 và 08 đã chọn nó cho vị trí này trong thiết kế. Nó chưa từng được dựng.

| | Spark Thrift Server | Kyuubi | Trino 484 |
|---|---|---|---|
| Ai đọc dữ liệu | **Một tài khoản cho tất cả**: server là một ứng dụng Spark duy nhất [1] | Từng người, khi mỗi người có một engine riêng [2] | Từng người |
| Đăng nhập bằng Keycloak | Không có sẵn: LDAP, PAM hoặc tự viết [3] | Không có sẵn: Kerberos, LDAP, JDBC hoặc tự viết [4] | Có sẵn (OAuth 2.0) [5] |
| Quyền lấy từ OPA | Phải viết: phần mở rộng Spark ở tài liệu 06, mục 6.6 | Phải viết: cùng phần mở rộng đó | Có plugin chính thức, kể cả lọc dòng và che cột [6] |
| Unity Catalog với Delta | Được, dùng connector ta đang có | Có thể được, cùng connector (chưa thử) | **Không.** Connector Delta của nó cần Hive metastore hoặc Glue [7]; hướng dẫn của Unity Catalog chỉ nói về Iceberg [8] |
| RAM | 7,0 GiB với một driver và một executor như job của ta; 3 đến 4 GiB nếu gộp thành một pod nhỏ (ước tính) | Như vậy cho **mỗi** người đang kết nối, cộng thêm server | Một pod 3 GiB cho tất cả (sẽ đo) |
| SQL | Giống trong các job | Giống trong các job | ANSI SQL; một số hàm có tên khác |
| Công sức để đạt N2 | Lớn: đăng nhập, danh tính từng người, phần mở rộng | Lớn: đăng nhập, phần mở rộng | Nhỏ: một file Rego |

**Vì sao không chọn Spark Thrift Server.** Nó dựng nhanh nhất vì đã có image và connector. Nhưng mọi người đều đọc bằng cùng một tài khoản: hoặc MLRO xem được silver, hoặc analyst không xem được. Nó hợp khi chỉ có một người dùng và muốn SQL giống hệt trong job.

**Vì sao không chọn Kyuubi.** Nó tách người dùng bằng cách cho mỗi người một engine Spark, laptop này không chứa nổi. Phần quyền vẫn cần phần mở rộng chưa được viết.

**Điều gì đã khác so với lúc tài liệu 06 loại Trino.** Một trong các lý do khi đó là "chưa kiểm chứng việc đọc Delta qua UC OSS". Tài liệu và mã nguồn của Trino nay đã trả lời: không hỗ trợ. Nhưng ta cũng không cần đến nó. Trino tự đọc Delta log trên MinIO, và có thể hỏi OPA đúng câu hỏi mà Unity Catalog vẫn hỏi.

## 4. Đã kiểm tra những gì

| Sự thật | Kiểm tra bằng cách nào |
|---|---|
| Dùng lại được quyền của console, không phải nhập lần thứ hai | Đã thử ngày 31/12/2026: một file Rego khoảng 20 dòng đổi câu hỏi của Trino thành câu hỏi của Unity Catalog rồi hỏi bộ luật đang có. Đúng 9/9 trường hợp trên dữ liệu gốc `data.json`: analyst đọc gold và silver, MLRO chỉ đọc gold, không ai đọc bronze hay tên khách hàng, investigator không đọc gì, không ai ghi được |
| Chỗ trống trên node | Tổng 21,4 GiB. Đã đặt trước: 10,4 GiB khi không có job, 7,0 GiB cho một job Spark và 0,25 cho Airflow worker của nó. Còn khoảng 3,7 GiB |
| Chỗ trống trên laptop | **Chật.** Trong lúc nạp dữ liệu ngày 31/12: còn 4,3 GiB, máy ảo đang dùng 19 trên 22 GiB |
| Các bảng của ta chỉ dùng tính năng Delta cơ bản | Contract không yêu cầu column mapping, deletion vector hay UniForm |
| Trino có loại metastore dạng file | Có trong mã nguồn, và chính các test Delta của nó dùng loại này. **Tài liệu của Trino không nhắc tới**: chỉ ghi Thrift và Glue |

**Chưa kiểm tra:** Trino với MinIO và các bảng của ta, RAM thực tế, và tốc độ trên các bảng IBM. Đó là việc của bước 0.

## 5. Thiết kế

```
DBeaver / Python / trino CLI
        |  https://trino.aml.localhost  (Traefik; đăng nhập ở Keycloak)
        v
   Trino, 1 pod, namespace aml  ---- "analyst1 được đọc gold.alert_raw không?" ---->  OPA
        |                                              (luật trong Git + quyền của console)
        +-- danh sách bảng:  s3://aml-config/trino-metastore/   chỉ ghi qua DAG schema_apply
        +-- dữ liệu:         s3://aml-lake/ ...                 chỉ đọc, tài khoản MinIO svc-trino
```

### 5.1 Pod

- Chart chính thức `trino/trino` 1.45.0 (Trino 484), cố định phiên bản. Không có worker: coordinator chạy luôn truy vấn.
- RAM: đặt trước 2,5 GiB, giới hạn 3 GiB, heap bằng 70% giới hạn. CPU: giới hạn 4.
- Tối đa 2 truy vấn cùng lúc, mỗi truy vấn 10 phút. Truy vấn vượt giới hạn RAM sẽ bị dừng để không kéo sập pod.

### 5.2 Catalog và bảng

- Tên giống Unity Catalog: `aml_amlgentex`, `aml_ibm`, `aml_shared`, `aml_analysis`. Ví dụ truy vấn: `SELECT ... FROM aml_amlgentex.gold.alert_raw`.
- Trino chỉ giữ tên và vị trí của bảng. Cột và dữ liệu luôn lấy từ Delta log, nên ngày mới nạp xong là xem được ngay.
- DAG `schema_apply` vốn đã tạo các bảng của contract trong Unity Catalog. Nó có thêm một task đăng ký vào Trino những bảng còn thiếu. Không đăng ký bảng nào bằng tay.
- Không đăng ký: bronze và `account_ext` (tên khách hàng). Không người dùng nào được đọc các bảng này, nên Trino không cần biết đến chúng.
- `aml_labels`: xem quyết định D3.

### 5.3 Quyền

- Thêm file `trino.rego` cạnh `uc.rego`. Khi có người đọc bảng, nó hỏi luật của `aml.uc`, nên thay đổi trong Access Console có hiệu lực với Trino sau vài giây.
- Mọi thao tác khác đều bị từ chối, trừ liệt kê những gì mình được đọc, và xem hoặc dừng truy vấn của chính mình. Chỉ `svc-schema` được đăng ký bảng.
- Tài khoản MinIO `svc-trino` đọc được silver (trừ `account_ext`), features, gold, `dq` và các bảng tham chiếu dùng chung. Nó chỉ ghi được vào `aml-config/trino-metastore/`, nên Trino không thể làm hỏng bảng dữ liệu.
- Trang Decision audit của console chỉ giữ câu hỏi của Unity Catalog. Quyết định cho Trino nằm trong log của OPA; đưa chúng lên trang là một thay đổi nhỏ, có thể làm sau.

## 6. Các bước

| Bước | Làm gì | Xong khi |
|---|---|---|
| 0 | **Thử nghiệm** bằng container tạm trên laptop, không đổi gì trên cụm: Trino 484, một MinIO, và vài bảng Delta nhỏ do image Spark của ta ghi | Trả lời được sáu câu hỏi bên dưới |
| 1 | PR 1, quyền: `trino.rego` kèm test, tài khoản MinIO `svc-trino`, client Keycloak `trino` | CI xanh; chưa có gì dùng đến |
| 2 | PR 2, engine: values của chart, Application của Argo CD, địa chỉ `trino.aml.localhost` | Đăng nhập được; chưa có bảng nào |
| 3 | PR 3, bảng: task mới của `schema_apply` | Các test T1 đến T9 đạt |
| 4 | PR 4, tài liệu: cách kết nối bằng DBeaver và Python; tài liệu 06 và 08 ghi Trino thay cho Kyuubi ở phần dành cho người dùng | Tài liệu khớp với cụm |

**Câu hỏi của bước 0**

1. Metastore dạng file có chạy được khi thư mục của nó nằm trên MinIO không, và khởi động lại thì các bảng còn không?
2. `register_table` có nhận các bảng của ta không, kể cả cột kiểu array và map của `alert_raw`?
3. Đăng nhập có được không khi pod không gọi được địa chỉ công khai của Keycloak? Spark History Server từng gặp đúng vấn đề này.
4. `schema_apply` đăng nhập vào Trino thế nào bên trong cụm, nơi không có HTTPS?
5. Tốn bao nhiêu RAM khi rảnh, và khi truy vấn một ngày giao dịch của IBM?
6. DBeaver có chấp nhận chứng chỉ của laptop không?

**Kiểm thử nghiệm thu**

| Test | Kết quả mong đợi |
|---|---|
| T1 `analyst1` đọc `gold.alert_raw` và `silver.transaction` | Có dữ liệu |
| T2 `mlro1` đọc gold, rồi silver | Có dữ liệu, rồi bị từ chối |
| T3 `investigator1` | Không thấy bảng nào |
| T4 Bất kỳ ai hỏi bronze hoặc `account_ext` | Bị từ chối hoặc không tìm thấy |
| T5 Mọi câu lệnh ghi, tạo hoặc xóa bảng | OPA từ chối; MinIO cũng từ chối khóa của `svc-trino` |
| T6 Thu hồi một quyền trong console | Bị từ chối trong vòng 15 giây |
| T7 Dừng OPA | Mọi truy vấn bị từ chối |
| T8 Số dòng của từng bảng, so với Spark | Bằng nhau |
| T9 Truy vấn một tháng giao dịch IBM trong lúc có job Spark chạy | Job chạy xong, pod không khởi động lại, laptop còn ít nhất 1,5 GiB |

**Quay lui:** gỡ Application khỏi Argo CD. Không có dữ liệu hay ứng dụng nào khác phụ thuộc vào Trino.

## 7. Rủi ro

| Rủi ro | Cách xử lý |
|---|---|
| Metastore dạng file không có trong tài liệu và có thể thay đổi | Cố định phiên bản, và chạy lại bước 0 trước mỗi lần nâng cấp. Nếu không dùng được: dựng Hive metastore với một database trong Postgres của ta, tốn thêm khoảng 1 GB (ước tính) |
| Laptop không đủ RAM | Bước 0 và T9 sẽ đo. Nếu T9 không đạt, Trino chỉ chạy khi không nạp dữ liệu lớn: 0 hoặc 1 replica, đổi bằng PR |
| Bảng có trong Unity Catalog nhưng thiếu trong Trino | `schema_apply` so hai danh sách và báo lỗi khi lệch |
| Truy vấn lớn trên IBM hết RAM | Chấp nhận: hỏi ít ngày hơn, hoặc viết job Spark |
| Trino hoàn toàn không dùng được | Dùng Spark Thrift Server trong một pod nhỏ, chỉ đọc gold. Khi đó mọi người có cùng một quyền, nên không phục vụ gì dưới tầng gold |

## 8. Khi nào làm

Sau khi #139, #142 và #143 được merge và đã chạy: trước lúc đó tầng gold chưa có gì để truy vấn. Bước 0 đến 2 không đổi image Spark hay dữ liệu. Bước 3 đổi một DAG.

## 9. Quyết định của chủ dự án

| # | Câu hỏi | Khuyến nghị |
|---|---|---|
| D1 | Chọn engine nào | **Trino** |
| D2 | Bắt đầu khi nào | **Bước 0 ngay sau khi ba PR đã chạy**, trước UC6, để xem được kết quả UC2 đến UC4 bằng SQL |
| D3 | Có đưa nhãn (`aml_labels`) vào Trino không | **Chưa, ở bản đầu tiên.** Analyst và validator được đọc nhãn, nhưng trong Trino chỉ có OPA canh giữ chúng. Thêm vào cùng UC6 nếu cần |
| D4 | Có bật thường xuyên không | **Có**, và tắt trong lúc nạp nốt dữ liệu IBM |

## 10. Nguồn

Đọc ngày 31/12/2026.

1. [So sánh Kyuubi và Spark Thrift Server](https://github.com/apache/kyuubi/blob/master/docs/overview/kyuubi_vs_thriftserver.md), mục "Multi-tenancy limitations": một tên người dùng chung, mọi dữ liệu được đọc bằng một danh tính
2. [Kyuubi, mức chia sẻ engine](https://github.com/apache/kyuubi/blob/master/docs/deployment/engine_share_level.md)
3. [Spark 3.5.2, các cách xác thực của Thrift server](https://github.com/apache/spark/blob/v3.5.2/sql/hive-thriftserver/src/main/java/org/apache/hive/service/auth/AuthenticationProviderFactory.java)
4. [Kyuubi, xác thực](https://github.com/apache/kyuubi/blob/master/docs/security/authentication.md)
5. [Trino, OAuth 2.0](https://trino.io/docs/current/security/oauth2.html)
6. [Trino, phân quyền bằng OPA](https://trino.io/docs/current/security/opa-access-control.html)
7. [Trino, connector Delta Lake](https://trino.io/docs/current/connector/delta-lake.html) và [metastore](https://trino.io/docs/current/object-storage/metastores.html)
8. [Unity Catalog, tích hợp Trino](https://github.com/unitycatalog/unitycatalog/blob/main/docs/integrations/unity-catalog-trino.md)
