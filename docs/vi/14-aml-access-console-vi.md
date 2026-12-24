# AML Access Console — giao diện quản trị chính sách cho OPA

Trạng thái: **đã xây xong phase 1** (24/12/2026). Console (`access-console/`) giữ các phiên bản trong Postgres, và OPA lấy `roles`, `grants`, `location_grants` từ bundle có chữ ký của nó (`bundle.enabled` trong `deploy/values/opa/values.yaml`). Phiên bản 1 chính là `data.json` trước đây. Phase 2 tới 5 vẫn là thiết kế. Phần 13 liệt kê những gì đổi trong repo và trong các tài liệu khác, phần 15 là những gì đã quyết định và đã kiểm chứng.

OPA không có giao diện quản trị. Hiện nay các quyền mà nó quyết định (ai được dùng catalog, schema, bảng nào trong Unity Catalog) nằm trong một file JSON sửa tay, và đến được OPA qua pull request. Tài liệu này thiết kế một console web nhỏ theo tinh thần Apache Ranger admin: người có thẩm quyền sửa một quyền và nó có hiệu lực sau vài giây, không cần pull request, mọi thay đổi đều có phiên bản và audit. User, group và client lấy từ Keycloak.

Đọc nhanh: phần 1 là lý do, 2 là phạm vi, 3 là hiện trạng, 4 là yêu cầu, 5–7 là kiến trúc, cách một thay đổi có hiệu lực và nguồn danh tính, 8 là dữ liệu, 9 là các màn hình, 10 là quyền bên trong console và các guard, 11 là các tình huống hỏng, 12 là bảo mật, 13 là ảnh hưởng tới tài liệu khác, 14 là các phase và kiểm thử nghiệm thu, 15 là các quyết định và câu hỏi còn mở.

## 1. Lý do

Ranger cho admin một màn hình để khai báo ai được làm gì trên resource nào, lấy user và group từ thư mục người dùng, đẩy thay đổi tới mọi engine trong khoảng 30 giây, và lưu audit các quyết định. OPA mã nguồn mở không có những thứ đó: nó là một engine nạp rule Rego và dữ liệu rồi trả lời câu hỏi. Có sản phẩm thương mại làm giao diện cho OPA, nhưng đều là dịch vụ cloud; OPAL chỉ phân phối dữ liệu, không có trình sửa chính sách. Một console nhỏ do dự án tự làm phù hợp hơn.

| Ranger | AML Access Console |
|---|---|
| Admin UI: policy theo service và resource | Trang Chính sách theo catalog, schema, bảng (phần 9) |
| Usersync từ LDAP hoặc AD | Đồng bộ danh tính từ Keycloak: group và client (phần 7) |
| Plugin hỏi admin khoảng 30 giây một lần và cache policy | OPA kéo một bundle có chữ ký mỗi 5–10 giây và giữ bundle tốt gần nhất (phần 6) |
| Phiên bản policy và audit thao tác của admin | Phiên bản bất biến, diff, rollback, change log kèm lý do (phần 8) |
| Audit truy cập (Solr) | Decision log của OPA về console (90 ngày) và `aml-audit` (5 năm) |
| Delegated admin theo resource | Phase 5, tùy chọn |
| Policy che dữ liệu và lọc dòng | Khi có extension Spark (tài liệu 06, mục 6.6); mô hình dữ liệu đã chừa chỗ |
| Policy deny và ngoại lệ | Không có ở phiên bản 1: Rego mặc định từ chối, chỉ có grant cho phép |

## 2. Phạm vi

Console quản lý **dữ liệu mà OPA dùng để quyết định quyền trên catalog**. Nó không quản lý các lớp khác của tài liệu 06.

| Trong console | Giữ nguyên chỗ cũ | Lý do |
|---|---|---|
| Grant: role → catalog → schema → quyền | | Phần thay đổi thường xuyên nhất và người dùng hay xin |
| Location grant (external location) | | Cùng điểm quyết định (OPA) |
| Ánh xạ role ↔ group hoặc client Keycloak | | Cần để biến một role thành danh sách user |
| | Rule Rego (`uc.rego`, `authz.rego`): Git, pull request | Đây là code; một rule sai sẽ mở toang mọi thứ |
| | Admin khởi tạo (admin khẩn cấp): Git | Console không bao giờ được phép khóa ngoài tất cả mọi người |
| | Thành viên group: sửa trong Keycloak | Console chỉ đọc Keycloak |
| | Policy MinIO của danh tính máy: Git (tài liệu 06) | Rào cứng phải là code đã được review |
| | Role và RLS của Postgres, luật bốn mắt, quyền Airflow và MLflow | Không do OPA quyết định |

## 3. Hiện trạng

- OPA chạy `uc.rego`, `authz.rego` và một file dữ liệu `deploy/helm/opa/files/data.json`, tất cả từ một ConfigMap. Mỗi thay đổi là một pull request; checksum của ConfigMap làm OPA khởi động lại.
- `data.json` gồm `bootstrap_admin`, `roles` (15 role: 6 cho người và 9 `svc-*`, mỗi role là một danh sách email), `grants` (38 dòng) và `location_grants` (1 dòng).
- Email trong `roles` được viết tay. Thêm một user vào `grp_analyst` trong Keycloak không cho họ quyền `analyst` cho tới khi có người sửa `data.json`.
- Unity Catalog hỏi OPA một câu cho mỗi quyền (`POST /v1/data/aml/uc/decision`) và chỉ gửi email của user, không bao giờ gửi group. `authz.rego` chỉ cho phép đúng câu hỏi đó, `/health` và `/metrics`: không ai ghi được vào OPA qua API của nó.
- Tài liệu 06 dự định một generator từ `access/policy.yaml` (mục 7.1) và một DAG `access_sync`; cả hai đều chưa có.

## 4. Yêu cầu

| # | Yêu cầu |
|---|---|
| R1 | Thay đổi có hiệu lực trong OPA chậm nhất 10 giây sau Apply |
| R2 | Chỉ `grp_admin` được sửa; `grp_auditor` xem được mọi thứ nhưng không sửa gì; người khác không vào được |
| R3 | User, group và client lấy từ Keycloak; console không bao giờ ghi vào Keycloak |
| R4 | Mỗi thay đổi ghi lại ai, lúc nào, lý do và diff; phiên bản bất biến; rollback tạo ra phiên bản mới |
| R5 | Thay đổi được kiểm tra trước Apply: định dạng, câu hỏi mẫu (phần 10) và các guard |
| R6 | OPA vẫn quyết định bằng chính sách tốt gần nhất khi console, Postgres hoặc Keycloak chết |
| R7 | Không có đường ghi vào API của OPA: OPA tự kéo về, và bundle có chữ ký |
| R8 | Rule Rego và admin khẩn cấp vẫn nằm trong Git và đi qua pull request |
| R9 | Access checker trả lời "user X có được làm P trên resource Y không" trên bản đang chạy và trên bản nháp |
| R10 | Tìm được các quyết định, và mỗi quyết định ghi lại phiên bản chính sách đã ra quyết định đó |
| R11 | Một pod, tối đa 200 MiB RAM (máy đang thiếu bộ nhớ, tài liệu 08) |
| R12 | Chạy được với Unity Catalog hiện nay và chừa chỗ cho rule cột và dòng của extension Spark |

## 5. Kiến trúc

![kiến trúc console](../images/console-01-kien-truc.png)

*Hình 1: console giữ dữ liệu chính sách trong Postgres và phục vụ cho OPA dưới dạng bundle có chữ ký; OPA tự kéo về, giữ bundle tốt gần nhất, và gửi decision log ngược lại. Rego và admin khẩn cấp vẫn lấy từ Git.*

| Thành phần | Vai trò |
|---|---|
| AML Access Console | Một service FastAPI, trang render phía server (HTMX): trình sửa, kiểm tra, đồng bộ danh tính, phục vụ bundle, nhận decision log |
| Postgres, database `aml_access` | Dữ liệu chính sách: phiên bản, change log, ánh xạ role, ảnh chụp danh tính, decision log (90 ngày). Nằm trên Postgres chung nên `deploy/scripts/backup.sh` đã sao lưu |
| Keycloak, realm `aml` | Đăng nhập console (OIDC với PKCE) và là nguồn user, group, client, được đọc bằng một client chỉ có quyền đọc |
| Unity Catalog | Hỏi OPA như hiện nay. Console cũng lấy danh sách catalog, schema, bảng từ đây cho bộ chọn resource (chỉ đọc) |
| OPA | Nạp Rego từ ConfigMap và dữ liệu từ bundle; trả lời Unity Catalog; gửi decision log cho console |
| MinIO `aml-audit` | Bản lưu dài hạn của change log và decision log (object lock, 5 năm, như tài liệu 06) |

Vì sao console phục vụ bundle thay vì ghi vào OPA: API của OPA vẫn đóng (`authz.rego` giữ nguyên), OPA vẫn chạy khi console chết, và mọi bản sao OPA đều nhận cùng một phiên bản.

## 6. Cách một thay đổi có hiệu lực

![luồng thay đổi](../images/console-02-luong-thay-doi.png)

*Hình 2: từ lúc sửa một grant tới quyết định đầu tiên dùng nó. Bước 4 tới bước 8 mất tối đa 10 giây.*

1. Admin sửa một grant. Bản nháp ghi lại phiên bản mà nó dựa trên (41).
2. Console kiểm tra bản nháp: định dạng, các câu hỏi mẫu chạy bằng `opa eval` trên bản nháp, và các guard ở phần 10. Nếu có kiểm tra thất bại, nút Apply bị khóa.
3. Console hiện diff và ảnh hưởng bằng lời thường, ví dụ "2 user được thêm SELECT trên `aml_ibm.gold`".
4. Admin bấm Apply và ghi lý do (bắt buộc).
5. Trong một transaction, console ghi phiên bản 42 và change log. Nếu phiên bản 42 đã tồn tại (một admin khác Apply trước), Apply bị từ chối và admin mở lại bản nháp trên phiên bản mới.
6. Console dựng bundle, ký, và tính ETag mới.
7. OPA hỏi bundle mỗi 5–10 giây kèm `If-None-Match`; console trả 304 khi chưa có gì đổi.
8. OPA nhận bundle mới, kiểm chữ ký rồi kích hoạt. Bundle không qua kiểm tra bị từ chối, OPA giữ phiên bản 41.
9. Câu hỏi tiếp theo của Unity Catalog được quyết định bằng phiên bản 42.
10. Decision log của câu hỏi đó mang revision bundle `v42`.

**Rollback** là Apply lại một phiên bản cũ; nó thành phiên bản 43, không có gì bị xóa. **Nhanh hơn 5 giây:** OPA hỗ trợ long polling cho bundle (`long_polling_timeout_seconds`); console có thể thêm sau để đưa độ trễ xuống dưới một giây.

## 7. Danh tính từ Keycloak

![đồng bộ danh tính](../images/console-03-dong-bo-danh-tinh.png)

*Hình 3: group và client của Keycloak trở thành danh sách email theo role mà Rego đọc.*

- Mỗi role được ánh xạ tới một nguồn: một group Keycloak (`analyst` ← `grp_analyst`) hoặc một client mà user service account của nó đại diện cho một danh tính máy (`svc-pipeline` ← client `svc-pipeline`, email `svc-pipeline@aml.local`).
- Console đọc Keycloak mỗi 60 giây và khi có người bấm "Sync now", qua client `svc-access-console` chỉ có các quyền đọc `view-users`, `query-groups` và `view-clients` của client `realm-management`.
- Kết quả vào bundle tiếp theo dưới dạng `data.roles`, cùng cấu trúc như hiện nay, nên Rego không phải sửa. Thay đổi thành viên tới OPA chậm nhất khoảng 70 giây.
- User bị disable thì bị bỏ ra. Group chưa ánh xạ được liệt kê và bỏ qua. Sửa ánh xạ cũng có phiên bản như grant.
- Nếu không gọi được Keycloak, console giữ danh sách thành viên lần trước, hiện tuổi của nó trên banner, và cảnh báo sau 30 phút.

## 8. Dữ liệu

Database `aml_access`, thuộc role Postgres riêng của console:

| Bảng | Chứa |
|---|---|
| `policy_version` | `version` (số nguyên tăng dần), `created_at`, `created_by`, `reason`, `based_on`, `content` (JSONB: role, grant, location grant), `content_sha256`. Trigger từ chối UPDATE, DELETE và TRUNCATE (đã xây ở phase 1) |
| `change_event` | Một dòng cho mỗi lần Apply, rollback hoặc sync: ai, lúc nào, loại, diff, các cảnh báo đã hiện. Cũng chỉ ghi thêm (đã xây ở phase 1) |
| `identity_snapshot` | Danh sách thành viên đọc từ Keycloak lần gần nhất và thời điểm đọc |
| `decision_log` | Các quyết định của OPA: thời gian, principal, quyền, resource, kết quả, revision bundle. Giữ 90 ngày rồi xóa (bản trong `aml-audit` vẫn còn) |

Bundle là một file tar gồm một `data.json` và một `.manifest`:

```json
{"revision": "v42", "roots": ["roles", "grants", "location_grants"]}
```

Các root là ba khóa mà bundle sở hữu; `bootstrap_admin` và Rego nằm ngoài, trong ConfigMap. Cấu hình của OPA (trong `deploy/helm/opa`):

```yaml
services:
  console:
    url: http://access-console.aml.svc:8080
    credentials:
      bearer:
        token_path: /var/run/secrets/opa/console-token/token   # Secret access-console-opa-token, không bao giờ nằm trong Git
bundles:
  aml-policy:
    service: console
    resource: bundles/aml-policy.tar.gz
    persist: true                    # nạp lại bundle cuối sau khi khởi động lại, kể cả khi console chết
    polling: {min_delay_seconds: 5, max_delay_seconds: 10}
    signing: {keyid: console}
keys:
  console: {algorithm: RS256}        # khóa: --set-file=keys.console.key=<public_key.pem của Secret opa-bundle-key>
persistence_directory: /var/opa      # một volume nhỏ (PVC opa-bundles), để pod mới tìm thấy bundle cuối
```

Đây là file `deploy/helm/opa/files/bundle.yaml`, dùng khi `bundle.enabled` của chart là true. Decision log vẫn ghi ra log của pod cho tới phase 4, khi chúng được gửi về console. Khóa ký riêng nằm trong Secret `access-console-signing-key`, nửa public của nó nằm trong `opa-bundle-key`, Secret duy nhất mà OPA mount. Cả hai được tạo ngay trong cụm như mô tả bên dưới, nên public key không commit trước vào Git được.

**Mọi thứ đi qua chart.** Không có lệnh nào chạy tay lên cụm; Argo CD áp dụng những thứ sau từ Git:

- *Secret.* Chart console tạo bốn Secret rỗng: khóa ký, public key, token của OPA và mật khẩu database. Một Job hook (`aml-access-console init-secrets`, chạy trước Deployment) điền các khóa còn thiếu và không bao giờ thay khóa đã có. ServiceAccount của nó chỉ được get và patch đúng bốn Secret đó: không có `create`, nên không tạo được token cho ServiceAccount khác. Application của Argo CD bỏ qua phần `data` của chúng, nên một lần sync không bao giờ làm chúng rỗng lại.
- *Database.* Chart Postgres có một Job provisioner (PostSync) cho các database liệt kê ở `provision` trong `deploy/values/postgres/values.yaml`. Nó đọc mật khẩu từ Secret của ứng dụng sở hữu database; chart console cấp cho nó quyền `get` trên đúng Secret đó. Sau đó nó tạo role và database một cách idempotent, không đụng tới StatefulSet.
- *Phiên bản 1.* Console tự nhập khi khởi động, từ `data.json` của ConfigMap `opa-policy`, khi chưa có phiên bản nào.

## 9. Màn hình

![màn hình chính sách](../images/console-04-man-hinh-chinh-sach.png)

*Hình 4: màn hình Chính sách với một bản nháp đang mở. Các dòng và bản nháp chỉ là minh họa, không phải chính sách thật.*

| Trang | Hiện |
|---|---|
| Chính sách | Grant của phiên bản đang chạy theo catalog và schema, lọc theo role và quyền, một ngăn để sửa, các kiểm tra, ảnh hưởng và nút Apply |
| Resource | Catalog → schema → bảng lấy từ Unity Catalog, và với mỗi cái: ai có quyền gì |
| User & group | User, group, client của Keycloak, role tương ứng, lần sync gần nhất và tuổi của nó |
| Kiểm tra quyền | User + quyền + resource → cho phép hay từ chối, kèm grant đã cho phép; trên bản đang chạy hoặc bản nháp |
| Lịch sử | Các phiên bản, ai sửa và lý do, diff giữa hai phiên bản bất kỳ, Rollback |
| Audit quyết định | Decision log, tìm theo user, resource, kết quả và thời gian |

Thanh trên cùng luôn hiện phiên bản đang chạy và OPA đã nhận chưa ("OPA khớp, 3 giây trước"), đọc từ trạng thái bundle của OPA trong decision log.

## 10. Quyền bên trong console và các guard

| Ai | Được làm |
|---|---|
| `grp_admin` | Mọi thứ bên dưới, và Apply |
| `grp_auditor` | Xem mọi trang; không tạo bản nháp, không Apply |
| Người khác | Không gì cả (403 sau khi đăng nhập) |

Guard chạy trên mọi bản nháp. G1–G4 chặn Apply; G5 chỉ cảnh báo.

| # | Guard | Làm gì |
|---|---|---|
| G1 | Câu hỏi mẫu | Một danh sách câu hỏi có đáp án cố định, `deploy/helm/opa/tests/golden.json` (34 câu ở phase 1, CI kiểm bằng `golden_test.rego`) (ví dụ "`svc-pipeline` được MODIFY `aml_ibm.silver`", "`svc-detect` không được SELECT `aml_labels`"). Bản nháp làm đổi bất kỳ đáp án nào bị từ chối; sửa chính danh sách này thì đi qua pull request |
| G2 | Khóa danh tính máy | Từ chối bản nháp gỡ một quyền mà danh tính `svc-*` đã dùng trong 7 ngày qua (theo decision log), trừ khi admin xác nhận job không còn cần |
| G3 | Tự cấp quyền | Admin không được thêm quyền cho role mà chính mình thuộc về; phải để admin khác làm (tách nhiệm vụ, tài liệu 06 P3) |
| G4 | Admin khẩn cấp | Không sửa được `bootstrap_admin` từ console |
| G5 | Nhãn niêm phong | Thay đổi chạm tới `aml_labels` hoặc holdout hiện cảnh báo đỏ, bắt buộc ghi lý do và gửi cảnh báo cho auditor (Alertmanager → Telegram, tài liệu 13); vẫn có hiệu lực ngay |

## 11. Các tình huống hỏng

| Cái gì hỏng | Chuyện gì xảy ra | Cảnh báo |
|---|---|---|
| Console chết | OPA giữ bundle cuối và vẫn trả lời; không ai sửa được | Console chết 5 phút |
| Postgres chết | Console không lưu được; vẫn phục vụ bundle đã dựng gần nhất từ bộ nhớ | Các cảnh báo Postgres đã có |
| Keycloak chết | Thành viên giữ như lần sync cuối; banner hiện tuổi | Sync cũ hơn 30 phút |
| Bundle hỏng hoặc không có chữ ký | OPA từ chối và giữ bundle trước | Lỗi bundle của OPA (từ metric của OPA) |
| OPA khởi động lại khi console đang chết | OPA nạp lại bundle đã lưu từ volume | — |
| Cụm bị tắt đột ngột | Console dựng lại bundle từ Postgres khi khởi động; trong lúc đó OPA dùng bản đã lưu | — |

## 12. Bảo mật

- Đăng nhập bằng Keycloak (OIDC, PKCE). Cookie phiên `HttpOnly`, `Secure`, `SameSite=Strict`; mỗi form có token CSRF.
- Console đọc Keycloak bằng quyền chỉ đọc và đọc Unity Catalog bằng một danh tính chỉ đọc; chỉ ghi vào database của mình và `aml-audit`.
- OPA xác thực với console bằng bearer token; console kiểm token ở endpoint bundle và decision log.
- Bundle có chữ ký (RS256). Người gọi được cổng của console cũng không làm OPA nạp được một chính sách mà console không ký.
- Một NetworkPolicy chỉ cho console gọi Keycloak, Unity Catalog, Postgres và MinIO, và chỉ cho OPA và Ingress gọi console.
- Không có secret nào vào Git (repo công khai): khóa riêng, token và mật khẩu database được tạo ngay trong cụm bởi Job hook của chart console (phần 8).

## 13. Thay đổi ở tài liệu khác và trong repo

Khi phase 1 xây xong:

- **Tài liệu 06.** Nguyên tắc P9 ("chính sách là code") thành: Rego, admin khẩn cấp và các rào cứng (MinIO) là code trong Git; dữ liệu grant của OPA được quản lý trực tiếp trong console, có phiên bản và audit. Mục 7.1: `access/policy.yaml` không còn sinh dữ liệu cho OPA. Mục 8: kiểm thử T17 (drift) so revision bundle đang chạy trong OPA với phiên bản đang chạy của console.
- **Tài liệu 08.** Ngân sách RAM thêm console (khoảng 150 MiB).
- **Repo.** Một service mới trong `access-console/`, chart `deploy/helm/access-console`, một application Argo CD, một workflow build image, cấu hình OPA ở phần 8, client Keycloak `svc-access-console`, và `data.json` chỉ còn là dữ liệu test cho `opa test`.

## 14. Các phase và kiểm thử nghiệm thu

Mỗi phase là một hoặc hai pull request, mỗi PR được chủ dự án duyệt trước khi merge. Phase 1 đi hai bước, để OPA không bao giờ chạy mà thiếu role. Pull request thứ nhất đưa console lên với `bundle.enabled: false`, nên OPA không đổi gì. Console tự điền Secret của mình, chart Postgres tạo database, và console tự lưu `data.json` hiện tại làm phiên bản 1. Pull request thứ hai đặt `bundle.enabled: true`. Pod OPA mới chỉ sẵn sàng khi đã kích hoạt bundle, pod cũ vẫn trả lời cho tới lúc đó.

| Phase | Nội dung | Nghiệm thu khi |
|---|---|---|
| 1 | Lõi console: database, nhập `data.json` hiện tại làm phiên bản 1, endpoint bundle có chữ ký; chuyển OPA sang bundle | Các câu hỏi mẫu cho cùng đáp án trước và sau; revision bundle của OPA là `v1`; dừng console thì Unity Catalog vẫn được trả lời |
| 2 | Đồng bộ danh tính và các trang chỉ đọc | Thêm `analyst3` vào `grp_analyst` thì sau ≤ 70 giây user đó SELECT được `silver`; gỡ ra thì mất quyền |
| 3 | Sửa, kiểm tra, phiên bản, diff, rollback, kiểm tra quyền, guard G1–G5 | Grant mới có tác dụng trong 10 giây; rollback chạy; mỗi guard có một kiểm thử âm |
| 4 | Audit quyết định | Một truy vấn bị từ chối hiện ra kèm user, quyền, resource và phiên bản trong 15 giây |
| 5 (tùy chọn) | Delegated admin theo catalog | Delegated admin chỉ sửa được catalog của mình |

## 15. Quyết định và câu hỏi còn mở

Chủ dự án cần quyết định (lựa chọn khuyến nghị đứng trước):

1. Ai được sửa: chỉ `grp_admin`, `grp_auditor` chỉ xem (khuyến nghị); hoặc có delegated admin theo catalog ngay từ đầu.
2. Thay đổi chạm tới nhãn: có hiệu lực ngay kèm cảnh báo đỏ, lý do và cảnh báo cho auditor (khuyến nghị, đúng như chủ dự án muốn); hoặc cần admin thứ hai duyệt, chặt hơn (tài liệu 06 coi nhãn là ranh giới cứng, T15).
3. Chu kỳ kéo bundle: mỗi 5–10 giây (khuyến nghị); hoặc 30 giây như Ranger.
4. Guard G3 (tự cấp quyền): chặn (khuyến nghị, P3); hoặc chỉ cảnh báo.

Cần kiểm chứng ở phase 1:

- **Đã kiểm chứng ngày 24/12/2026** với OPA 1.23 (`access-console/e2e/opa_e2e.py`, chạy cả trong CI). OPA nạp cùng lúc Rego và `bootstrap_admin` từ file và phần còn lại từ bundle, với các root ở phần 8. Nó nhận bundle do console ký. Nó từ chối bundle ký bằng khóa khác, khi đó từ chối mọi quyền trừ admin khởi tạo. 34 câu hỏi mẫu cho cùng đáp án như khi dùng `data.json`.
- Unity Catalog có cache câu trả lời của OPA không; nếu có, R1 phải tính cả cache đó.
- Đúng role Keycloak nào cần để đọc user service account của các client.
