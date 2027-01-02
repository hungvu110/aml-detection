# AML Access Console — giao diện quản trị chính sách cho OPA

Trạng thái: **đã xây xong phase 1 tới 3** (24/12/2026). Console (`access-console/`) giữ các phiên bản trong Postgres, và OPA lấy `roles`, `grants`, `location_grants` từ bundle có chữ ký của nó (`bundle.enabled` trong `deploy/values/opa/values.yaml`); phiên bản 1 chính là `data.json` trước đây. Thành viên của mỗi role lấy từ Keycloak (phase 2a, phần 7), và các trang ở https://access.aml.localhost (phase 2b, phần 9). Deny và grant có thời hạn nằm trong Rego (phase 3a, phần 16), và admin sửa policy ngay trên console (phase 3b, phần 6 và 10). Trang Resource hiện cây Unity Catalog và ai được làm gì trên mỗi nút (phase 3c, phần 9). Policy được hiện và sửa như Ranger (phase 3d, phần 9). Phase 4 tới 8 vẫn là thiết kế. Phần 13 liệt kê những gì đổi trong repo và trong các tài liệu khác, phần 15 là những gì đã quyết định và đã kiểm chứng.

OPA không có giao diện quản trị. Hiện nay các quyền mà nó quyết định (ai được dùng catalog, schema, bảng nào trong Unity Catalog) nằm trong một file JSON sửa tay, và đến được OPA qua pull request. Tài liệu này thiết kế một console web nhỏ theo tinh thần Apache Ranger admin: người có thẩm quyền sửa một quyền và nó có hiệu lực sau vài giây, không cần pull request, mọi thay đổi đều có phiên bản và audit. User, group và client lấy từ Keycloak.

Đọc nhanh: phần 1 là lý do, 2 là phạm vi, 3 là hiện trạng, 4 là yêu cầu, 5–7 là kiến trúc, cách một thay đổi có hiệu lực và nguồn danh tính, 8 là dữ liệu, 9 là các màn hình, 10 là quyền bên trong console và các guard, 11 là các tình huống hỏng, 12 là bảo mật, 13 là ảnh hưởng tới tài liệu khác, 14 là các phase và kiểm thử nghiệm thu, 15 là các quyết định và câu hỏi còn mở, 16 là các tính năng kiểu Ranger sau phase 1 (deny, thời hạn, phân loại, lọc dòng và che cột, rà soát quyền).

## 1. Lý do

Ranger cho admin một màn hình để khai báo ai được làm gì trên resource nào, lấy user và group từ thư mục người dùng, đẩy thay đổi tới mọi engine trong khoảng 30 giây, và lưu audit các quyết định. OPA mã nguồn mở không có những thứ đó: nó là một engine nạp rule Rego và dữ liệu rồi trả lời câu hỏi. Có sản phẩm thương mại làm giao diện cho OPA, nhưng đều là dịch vụ cloud; OPAL chỉ phân phối dữ liệu, không có trình sửa chính sách. Một console nhỏ do dự án tự làm phù hợp hơn.

| Ranger | AML Access Console |
|---|---|
| Admin UI: policy theo service và resource | Trang Chính sách theo catalog, schema, bảng (phần 9) |
| Usersync từ LDAP hoặc AD | Đồng bộ danh tính từ Keycloak: group và client (phần 7) |
| Plugin hỏi admin khoảng 30 giây một lần và cache policy | OPA kéo một bundle có chữ ký mỗi 5–10 giây và giữ bundle tốt gần nhất (phần 6) |
| Phiên bản policy và audit thao tác của admin | Phiên bản bất biến, diff, rollback, change log kèm lý do (phần 8) |
| Audit truy cập (Solr) | Decision log của OPA về console (90 ngày) và `aml-audit` (5 năm) |
| Delegated admin theo resource; security zone | Phase 8, tùy chọn (mục 16.6) |
| Policy che dữ liệu và lọc dòng | Phase 6: extension Spark hỏi OPA (tài liệu 06, mục 6.6; mục 16.4) |
| Policy deny và ngoại lệ | Phase 3: deny kèm ngoại lệ, deny luôn thắng allow; các luật cứng của tài liệu 06 là deny cố định trong Git (mục 16.1) |
| Policy theo tag (Atlas) | Phase 5: mức phân loại của data contract ODCS (C0 tới C6), thực thi bằng deny cố định trong Git và một cổng kiểm CI (mục 16.3) |
| Thời hạn hiệu lực của policy | Phase 3: grant có ngày hết hạn (mục 16.2) |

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
| R2 | Chỉ `grp_admin` được sửa; `grp_auditor` xem được mọi thứ nhưng không sửa gì; `grp_mlro` chỉ xem và ký bản rà soát quyền (phase 4b); `grp_validator` chỉ thấy trang duyệt mô hình và kết luận ở đó (tài liệu 07); người khác không vào được |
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
| R13 | Deny luôn thắng allow; các deny cố định của tài liệu 06 không gỡ được từ console |
| R14 | Một grant có thể có ngày hết hạn và hết tác dụng đúng ngày đó mà không cần phiên bản mới |
| R15 | Một policy có thể nêu một mức phân loại thay vì một bảng; bảng mới được bảo vệ theo phân loại của nó ngay lập tức |
| R16 | Che cột và lọc dòng áp dụng trên mọi đường đọc trong Spark, và có lỗi thì từ chối truy vấn (tài liệu 06, T20 tới T24) |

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
| MinIO `aml-audit` | Bản lưu dài hạn của các phiên bản, change log và decision log, console ghi mỗi giờ (object lock chế độ GOVERNANCE, 5 năm, như tài liệu 06; xây sau phase 4b) |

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

**Đã xây ở phase 3b.** Bản nháp là một dòng cho mỗi admin trong `policy_draft` (phần 8): còn nguyên sau khi khởi động lại và không bao giờ tới OPA. Bước 2 chạy binary `opa` chính thức, chép vào image của console từ `openpolicyagent/opa:1.23.2-static`, cùng bản OPA với cụm. Nó chạy `golden_test.rego` (có trong image) trên `uc.rego` và `bootstrap.json` của ConfigMap `opa-policy`, mount ở `/policy`, cùng dữ liệu của bản nháp. Các câu hỏi nêu tên các principal kiểm thử của `data.json`, nên được hỏi với thành viên ghi trong phiên bản, không phải thành viên đọc từ Keycloak: một principal vắng khỏi group sẽ làm câu "không được" qua một cách vô nghĩa. Câu hỏi được hỏi lúc này và lại ở mỗi `valid_from`, `valid_until` sắp tới của bản nháp, nên một grant bắt đầu từ ngày mai được kiểm ngay hôm nay. Nếu thiếu binary hoặc các file đó thì Apply bị từ chối. Các kiểm tra chạy lại khi bấm Apply, và Apply chỉ nhận đúng bản nháp mà trang đã hiện (SHA-256 của nó nằm trong form): một lần sửa ở tab khác xen vào giữa sẽ bị từ chối. Ngày phải theo RFC 3339 chặt (`2027-01-31T00:00:00+07:00`), dạng mà OPA đọc được; một ngày OPA không đọc được sẽ tạo ra grant không bao giờ hết hạn. Sự kiện của lần Apply giữ lý do, kết quả câu hỏi mẫu ("38/38"), cờ G5 và các dòng tác động. Khi Conflict, console nêu phiên bản và admin đã Apply trước.

**Rollback** là Apply lại một phiên bản cũ; nó thành phiên bản 43, không có gì bị xóa. Trên console là Lịch sử → "Restore into a draft". Bản nháp lấy grant, location grant và deny của phiên bản cũ, nhưng giữ role và role source của bản live, vì hai thứ đó lấy từ Keycloak. Sau đó bản nháp đi qua đúng các kiểm tra và Apply như thường. **Nhanh hơn 5 giây:** OPA hỗ trợ long polling cho bundle (`long_polling_timeout_seconds`); console có thể thêm sau để đưa độ trễ xuống dưới một giây.

## 7. Danh tính từ Keycloak

![đồng bộ danh tính](../images/console-03-dong-bo-danh-tinh.png)

*Hình 3: group và client của Keycloak trở thành danh sách email theo role mà Rego đọc.*

- **Từ bước C ở mục 16.7, policy ghi user và group của Keycloak**, và bundle phục vụ `data.users` và `data.groups` của
  snapshot mới nhất, không còn role. Phần ánh xạ role dưới đây là cách đọc các phiên bản trước đó; entry của chúng được giữ
  cho lịch sử, OPA không đọc nữa.
- Mỗi role được ánh xạ tới một nguồn: một group Keycloak (`analyst` ← `grp_analyst`) hoặc một client mà user service account của nó đại diện cho một danh tính máy (`svc-pipeline` ← client `svc-pipeline`, email `svc-pipeline@aml.local`).
- Ánh xạ là `role_sources`, lưu cùng phiên bản nhưng không bao giờ gửi cho OPA. Lần đầu khởi động có sync, console tự ghi nó theo quy ước của realm thành phiên bản 2: role X là group `grp_X`, `svc-X` là client `svc-X`.
- Console đọc Keycloak mỗi 60 giây, và khi có người bấm "Sync now" (phase 2b). Nó dùng client `access-console`, do Job provisioner của chart Keycloak tạo (`provisionClients` trong `deploy/values/keycloak/values.yaml`, không làm tay).
  - Service account của client chỉ có các quyền đọc `view-users`, `query-groups` và `view-clients` của `realm-management`.
  - Client cũng có client scope `kc-admin-api`: Keycloak 26.8 chỉ nhận token trên admin API khi có audience đó.
  - Cùng client này dùng để đăng nhập các trang (phase 2b).
  - Trang Overview chỉ tô đỏ một lần đọc hỏng khi từ đó chưa có lần đọc nào thành công. Sau khi cụm khởi động lại, console có thể lên trước Keycloak: lần hỏng đầu tiên đó được ghi là đã qua, kèm thời điểm.
  - "Sign out" kết thúc phiên Keycloak và quay về `/ui`, trang mà client khai trong `postLogoutRedirectUris`; Keycloak từ chối trang không được khai.
- Thành viên được lưu tách khỏi phiên bản, trong `identity_snapshot`: mỗi lần thay đổi một dòng, kèm một sự kiện `sync` chứa diff. Vì vậy lịch sử phiên bản chỉ ghi những gì admin sửa.
- Trước bước C, bundle phục vụ snapshot mới nhất làm `data.roles`; từ bước C nó phục vụ user và group của snapshot (mục 16.7). Revision ghi cả hai: `v2.m1` là phiên bản 2 với snapshot 1. Trong kiểm thử e2e với Keycloak thật, một user được đưa vào `grp_analyst` có quyền SELECT `silver` từ OPA sau 8 giây, và mất quyền 9 giây sau khi rời group.
- Các guard, để một lỗi trong Keycloak hay một lần đọc hỏng không tự lấy mất quyền:
  - Không đọc được Keycloak thì không ghi gì, và cảnh báo `AccessConsoleSyncStale` sau 30 phút.
  - Không tìm thấy group hoặc client đã ánh xạ, hoặc service account bị disable, thì role đó giữ thành viên cũ, kèm cờ (`AccessConsoleSyncFlags`).
  - User bị disable hoặc không có email thì bị bỏ ra, kèm cờ.
  - Kết quả mà mọi role lấy từ group đều rỗng, trong khi trước đó có thành viên, bị từ chối cả gói.
- `keycloak.identitySync: false` trong chart console tắt sync: khi đó bundle phục vụ thành viên viết trong phiên bản.

## 8. Dữ liệu

Database `aml_access`, thuộc role Postgres riêng của console:

| Bảng | Chứa |
|---|---|
| `policy_version` | `version` (số nguyên tăng dần), `created_at`, `created_by`, `reason`, `based_on`, `content` (JSONB: role, grant, location grant), `content_sha256`. Trigger từ chối UPDATE, DELETE và TRUNCATE (đã xây ở phase 1) |
| `change_event` | Một dòng cho mỗi lần Apply, rollback hoặc sync: ai, lúc nào, loại, diff, các cảnh báo đã hiện. Cũng chỉ ghi thêm (đã xây ở phase 1) |
| `identity_snapshot` | `seq`, `at`, `membership` (JSONB: role → email), `flags`, `membership_sha256`, `directory` (JSONB: user và group Keycloak của mục 16.7, từ bước B1; NULL ở các dòng cũ): mỗi lần thành viên, user hay group đọc từ Keycloak thay đổi thì có một dòng. Chỉ ghi thêm (đã xây ở phase 2a) |
| `policy_draft` | `editor` (email của admin, khóa chính), `based_on`, `content` (JSONB), `updated_at`: mỗi admin một bản nháp, thay ở mỗi lần sửa, bị xóa khi Apply hoặc Discard. Không chỉ-ghi-thêm: bản nháp không phải policy (đã xây ở phase 3b) |
| `decision_log` | Các quyết định của OPA: thời gian, principal, quyền, resource, kết quả, revision bundle. Giữ 90 ngày rồi xóa (bản trong `aml-audit` vẫn còn); không dòng nào bị sửa (đã xây ở phase 4a) |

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

Đây là file `deploy/helm/opa/files/bundle.yaml`, dùng khi `bundle.enabled` của chart là true. Từ phase 4a, cùng file này còn gửi decision log của OPA (mỗi 5 tới 10 giây, `POST /logs`) và trạng thái của nó (`POST /status`) về console, với cùng bearer token; log của pod vẫn giữ bản của nó. Khóa ký riêng nằm trong Secret `access-console-signing-key`, nửa public của nó nằm trong `opa-bundle-key`, Secret duy nhất mà OPA mount. Cả hai được tạo ngay trong cụm như mô tả bên dưới, nên public key không commit trước vào Git được.

**Mọi thứ đi qua chart.** Không có lệnh nào chạy tay lên cụm; Argo CD áp dụng những thứ sau từ Git:

- *Secret.* Chart console tạo bốn Secret rỗng: khóa ký, public key, token của OPA và mật khẩu database. Một Job hook (`aml-access-console init-secrets`, chạy trước Deployment) điền các khóa còn thiếu và không bao giờ thay khóa đã có. ServiceAccount của nó chỉ được get và patch đúng bốn Secret đó: không có `create`, nên không tạo được token cho ServiceAccount khác. Application của Argo CD bỏ qua phần `data` của chúng, nên một lần sync không bao giờ làm chúng rỗng lại.
- *Database.* Chart Postgres có một Job provisioner (PostSync) cho các database liệt kê ở `provision` trong `deploy/values/postgres/values.yaml`. Nó đọc mật khẩu từ Secret của ứng dụng sở hữu database; chart console cấp cho nó quyền `get` trên đúng Secret đó. Sau đó nó tạo role và database một cách idempotent, không đụng tới StatefulSet.
- *Phiên bản 1.* Console tự nhập khi khởi động, từ `data.json` của ConfigMap `opa-policy`, khi chưa có phiên bản nào.

**Bản sao vào aml-audit** (xây sau phase 4b, `access-console/src/aml_access_console/audit_export.py`). Mỗi giờ console ghi những gì mới của ba luồng, mỗi luồng và mỗi lô một object gzip JSON Lines, dưới `aml-audit/access-console/<luồng>/YYYY/MM/DD/`: `versions` (các phiên bản chính sách kèm nội dung), `events` (apply, rollback, sync và review) và `decisions` (các quyết định của OPA, theo thứ tự đến).

- **Khoá.** Bucket có object lock, và chart MinIO đặt thời hạn giữ mặc định 5 năm ở chế độ GOVERNANCE (`retention set --default governance 5y`, lựa chọn của chủ dự án): không ai sửa hay xoá được object trước hạn, trừ danh tính được phép bỏ qua governance. Chỉ root có quyền đó; không policy nào trong `deploy/values/minio/values.yaml` cho phép (có kiểm thử bảo đảm).
- **Người ghi.** Console ghi bằng user MinIO riêng `access-console`, chỉ được ghi object dưới `aml-audit/access-console/` và đọc thời hạn giữ mặc định của bucket: trước mỗi lần sao, nó kiểm khoá đã được đặt (ít nhất 5 năm), nếu không thì không ghi gì. Một Deny tường minh cấm nó đọc, liệt kê, xoá, và đổi khoá hay đổi bucket. Key của nó nằm trong Secret `minio-users` (do `platform-secrets` tạo), và pod chạy dưới ServiceAccount `access-console`, vì admission policy chỉ cho một pod lấy key trùng tên account của nó.
- **Không mất gì.** Mỗi object đã ghi được lưu vào `audit_export` (chỉ thêm, kèm số dòng và SHA-256), và `decision_log` chỉ xoá một quyết định quá 90 ngày khi nó đã nằm trong kho lưu; một khi đã từng sao, quy tắc này vẫn giữ kể cả khi tắt việc sao về sau. Các event chỉ được lấy khi đã cũ hơn 5 phút, và các quyết định được đánh số theo thứ tự commit, nên không bao giờ bỏ qua một commit muộn. Một luồng lỗi không chặn các luồng khác. Nếu object đã ghi mà console dừng trước khi kịp lưu bản ghi, lần chạy sau ghi lại các dòng đó, có thể trong một object lớn hơn hoặc dưới một ngày khác: người đọc loại trùng theo khoá của mỗi dòng (`seq`, `id` hoặc `version`).
- **Được theo dõi.** `AccessConsoleAuditExportStale` báo khi lần sao gần nhất đã quá 3 giờ, và `AccessConsoleAuditExportOff` báo khi console chạy mà không sao trong một giờ.
- **Được kiểm thử** với MinIO thật, đúng image và đúng policy của user đọc từ file values (`access-console/e2e/audit_e2e.py`): user ghi được, và bị từ chối khi đọc, liệt kê, xoá, ghi chỗ khác và đổi khoá; mỗi object bị khoá 5 năm; root chỉ xoá được một phiên bản đang bị khoá khi bật bypass.
- **Giới hạn.** Con người không có key MinIO (tài liệu 06 T16), nên hiện phải dùng root qua `mc` để đọc kho lưu. Ngoài root không danh tính nào có quyền admin MinIO: user `access-sync`, vốn có thể tự cấp quyền bypass, đã bị gỡ ngày 25/12/2026 (DAG của nó chưa bao giờ được viết), và một kiểm thử chặn mọi policy có lại quyền admin.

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
| Rà soát quyền | Ai đọc được C3, C4 và C5, qua grant nào và group Keycloak nào; chữ ký hằng quý của MLRO, đặt trên các bảng (người khác được nhắc đăng nhập bằng tài khoản MLRO); CSV (đã xây ở phase 4b, mục 16.5) |
| Model approval (02/01/2027, tài liệu 07) | Bản mà người xây đã nộp: báo cáo, và file trong MLflow có còn đúng là bản đó không; kết luận của người kiểm định, kèm lý do. `grp_validator` chỉ thấy trang này; quản trị viên và kiểm toán chỉ đọc |

Thanh trên cùng luôn hiện revision mà console đang phục vụ và lần OPA kéo nó gần nhất ("serving v2.m1 · OPA pulled 4 s ago"). Console thấy từng lần OPA kéo bundle, và từ phase 4a báo cáo trạng thái của OPA cho biết thêm revision mà nó đang chạy ("· runs v2.m1").

**Đã xây ở phase 2b:** Overview, User & group (có Sync now cho admin), Chính sách (chỉ xem, có lọc), Lịch sử (phiên bản, sự kiện và diff giữa hai phiên bản) và Kiểm tra quyền. Trang Resource làm cùng trình sửa ở phase 3, Audit quyết định ở phase 4a. Các trang render phía server (FastAPI và Jinja2), chỉ dùng form GET, không có JavaScript. Đăng nhập được kiểm thử đầu-cuối: trong CI, `admin1` đăng nhập qua chính form đăng nhập của Keycloak, còn `analyst1` nhận 403.

**Đã xây ở phase 3d:** các màn hình policy của Ranger, trên cùng các grant và deny.

- **Chính sách** có một tab cho Unity Catalog và một tab cho storage location. Mỗi dòng là một resource (các catalog và schema của nó, hoặc các bucket): các dòng Allow (role → quyền dạng chip, kèm ⏳ ngày) và các dòng Deny (roles, except roles). Ô tìm nhận catalog, schema, bucket, role hoặc quyền. Một quyền bị deny lấy lại trên toàn resource sẽ bị gạch ngang, kèm tên deny: `svc-eval` MODIFY trên `aml_labels` hiện "⛔ labels-write", một deny cố định trong Git.
- **Sửa policy** là form của Ranger. Resource lấy từ cây Unity Catalog: danh sách catalog hoặc gõ tên, và schema có gợi ý. Sau đó là bảng điều kiện Allow (role, ô tick quyền, hiệu lực từ, đến) và bảng điều kiện Deny (roles hoặc `*`, except roles, quyền hoặc `*`, tên và lý do). Mỗi bảng có sẵn hai dòng trống, nút "+ More rows" thêm một dòng, nên không cần JavaScript. Chỉ các quyền mà `uc.rego` đọc ở cấp đó được hiện ra.
- **Lưu** ghi vào bản nháp của admin, tự mở bản nháp nếu chưa có. Từ đó mọi trang hiện thanh "✎ Draft based on v3: N changes, not served to OPA yet · Review & Apply ›". Review & Apply là trang của phase 3b: diff, các kiểm tra (G1–G5) và Apply. Các form sửa từng dòng của nó được giữ dưới mục "Advanced".
- Trang Resource gắn mỗi nút với các policy của nó (✎) và với "+ Add a policy on this schema", mở form có điền sẵn resource.

**Đã xây ở phase 3c:** trang Resource (admin và auditor), bố cục như Ranger bày các resource của một service. Cây Unity Catalog nằm bên trái, có ô tìm; catalog, schema và bảng mở ngay tại chỗ. Nút đang chọn nằm bên phải, gồm hai phần:

- **Ai được làm gì:** mỗi người một dòng (một user Keycloak, hoặc một thành viên của role), kèm group và role Keycloak của họ, mỗi quyền của cấp đó một dấu ✓. Mỗi câu trả lời được hỏi từ chính Rego bằng binary `opa` trong image, với đúng dữ liệu OPA đang dùng: role, grant theo user và group được cộng dồn và các deny được áp (từ bước B2a của mục 16.7; trước đó mỗi role một dòng); một schema hiện quyền mà các bảng của nó cho phép.
- **Policy trên nút này:** các grant và deny nêu tên nút đó. Deny cố định của Git được đánh dấu 🔒 Git; admin có đường dẫn sang bản nháp.

Tên được đọc bằng **danh tính lookup** của console, tức "lookup user" của Ranger. Đó là service account của client Keycloak `access-console`: provisioner của chart Keycloak đặt cho nó email `access-console@aml.local`, là một user đã đăng ký trong Unity Catalog. `uc.rego` cho `data.console_lookup` đúng quyền BROWSE trên mọi catalog, schema, bảng, đứng trên các deny, để không deny nào giấu mất một tên mà trang cần hiện. Danh tính này không đọc được dòng nào, không dùng được catalog, không chạm metastore hay external location. Nó nằm trong Git cạnh `bootstrap_admin`, nên console không nới được (ba câu hỏi mẫu và ba test Rego giữ điều này). Cây được giữ 5 phút, và "refresh" đọc lại. Nếu Unity Catalog không trả lời, trang giữ cây gần nhất kèm tuổi của nó, hoặc hiện các tên viết trong policy, có ghi chú rõ.

**Đã xây ở phase 3b:** trang Draft (chỉ admin) liệt kê grant, location grant và deny của bản nháp, mỗi dòng có sửa và gỡ, kèm form thêm cho từng loại. Một ngày trơn trong form nghĩa là nửa đêm giờ Hà Nội (`+07:00`). Sau đó trang hiện diff với bản live, tác động, kết quả câu hỏi mẫu, các guard, và nút Apply kèm lý do. Trang Chính sách liệt kê thêm deny và các grant có thời hạn sắp hết trong 7 ngày hoặc đã hết; Lịch sử có "Restore into a draft". Các trang vẫn không cần JavaScript (form POST thường, kèm token CSRF của phiên), nên không cần HTMX. Kiểm tra quyền chỉ hỏi OPA đang chạy; hỏi trên một bản nháp để sau. Trong CI, `admin1` dùng các form này để thêm SELECT trên `aml_labels` cho `svc-eval`, với Keycloak và OPA thật. Apply tạo v3, OPA cho phép, còn grant cho chính role của `admin1` bị từ chối.
**Đã xây ở phase 4a:** trang Audit quyết định (admin và auditor). OPA gửi mọi quyết định về console; console giữ các câu hỏi của Unity Catalog trong `decision_log` 90 ngày: thời điểm, user, quyền, resource (`catalog.schema.table` hoặc một location), câu trả lời và revision của bundle. Trang lọc theo user, resource, quyền, câu trả lời và khoảng thời gian, mới nhất trước, và mỗi dòng có "ask again", tức Kiểm tra quyền cho cùng câu hỏi với policy hiện tại. Trong kiểm thử đầu-cuối, một câu hỏi bị từ chối vào tới bảng khoảng 4 giây sau khi OPA trả lời (nghiệm thu đòi 15 giây). OPA gửi lại lần upload mà console chưa lưu được và giữ tối đa 8 MiB trong lúc chờ; mỗi quyết định chỉ được lưu một lần theo `decision_id`. Các câu hỏi do chính trang Kiểm tra quyền của console gửi không được lưu: đó không phải truy cập. Một dòng cho biết điều đã được hỏi OPA, không cho biết ai hỏi: mọi pod trong cụm đều tới được cổng của OPA (chưa có NetworkPolicy), nên có thể thêm câu hỏi dưới bất kỳ tên nào. Bản sao dài hạn trong `aml-audit` được làm sau phase 4b (phần 8, "Bản sao vào aml-audit").

## 10. Quyền bên trong console và các guard

| Ai | Được làm |
|---|---|
| `grp_admin` | Mọi thứ bên dưới, và Apply |
| `grp_auditor` | Xem mọi trang; không tạo bản nháp, không Apply |
| `grp_mlro` | Chỉ trang rà soát quyền: xem, tải về, ký (phase 4b). Mọi trang khác trả 403. Thành viên `grp_admin` không ký, kể cả khi cũng ở `grp_mlro`: người thay đổi quyền không tự chứng nhận quyền |
| `grp_validator` | Chỉ trang duyệt mô hình: xem bản đã nộp, kết luận kèm lý do (tài liệu 07). Ai cũng ở `grp_admin`, `grp_auditor` hoặc `grp_mlro` thì mang vai đó và không kết luận |
| Người khác | Không gì cả (403 sau khi đăng nhập) |

Guard chạy trên mọi bản nháp. G1–G4 chặn Apply; G2 và G5 cần đánh dấu xác nhận. Đã xây ở phase 3b (`access-console/src/aml_access_console/web/checks.py`); mỗi guard có một kiểm thử âm trong `tests/test_checks.py` và `tests/test_editor.py`.

| # | Guard | Làm gì |
|---|---|---|
| G1 | Câu hỏi mẫu | Một danh sách câu hỏi có đáp án cố định, `deploy/helm/opa/tests/golden.json` (38 câu từ phase 3a, CI kiểm bằng `golden_test.rego`) (ví dụ "`svc-pipeline` được MODIFY `aml_ibm.silver`", "`svc-detect` không được SELECT `aml_labels`"). Bản nháp làm đổi bất kỳ đáp án nào bị từ chối; sửa chính danh sách này thì đi qua pull request |
| G2 | Khóa danh tính máy | Một bản nháp lấy đi thứ mà danh tính `svc-*` cần chỉ được Apply sau khi admin xác nhận job không còn cần. Mọi grant mà một danh tính `svc-*` bị mất đều cần xác nhận (phase 3b). Từ phase 4a, mọi câu hỏi mà một danh tính `svc-*` được cho phép trong 7 ngày qua (từ `decision_log`) còn được hỏi lại Rego thật, với live và với bản nháp, ở hiện tại và ở mỗi mốc ngày tương lai của bản nháp. Câu nào live cho phép mà bản nháp từ chối thì được nêu tên và cũng cần xác nhận: một deny mới, một schema bị thu hẹp, một grant hết hạn ngày mai. Việc hỏi lại này bổ sung cho xác nhận khi mất grant, không bao giờ thay thế nó, vì decision log có thể thiếu quyết định (OPA bỏ các quyết định cũ nhất khi đầy bộ đệm, và mất bộ đệm khi khởi động lại). Khi không hỏi lại được, trang nói lý do và đòi xác nhận |
| G3 | Tự cấp quyền | Admin không được thêm quyền cho role mà chính mình thuộc về; phải để admin khác làm (tách nhiệm vụ, tài liệu 06 P3). Tương tự với việc thêm role của mình vào ngoại lệ của một deny, hay sửa hoặc gỡ một deny có nêu role của mình. Deny cho `*` không tính, nếu không thì không admin nào gỡ được nó |
| G4 | Admin khẩn cấp | Không sửa được `bootstrap_admin` từ console. Các deny cố định cũng vậy: cả hai nằm trong Git, và console từ chối nội dung có chứa chúng |
| G5 | Nhãn niêm phong | Thay đổi chạm tới `aml_labels` hoặc holdout hiện cảnh báo đỏ, bắt buộc ghi lý do và gửi cảnh báo cho auditor (Alertmanager → Telegram, tài liệu 13); vẫn có hiệu lực ngay. Đã xây: ô xác nhận, bộ đếm `access_console_sensitive_changes_total` và alert `AccessConsoleSensitiveChange` |

## 11. Các tình huống hỏng

| Cái gì hỏng | Chuyện gì xảy ra | Cảnh báo |
|---|---|---|
| Console chết | OPA giữ bundle cuối và vẫn trả lời; không ai sửa được | Console chết 5 phút |
| Postgres chết | Console không lưu được; vẫn phục vụ bundle đã dựng gần nhất từ bộ nhớ | Các cảnh báo Postgres đã có |
| Keycloak chết | Thành viên giữ như lần sync cuối; banner hiện tuổi | Sync cũ hơn 30 phút |
| Bundle hỏng hoặc không có chữ ký | OPA từ chối và giữ bundle trước | Lỗi bundle của OPA (từ metric của OPA) |
| Không lưu được decision log (console hoặc Postgres sập) | OPA giữ tối đa 8 MiB quyết định và gửi lại; quá mức đó nó bỏ các quyết định cũ nhất. Việc ra quyết định không bị ảnh hưởng | Báo cáo trạng thái của OPA báo upload lỗi trong 10 phút (`AccessConsoleDecisionLogsFailing`) |
| OPA khởi động lại khi console đang chết | OPA nạp lại bundle đã lưu từ volume | — |
| Cụm bị tắt đột ngột | Console dựng lại bundle từ Postgres khi khởi động; trong lúc đó OPA dùng bản đã lưu | — |

## 12. Bảo mật

- Đăng nhập bằng Keycloak (OIDC, PKCE). Cookie phiên `HttpOnly`, `Secure`, `SameSite=Lax`; mỗi form có token CSRF. ID token được kiểm: chữ ký RS256 theo khóa của realm, issuer, audience, hạn dùng và nonce. Tham số `next` sau khi đăng nhập chỉ nhận đường dẫn của console, nên không thành open redirect.
- Ingress chỉ mở `/`, `/ui` và `/auth`. Bundle của OPA, `/metrics` và các probe không có đường vào từ ngoài cụm. Dùng `Lax` chứ không phải `Strict`: trình duyệt không gửi cookie `Strict` khi Keycloak chuyển hướng về callback.
- Console đọc Keycloak bằng quyền chỉ đọc và đọc Unity Catalog bằng danh tính lookup, chỉ được BROWSE tên (phần 9, trong Git); chỉ ghi vào database của mình và `aml-audit`.
- OPA xác thực với console bằng bearer token; console kiểm token ở endpoint bundle và decision log.
- Bundle có chữ ký (RS256). Người gọi được cổng của console cũng không làm OPA nạp được một chính sách mà console không ký.
- Một NetworkPolicy chỉ cho console gọi Keycloak, Unity Catalog, Postgres và MinIO, và chỉ cho OPA và Ingress gọi console.
- Không có secret nào vào Git (repo công khai): khóa riêng, token và mật khẩu database được tạo ngay trong cụm bởi Job hook của chart console (phần 8).

## 13. Thay đổi ở tài liệu khác và trong repo

Khi phase 1 xây xong:

- **Tài liệu 06.** Nguyên tắc P9 ("chính sách là code") thành: Rego, admin khẩn cấp và các rào cứng (MinIO) là code trong Git; dữ liệu grant của OPA được quản lý trực tiếp trong console, có phiên bản và audit. Mục 7.1: `access/policy.yaml` không còn sinh dữ liệu cho OPA. Mục 8: kiểm thử T17 (drift) so revision bundle đang chạy trong OPA với phiên bản đang chạy của console.
- **Tài liệu 08.** Ngân sách RAM thêm console (khoảng 150 MiB).
- **Repo.** Một service mới trong `access-console/`, chart `deploy/helm/access-console`, một application Argo CD, một workflow build image, cấu hình OPA ở phần 8, client Keycloak `access-console` do Job provisioner của chart Keycloak tạo, và `data.json` chỉ còn là dữ liệu test cho `opa test`.

## 14. Các phase và kiểm thử nghiệm thu

Mỗi phase là một hoặc hai pull request, mỗi PR được chủ dự án duyệt trước khi merge. Phase 1 đi hai bước, để OPA không bao giờ chạy mà thiếu role. Pull request thứ nhất đưa console lên với `bundle.enabled: false`, nên OPA không đổi gì. Console tự điền Secret của mình, chart Postgres tạo database, và console tự lưu `data.json` hiện tại làm phiên bản 1. Pull request thứ hai đặt `bundle.enabled: true`. Pod OPA mới chỉ sẵn sàng khi đã kích hoạt bundle, pod cũ vẫn trả lời cho tới lúc đó.

| Phase | Nội dung | Nghiệm thu khi |
|---|---|---|
| 1 | Lõi console: database, nhập `data.json` hiện tại làm phiên bản 1, endpoint bundle có chữ ký; chuyển OPA sang bundle | Các câu hỏi mẫu cho cùng đáp án trước và sau; revision bundle của OPA là `v1`; dừng console thì Unity Catalog vẫn được trả lời |
| 2 | Đồng bộ danh tính và các trang chỉ đọc | Thêm `analyst3` vào `grp_analyst` thì sau ≤ 70 giây user đó SELECT được `silver`; gỡ ra thì mất quyền |
| 3 | Sửa, kiểm tra, phiên bản, diff, rollback, kiểm tra quyền, guard G1–G5; deny kèm ngoại lệ và deny cố định trong Git (16.1); grant có thời hạn (16.2) | Grant mới có tác dụng trong 10 giây; rollback chạy; mỗi guard có một kiểm thử âm; deny thắng grant khớp với nó; grant hết hạn ngừng tác dụng đúng hạn mà không cần phiên bản mới |
| 4 | Audit quyết định (4a, đã xây) và rà soát quyền (16.5, 4b, đã xây) | Một truy vấn bị từ chối hiện ra kèm user, quyền, resource và phiên bản trong 15 giây; báo cáo rà soát liệt kê ai đọc được C3, C4, C5 và ghi lại chữ ký của MLRO |
| 5 (đã xây) | Mức phân loại của data contract ODCS: deny cố định trên tên khách hàng và một cổng kiểm CI (16.3) | Một bảng mới có cột C3 hoặc C5 hỏng ở CI cho tới khi chỉ những người đọc theo tài liệu 06 được cấp quyền đọc nó |
| 6 | Lọc dòng và che cột: extension Spark hỏi OPA dùng chung (16.4) | Các kiểm thử T20 tới T24 của tài liệu 06 qua; `analyst` thấy `customer_name` đã băm; các dòng holdout bị ẩn với `analyst` |
| 7 | Cổng truy vấn cho người dùng: Kyuubi khóa cấu hình Spark (tài liệu 06) | Người dùng không tắt được extension (T15) |
| 8 (tùy chọn) | Delegated admin theo catalog, thuộc tính user từ Keycloak trong row filter, xuất bản sao mỗi đêm (16.6) | Delegated admin chỉ sửa được catalog của mình |

Phase 6 tới 8 chưa có kế hoạch làm: chỉ bắt đầu khi có use case cần tới.

Phase 3 đi bốn pull request. 3a gồm deny, deny cố định và ngày hiệu lực trong Rego. 3b gồm trình sửa, các kiểm tra, Apply, Restore và các guard. 3c gồm danh tính lookup và trang Resource. 3d gồm các màn hình policy kiểu Ranger (phần 15).

## 15. Quyết định và câu hỏi còn mở

Chủ dự án đã quyết định ngày 24/12/2026:

1. Ai được sửa: chỉ `grp_admin`; `grp_auditor` chỉ xem.
2. Thay đổi chạm tới nhãn có hiệu lực ngay, kèm cảnh báo đỏ, lý do và cảnh báo cho auditor.
3. Chu kỳ kéo bundle: mỗi 5–10 giây.
4. Guard G3 (tự cấp quyền): chặn.
5. Lọc dòng và che cột do extension Spark hỏi OPA thực thi (tài liệu 06, mục 6.6), không dùng Trino hay Ranger.
6. Extension đó hỏi OPA dùng chung trước; OPA cạnh mỗi driver là lựa chọn sau này.
7. Cổng truy vấn cho người dùng là Kyuubi, làm sau extension.
8. Thứ tự các tính năng là phase 3 tới 8 ở phần 14.
9. Trang Resource đọc Unity Catalog bằng một danh tính lookup riêng, giữ trong Git, chỉ có BROWSE (`access-console@aml.local`). Cách này được chọn thay vì dùng token của chính người đăng nhập (auditor sẽ không thấy catalog nhãn), và thay vì mượn `svc-metadata`.
10. Các trang phải dễ dùng như Ranger, và lấy policy làm trung tâm. Policy được liệt kê theo resource, với các dòng Allow (role → quyền, ngày hết hạn) và các dòng Deny kèm ngoại lệ. Form chọn resource từ cây Unity Catalog, và thanh "Draft: N thay đổi · Review & Apply" luôn ở trên cùng. Dữ liệu bên dưới vẫn là grant và deny. Đây là phase 3d, sau 3c.

Cần kiểm chứng ở phase 1:

- **Đã kiểm chứng ngày 24/12/2026** với OPA 1.23 (`access-console/e2e/opa_e2e.py`, chạy cả trong CI). OPA nạp cùng lúc Rego và `bootstrap_admin` từ file và phần còn lại từ bundle, với các root ở phần 8. Nó nhận bundle do console ký. Nó từ chối bundle ký bằng khóa khác, khi đó từ chối mọi quyền trừ admin khởi tạo. 34 câu hỏi mẫu cho cùng đáp án như khi dùng `data.json`.
- Unity Catalog có cache câu trả lời của OPA không; nếu có, R1 phải tính cả cache đó.
- Đúng role Keycloak nào cần để đọc user service account của các client.

## 16. Sau phase 1: các tính năng kiểu Ranger

Chủ dự án quyết định ngày 24/12/2026, sau khi so sánh với Apache Ranger. Mỗi mục nói nó thêm gì, được thực thi thế nào và thuộc phase nào (phần 14).

![lọc dòng và che cột](../images/console-05-loc-dong-che-cot.png)

*Hình 5: lọc dòng và che cột. Extension Spark hỏi OPA dùng chung một lần cho mỗi bảng, rồi đặt phần che cột và lọc dòng ngay trên scan của bảng, trước câu truy vấn của người dùng.*

### 16.1 Deny kèm ngoại lệ (phase 3)

Hiện Rego chỉ cho phép: một quyền tồn tại khi có grant cấp nó. Ranger có thêm policy deny, được xét trước, mỗi policy có ngoại lệ. Thứ tự của nó: deny khớp thì từ chối, trừ khi có ngoại lệ của deny cũng khớp; sau đó allow khớp thì cho phép, trừ khi có ngoại lệ của allow khớp; ngoài ra không cấp gì.

- Thêm root `denies` vào bundle, cùng cấu trúc với grant cộng thêm `except_roles`. Rego từ chối khi một deny phủ yêu cầu mà ngoại lệ của nó không phủ, bất kể grant nói gì.
- Các luật cứng của tài liệu 06 trở thành **deny cố định trong Git**, cạnh `bootstrap_admin`, nên console không gỡ được. Ví dụ: không `svc-*` nào ngoài `svc-pipeline`, `svc-eval` và `svc-mlops` được đọc `aml_labels`, và `svc-detect` không bao giờ được đọc nhãn. Deny trong console dành cho các trường hợp còn lại.
- Câu hỏi mẫu (G1) vẫn chạy trên mọi bản nháp; một deny làm đổi đáp án nào trong đó bị từ chối giống như grant.

**Đã xây ở phase 3a** (24/12/2026). `uc.rego` chỉ cho phép khi có grant phủ yêu cầu và không có deny nào phủ nó. Admin khởi tạo vẫn đứng trên tất cả. Kiểm thử: `deploy/helm/opa/tests/denies_test.rego` và thêm bốn câu hỏi mẫu. Các deny cố định nằm trong `deploy/helm/opa/files/data.json`; chart biến chúng thành `bootstrap.json` cạnh `bootstrap_admin`:

| Tên | Từ chối | Với | Ngoại lệ |
|---|---|---|---|
| `labels-read` | SELECT trên `aml_labels.*` | mọi người | `svc-pipeline`, `svc-eval`, `svc-mlops`, `analyst`, `validator` (P4) |
| `labels-write` | MODIFY trên `aml_labels.*` | mọi người | `svc-pipeline` (P4) |
| `bronze` | SELECT và MODIFY trên `aml_ibm.bronze`, `aml_amlgentex.bronze` | mọi người | `svc-pipeline` (bronze chứa nhãn, mục 2.3) |
| `customer-names` (thêm ở phase 5, 16.3) | SELECT trên `silver.account_ext` của `aml_ibm` và `aml_amlgentex` | mọi người | `svc-pipeline`, `svc-screen` (mục 4.2 của tài liệu 06) |
| `investigator` | mọi quyền trên mọi catalog | `investigator` | không (P7) |

`labels-write` lấy đi quyền MODIFY trên `aml_labels` mà phiên bản 1 đã cấp cho `svc-eval`; ma trận của tài liệu 06 (mục 4.2) chỉ cho nó quyền R trên nhãn, và hiện chưa có job nào chạy bằng `svc-eval`. Quyền SELECT nhãn của nó là một grant cần thêm trên console: thay đổi thật đầu tiên làm bằng trình sửa của phase 3b.

### 16.2 Grant có thời hạn (phase 3)

- Một grant có thể mang `valid_until` (và `valid_from`). Rego so với thời điểm ra quyết định, nên grant hết tác dụng đúng lúc đó **mà không cần phiên bản mới**.
- Dùng điển hình: auditor hoặc validator được cấp quyền trong 7 ngày, bắt buộc ghi lý do.
- Console hiện các grant sắp hết hạn trong 7 ngày. Một kiểm tra hằng ngày cảnh báo các grant đã hết hạn mà vẫn còn trong danh sách, để có người gỡ chúng ở một phiên bản mới.

**Đã xây ở phase 3a:** `valid_from` và `valid_until` trên grant và location grant, theo RFC 3339 có múi giờ, được console kiểm tra và Rego đọc bằng `time.parse_rfc3339_ns`. **Đã xây ở phase 3b:** trang Chính sách và trang Draft liệt kê các grant có thời hạn sắp hết trong 7 ngày và những grant đã hết. Hai gauge `access_console_grants_ending_soon` và `access_console_grants_ended` cấp cho alert `AccessConsoleGrantsEnded`, alert này bắn khi một grant đã hết hạn vẫn còn trong danh sách sau 24 giờ.

### 16.3 Policy theo phân loại (phase 5, đã xây 28/12/2026)

Policy theo tag của Ranger nêu tên một tag thay vì một bảng, nên bảng mới được bảo vệ ngay khi được gắn tag. Ở đây tag đã có sẵn: data contract ODCS gán cho mỗi bảng mức phân loại của tài liệu 06 (C0 tới C6), và gán cho cột khi cột khác mức với bảng.

Kế hoạch ban đầu là đưa các tag vào bundle và viết policy theo tag trong console. Nó được thay bằng cách nhỏ hơn nhưng bảo vệ như nhau, không thêm màn hình và không thêm root nào vào bundle: **deny cố định trong Git, và một cổng kiểm CI gắn chúng với contract**.

- **Deny cố định `customer-names`.** SELECT trên `silver.account_ext` (tên khách hàng và tên thực thể, C3) bị từ chối với mọi người trừ `svc-pipeline` và `svc-screen`. Nhãn và bronze (C5) đã có deny riêng (16.1). Console không gỡ được deny cố định.
- **File.** Policy MinIO của `svc-detect` chặn `aml-lake/silver/account_ext/`, vì job tự viết giữ khóa riêng và có thể đọc vòng qua Unity Catalog. Các danh tính job khác vốn không có quyền trên những file này, hoặc cần chúng (`svc-screen`).
- **Cổng kiểm** (`access-console/tests/test_classified_readers.py`). Với mỗi bảng mà contract đánh dấu C3 hoặc C5, nó cấp mọi thứ cho mọi user của realm rồi hỏi binary OPA thật xem ai đọc được bảng: chỉ những người đọc theo tài liệu 06 được phép xuất hiện. Sau đó nó hỏi y như vậy với các policy MinIO, tại vị trí mà contract đặt bảng. Vì vậy một bảng mới chứa tên hoặc nhãn sẽ hỏng ở CI cho tới khi nó được đóng, hoặc cho tới khi người đọc của nó được thêm vào cổng kiểm trong một pull request có review.

Cổng kiểm không thấy được một cột mà contract không phân loại: phân loại cột mới vẫn là một phần của việc review contract. Muốn che một cột thay vì từ chối cả bảng thì cần extension Spark (16.4).

### 16.4 Lọc dòng và che cột: extension Spark hỏi OPA (phase 6)

Điểm thực thi là extension Spark đã thiết kế ở tài liệu 06, mục 6.6. Đây là một rule trong Spark driver, đăng ký qua `spark.sql.extensions`, lấy Kyuubi Spark AuthZ làm mã tham khảo. Spark với Ranger cũng làm như vậy: plugin Ranger chạy ngay trong driver và Hive Metastore không tham gia, vì nó không bao giờ thấy câu truy vấn.

- **Quyết định.** Với mỗi bảng mà một truy vấn đọc, extension gọi `POST /v1/data/aml/spark/decision` một lần, gửi `user`, `action`, `catalog`, `schema`, `table` và `columns[]`. OPA trả `allow`, `masks` (cột → `HASH`, `NULL`, `LAST4` hoặc `REDACT`) và `row_filters` (danh sách `(cột, toán tử, giá trị)`).
- **Kế hoạch truy vấn.** Phần che cột đặt ngay trên scan của bảng, rồi tới lọc dòng, rồi mới tới câu truy vấn của người dùng: che trước khi lọc, để `WHERE customer_name = 'X'` không lộ được giá trị đã che.
- **Tập từ vựng đóng.** Policy không bao giờ chứa SQL tự do: chỉ có bốn kiểu che và các toán tử `eq`, `ne`, `in`, `not_in`, `lt`, `le`, `gt`, `ge`. `HASH` là HMAC với một salt bí mật.
- **Hành vi bắt buộc** (kiểm thử T20 tới T24 của tài liệu 06):
  - từ chối khi có bất kỳ lỗi hay xung đột nào;
  - mọi đường đọc đều đi qua rule (CTE, join, view, DataFrame, streaming, phiên bản Delta cũ);
  - cấm UPDATE, DELETE, MERGE trên bảng có cột bị che;
  - mỗi bảng chỉ một lần gọi OPA.
- **OPA chạy ở đâu.** OPA dùng chung như hiện nay; OPA cạnh mỗi driver (sidecar) là lựa chọn sau này, chịu lỗi tốt như cache của Ranger, đổi lại tốn khoảng 30–60 MiB mỗi job.
- **Dữ liệu.** Thêm hai root vào bundle, `masks` và `row_filters`, sửa trên màn hình Chính sách như grant, với cùng cơ chế phiên bản, kiểm tra và audit.
- **Giới hạn.** Cho tới khi người dùng truy vấn qua Kyuubi (phase 7), extension chỉ chạy trong các job `svc-*`, và một job viết tay tắt được nó. MinIO vẫn là rào quyết định (tài liệu 06, mục 6.4).

### 16.5 Rà soát quyền (phase 4, đã xây ở 4b)

- Một báo cáo theo mức phân loại, từng bảng một: ai đọc được C3, C4 và C5, qua grant nào và group Keycloak nào. Báo cáo được tính từ phiên bản đang chạy và lần sync gần nhất.
- MLRO ký xác nhận trên console mỗi quý, được ghi lại như một sự kiện `review`, và có thể xuất CSV cho hồ sơ kiểm toán.

**Đã xây ở phase 4b:** trang Rà soát quyền (`/ui/review`, `access-console/src/aml_access_console/web/review.py`).

- **Cái gì được phân loại.** `access-console/src/aml_access_console/classification.json` liệt kê các bảng C3, C4 và C5 theo tài liệu 06 (mục 3, và mục 2.3 cho nhãn lẫn trong bronze), kèm các cột khi chỉ một phần bảng được phân loại. Một kiểm thử bảo đảm mọi cột mà data contract gắn C3 hoặc C5 đều có trong file. `aml_labels` là C5 toàn bộ: các bảng của nó được đọc từ cây của Unity Catalog. Postgres `case_mgmt.*` (C4) và các file trong MinIO nằm ngoài Unity Catalog, nên trang ghi rõ là không bao phủ.
- **Ai đọc được, tại thời điểm này.** Mỗi bảng được hỏi Rego thật (uc.rego và các deny cố định), quyền SELECT, cho từng người thật: mọi e-mail của user Keycloak và của thành viên role, với role, user và group mà OPA đang dùng (từ bước B2a của mục 16.7), nên quyền được cộng dồn và deny cùng ngoại lệ được áp như với Unity Catalog. Sau đó trang hiện mỗi người đọc với username, group và role Keycloak của họ, và các grant đang có hiệu lực cho họ vào; một grant có hạn sẽ bắt đầu sau được liệt kê cùng bảng của nó. Khi không đọc được Unity Catalog, "mọi bảng" của một mục được hỏi bằng một câu thăm dò, câu này có thể bỏ sót người đọc có grant chỉ ghi một schema: báo cáo bị đánh dấu chưa đầy đủ và không ký được. Admin break-glass trong Git được nêu riêng, và có cả trong CSV lẫn mã hash.
- **Chữ ký.** Một thành viên `grp_mlro` không thuộc `grp_admin` ký đúng báo cáo đang hiện: chữ ký gắn với SHA-256 của báo cáo (các dòng, người đọc, phiên bản và thành viên), nên nếu quyền đổi sau khi trang hiện ra thì việc ký bị từ chối. Chữ ký được lưu thành một sự kiện `review` (chỉ thêm, kèm quý, mã hash, các dòng đã ký, tóm tắt và ghi chú) và hiện trong Lịch sử, nên sau này auditor đọc lại được đã chứng nhận những gì. Trang báo cần rà soát cho tới khi quý hiện tại đã được ký.
- **File CSV** có một dòng cho mỗi thành viên và mỗi bảng, kèm phiên bản, snapshot danh tính và mã hash của báo cáo; không ô nào bắt đầu bằng công thức bảng tính.

### 16.6 Để sau (phase 8, tùy chọn)

- Delegated admin theo catalog, như security zone của Ranger.
- Thuộc tính user từ Keycloak (chi nhánh, khu vực) trong row filter, như thuộc tính user của Ranger.
- Mỗi đêm xuất phiên bản đang chạy ra `aml-audit`, để khôi phục và để ánh xạ chính sách sang Databricks.

Điều kiện theo IP hoặc giờ trong ngày, ưu tiên policy, nhãn policy và chia sẻ dữ liệu không đưa vào: chúng ít giá trị trên cụm local.

### 16.7 Chủ thể: user và group của Keycloak thay cho role (quyết định ngày 25/12/2026)

Một policy item của Ranger ghi user và group. Ở đây mỗi grant ghi một role, và mỗi role lấy từ một group hoặc client của Keycloak
theo quy ước (`analyst` từ `grp_analyst`, `svc-x` từ client `svc-x`). Chủ dự án chọn cách của Ranger: grant hay deny ghi thẳng
**user theo username** Keycloak và **group** Keycloak, mọi group của realm `aml`. Không có loại thứ ba: role bị bỏ.

- Unity Catalog chỉ gửi e-mail của người hỏi, nên bundle mang hai bảng đọc từ Keycloak (từ bước B1): `data.users` (username →
  e-mail, viết thường; tài khoản bị tắt hoặc không có e-mail bị bỏ qua, như service account của client `airflow`) và
  `data.groups` (group cấp cao nhất → các username).
- Grant hay ngoại lệ theo user hoặc group chỉ tới một tài khoản: khi hai tài khoản dùng chung e-mail, không tài khoản nào nhận.
  Deny thì tới mọi tài khoản có thể ứng với e-mail đó. Các dạng theo role vẫn đi theo e-mail cho tới bước C.
- Deny an toàn khi thiếu thông tin: khi hai bảng không xác định được người hỏi (không tài khoản nào có e-mail đó, hoặc không có
  bảng group), deny ghi user hay group vẫn áp cho họ; deny có chủ thể không phải danh sách cũng vậy.
- Deny có thể nhắm mọi người bằng `"*"` trong `users` hoặc `groups`, và chừa `except_users`, `except_groups`.
- Danh tính máy là user của service account của client (`service-account-svc-pipeline`, e-mail `svc-pipeline@aml.local`).
- Việc đăng nhập vào chính console không đổi: `grp_admin`, `grp_auditor` và `grp_mlro`.

Ba pull request, để OPA không bao giờ chạy thiếu các quyền hiện có:

| Bước | Nội dung | Đạt khi |
|---|---|---|
| A (đã xây) | `uc.rego` nhận `users` và `groups` trong grant, location grant và deny, bên cạnh `role`; `data.users` và `data.groups` là tùy chọn | Mọi câu golden giữ câu trả lời; `tests/subjects_test.rego` phủ user, group, e-mail dùng chung, deny cho mọi người và ngoại lệ |
| B1 (đã xây) | Mỗi lần sync giữ user (kể cả service account, đọc qua client của chúng) và group Keycloak trong snapshot, bundle phục vụ chúng dưới dạng `data.users` và `data.groups`. Một phiên bản có thể ghi user và group: Policies và History hiển thị chúng, và form giữ nguyên policy chứa chúng. B1 giữ chúng ngoài Apply, Resources và Rà soát quyền cho tới B2a. Group được phiên bản đang chạy nhắc tới mà không có trong Keycloak sẽ bị gắn cờ. Thành viên của subgroup không được tính vào group cha | Với Keycloak thật, bundle liệt kê user và service account của realm theo username cùng các group, và user được thêm vào group xuất hiện trong `data.groups` |
| B2a (đã xây) | Resources và Rà soát quyền hỏi OPA về từng người thật (mọi e-mail của user Keycloak và của thành viên role) với đúng dữ liệu OPA đang dùng, nên grant theo role, user, group và mọi deny được tính như với Unity Catalog; mỗi người đọc là một người, kèm group và role Keycloak của họ. Các guard đọc user và group: impact nêu entry tới những ai, G3 từ chối grant cho username hoặc group của người sửa và thay đổi deny nhắm họ, G2 đòi xác nhận khi service account (`service-account-svc-*`) hoặc group chứa nó mất grant, và phần chạy lại của G2 dùng hai bảng. G1 đưa cho câu golden user và group của realm file (`deploy/helm/opa/tests/golden_identities.json`, có test giữ nó khớp) | Chuyển mọi grant role sang group hoặc service account tương ứng vẫn giữ mọi câu golden (với opa thật) |
| B2b (đã xây) | Trang Policies có cho admin nút "Write the draft with users and groups": mỗi entry theo role được thay bằng group của nó, service account của client của nó, hoặc tài khoản của các thành viên (từ chối nếu thiếu trong Keycloak), và draft đi qua các kiểm tra và Apply. G3 và G2 tính lãi lỗ ròng: entry chuyển từ role sang đúng những người đó không lãi không lỗ, nên admin Apply được bản chuyển. Form policy giống Ranger: chọn group và user từ Keycloak (`*` cho mọi người ở deny, kèm except group và except user), và resource gồm catalog, schema, bảng và cột chọn từ cây Unity Catalog; ô role chỉ hiện ở dòng còn role | Các câu golden giữ câu trả lời trước và sau khi chuyển; với Keycloak thật, user được thêm vào group thì nhận quyền của group và mất khi bị gỡ ra |
| C (đã xây, merge sau khi chuyển) | Bỏ đường role khỏi Rego (grant còn ghi role không cho gì, deny còn ghi role chặn mọi người nó bao phủ); bundle không còn role; seed và các deny cố định trong Git (`data.json`) ghi user và group; `golden_identities.json` là user và group mà `opa test` đọc; guard từ chối draft thêm entry theo role; trang Users & groups liệt kê group và user của Keycloak; form Advanced của Draft nhận user, group, bảng và cột | `opa test` không còn role; các câu golden giữ câu trả lời; các test end-to-end chạy không có role |

**Sau bước C, khi không có user và group của Keycloak.** OPA khi đó không biết ai ngoài admin bootstrap trong Git (và lookup
identity của console, chỉ BROWSE): mọi grant và mọi ngoại lệ đều ghi user hoặc group. Đó là trạng thái của một bản cài mới cho
tới khi lần sync đầu đọc được Keycloak, của `bundle.enabled: false` (chế độ break-glass, không có hai bảng), và của console không
bật sync. Hệ thống an toàn khi thiếu thông tin: không job nào, kể cả `svc-pipeline`, đọc hay ghi được cho tới khi có hai bảng.
Sync giữ hai bảng cuối khi không đọc được Keycloak, từ chối câu trả lời không có user nào hoặc mọi group đều rỗng, và giữ thành
viên cuối của một group mà deny nhắc tới (của console hoặc deny cố định trong Git) khi Keycloak mất group đó. Metric
`access_console_live_role_entries` đếm các entry của phiên bản đang chạy còn ghi role, mà OPA không còn đọc; alert
`AccessConsoleRoleEntriesLive` (critical) bật khi nó lớn hơn 0, và trang Overview báo bằng chữ đỏ.

### 16.8 Resource tới bảng và cột (quyết định ngày 26/12/2026)

Policy của Ranger ghi resource tới tận cột: database, table, column. Chủ dự án yêu cầu như vậy: grant hay deny vẫn ghi
catalog và schema, và có thể ghi thêm `tables` cùng `columns` trong các bảng đó (không ghi: mọi bảng, mọi cột). Unity
Catalog chỉ hỏi OPA về catalog, schema hoặc bảng, không bao giờ hỏi về cột, nên `uc.rego`:

- grant trên một số bảng chỉ cho các bảng đó và đường tới chúng (USE_CATALOG, USE_SCHEMA), không cho quyền trên schema;
- grant giới hạn theo cột không cho gì qua Unity Catalog: extension Spark của phase 6 sẽ đọc nó;
- deny giới hạn theo cột chặn cả bảng, vì không thể chặn ít hơn;
- `tables` hay `columns` không phải danh sách được coi là giới hạn: grant khi đó không cho gì, deny chặn mọi thứ nó bao phủ.

Console giữ các trường này trong phiên bản (không ghi khi ý là mọi bảng hay mọi cột, nên phiên bản cũ giữ nguyên nội dung;
`["*"]` được lưu như không ghi, và `"*"` đi kèm tên bị từ chối), hiển thị chúng ở Policies, Draft, History và Resources,
và liệt kê các cột của một bảng ở Resources (đọc từ Unity Catalog cùng
danh sách bảng). Từ bước B2b ở mục 16.7, form policy chọn catalog, schema, bảng và cột từ cây
Unity Catalog (danh sách đi theo schema và bảng đã chọn); các form Advanced của trang Draft vẫn chỉ sửa entry theo role.

Ở Resources, SELECT và MODIFY của một node schema là quyền mà grant trên mọi bảng của nó cho ("every table"); grant trên một số bảng hiện ở từng bảng đó.
