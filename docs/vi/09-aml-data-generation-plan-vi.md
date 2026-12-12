# AML: Kế hoạch sinh dữ liệu nguồn (để giao cho coding agent)

Tài liệu 09 (bản tiếng Anh: `eng/09-aml-data-generation-plan-en.md`). Mô tả từng bước để dựng **phía nguồn** của hệ thống: sinh dữ liệu AMLGentex, chuẩn bị IBM AMLworld, tải và chốt snapshot OpenSanctions, sinh tên và cấy tên cấm vận vào cả hai nguồn, rồi phát lại (replay) từng ngày vào `aml-landing`. Kết quả của tài liệu này là đầu vào của pipeline ở tài liệu 08; mọi thứ sau `aml-landing` (bronze, silver…) **không** thuộc phạm vi ở đây.

Tài liệu viết để đưa thẳng cho một coding agent. Mỗi bước có: mục tiêu, input, output, cách làm, tiêu chí nghiệm thu. Bước nào có điểm chưa kiểm chứng thì ghi rõ "**Kiểm trước**": agent phải kiểm và báo lại trước khi viết code dựa trên giả định đó.

## 0. Quy tắc chung cho agent

1. **Không sửa data model.** Tên bảng, tên cột, kiểu và khoá lấy đúng từ tài liệu 03 và file `AML_data_model_VI.xlsx`. Nếu dữ liệu thật không khớp (ví dụ AMLGentex sinh ra cột khác với tài liệu), dừng lại và báo, không tự đổi schema.
2. **Mọi thứ tái lập được.** Một `master_seed` trong file cấu hình. Mỗi bước lấy seed riêng bằng `sha256(f"{master_seed}:{tên_bước}")`, để đổi một bước không làm đổi kết quả các bước khác. Chạy lại với cùng cấu hình phải ra **cùng sha256** cho mọi file đầu ra.
3. **Không chạm vào dữ liệu gốc.** Thư mục `dataset/ibm/` và snapshot OpenSanctions gốc chỉ đọc. Không ghi bất kỳ file nào vào `dataset/`. Mọi file sinh ra nằm ở `_gen/` hoặc ở `aml-landing`. `.gitignore` của repo phải có `dataset/` và `_gen/`; agent kiểm điều này trước khi chạy bước đầu tiên.
4. **Một hàm chuẩn hoá tên duy nhất,** đặt ở `libs/common/src/aml_common/names.py` (chuẩn hoá tên + hàm điểm, dùng chung với UC2).

Cấu trúc thư mục:

```text
datagen/
  src/aml_datagen/
    config.py              # đọc và kiểm datagen/configs/datagen.yaml
    seeds.py               # seed theo bước
    cli.py                 # lệnh aml-gen ...
    sources/
      opensanctions.py     # B1, B4
      amlgentex.py         # B2, B3
      ibm_presplit.py      # B6
    naming/
      generate.py          # B5
      plant.py             # B6b, B7 (chọn, biến dạng, ghi seed)
      perturb.py           # 6 kiểu biến dạng
    landing/
      staging.py           # B8
      manifest.py          # tạo và kiểm _manifest.json
      store.py             # backend landing cục bộ và S3
      replay.py            # B9
  tests/                   # B10
  configs/
    datagen.yaml
    amlgentex/aml_demo/    # cấu hình seed của AMLGentex
```

Lệnh dòng lệnh (gợi ý):

```bash
aml-gen opensanctions pin --snapshot S0
aml-gen amlgentex run
aml-gen amlgentex inspect
aml-gen ibm presplit --variant HI-Large
aml-gen names build                         # B4 + B5 + B6b + B7
aml-gen staging build                       # B8
aml-gen staging prune --before 2025-02-01   # B9b, dọn các ngày đã thả
aml-gen replay --date 2025-01-01
aml-gen replay --from 2025-01-01 --to 2025-01-31
```

## 3. File cấu hình

```yaml
# datagen/configs/datagen.yaml
master_seed: 20261210
paths:
  work_dir: ./_gen # staging, không phải landing
  opensanctions_dir: ./_gen/opensanctions
landing:
  # chạy trên laptop, qua ingress Traefik (values ở deploy/values/minio); dự phòng: kubectl port-forward svc/minio 9000:9000 -n aml
  # khi chạy trong DAG source_replayer: http://minio.aml.svc:9000
  endpoint: https://minio.aml.localhost
  ca_bundle: ~/.config/aml/tls/ca.crt   # CA của chứng chỉ ingress (CA riêng); không cần khi CA đã nằm trong kho tin cậy của hệ thống
  bucket: aml-landing
  identity: svc-pipeline # khoá lấy từ biến môi trường, không ghi vào file
simulation:
  start_date: 2025-01-01 # business_date của step 0 (AMLGentex)
amlgentex:
  experiment_dir: datagen/configs/amlgentex/aml_demo
  shards: 1 # tăng khi cần quy mô lớn
ibm:
  raw_dir: ./dataset/ibm # chỉ đọc; có 6 biến thể nhưng chỉ dùng các biến thể dưới đây
  variants: # tên biến thể: thư mục con
    HI-Large: large
    LI-Large: large
    HI-Small: small
staging:
  keep_after_drop: false # true thì prune không xoá gì
opensanctions:
  dataset: default
  s0_date: null # B1 điền và khoá lại
  s1_date: null # snapshot demo, mới hơn S0
planting:
  n_amlgentex: 500 # cho cả nguồn, chia theo tỷ lệ số tài khoản mỗi shard
  n_ibm_per_variant: 500 # đã chốt, xem mục 7, điểm 1
  topic_mix: { sanction: 0.6, pep: 0.4 }
  perturbation_mix:
    {
      EXACT: 1,
      TYPO: 1,
      TOKEN_SWAP: 1,
      INITIAL: 1,
      TRANSLITERATION: 1,
      ALIAS: 1,
    }
  collision_threshold: 0.85
faker:
  locales: [en_US, en_GB, sv_SE, de_DE]
```

## 4. Các bước

### B1. Tải và chốt snapshot OpenSanctions

- **Mục tiêu:** có một snapshot S0 cố định dùng cho cả việc cấy tên lẫn chấm điểm, và một snapshot S1 mới hơn chỉ để demo việc sàng lọc lại.
- **Input:** bản tải hàng loạt của OpenSanctions, bộ `default` (gộp cấm vận, PEP và các danh sách khác).
- **Output:** `work_dir/opensanctions/snapshot_date=<S0>/` gồm file gốc, `sha256.txt` và `meta.json` (URL, ngày tải, bộ dữ liệu); tương tự cho S1. Ghi `s0_date` vào cấu hình.
- **Cách làm:** tải bản **FollowTheMoney JSON**, vì cần trường `topics` (sanction, PEP) mà bản Simplified CSV không có. Lưu nguyên file, không sửa.
- **Kiểm trước:** tên file và URL tải hiện hành trên trang bulk của OpenSanctions; cấu trúc một dòng FollowTheMoney (vị trí của `schema`, `properties.name`, `properties.alias`, `properties.topics`, `properties.country`). Điều kiện dùng miễn phí của OpenSanctions áp dụng cho mục đích phi thương mại; ghi lại trong `meta.json`.
- **Nghiệm thu:** chạy lại B1 với cùng `s0_date` không tải lại; sha256 của file S0 khớp `sha256.txt`.

### B2. Sinh dữ liệu AMLGentex

- **Mục tiêu:** sinh mạng giao dịch có nhãn, 365 ngày.
- **Input:** thư mục cấu hình `datagen/configs/amlgentex/<tên>/config/` (`data.yaml`, `accounts.csv`, `degree.csv`, `normalModels.csv`, `alertPatterns.csv`, `demographics.csv`); seed lấy từ `seeds.py`.
- **Output:** cho mỗi shard: `spatial/accounts.csv`, `spatial/alert_models.csv`, `spatial/normal_models.csv`, `temporal/tx_log.parquet`, cùng bản sao cấu hình đã dùng.
- **Cách làm:** chạy bộ sinh theo README của AMLGentex (lệnh dạng `uv run python scripts/generate.py --conf_file experiments/<tên>/config/data.yaml`). Bắt đầu với 10.000 tài khoản × 365 ngày, 1 shard. Ghi lại `random_seed`, `total_steps`, `start_date` và nội dung cấu hình vào `run_config.json` của shard (đây là nguồn của bảng bronze `run_config`).
- **Kiểm trước:** lệnh chạy chính xác và cách truyền seed trong phiên bản AMLGentex đang dùng; ghi commit hash của repo AMLGentex vào `run_config.json`.
- **Nghiệm thu:** chạy hai lần với cùng seed cho cùng sha256 của `tx_log.parquet`. Nếu bộ sinh không tất định, dừng và báo.

### B3. Kiểm schema đầu ra AMLGentex

- **Mục tiêu:** xác nhận file sinh ra khớp tài liệu 03 trước khi làm gì tiếp.
- **Input:** output của B2; bảng cột ở tài liệu 03, mục bronze `aml_amlgentex`.
- **Output:** `work_dir/amlgentex/schema_report.md`: cột thật, kiểu thật, số dòng, phạm vi `step`, so với tài liệu.
- **Cách làm:** đọc schema bằng pyarrow; so với danh sách cột mong đợi (`tx_log`: step, type, amount, nameOrig, nameDest, bankOrig, bankDest, daysInBankOrig/Dest, phoneChangesOrig/Dest, oldbalanceOrig/Dest, newbalanceOrig/Dest, isSAR, patternID, modelType; `accounts.csv`: ACCOUNT_ID, CUSTOMER_ID, INIT_BALANCE, SALARY, AGE, CITY, IS_SAR, BANK_ID; `alert_models`: modelID, type, accountID, isMain, sourceType, phase; `normal_models`: modelID, type, accountID, isMain).
- **Kiểm trước:** README hiện tại của AMLGentex chỉ liệt kê 5 cột cho `accounts.csv` (ACCOUNT_ID, AGE, SALARY, CITY, INIT_BALANCE). Đây là chỗ dễ lệch nhất.
- **Nghiệm thu:** báo cáo không có cột thiếu. Nếu thiếu cột ngoài ba trường hợp có cách xử lý sẵn ở mục 7 điểm 3, **dừng** và gửi báo cáo; data model phải được sửa và duyệt trước.

### B4. Chuẩn bị danh sách ứng viên để cấy

- **Mục tiêu:** từ S0, lấy ra các thực thể có thể cấy tên.
- **Input:** snapshot S0 (B1).
- **Output:** `work_dir/names/candidates.parquet`: entity_id, entity_kind (`PERSON` hoặc `ORG`), name, aliases (list), topics (list), countries (list), name_norm.
- **Cách làm:**
  - `PERSON` lấy từ `schema = Person`; `ORG` lấy từ `Organization`, `Company`, `LegalEntity`.
  - Chỉ giữ tên chữ Latin, có ít nhất 2 từ, dài 5–60 ký tự (tên Faker là chữ Latin; tên khác hệ chữ sẽ không bao giờ khớp và làm hỏng số đo).
  - Gắn nhóm theo `topics`: `sanction` nếu có topic bắt đầu bằng `sanction`, `pep` nếu có `role.pep`; bỏ thực thể không thuộc nhóm nào.
  - Tính `name_norm` bằng `libs/common/src/aml_common/names.py`: bỏ dấu (NFKD), chữ thường, bỏ ký tự không phải chữ hoặc số, sắp xếp các từ, gộp khoảng trắng.
- **Nghiệm thu:** mỗi nhóm (PERSON và ORG × sanction và pep) có ít nhất 5 lần số tên cần cấy; không có `name_norm` rỗng.

### B5. Sinh tên Faker cho AMLGentex và lọc tên vô tình trùng

- **Mục tiêu:** mỗi tài khoản AMLGentex có một tên; không tên Faker nào giống danh sách.
- **Input:** `accounts.csv` mọi shard; `candidates.parquet`; locales trong cấu hình.
- **Output:** `work_dir/names/faker_names.parquet`: shard_id, account_id, customer_name, regen_count.
- **Cách làm:**
  - Tài khoản AMLGentex có tuổi và lương nên coi là cá nhân: sinh `first_name last_name` bằng Faker, locale chọn theo seed của từng tài khoản. Cùng `CUSTOMER_ID` dùng cùng một tên nếu cột này tồn tại (xem B3).
  - So mỗi tên với **toàn bộ** danh sách S0 (không chỉ ứng viên): chuẩn hoá, blocking theo 2 ký tự đầu của mỗi từ đã sắp xếp, tính Jaro-Winkler bằng `rapidfuzz`. Điểm ≥ 0,85 thì sinh lại tên, tối đa 200 lần; quá 200 lần thì báo lỗi. **Chỉ lọc theo điểm thì không xong:** đo trên S0 thật (khoảng 1,9 triệu tên đã chuẩn hoá), 88% tên Faker dạng `tên họ` trùng đúng 1,0 một tên trong S0 và chỉ khoảng 1% có điểm dưới 0,85. Vì vậy mỗi lần sinh còn phải qua một bộ lọc trước: **mọi từ của tên phải chưa xuất hiện trong S0**; rút Faker lại (tối đa 50.000 lần mỗi vòng) cho tới khi thoả, rồi mới tính điểm. Cách này cho khoảng 15% tên qua ngưỡng 0,85 ở mỗi vòng. Chạy song song theo khách hàng; kết quả không phụ thuộc số tiến trình.
- **Nghiệm thu:** không tên Faker nào có điểm ≥ 0,85 với bất kỳ thực thể nào của S0; số tên bằng số tài khoản.

### B6. Cắt trước dữ liệu IBM theo ngày (staging)

- **Mục tiêu:** để replayer chỉ phải chép, không phải đọc lại file 179 triệu dòng mỗi ngày.
- **Input:** `dataset/ibm/<thư mục con>/<variant>_Trans.csv`, `<variant>_Patterns.txt`, `<variant>_accounts.csv` cho mỗi biến thể trong `ibm.variants` (ví dụ `dataset/ibm/large/HI-Large_Trans.csv`). Chạy bước này trên laptop, nơi có dữ liệu; không chạy thành Job k8s.
- **Output:** `work_dir/ibm/<variant>/trans/business_date=D/part-*.parquet`; `patterns` và `accounts` sao nguyên, đổi sang Parquet.
- **Cách làm:** dùng DuckDB đọc CSV theo luồng, đổi hai cột trùng tên `Account` thành `from_account_raw`, `to_account_raw` ngay khi đọc, ghi Parquet partition theo ngày của `Timestamp`. Không đổi giá trị nào khác (bronze giữ nguyên cấu trúc gốc). Thêm cột `variant`.
- **Nghiệm thu:** tổng số dòng các partition bằng số dòng file gốc. Về số ngày: HI-Large có **165 ngày lịch** (2022-08-01 đến 2023-01-12), trong đó 97 ngày đầu (đến 2022-11-05) giữ 99,98% số dòng; 68 ngày sau là phần đuôi của các chuỗi rửa tiền, mỗi ngày chỉ vài nghìn dòng hoặc ít hơn. Con số 97 ở tài liệu 02 là số ngày có lưu lượng đầy đủ. Mọi dòng đều được giữ; không cắt đuôi. LI-Large có 164 ngày, HI-Small 18 ngày.

### B6b. Chọn thực thể IBM để cấy

- **Mục tiêu:** chọn khoảng 500 thực thể mỗi biến thể để thay tên.
- **Input:** `accounts` của biến thể (B6); `candidates.parquet`.
- **Output:** danh sách (variant, entity_id, entity_type, entity_kind cần cấy).
- **Cách làm:** suy `entity_type` từ tiền tố của `Entity Name` (dạng `<loại hình> #<số>`). Ánh xạ: `Individual`, `Sole Proprietorship` → cấy tên `PERSON`; `Corporation`, `Partnership` → cấy tên `ORG`; `Direct`, `Country` → không cấy. Chọn ngẫu nhiên theo seed, **không nhìn nhãn** (`Is Laundering`).
- **Kiểm trước:** số thực thể `Individual` rất ít (tài liệu 03 ghi là loại hiếm); in số lượng theo loại hình trước khi chọn. Việc cấy tên người vào `Sole Proprietorship` đã được chốt (mục 7, điểm 2); thiếu chỗ thì lấy hết số có và báo, không chặn.
- **Nghiệm thu:** mỗi thực thể được chọn tồn tại trong `accounts`; không thực thể nào bị chọn hai lần.

### B7. Cấy tên và biến dạng

![Luồng cấy tên](../images/datagen-02-cay-ten.png)

- **Mục tiêu:** tạo bảng tên cấy cho cả hai nguồn, kèm đáp án.
- **Input:** tài khoản được chọn (AMLGentex: chọn ngẫu nhiên `n_amlgentex` tài khoản, chia theo tỷ lệ số tài khoản mỗi shard, không nhìn `isSAR` hay `IS_SAR`); thực thể IBM từ B6b; `candidates.parquet`; `faker_names.parquet`.
- **Output:**
  - `work_dir/names/customer_name_seed.parquet` (AMLGentex, mọi tài khoản): shard_id, ACCOUNT_ID, customer_name, planted_entity_id, planted_snapshot_date, perturbation_type. Tài khoản không cấy có ba cột cuối là NULL và giữ tên Faker.
  - `work_dir/names/entity_name_seed.parquet` (IBM, chỉ thực thể được cấy): variant, entity_id, entity_name, planted_entity_id, planted_snapshot_date, perturbation_type.
- **Cách làm:**
  - Mỗi tài khoản hoặc thực thể được chọn nhận một ứng viên khác nhau (không dùng lại một thực thể OpenSanctions hai lần trong cùng một nguồn), cùng `entity_kind`, theo tỷ lệ `topic_mix`.
  - Chia đều 6 kiểu biến dạng theo `perturbation_mix`, áp lên tên chính của ứng viên:

| Kiểu              | Cách làm                                                                                                                              | Ví dụ                        |
| ----------------- | ------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------- |
| `EXACT`           | Giữ nguyên                                                                                                                            | Ivan Petrov                  |
| `TYPO`            | 1–2 thao tác: đổi chỗ hai ký tự kề nhau, thay, thêm hoặc bớt một ký tự; không đụng ký tự đầu                                          | Ivan Petorv                  |
| `TOKEN_SWAP`      | Đảo thứ tự các từ                                                                                                                     | Petrov Ivan                  |
| `INITIAL`         | Rút tên đệm (hoặc tên đầu nếu chỉ có 2 từ) thành chữ cái đầu và dấu chấm                                                              | Ivan S. Petrov               |
| `TRANSLITERATION` | Đổi theo bảng cố định: ü→ue, ö→oe, ä→ae, ß→ss, é→e, và cặp phiên âm như v↔w, ph↔f, y↔j; nếu tên không có ký tự nào áp được thì bỏ dấu | Müller → Mueller             |
| `ALIAS`           | Dùng một alias chữ Latin của ứng viên; không có alias thì chọn ứng viên khác                                                          | Tên gọi khác trong `aliases` |

- Tên sau biến dạng phải khác tên gốc, trừ `EXACT`.
- **Nghiệm thu:** đúng `n_*` dòng có `planted_entity_id` mỗi nguồn; mỗi kiểu biến dạng chiếm 1/6 ± 1 dòng; tỷ lệ SAR trong nhóm được cấy nằm trong khoảng tin cậy 95% của tỷ lệ SAR chung (kiểm sự độc lập với nhãn).

### B8. Ghi file nguồn tĩnh vào staging

- **Mục tiêu:** gom mọi file sẽ được thả vào landing, theo đúng bố cục.
- **Input:** output B2, B6, B7.
- **Output:** `work_dir/staging/<src>/<dataset>/...` với các dataset:

| Nguồn         | Dataset                                                                         | Loại          | Thả vào landing khi nào                         |
| ------------- | ------------------------------------------------------------------------------- | ------------- | ----------------------------------------------- |
| amlgentex     | `tx_log`                                                                        | Theo ngày     | Mỗi ngày D: các dòng có `start_date + step = D` |
| amlgentex     | `accounts`, `alert_models`, `normal_models`, `customer_name_seed`, `run_config` | Tĩnh          | Một lần, ở ngày đầu mô phỏng                    |
| ibm           | `trans`                                                                         | Theo ngày     | Mỗi ngày D: partition của B6                    |
| ibm           | `patterns`, `accounts`, `entity_name_seed`                                      | Tĩnh          | Một lần, ở ngày đầu của biến thể                |
| opensanctions | `snapshot`                                                                      | Theo snapshot | S0 ở ngày đầu; S1 khi chạy demo sàng lọc lại    |

- **Cách làm:** cắt `tx_log` theo ngày giống B6. Ghi Parquet (trừ file gốc của OpenSanctions giữ nguyên định dạng).
- **Nghiệm thu:** tổng số dòng `tx_log` theo ngày bằng số dòng `tx_log.parquet`.

### B9. Replayer: thả ngày D vào `aml-landing`

- **Mục tiêu:** giả lập hệ thống nguồn gửi file cuối ngày (tài liệu 08, mục 2.2).
- **Input:** staging (B8), ngày D.
- **Output:** `s3://aml-landing/<src>/<dataset>/business_date=D/part-*.parquet` và `_manifest.json`.
- **Cách làm:**
  - Chép file của ngày D (và file tĩnh nếu D là ngày đầu). Ghi `_manifest.json` **sau cùng**:

```json
{
  "source": "amlgentex",
  "dataset": "tx_log",
  "business_date": "2025-01-01",
  "drop_id": "20261210T091500Z",
  "schema_version": "1",
  "files": [{ "path": "part-00000.parquet", "rows": 2731, "sha256": "…" }],
  "total_rows": 2731,
  "dropped_at": "2026-12-10T09:15:00Z"
}
```

- Landing bất biến: nếu ngày D đã có manifest thì không ghi đè; chạy với `--redrop` thì ghi vào `business_date=D/drop_id=<mới>/` và manifest mới trỏ tới đó.
- Dùng danh tính `svc-pipeline`; khoá MinIO đọc từ biến môi trường.
- Chạy trên laptop: endpoint là `https://minio.aml.localhost` (ingress Traefik với chứng chỉ của CA riêng, values ở `deploy/values/minio`; trỏ `landing.ca_bundle` tới file CA); nếu ingress chưa chạy thì mở `kubectl port-forward svc/minio 9000:9000 -n aml` và dùng `http://localhost:9000`. Nếu không kết nối được MinIO thì dừng với thông báo rõ ràng, không thử lại vô hạn.
- Sau này lệnh này được gói thành DAG `source_replayer` (tài liệu 08); trong tài liệu này chỉ cần CLI.
- **Nghiệm thu:** số dòng và sha256 trong manifest khớp file đã ghi; chạy lại cùng ngày không đổi gì trên landing.

### B9b. Dọn staging sau khi thả

- **Mục tiêu:** không giữ hai bản của cùng một ngày (staging local và MinIO), để tiết kiệm ổ đĩa.
- **Input:** `work_dir/staging/`, ngày giới hạn `--before D`.
- **Output:** các partition `business_date < D` trong staging bị xoá; `work_dir/staging/_pruned.log` ghi lại ngày, dataset, số file đã xoá.
- **Cách làm:**
  - Chỉ xoá một partition khi `_manifest.json` của đúng ngày và dataset đó đã có trên `aml-landing`, và số dòng, sha256 trong manifest khớp file staging. Không khớp thì giữ lại và báo.
  - Không bao giờ xoá file tĩnh (accounts, patterns, hai bảng seed, run_config), snapshot OpenSanctions, hay bất cứ gì trong `dataset/`.
  - Có cờ `--dry-run` để in danh sách sẽ xoá mà không xoá.
  - `keep_after_drop: true` thì lệnh không xoá gì.
- **Lưu ý:** sau khi dọn, muốn thả lại một ngày đã xoá thì phải chạy lại B6 hoặc B8 cho ngày đó. Vì mọi bước tất định (quy tắc 2), file sinh lại giống hệt.
- **Nghiệm thu:** sau `prune --before D`, staging không còn ngày nào < D đã có manifest khớp; mọi ngày đó vẫn đọc được trên landing; `--dry-run` không thay đổi gì.

### B10. Bộ kiểm thử nghiệm thu

Viết bằng `pytest` trong `datagen/tests/`, chạy được với cấu hình nhỏ (500 tài khoản AMLGentex, một phần nhỏ của HI-Small) trong CI.

| #   | Kiểm tra                                                                                                                                                                                                                                                       | Bước    |
| --- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------- |
| D1  | Cùng cấu hình chạy hai lần cho cùng sha256 mọi file trong staging                                                                                                                                                                                              | Tất cả  |
| D2  | Schema AMLGentex khớp tài liệu 03                                                                                                                                                                                                                              | B3      |
| D3  | Không tên Faker nào khớp S0 với điểm ≥ 0,85                                                                                                                                                                                                                    | B5      |
| D4  | Số tên cấy mỗi nguồn đúng cấu hình; không dùng lại một thực thể OpenSanctions                                                                                                                                                                                  | B7      |
| D5  | Phân bố 6 kiểu biến dạng đều                                                                                                                                                                                                                                   | B7      |
| D6  | Tỷ lệ SAR của nhóm được cấy không khác tỷ lệ chung (kiểm định tỷ lệ, mức 5%)                                                                                                                                                                                   | B7      |
| D7  | Mọi tên `EXACT` có điểm 1,0 với tên gốc; mọi tên khác `EXACT` khác tên gốc                                                                                                                                                                                     | B7      |
| D8  | IBM: `entity_type` của thực thể được cấy khớp `entity_kind` của tên cấy                                                                                                                                                                                        | B6b, B7 |
| D9  | Tổng số dòng theo ngày bằng số dòng nguồn, cho cả `tx_log` và `trans`                                                                                                                                                                                          | B6, B8  |
| D10 | Manifest khớp file; chạy lại không ghi đè landing                                                                                                                                                                                                              | B9      |
| D11 | Không file nào trong staging hay landing chứa cột nhãn ngoài các dataset vốn là đáp án (`tx_log`, `alert_models`, `normal_models`, `trans`, `patterns`, hai bảng seed, và `accounts` của AMLGentex vì cột `IS_SAR` nằm ngay trong file nguồn, xem tài liệu 03) | B8, B9  |
| D12 | `prune` chỉ xoá ngày đã có manifest khớp trên landing; không xoá file tĩnh; `--dry-run` không thay đổi gì                                                                                                                                                      | B9b     |

## 5. Ranh giới với phần sau

Những việc **không** làm trong kế hoạch này, để tránh agent làm lấn:

- Nạp bronze, tách nhãn sang `aml_labels`, dựng `screening_truth` theo `account_key`: thuộc job silver (tài liệu 03). Với IBM, `screening_truth` có một dòng cho **mỗi tài khoản** của thực thể được cấy.
- Chuẩn hoá `watchlist_entity` từ snapshot: thuộc DAG OpenSanctions (tài liệu 08, mục 2.1), nhưng phải dùng **cùng** hàm `libs/common/src/aml_common/names.py`.
- UC2 và UC6.

## 6. Thứ tự làm và mốc

| Mốc | Gồm          | Xong khi                                                                             |
| --- | ------------ | ------------------------------------------------------------------------------------ |
| M1  | B1, B2, B3   | Có S0 đã khoá; AMLGentex sinh tất định; báo cáo schema không lệch (hoặc đã báo lệch) |
| M2  | B4, B5       | Có danh sách ứng viên và tên Faker sạch                                              |
| M3  | B6, B6b, B7  | Có hai bảng seed, D4–D8 đạt                                                          |
| M4  | B8, B9, B9b  | Thả được một ngày vào MinIO rồi dọn staging của ngày đó, D9, D10, D12 đạt            |
| M5  | B10 trong CI | Toàn bộ D1–D12 chạy trong GitHub Actions với cấu hình nhỏ                            |

## 7. Các quyết định đã chốt

Các điểm trước đây còn mở đã được chốt như dưới đây. Chọn theo tiêu chí: số đo UC2 ở các tài liệu sau phải có đủ mẫu cho từng nhóm, và agent không bị chặn bởi điểm chưa rõ.

1. **Số tên cấy cho IBM: 500 mỗi biến thể** (`n_ibm_per_variant: 500`), tổng 1.500 cho IBM, cộng 500 cho AMLGentex. Ba biến thể là ba vũ trụ riêng, mỗi biến thể được đo riêng; 500 chia 6 kiểu biến dạng cho khoảng 83 mẫu mỗi kiểu, đủ để tính recall theo kiểu biến dạng ở UC2.
2. **Tên người được cấy vào `Sole Proprietorship`** cùng với `Individual`. Nếu số thực thể đủ điều kiện (`Individual` + `Sole Proprietorship`) ít hơn số tên người cần cấy thì lấy hết số có, ghi thiếu bao nhiêu vào báo cáo của B6b và **không** chặn pipeline; không cấy tên người vào `Corporation` hay `Partnership`. Số tên `ORG` lấy theo tỷ lệ thực thể đủ điều kiện, phần còn lại của `n_ibm_per_variant` dồn cho nhóm chưa hết chỗ.
3. **Điểm cần kiểm khi chạy (B1, B3) không chặn toàn bộ công việc:**
   - B3 cho phép ba chỗ lệch có cách xử lý cố định, và phải ghi vào `schema_report.md` cùng đề xuất sửa data model để duyệt sau: thiếu `CUSTOMER_ID` thì coi mỗi `ACCOUNT_ID` là một khách hàng (một tên cho mỗi tài khoản); thiếu `IS_SAR` thì suy từ `tx_log` (tài khoản có ít nhất một giao dịch `isSAR = 1` ở `nameOrig` hoặc `nameDest`); thiếu `BANK_ID` thì suy từ `bankOrig` hoặc `bankDest` đầu tiên trong `tx_log`. Thiếu bất kỳ cột nào khác thì **dừng** như cũ.
   - B1: nếu cấu trúc FollowTheMoney JSON khác mô tả, chỉ sửa phần đọc file (reader) và ghi cấu trúc thực vào `meta.json`; không sửa kết quả của B4 về mặt ngữ nghĩa.
4. **Kết quả đã kiểm trên dữ liệu thật (2026-12-11):** `entities.ftm.json` đúng cấu trúc mô tả (dòng JSON, `schema`, `properties.name/alias/topics/country`). `accounts.csv` của AMLGentex (commit `4b9a69d`) **có đủ 8 cột**; README của họ đã cũ, nên B3 đạt mà không cần cách xử lý dự phòng. Sau lọc B4: 675.310 `PERSON/pep`, 36.854 `PERSON/sanction`, 23.197 `ORG/sanction`. OpenSanctions không có tổ chức PEP nên `topic_mix` chỉ chia cho `PERSON`; mọi `ORG` được cấy là `sanction`.
5. **`HI-Large_Patterns.txt` bị cắt cụt** ở đúng 4 MiB (4.194.304 byte), giữa một case `SCATTER-GATHER`. B6 bỏ nguyên case cuối không có dòng `END` (14 dòng) và ghi vào `patterns_report.json`; 5.042 case còn lại đủ. Nếu cần đủ, tải lại file gốc.
6. **Đơn vị cấy tên:** khách hàng (`CUSTOMER_ID`) với AMLGentex, thực thể (`Entity ID`) với IBM; `n_*` là số đơn vị, không phải số dòng tài khoản. `perturbation_mix` và `topic_mix` được chia chính xác theo số đơn vị (lệch tối đa 1). Một thực thể OpenSanctions chỉ dùng một lần trong cả nguồn IBM (không dùng lại giữa các biến thể).
7. **Bố cục landing cho IBM:** `ibm/<dataset>/variant=<V>/business_date=D/part-*.parquet`, manifest nằm cùng thư mục và có thêm trường `variant`. `business_date` là ngày thật của `Timestamp` (2022-…), còn AMLGentex chạy trên lịch mô phỏng bắt đầu ở `simulation.start_date`; `aml-gen replay --date D` thả mọi nguồn có ngày D. File tĩnh IBM thả ở ngày đầu của biến thể; snapshot S0 thả ở `start_date`. S1 chỉ ghim được khi OpenSanctions có bản mới hơn S0, bằng `aml-gen opensanctions pin --snapshot S1`, rồi `aml-gen replay --date D --snapshot S1`.

## Nguồn

- AMLGentex: https://github.com/aidotse/AMLGentex
- OpenSanctions, dữ liệu hàng loạt: https://www.opensanctions.org/docs/bulk/
- OpenSanctions, định dạng Simplified CSV: https://www.opensanctions.org/docs/bulk/csv/
- OpenSanctions, điều kiện dùng miễn phí: https://www.opensanctions.org/docs/commercial/exemption/
