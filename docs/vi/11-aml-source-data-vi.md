# Dữ liệu nguồn: schema và dòng mẫu

Mô tả dữ liệu **thô**, trước khi vào `bronze`. Dòng mẫu lấy từ file thật (dấu `…` là đã cắt bớt).

## 1. Tổng quan

| Nguồn         | Là gì                                                         | Định dạng gốc             | Thời gian dữ liệu    |
| ------------- | ------------------------------------------------------------- | ------------------------- | -------------------- |
| IBM AML       | Giao dịch giả lập, nhiều ngân hàng, nhiều loại tiền           | CSV + TXT                 | 2022 đến đầu 2023    |
| AMLGentex     | Giao dịch giả lập cho một ngân hàng (`bank_a`), do ta tự sinh | Parquet + CSV             | 2025-01-01, 365 ngày |
| OpenSanctions | Danh sách trừng phạt, người có chức vụ (PEP)                  | JSON, mỗi dòng một object | Bản chụp 2026-12-10  |
| Tên bổ sung   | Tên ta tự tạo để gắn cho khách hàng và pháp nhân              | Parquet                   | Không theo ngày      |

IBM và AMLGentex là **hai thế giới riêng**, không nối với nhau. IBM lại chia thành các bộ (`variant`) cũng độc lập: `HI-Small`, `HI-Large`, `LI-Large`. Cùng một mã tài khoản ở hai bộ **không** phải là một tài khoản.

## 2. IBM AML

Ba file cho mỗi bộ. Ví dụ dưới lấy từ `HI-Small`.

### 2.1 Giao dịch: `<variant>_Trans.csv`

| Cột                                     | Ý nghĩa                                                                   |
| --------------------------------------- | ------------------------------------------------------------------------- |
| `Timestamp`                             | Thời điểm, đến phút                                                       |
| `From Bank`                             | Mã ngân hàng gửi (chuỗi, có thể có số 0 ở đầu)                            |
| `Account` (thứ 1)                       | Tài khoản gửi                                                             |
| `To Bank`                               | Mã ngân hàng nhận                                                         |
| `Account` (thứ 2)                       | Tài khoản nhận                                                            |
| `Amount Received`, `Receiving Currency` | Số tiền và loại tiền bên nhận                                             |
| `Amount Paid`, `Payment Currency`       | Số tiền và loại tiền bên gửi                                              |
| `Payment Format`                        | `Cheque`, `Credit Card`, `ACH`, `Cash`, `Reinvestment`, `Wire`, `Bitcoin` |
| `Is Laundering`                         | **Nhãn**: 1 = rửa tiền, 0 = bình thường                                   |

```csv
Timestamp,From Bank,Account,To Bank,Account,Amount Received,Receiving Currency,Amount Paid,Payment Currency,Payment Format,Is Laundering
2022/09/01 00:20,010,8000EBD30,010,8000EBD30,3697.34,US Dollar,3697.34,US Dollar,Reinvestment,0
2022/09/01 00:20,03208,8000F4580,001,8000F5340,0.01,US Dollar,0.01,US Dollar,Cheque,0
2022/09/01 00:00,03209,8000F4670,03209,8000F4670,14675.57,US Dollar,14675.57,US Dollar,Reinvestment,0
```

Lưu ý: hai cột trùng tên `Account`, và file **không** sắp theo thời gian.

### 2.2 Tài khoản: `<variant>_accounts.csv`

| Cột              | Ý nghĩa                                          |
| ---------------- | ------------------------------------------------ |
| `Bank Name`      | Tên ngân hàng                                    |
| `Bank ID`        | Mã ngân hàng (số, **không** có số 0 ở đầu)       |
| `Account Number` | Mã tài khoản                                     |
| `Entity ID`      | Mã chủ sở hữu; một chủ có thể có nhiều tài khoản |
| `Entity Name`    | Tên chủ sở hữu (tên chung chung)                 |

```csv
Bank Name,Bank ID,Account Number,Entity ID,Entity Name
National Bank of Laramie,10,8000EBD30,800D232D0,Partnership #1
Sappo Cooperative Bank,3208,8000F4580,8008EEA70,Partnership #2
Arbor Savings Bank,1,8000F5340,800AA5D20,Corporation #1
```

**Cách nối với giao dịch:** dùng cặp (mã ngân hàng, mã tài khoản), và đổi `From Bank` sang số trước khi so: `"010"` thành `10`.

### 2.3 Mẫu rửa tiền: `<variant>_Patterns.txt`

File chữ, gồm từng khối. Mỗi khối là một vụ rửa tiền; các dòng bên trong có cùng cột với file giao dịch.

```text
BEGIN LAUNDERING ATTEMPT - FAN-OUT:  Max 16-degree Fan-Out
2022/09/01 00:06,021174,800737690,012,80011F990,2848.96,Euro,2848.96,Euro,ACH,1
2022/09/01 04:33,021174,800737690,020,80020C5B0,8630.40,Euro,8630.40,Euro,ACH,1
…
```

Có 8 loại mẫu: `FAN-OUT`, `FAN-IN`, `CYCLE`, `STACK`, `BIPARTITE`, `GATHER-SCATTER`, `SCATTER-GATHER`, `RANDOM`.

## 3. AMLGentex

### 3.1 Giao dịch: `tx_log.parquet`

| Cột                                    | Ý nghĩa                                                                                  |
| -------------------------------------- | ---------------------------------------------------------------------------------------- |
| `step`                                 | Số ngày tính từ 2025-01-01 (0 đến 364)                                                   |
| `type`                                 | `TRANSFER`, `CASH`, `INITALBALANCE` (nạp số dư ban đầu; nguồn viết sai chính tả như vậy) |
| `amount`                               | Số tiền                                                                                  |
| `nameOrig`, `nameDest`                 | Tài khoản gửi, nhận. `-2` = tiền từ bên ngoài vào, `-1` = tiền chi ra ngoài              |
| `bankOrig`, `bankDest`                 | `bank_a`, `source` (ngoài vào), `sink` (chi ra)                                          |
| `oldbalanceOrig`, `newbalanceOrig`     | Số dư bên gửi trước và sau                                                               |
| `oldbalanceDest`, `newbalanceDest`     | Số dư bên nhận trước và sau                                                              |
| `daysInBankOrig`, `daysInBankDest`     | Số ngày đã là khách hàng                                                                 |
| `phoneChangesOrig`, `phoneChangesDest` | Số lần đổi số điện thoại                                                                 |
| `isSAR`                                | **Nhãn**: 1 = đáng ngờ                                                                   |
| `patternID`                            | Mã nhóm mẫu hành vi, `-1` = không thuộc mẫu nào                                          |
| `modelType`                            | Mã loại mẫu: `0` không có mẫu, `10`–`15` mẫu bình thường, `1`–`8` mẫu đáng ngờ           |

| step | type          | amount    | nameOrig | nameDest | bankOrig | bankDest | oldbalanceOrig | newbalanceOrig | isSAR | patternID | modelType |
| ---- | ------------- | --------- | -------- | -------- | -------- | -------- | -------------- | -------------- | ----- | --------- | --------- |
| 0    | INITALBALANCE | 163068.91 | -2       | 0        | source   | bank_a   | 0.00           | 0.00           | 0     | -1        | 0         |
| 1    | TRANSFER      | 629.70    | 0        | -1       | bank_a   | sink     | 163068.91      | 162439.21      | 0     | -1        | 0         |
| 5    | TRANSFER      | 632.51    | 6249     | 862      | bank_a   | bank_a   | 226158.18      | 225525.67      | 1     | 28284     | 4         |

(Bảng mẫu bỏ bớt vài cột cho gọn.)

### 3.2 Tài khoản: `accounts.csv`

| Cột                     | Ý nghĩa                                        |
| ----------------------- | ---------------------------------------------- |
| `ACCOUNT_ID`            | Mã tài khoản, chính là `nameOrig` / `nameDest` |
| `CUSTOMER_ID`           | Mã khách hàng                                  |
| `INIT_BALANCE`          | Số dư ban đầu                                  |
| `SALARY`, `AGE`, `CITY` | Lương, tuổi, thành phố (giả lập)               |
| `IS_SAR`                | **Nhãn**: tài khoản đáng ngờ                   |
| `BANK_ID`               | Luôn là `bank_a`                               |

```csv
ACCOUNT_ID,CUSTOMER_ID,INIT_BALANCE,SALARY,AGE,CITY,IS_SAR,BANK_ID
0,C_0,163068.91,11089.24,21,city_1,false,bank_a
1,C_1,150338.70,45715.39,49,city_5,false,bank_a
2,C_2,110931.15,24510.94,33,city_1,false,bank_a
```

### 3.3 Thành viên của các mẫu

`alert_models.csv` (mẫu **đáng ngờ**):

```csv
modelID,type,accountID,isMain,sourceType,phase
0,fan_out,1747,true,TRANSFER,0
0,fan_out,4687,false,TRANSFER,0
0,fan_out,281,false,TRANSFER,0
```

`normal_models.csv` (mẫu **bình thường**):

```csv
modelID,type,accountID,isMain
1,single,5234,True
1,single,8263,False
2,fan_out,4113,False
```

`isMain` là tài khoản trung tâm của mẫu.

**Lưu ý:** `modelID` không bằng `patternID` trong `tx_log`. Ở dữ liệu hiện tại, với giao dịch đáng ngờ: `modelID = patternID - 28246`. Con số này đổi nếu sinh lại dữ liệu.

### 3.4 Cấu hình lần chạy: `run_config.json`

Ghi lại cách dữ liệu được sinh ra để làm lại được: `random_seed`, `total_steps` (365), `start_date`, `amlgentex_commit`, và toàn bộ tham số.

## 4. OpenSanctions

File `entities.ftm.json` (khoảng 2,6 GB). Mỗi dòng là một object; object nào cũng có khung chung:

| Trường                                   | Ý nghĩa                                                               |
| ---------------------------------------- | --------------------------------------------------------------------- |
| `id`                                     | Mã duy nhất                                                           |
| `schema`                                 | Loại: `Person`, `Organization`, `Company`, `Sanction`, `Occupancy`, … |
| `caption`                                | Tên hiển thị                                                          |
| `datasets`                               | Lấy từ danh sách nào                                                  |
| `properties`                             | Thuộc tính, **khác nhau theo loại**, giá trị nào cũng là mảng         |
| `first_seen`, `last_seen`, `last_change` | Mốc thời gian                                                         |
| `target`                                 | `true` = đối tượng chính của danh sách                                |

```jsonl
{"id":"NK-245arpDkLm74auKv2h9w3m","schema":"Organization","caption":"Japanese Red Army","datasets":["us_state_terrorist_orgs",…],"properties":{"name":["Japanese Red Army","Japanese Red Army (JRA)"],"topics":["sanction"],…},"target":true}
{"id":"abuja-mou-det-01dce652…","schema":"Sanction","caption":"Sanction","datasets":["abuja_mou_detention"],"properties":{"entity":["NK-B9C9usdLF2PXAZ7Bb2GubT"],"authority":["Abuja Memorandum of Understanding"],"endDate":["2021-12-10"],…},…}
{"id":"NK-222ZEryAX3VL524jzxqth9","schema":"Occupancy","caption":"Occupancy","datasets":["wd_peps"],"properties":{"holder":["Q63764445"],"post":["Q63758845"],"startDate":["2015-04-02"],…},"target":false}
```

- `Sanction` là **lệnh** trừng phạt, trỏ tới đối tượng qua `properties.entity`.
- `Occupancy` nói **ai** (`holder`) giữ **chức vụ** nào (`post`).

Giấy phép: chỉ dùng miễn phí cho mục đích phi thương mại.

## 5. Tên bổ sung (ta tự tạo)

Dữ liệu giả lập không có tên thật để so với danh sách trừng phạt. Ta tạo tên bằng Faker, rồi **cài** một số tên lấy từ OpenSanctions (phần lớn đã làm sai lệch chút ít) để có thứ mà tìm.

`customer_name_seed` (AMLGentex, mỗi tài khoản một dòng):

| shard_id | ACCOUNT_ID | customer_name     | planted_entity_id | perturbation_type |
| -------- | ---------- | ----------------- | ----------------- | ----------------- |
| s00      | 0          | Friedlinde Drub   | _(trống)_         | _(trống)_         |
| s00      | 1          | Erdmute Schönland | _(trống)_         | _(trống)_         |

`entity_name_seed` (IBM, 500 tên cài mỗi bộ):

| variant  | entity_id   | entity_name                | planted_entity_id         | perturbation_type |
| -------- | ----------- | -------------------------- | ------------------------- | ----------------- |
| HI-Large | 2AA02E86F90 | LTD CUCINA LA              | icijol-55007303           | TOKEN_SWAP        |
| HI-Large | 2AA02E8C570 | JINAN KEWwEI OPTICS CO LTD | NK-38M8mpKM3tvJNUKPGSjy2J | TYPO              |

- `planted_entity_id` có giá trị = tên được cài, trỏ về `id` trong OpenSanctions. Cả hai bảng còn có cột `planted_snapshot_date`.
- `perturbation_type` là kiểu làm lệch: `EXACT` (giữ nguyên), `TYPO`, `TOKEN_SWAP` (đảo từ), `INITIAL` (viết tắt), `TRANSLITERATION` (phiên âm), `ALIAS` (bí danh).
- Tên trong `entity_name_seed` **không** ghi đè vào file tài khoản IBM; nối qua `entity_id` = `Entity ID`.
- Cột `planted_*` và `perturbation_type` là **đáp án** để chấm điểm, mô hình không được nhìn thấy.

## 6. Khi vào `aml-landing` thì khác gì

Đường dẫn: `<nguồn>/<tập>/[variant=…/]business_date=<ngày>/`.

| Dữ liệu       | Thay đổi                                                                                                      |
| ------------- | ------------------------------------------------------------------------------------------------------------- |
| IBM giao dịch | Parquet, chia theo ngày; hai cột `Account` đổi thành `from_account_raw`, `to_account_raw`; thêm `variant`     |
| IBM tài khoản | Parquet, thêm `variant`                                                                                       |
| IBM mẫu       | Parquet, mỗi giao dịch một dòng, thêm `variant`, `attempt_id`, `pattern_type`, `pattern_detail`, `row_number` |
| AMLGentex     | Parquet; thêm `shard_id`; `tx_log` chia theo ngày                                                             |
| OpenSanctions | Giữ nguyên file JSON                                                                                          |
