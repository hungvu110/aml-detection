# AML: Quản trị mô hình ở mức tối thiểu

Tài liệu 07, nối tiếp tài liệu 06 (phân quyền). Mục tiêu: đủ để chứng minh **người làm ra mô hình không phải người kiểm định nó**, và **mô hình chỉ chạy sau khi được kiểm định**, mà không thêm hệ thống mới. Các thay đổi kéo theo ở tài liệu khác đã được duyệt và áp dụng ngày 10/12/2026 (mục 7).

## 1. Quyết định đã chốt

| # | Câu hỏi | Quyết định |
|---|---|---|
| Q1 | Mô hình nào chịu quản trị | M1 đến M4 |
| Q2 | Quá hạn kiểm định lại | Chỉ gắn cờ, không chặn |
| Q3 | Tập kiểm định ngoài thời gian (holdout) | 8 tuần dữ liệu cuối, chỉ validator đọc được |
| Q4 | Rule và ngưỡng (R1…) | Chưa đưa vào quy trình này |

Về nguồn khung: ý tưởng "effective challenge" (người kiểm định độc lập với người phát triển) đến từ hướng dẫn SR 11-7. Theo các bản tóm tắt của EY và IBM, SR 11-7 đã được thay bằng SR 26-2 (tháng 4/2026); **tôi chưa đọc văn bản gốc**, nên tài liệu chỉ dùng nguyên tắc chung: kiểm định độc lập và giám sát liên tục. Quy định của NHNN **chưa được kiểm tra**.

## 2. Vai trò: một vai mới, một danh tính máy mới

| Vai | Làm gì | Tài liệu 06 | Ghi chú |
|---|---|---|---|
| Developer | Xây feature, huấn luyện, nộp mô hình | `analyst` (có sẵn) | Không đọc holdout |
| Validator | Kiểm định độc lập; kết luận đạt hoặc không đạt | **Nhóm mới `validator`** | Đọc được holdout; kết luận của validator **cũng là phê duyệt** |
| `svc-mlops` | Huấn luyện theo lịch, chạy gate, kích hoạt bản đã kiểm định, giám sát | **Danh tính máy mới** | Chỉ danh tính này được ghi alias `champion` |
| `auditor` | Đọc toàn bộ vết | `auditor` (có sẵn) | Không đổi |

Hai thứ đã bỏ so với bản đầu: vai **approver** riêng (kết luận của validator đã là phê duyệt) và vai **owner** (chỉ cần một người chịu trách nhiệm, ghi ở tài liệu; không cần quyền kỹ thuật). Cái mất đi: không còn một chữ ký thứ hai ở phía nghiệp vụ. Nếu sau này cần, thêm lại bằng một trạng thái `APPROVED` và một vai, không phải làm lại thiết kế.

Dòng "mô hình lên `champion`: `analyst` đề xuất, `mlro` duyệt" ở bảng 4.3 của tài liệu 06 sẽ đổi thành "`analyst` nộp, `validator` kiểm định, `svc-mlops` kích hoạt" (mục 7).

## 3. Vòng đời

![vòng đời mô hình](../images/governance-01-vong-doi-model.png)

*Hình: vòng đời một phiên bản mô hình · ai được chuyển trạng thái nào*

| Bước | Trạng thái | Ai | Điều kiện |
|---|---|---|---|
| 1 | `DRAFT` | Developer | Huấn luyện; `trainset_manifest` ghi đầu vào |
| 2 | `SUBMITTED` | Developer | Test tự động đạt (gồm kiểm tra không rò rỉ nhãn, T13); khoá hash artifact và `run_id` MLflow, từ đây không đổi |
| 3 | `VALIDATED` hoặc `REJECTED` | Validator (khác developer) | Tái tạo kết quả từ hash đã khoá; chấm trên holdout 8 tuần; ghi báo cáo vào MinIO, đường dẫn lưu trong `report_uri` (bắt buộc) |
| 4 | `ACTIVE` | `svc-mlops` | Chỉ từ `VALIDATED`; hash phải khớp bản đã khoá; gán alias `champion`; bản cũ thành `RETIRED` |
| 5 | Giám sát | `svc-mlops` | Ghi `gold.model_monitoring` như hiện có; quá 12 tháng kể từ lúc kiểm định thì hiện cờ ở view |
| 6 | Rollback | `svc-mlops` | Đưa bản `RETIRED` về `ACTIVE`; vì `RETIRED` chỉ đến được từ `ACTIVE`, bản đó chắc chắn từng được kiểm định |

**Holdout 8 tuần** (Q3): 8 tuần cuối, không dùng khi huấn luyện hay chọn ngưỡng; chứa nhãn nên thuộc nhóm nhạy cảm nhất (C5), đặt trong catalog nhãn, chỉ validator đọc được. Mỗi chu kỳ kiểm định lại lấy một holdout mới, vì holdout dùng lặp lại sẽ dần bị "lộ".

**Một mô hình đang chạy thử (02/01/2027).** Mô hình giao dịch của IBM không đạt khi xem holdout (tìm được 78% số vụ, trong khi cần 85%), nhưng chủ dự án vẫn chọn cho nó chạy song song với các luật. Nó ở trạng thái `ACTIVE`, vì chỉ file đã được duyệt mới được chấm điểm, nhưng mọi cảnh báo của nó đều mang cờ `is_shadow` và không ai xử lý chúng. Điều này cố định trong code của job chấm điểm, không thêm trạng thái mới. Muốn cảnh báo của nó có hiệu lực thì phải có quyết định khác, dựa trên những ngày chưa ai xem.

**Không có** các thứ sau, cố ý: trạng thái riêng cho chạy song song (shadow), tự hạ mô hình khi drift, tầng rủi ro (tier), bảng phát hiện/phê duyệt riêng, khoá đối tượng cho bằng chứng. Mỗi thứ là một trạng thái hoặc một bảng nữa; thêm khi có nhu cầu thật.

## 4. Một bảng, một hàm trên Postgres (đã chạy thử)

Cùng mẫu với vòng đời case ở tài liệu 06 (mục 7.3): role chỉ có `SELECT`, mọi chuyển trạng thái đi qua một hàm `SECURITY DEFINER`.

**Đã có trong repo từ 02/01/2027:** `deploy/helm/postgres/files/aml_ops.model_gov.sql`, do Job provisioner của chart Postgres chạy, trong một database riêng là `aml_ops`. File đó mới là bản có hiệu lực; mẫu dưới đây chỉ nêu ý tưởng. Cần biết:

- **Thiếu hash thì bị từ chối.** Ở bản mẫu đầu, `svc-mlops` kích hoạt được bản `VALIDATED` mà không đưa hash: so sánh với giá trị thiếu cho ra NULL, và `IF NOT (NULL)` không báo lỗi. G1 đến G10 mới thử hash sai, chưa thử thiếu hash. Bản mẫu cũng đã được sửa (`IS NOT TRUE`).
- **`model_gov.draft(model_id)`** tạo phiên bản kế tiếp ở trạng thái `DRAFT`, chỉ dành cho `role_developer`. Các vai chỉ có quyền đọc bảng, nên thiếu hàm này thì không phiên bản nào bắt đầu được.
- **Kiểm tra dạng dữ liệu:** hash là 64 chữ số thập lục phân; báo cáo không được để trống, và bước nào cũng phải khai ai thực hiện.
- **`run_id` của MLflow** được đóng băng cùng hash (`mlflow_run_id`), và mỗi run chỉ nộp được một lần. Mỗi file cũng vậy, cho đến khi bị `REJECTED`.

**Tài khoản đăng nhập** là `model_developer` và `model_mlops`, mỗi cái thuộc đúng một vai (`deploy/values/postgres/values.yaml`), và `model_validator`, chỉ AML Access Console giữ. Chỉ file mà `report_uri` trỏ tới mới là kết luận: file khác trong `aml-evidence` là lần thử đã bị Postgres từ chối. Tài khoản của bên này không bao giờ được là thành viên vai của bên kia: `app.user_id` là do tài khoản tự khai, nên việc tách người xây và người kiểm định dựa vào hai tài khoản khác nhau.

```sql
CREATE SCHEMA IF NOT EXISTS model_gov;

CREATE TABLE model_gov.model_version (
    model_id        text NOT NULL,
    version         int  NOT NULL,
    status          text NOT NULL DEFAULT 'DRAFT'
        CHECK (status IN ('DRAFT','SUBMITTED','VALIDATED','REJECTED','ACTIVE','RETIRED')),
    developer       text NOT NULL,
    validator       text,
    artifact_sha256 text,          -- hash artifact, khoá lúc nộp
    mlflow_run_id   text UNIQUE,   -- artifact nằm ở đâu, khoá cùng lúc
    report_uri      text,          -- báo cáo kiểm định (file trong MinIO)
    validated_at    date,
    PRIMARY KEY (model_id, version),
    CONSTRAINT validator_not_developer CHECK (validator IS NULL OR validator <> developer)
);
CREATE UNIQUE INDEX one_active_per_model ON model_gov.model_version (model_id) WHERE status = 'ACTIVE';

ALTER TABLE model_gov.model_version ENABLE ROW LEVEL SECURITY;
CREATE POLICY see_all ON model_gov.model_version FOR SELECT USING (true);

CREATE ROLE role_developer NOLOGIN;
CREATE ROLE role_validator NOLOGIN;
CREATE ROLE role_mlops     NOLOGIN;
CREATE ROLE role_auditor   NOLOGIN;
GRANT USAGE  ON SCHEMA model_gov TO role_developer, role_validator, role_mlops, role_auditor;
GRANT SELECT ON model_gov.model_version TO role_developer, role_validator, role_mlops, role_auditor;

-- Chỉ gắn cờ, không chặn: bản ACTIVE đã kiểm định quá 12 tháng thì hiện ở view này.
CREATE VIEW model_gov.v_revalidation_overdue AS
SELECT model_id, version, validated_at,
       validated_at + interval '12 months' AS due_on,
       validated_at + interval '12 months' < current_date AS overdue
FROM model_gov.model_version WHERE status = 'ACTIVE';
GRANT SELECT ON model_gov.v_revalidation_overdue TO role_developer, role_validator, role_mlops, role_auditor;

CREATE OR REPLACE FUNCTION model_gov.transition(p_model text, p_version int, p_to text,
                                                p_sha text DEFAULT NULL, p_report text DEFAULT NULL, p_run text DEFAULT NULL)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER
SET search_path = model_gov, pg_temp
AS $$
DECLARE
    v model_version%ROWTYPE;
    a text := current_setting('app.user_id');
    r text := replace(current_setting('role'), 'role_', '');
BEGIN
    SELECT * INTO v FROM model_version WHERE model_id = p_model AND version = p_version FOR UPDATE;
    IF NOT FOUND THEN RAISE EXCEPTION 'model % v% not found', p_model, p_version; END IF;

    IF (
        (r = 'developer' AND v.status = 'DRAFT'     AND p_to = 'SUBMITTED' AND a = v.developer
                         AND p_sha IS NOT NULL AND p_run IS NOT NULL) OR
        (r = 'validator' AND v.status = 'SUBMITTED' AND p_to IN ('VALIDATED','REJECTED')
                         AND a <> v.developer AND p_report IS NOT NULL) OR
        (r = 'mlops'     AND v.status = 'VALIDATED' AND p_to = 'ACTIVE'  AND p_sha = v.artifact_sha256) OR
        (r = 'mlops'     AND v.status = 'RETIRED'   AND p_to = 'ACTIVE'  AND p_sha = v.artifact_sha256) OR  -- rollback
        (r = 'mlops'     AND v.status = 'ACTIVE'    AND p_to = 'RETIRED')
    ) IS NOT TRUE THEN      -- NOT (...) would let a missing hash pass
        RAISE EXCEPTION 'transition % -> % not allowed for role % (actor %)', v.status, p_to, r, a;
    END IF;

    IF p_to = 'ACTIVE' THEN  -- bản ACTIVE cũ rời đi
        UPDATE model_version SET status = 'RETIRED' WHERE model_id = p_model AND status = 'ACTIVE';
    END IF;

    UPDATE model_version SET
        status          = p_to,
        artifact_sha256 = CASE WHEN p_to = 'SUBMITTED' THEN p_sha ELSE artifact_sha256 END,
        mlflow_run_id   = CASE WHEN p_to = 'SUBMITTED' THEN p_run ELSE mlflow_run_id END,
        validator       = CASE WHEN v.status = 'SUBMITTED' THEN a ELSE validator END,
        report_uri      = CASE WHEN v.status = 'SUBMITTED' THEN p_report ELSE report_uri END,
        validated_at    = CASE WHEN v.status = 'SUBMITTED' THEN current_date ELSE validated_at END
     WHERE model_id = p_model AND version = p_version;
END $$;

REVOKE ALL ON FUNCTION model_gov.transition(text,int,text,text,text,text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION model_gov.transition(text,int,text,text,text,text)
      TO role_developer, role_validator, role_mlops;
```

Ràng buộc nằm ở `CHECK validator <> developer`, trong điều kiện của hàm, và trong chỉ mục duy nhất một bản `ACTIVE` mỗi mô hình. Quá hạn kiểm định lại **không** nằm trong hàm, đúng quyết định Q2. Giới hạn: bản mẫu chưa có nhật ký kiểm toán riêng; dùng nhật ký Postgres chung của tài liệu 06.

## 5. Ánh xạ sang các thành phần

| Thành phần | Việc phải làm |
|---|---|
| Keycloak | Thêm nhóm `validator`; thêm client máy `svc-mlops` |
| OPA / MinIO | Holdout chỉ cho `validator`: OPA lọc dòng với `analyst`, MinIO chặn prefix với `svc-mlops` (tài liệu 06, mục 6.5); bucket bằng chứng bật versioning |
| MLflow | Chỉ `svc-mlops` ghi alias `champion`. MLflow không có quyền riêng cho alias: ai đăng ký được phiên bản thì đặt được alias. Vì vậy chỉ `svc-mlops` được sửa mô hình, còn `analyst` nộp qua DAG (đã kiểm chứng 02/01/2027, `deploy/images/mlflow/e2e`) |
| Airflow | Hai DAG mới: `model_train_submit` (đã có cho mô hình giao dịch IBM từ 02/01/2027, kèm báo cáo cạnh file trong MLflow; train, gate, nộp) và `model_promote` (có từ 02/01/2027; kích hoạt một bản `VALIDATED`, do người bấm chạy, để không mô hình nào tự chạy khi chưa ai quyết định). DAG này tính lại hash của file trong MLflow, vì Postgres không thấy được file, và chỉ chuyển `champion` sau khi Postgres đã chấp nhận. Bản `champion` chấm điểm trong `score_transfers_ibm` (`svc-detect`, chỉ có quyền đọc trong MLflow). Giám sát dùng DAG sẵn có |
| Postgres | Schema `model_gov` như mục 4 |

## 6. Kiểm thử âm

Từ 02/01/2027, CI chạy G1 đến G10 trên Postgres 17 (`deploy/helm/postgres/tests/test_model_gov.py`). Trước đó, G1 đến G10 **đã chạy thật trên Postgres 16** với bản mẫu ở mục 4 (19 kiểm tra gồm cả đường đi đúng; tất cả đạt). G12 chạy trong CI từ 02/01/2027 (`deploy/images/mlflow/e2e/mlflow_e2e.py`). G11 chưa chạy.

| # | Danh tính | Hành động | Kết quả đúng | Đã chạy |
|---|---|---|---|---|
| G1 | Developer | Tự kiểm định mô hình mình nộp | Lỗi `transition` | Có |
| G2 | Developer | `UPDATE` trực tiếp trạng thái | Từ chối | Có |
| G3 | Validator | Kiểm định bản chưa nộp (`DRAFT`) | Lỗi `transition` | Có |
| G4 | `svc-mlops` | Kích hoạt với hash khác bản đã nộp | Lỗi `transition`, kể cả khi thiếu hash | Có |
| G5 | `svc-mlops` | Kích hoạt bản chưa kiểm định | Lỗi `transition` | Có |
| G6 | Validator | Kết luận không kèm báo cáo | Lỗi `transition` | Có |
| G7 | Validator | Tự kích hoạt mô hình | Lỗi `transition` | Có |
| G8 | `svc-mlops` | Rollback về bản đã kiểm định | Thành công | Có |
| G9 | `svc-mlops` | Kích hoạt bản `DRAFT` hoặc `REJECTED` | Lỗi `transition` | Có |
| G10 | `svc-mlops` | Gỡ bản quá hạn kiểm định lại | Thành công; cờ chỉ hiện ở view | Có |
| G11 | `analyst`, `svc-mlops` | Đọc nhãn trong 8 tuần holdout | `analyst`: 0 dòng (lọc dòng OPA); `svc-mlops`: 403 (MinIO) | Chưa |
| G12 | Người dùng thường | Ghi alias `champion` trên MLflow | Từ chối | Có |

## 7. Đã áp dụng vào tài liệu khác (duyệt ngày 10/12/2026)

- **Tài liệu 06 (cả hai ngôn ngữ):** thêm vai `validator` (mục 2.1, ma trận 4.1, 9 user Keycloak) và danh tính `svc-mlops`; sửa dòng "lên `champion`" ở 4.3 và quy tắc bốn mắt trong `policy.yaml`; `mlro` thôi duyệt mô hình; xếp holdout 8 tuần vào C5 và thêm cách chặn holdout ở 6.5 (lọc dòng OPA cho `analyst`, Deny MinIO cho `svc-mlops`); thêm G1–G12 vào 8.1.
- **Data model:** schema `model_gov` nằm ở kho vận hành Postgres, cùng chỗ với `case_mgmt`; tài liệu 03 và 04 có mục trỏ về đây. Không thêm vào file ERD lakehouse. `gold.model_monitoring` giữ nguyên.

## 8. Chưa kiểm chứng

Hình dạng input của OPA provider trong UC OSS 0.8; quy định NHNN. Ở dự án một người, "độc lập" nghĩa là độc lập về danh tính và quyền, không phải về con người; nên nói rõ điều này khi trình bày dự án.
