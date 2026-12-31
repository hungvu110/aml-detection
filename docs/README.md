# AML / Credit portfolio project — documentation bundle

Exported from Claude Docs. Formulas converted to `$$...$$`, diagrams exported as PNG.
SQL comments are in English in both SQL files.

The full IBM dataset (18 files, 6 variants, 431M transactions) has been
profiled on disk. IBM has a customer layer (`Entity ID`) and a bank dimension
(`Bank ID`), so `aml_ibm.silver` gains `account_ext` and `bank`. Each variant
is a separate universe, so `variant` is part of every IBM primary key.
Loaded variants: HI-Large, LI-Large, HI-Small.

The code that implements these documents is in the repo root (see the top-level `README.md` and document 08, section 1.5).

## Vietnamese

| File | Nội dung |
|---|---|
| `vi/01-credit-lifecycle-vi.md` (not in this bundle yet) | Credit lifecycle: thuật ngữ, chỉ số, UC1–UC15 |
| `vi/02-aml-usecase-vi.md` | AML transaction monitoring: UC1–UC6, dataset, ánh xạ pipeline |
| `vi/03-aml-data-model-vi.md` | Data model: schema nguồn, bronze/silver/gold, grain, lineage |
| `vi/06-aml-access-control-vi.md` | Tác nhân (6 vai người, 8 danh tính máy), ma trận phân quyền, kiến trúc thực thi (MinIO, Unity Catalog, Postgres RLS, MLflow, Airflow), kiểm thử âm |
| `vi/07-aml-model-governance-vi.md` | Quản trị mô hình tối thiểu: vai validator và svc-mlops, vòng đời 6 trạng thái, holdout 8 tuần, một bảng Postgres (đã chạy thử), kiểm thử âm |
| `vi/08-aml-data-architecture-vi.md` | Kiến trúc dữ liệu tổng thể: ingestion (replayer), xử lý, lưu trữ, serving, MLOps, phân quyền, governance + chất lượng (DataHub, GX), giám sát Spark (History Server), ngân sách RAM |
| `vi/09-aml-data-generation-plan-vi.md` | Kế hoạch sinh dữ liệu nguồn cho coding agent: AMLGentex, IBM, OpenSanctions, cấy tên, replayer, bộ kiểm thử nghiệm thu |
| `vi/11-aml-source-data-vi.md` | Dữ liệu nguồn: schema và dòng mẫu của từng nguồn (chỉ có tiếng Việt) |
| `vi/12-aml-monitoring-plan-vi.md` | Kế hoạch giám sát: Prometheus, Grafana, Alertmanager; metric và cảnh báo xếp theo mức quan trọng, dashboard, các phase, diễn tập, runbook (kế hoạch, chưa dựng) |
| `vi/13-aml-telegram-alerting-guide-vi.md` | Hướng dẫn từng bước đưa cảnh báo lên Telegram: bot, chat id, Secret, cấu hình Alertmanager, thử, xử lý sự cố |
| `vi/14-aml-access-console-vi.md` | AML Access Console: giao diện quản trị chính sách cho OPA kiểu Ranger (sửa là có hiệu lực sau vài giây, có phiên bản, audit, user và group từ Keycloak); phase 1 đã chạy, lộ trình deny, thời hạn, phân loại, lọc dòng và che cột |
| `vi/15-aml-sql-engine-plan-vi.md` | Chọn engine truy vấn SQL đọc trực tiếp Unity Catalog và Delta (so sánh Trino, Spark Thrift Server, Kyuubi, ClickHouse, DuckDB) và kế hoạch triển khai Spark qua Kyuubi (đề xuất, chưa dựng) |
| `vi/AML_data_model_VI.xlsx` | 5 sheet: đọc trước, catalog & schema, bảng & grain (61 bảng, kèm cột đếm), từ điển 531 dòng, schema nguồn |

## English

| File | Contents |
|---|---|
| `eng/02-aml-usecase-en.md` | AML transaction monitoring: UC1–UC6, datasets, pipeline mapping |
| `eng/03-aml-data-model-en.md` | Data model: source schemas, bronze/silver/gold, grain, lineage |
| `eng/06-aml-access-control-en.md` | Actors (6 human roles, 8 machine identities), permission matrices, enforcement architecture (OPA + Spark extension, MinIO, Unity Catalog, Postgres RLS, MLflow, Airflow), negative tests |
| `eng/07-aml-model-governance-en.md` | Minimal model governance: validator role and svc-mlops, 6-state lifecycle, 8-week holdout, one Postgres table (tested), negative tests |
| `eng/08-aml-data-architecture-en.md` | Overall data architecture: ingestion (replayer), processing, storage, serving, MLOps, access control, governance + quality (DataHub, GX, ODCS), Spark monitoring (History Server), RAM budget |
| `eng/09-aml-data-generation-plan-en.md` | Source data generation plan for a coding agent: AMLGentex, IBM, OpenSanctions, name planting, replayer, acceptance tests |
| `eng/10-handoff-spark-ingestion-en.md` | Handoff for a new working session: what runs today and everything needed to build the Spark job that loads `aml-landing` into `bronze` (English only) |
| `eng/12-aml-monitoring-plan-en.md` | Monitoring plan: Prometheus, Grafana, Alertmanager; metrics and alerts by importance, dashboards, phases, drills, runbook lines (a plan, not built yet) |
| `eng/13-aml-telegram-alerting-guide-en.md` | Step-by-step guide to send alerts to Telegram: bot, chat id, Secret, Alertmanager config, test, troubleshooting |
| `eng/14-aml-access-console-en.md` | AML Access Console: a Ranger-like policy admin UI for OPA (a change takes effect within seconds, with versions, audit, users and groups from Keycloak); phase 1 runs, with the roadmap for denies, end dates, classifications, row filters and column masks |
| `eng/15-aml-sql-engine-plan-en.md` | Choice of an SQL engine that reads Unity Catalog and Delta directly (Trino, Spark Thrift Server, Kyuubi, ClickHouse, DuckDB) and the plan to deploy Spark behind Kyuubi (a proposal, not built yet) |
| `eng/AML_data_model_EN.xlsx` | The same 5 sheets, in English (531 dictionary rows) |

Document numbers are the same in both languages (02 use cases, 03 data model, …); cross-references use these numbers. The English documents use their own diagrams, with labels in English (`*-en.png`).

## Shared

| File | Contents |
|---|---|
| `images/` (at `docs/images/`) | 44 diagrams as PNG (Vietnamese and `*-en.png` pairs), referenced from the md files |
| `aml_erd_postgres.sql` | 55 tables as PostgreSQL, for generating an ERD |
| `aml_unity_catalog_ddl.sql` | 55 tables as Databricks SQL (uses a `${src}` placeholder) |

## Reading the formulas

The md files open with working formulas in GitHub, VS Code (Markdown Preview
Enhanced), Obsidian and Typora. To convert:

```bash
# PDF
pandoc 01-credit-lifecycle-vi.md -o credit.pdf --pdf-engine=xelatex \
       -V mainfont="Arial" --toc
# if a font is missing, swap Arial for "Segoe UI" or "DejaVu Sans"

# HTML — lighter, formulas rendered by MathJax
pandoc 01-credit-lifecycle-vi.md -o credit.html --mathjax --standalone --toc
```

Run the command inside `vi/` or `eng/` so `../images/` resolves, and use that folder's file name (the examples use the Vietnamese 01).

## Generating an ERD

- **dbdiagram.io** — Import → PostgreSQL → paste `aml_erd_postgres.sql`
- **DBeaver** — create an empty database, run the file, open the schema's ERD

## Creating the real tables on Unity Catalog

```bash
sed 's/${src}/amlgentex/g' aml_unity_catalog_ddl.sql > ddl_amlgentex.sql
sed 's/${src}/ibm/g'       aml_unity_catalog_ddl.sql > ddl_ibm.sql
```
