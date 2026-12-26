# Pipeline ELT & Kho Dữ Liệu World Bank (Global Development DWH)

> Kho dữ liệu phát triển và kinh tế vĩ mô toàn cầu xây từ World Bank Open Data API v2 theo kiến trúc Medallion ELT, phục vụ phân tích đa chiều theo quốc gia, khu vực và nhóm thu nhập.

[![Python](https://img.shields.io/badge/Python-3.12+-3776AB.svg?style=flat&logo=python&logoColor=white)](https://www.python.org/)
[![Airflow](https://img.shields.io/badge/Apache_Airflow-3.4.0-017CEE.svg?style=flat&logo=apacheairflow&logoColor=white)](https://airflow.apache.org/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-18-4169E1.svg?style=flat&logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![dbt Core](https://img.shields.io/badge/dbt_Core-1.12.7-FF694B.svg?style=flat&logo=dbt&logoColor=white)](https://www.getdbt.com/)
[![Parquet](https://img.shields.io/badge/Apache_Arrow-Parquet-3178C6.svg?style=flat&logo=apache&logoColor=white)](https://arrow.apache.org/)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED.svg?style=flat&logo=docker&logoColor=white)](https://www.docker.com/)

---

## 1. Tổng quan (Overview)

**World Bank Global Development ELT** là hệ thống Data Engineering đầu-cuối (end-to-end) tự động thu thập các chỉ số kinh tế vĩ mô và phát triển toàn cầu từ **World Bank Open Data API (v2)** vào kho dữ liệu **PostgreSQL**, biến đổi dữ liệu bằng **dbt** theo kiến trúc **Medallion (Bronze → Silver → Gold + Error Quarantine)** và điều phối toàn bộ luồng chạy bằng **Apache Airflow 3.4.0** trên Docker.

### Dự án giải quyết vấn đề gì?
- **API phân trang dung lượng lớn dễ gián đoạn:** Các endpoint của World Bank trả về hàng nghìn trang dữ liệu theo từng cặp quốc gia – năm cho hàng trăm chỉ số, dễ gặp timeout, giới hạn tốc độ (rate limit) hoặc lỗi giữa chừng.
- **Nhiều bẫy phân tích trong dữ liệu thô:** Dữ liệu gốc từ World Bank trộn lẫn **217 quốc gia độc lập** với **79 thực thể tổng hợp** (`World`, khu vực địa lý, nhóm thu nhập), chứa cả chỉ số cộng được và không cộng được (`%`, tỉ số, bình quân đầu người), đồng thời có nhiều bản ghi bị thiếu mã `country_iso3` (ví dụ `XD`, `XM`, `XN`, `XT`, `XY`).
- **Thiếu khả năng khôi phục và kiểm soát chất lượng:** Các script chạy thủ công dễ nạp trùng dữ liệu khi retry và không lưu vết được nguyên nhân các bản ghi lỗi bị loại bỏ.

### Tại sao dự án này cần thiết?
Hệ thống xây dựng một nền tảng Data Warehouse bền vững, có tính idempotent (chạy lại không trùng lặp) và giám sát được từng bước, giúp chuyên viên BI và Data Analyst truy vấn ngay các bảng Star Schema và Analytical Marts đã làm sạch mà không lo cộng trùng hay phải xử lý lại JSON thô.

### Mục tiêu
- Xây dựng pipeline **ELT tự động**, chịu lỗi tốt với cơ chế checkpoint, tự động chạy tiếp (`auto-resume`) và quét dữ liệu tăng dần theo cửa sổ lùi (`incremental lookback`).
- Trích xuất dữ liệu quốc gia, metadata chỉ số và hơn 500 chuỗi thời gian chỉ số từ World Bank REST API v2 ra các file **Parquet** có kiểm tra toàn vẹn.
- Nạp dữ liệu thô vào PostgreSQL (`bronze`) theo transaction nguyên tử bằng PostgreSQL `COPY`, chống nạp trùng theo `batch_id` và giữ nguyên bản gốc dưới dạng `raw_payload` (`JSONB`).
- Biến đổi dữ liệu bằng **17 model dbt** từ tầng làm sạch Silver sang mô hình Star Schema và các Analytical Marts ở tầng Gold.
- Đảm bảo **Data Quality** thông qua **100 bài kiểm thử dbt tự động** và bảng cách ly lỗi tập trung `error.dq_error_logs`.
- Điều phối linh hoạt 3 chế độ nạp Bronze và chạy riêng lẻ toàn bộ 17 bảng dbt bằng **Apache Airflow 3.4.0** (`LocalExecutor`) trên Docker.

---

## 2. Kiến trúc hệ thống (Architecture)

Pipeline được thiết kế theo **kiến trúc Medallion ELT** và điều phối tập trung bằng Apache Airflow 3.4.0:

```text
World Bank API v2 ──► Extract (Python Streaming) ──► Raw Parquet Staging ──► Load (PostgreSQL COPY)
                                                                                    │
                                                                                    ▼
BI / Phân tích & dbt Docs ◄── Gold Marts & Star Schema ◄── Tầng Silver ◄── Tầng Bronze (+ elt_metadata)
                                        │
                                        ▼
                       Cách ly lỗi (error.dq_error_logs) & 100 dbt Tests
```

```mermaid
flowchart LR
    API["World Bank API v2\n(Countries, Metadata, Indicators)"] --> EXT["Python Streaming Extract\n+ Checkpoint (elt_metadata)"]
    EXT --> PQ["Raw Parquet nội bộ\n(data/*.parquet)"]
    PQ --> BRONZE["PostgreSQL: bronze\n(raw_worldbank_*)"]

    subgraph DBT["Biến đổi bằng dbt Core (17 bảng)"]
        BRONZE --> SILVER["silver\n3 Staging + 2 Intermediate"]
        SILVER --> GOLD_CORE["gold (Star Schema)\n4 Dim + 1 Bridge + 1 Fact"]
        GOLD_CORE --> GOLD_MART["gold (Analytics Marts)\n5 bảng Analytical Mart"]
        BRONZE -.-> ERR["error.dq_error_logs\nCách ly lỗi & Test Alert"]
        SILVER -.-> ERR
        GOLD_CORE -.-> ERR
    end

    GOLD_MART --> BI["BI Dashboard / Truy vấn SQL"]
    DBT --> DOCS["dbt Docs Catalog & Lineage"]

    AF["Apache Airflow 3.4.0\n25 Tasks / 4 TaskGroup Medallion"] -. Điều phối .-> EXT
    AF -. Điều phối .-> BRONZE
    AF -. Điều phối .-> DBT
```

---

## 3. Công nghệ sử dụng (Tech Stack)

| Thành phần | Công nghệ / Phiên bản | Vai trò |
|------------|-----------------------|---------|
| **Python** | 3.12+ | Trích xuất API dạng streaming, đọc/ghi Parquet, nạp PostgreSQL `COPY`, quản lý checkpoint và khôi phục lỗi |
| **PostgreSQL** | 18 (DWH) / 16 (Airflow DB) | Kho dữ liệu đích (`WorldBank_DWH`) và cơ sở dữ liệu metadata cho Airflow |
| **dbt Core** | `dbt-core 1.12.7`, `dbt-postgres 1.11.0`, `dbt-utils 1.4.1` | Biến đổi SQL tầng Silver/Gold/Error, nạp tăng dần (`merge`), 100 bài kiểm thử DQ và tạo Data Catalog |
| **Apache Airflow** | `3.4.0` (`LocalExecutor`, Task SDK) | Điều phối luồng chạy, rẽ nhánh nguồn Bronze (API / Parquet / Skip), retry riêng từng bảng và theo dõi log |
| **Apache Arrow / Pandas** | `pyarrow >= 26.0`, `pandas >= 3.0` | Lưu trữ file Raw Parquet theo cột có ép kiểu chuẩn và xử lý theo từng chunk |
| **psycopg** | `psycopg[binary] >= 3.3` | Nạp dữ liệu tốc độ cao bằng PostgreSQL `COPY` và quản trị trạng thái trong transaction |
| **Docker & Compose** | Stack nhiều service | Đóng gói và vận hành đồng bộ Airflow 3 (`apiserver`, `scheduler`, `dag-processor`, `triggerer`, `postgres`) |
| **Git** | Quy trình nhánh feature | Quản lý phiên bản mã nguồn và tách commit rõ ràng theo từng hạng mục |

---

## 4. Nguồn dữ liệu (Data Sources)

Toàn bộ dữ liệu được lấy từ **World Bank Open Data API v2** (Mã nguồn `source_id = 2` — *World Development Indicators*):

| Tập dữ liệu | Endpoint API | Định dạng lưu thô | Bảng Bronze đích |
|---|---|---|---|
| **Quốc gia & Nhóm tổng hợp** | `/v2/country` | Parquet (`raw_worldbank_countries.parquet`) | `bronze.raw_worldbank_countries` |
| **Metadata chỉ số & Chủ đề** | `/v2/source/{id}/indicator` | Parquet (`raw_worldbank_indicator_metadata.parquet`) | `bronze.raw_worldbank_indicator_metadata` |
| **Chuỗi thời gian giá trị chỉ số** | `/v2/country/all/indicator/{code}` | Parquet tách theo chỉ số (`raw_worldbank_indicators__<code>.parquet`) | `bronze.raw_worldbank_indicators` |

Mỗi bảng ở tầng Bronze đều lưu giữ bản ghi JSON gốc trong cột `raw_payload` (`JSONB`) cùng các cột siêu dữ liệu truy vết (`extracted_at`, `batch_id`, `source_endpoint`, `ingestion_run_id`, `ingested_at`).

---

## 5. Cấu trúc dự án (Project Structure)

```text
worldbank-elt-pipeline/
│
├── airflow/
│   ├── dags/
│   │   └── worldbank_elt_pipeline.py       # DAG hợp nhất 3 chế độ Bronze (25 task, 4 TaskGroup Medallion)
│   └── Dockerfile                          # Image Airflow 3.4.0 tích hợp venv riêng /opt/venvs/pipeline
│
├── dbt_transform/
│   ├── macros/
│   │   ├── generate_schema_name.sql        # Định tuyến trực tiếp tên schema (silver, gold, error)
│   │   └── log_dbt_test_errors.sql         # Hook on-run-end tự động ghi nhận cảnh báo/lỗi từ dbt test
│   ├── models/
│   │   ├── staging/                        # 3 bảng Silver Staging + source.yml + cấu hình test
│   │   ├── intermediate/                   # 2 bảng Silver Intermediate (chủ đề & độ phủ dữ liệu)
│   │   ├── marts/
│   │   │   ├── core/                       # 6 bảng Gold Star Schema (Dim, Bridge, Fact)
│   │   │   └── analytics/                  # 5 bảng Gold Analytical Marts (Vĩ mô & Độ phủ)
│   │   ├── errors/                         # Bảng tập trung error.dq_error_logs + test
│   │   └── docs.md                         # Các khối định nghĩa nghiệp vụ dùng chung cho dbt Docs
│   ├── tests/                              # Các bài test SQL đơn lẻ (singular tests)
│   ├── dbt_project.yml
│   ├── packages.yml
│   └── profiles.yml
│
├── src/
│   ├── config/
│   │   ├── logger.py                       # Ghi log có cấu trúc tập trung ra logs/pipeline.log
│   │   ├── pipeline.yml                    # Cấu hình mặc định cho load_mode, chunk_size, incremental, backfill
│   │   └── settings.py                     # Nạp cấu hình kết hợp từ .env và pipeline.yml
│   ├── extract/
│   │   ├── api_client.py                   # HTTP client tự động retry và giãn cách tránh rate limit
│   │   ├── extractor.py                    # Trích xuất phân trang dạng streaming từ World Bank API
│   │   └── parser.py                       # Làm phẳng JSON và chuẩn hóa schema Arrow/Parquet
│   ├── load/
│   │   ├── loader.py                       # Nạp PostgreSQL COPY nguyên tử (append/upsert/replace)
│   │   ├── serializer.py                   # Tuần tự hóa dữ liệu CSV/JSONB phục vụ COPY
│   │   └── sql_ops.py                      # Tạo DDL và câu lệnh gộp bảng staging vào Bronze
│   ├── pipeline/
│   │   ├── extract_stage.py                # Giai đoạn 1: API -> Parquet + lưu checkpoint từng task
│   │   ├── load_stage.py                   # Giai đoạn 2: Parquet -> Bronze + tự kết nối lại DB khi rớt mạng
│   │   ├── load_only.py                    # Chế độ offline --load-only (nạp Parquet sẵn có, không gọi API)
│   │   └── runner.py                       # Điều phối chạy ingestion và lập kế hoạch incremental
│   ├── reliability/
│   │   ├── checkpoints.py                  # Lưu trạng thái extract/load của từng chỉ số
│   │   ├── incremental.py                  # Lập kế hoạch chạy tăng dần theo API lastupdated & lookback_years
│   │   ├── recovery.py                     # Khôi phục file Parquet lỗi & ánh xạ đường dẫn Windows <-> Linux
│   │   ├── runs.py                         # Quản lý vòng đời mỗi phiên chạy ingestion_run_id
│   │   ├── schema.py                       # Khởi tạo schema và bảng trạng thái elt_metadata
│   │   └── watermarks.py                   # Truy vấn mốc dữ liệu cao nhất (high-watermark) đã nạp
│   └── storage/
│       ├── database.py                     # Quản lý kết nối PostgreSQL & backfill cột raw_payload JSONB
│       └── parquet_io.py                   # Ghi file tạm .parquet.tmp an toàn & kiểm tra chất lượng Parquet
│
├── data/                                   # Thư mục lưu file Raw Parquet cục bộ (đã gitignore)
├── logs/                                   # Log tập trung pipeline.log & dbt.log (đã gitignore)
├── docker-compose.yml                      # Hạ tầng Airflow 3.4.0 kèm xoay vòng log Docker
├── main.py                                 # Điểm chạy CLI bằng Python
├── requirements.txt
├── .env.example
├── .dockerignore
├── .gitignore
└── README.md
```

---

## 6. Luồng xử lý dữ liệu (Data Pipeline & Workflow)

Dự án áp dụng mô hình **ELT** (**Extract → Load Bronze → Transform trực tiếp trong PostgreSQL bằng dbt**) và điều phối bằng Apache Airflow 3.4.0.

### 6.1. Trích xuất (Extract)
- Tự động khám phá danh sách chỉ số từ World Bank Source `2` (giới hạn qua `--max-indicators`, mặc định `500`) và kiểm tra mốc cập nhật `lastupdated` của API.
- Lập kế hoạch **nạp tăng dần (incremental)** dựa trên watermark trong `elt_metadata` và cửa sổ lùi `lookback_years: 3` để bỏ qua các chỉ số chưa đổi và chỉ lấy phần năm mới/cập nhật.
- Đọc dữ liệu phân trang dạng streaming theo từng lô (`chunk_size: 5000`), ghi vào file tạm `.parquet.tmp`, kiểm tra toàn vẹn (số dòng, schema, `batch_id`) rồi mới đổi tên nguyên tử sang `data/*.parquet`.
- Lưu checkpoint từng chỉ số vào `elt_metadata.ingestion_checkpoints`, hỗ trợ tự chạy tiếp (`auto-resume`) khi bị gián đoạn và tự động **ánh xạ đường dẫn chéo Windows ↔ Linux** khi chạy giữa máy host và Docker container.

### 6.2. Biến đổi (Transform)
- Chạy trực tiếp trên PostgreSQL bằng **dbt Core** qua **17 model SQL**:
  - **Tầng Silver (`silver`):** Khử trùng lặp từ Bronze theo khóa nghiệp vụ mới nhất (`ingested_at DESC, extracted_at DESC`), ép kiểu tọa độ và năm hợp lệ (`1960–2100`), tự động khôi phục các bản ghi thiếu `country_iso3` thông qua bảng ánh xạ `country_iso2` (`XD/XM/XN/XT/XY` → `HIC/LIC/LMC/UMC/INX`), tách nhiều chủ đề của chỉ số (`int_indicator_topics`) và tính độ phủ dữ liệu (`int_indicator_completeness`).
  - **Tầng Gold Core (`gold`):** Xây dựng mô hình **Kimball Star Schema** (`dim_country`, `dim_indicator`, `dim_year`, `dim_topic`, `bridge_indicator_topic` và bảng `fact_indicator_values` chạy incremental).
  - **Tầng Gold Analytics (`gold`):** Tổng hợp **5 bảng Analytical Marts** phục vụ BI, nổi bật là bảng tăng trưởng YoY/5 năm/10 năm `mart_indicator_growth` dùng chiến lược incremental `merge` theo lát cắt bị ảnh hưởng, bảng chỉ số vĩ mô dạng ngang `mart_country_macro_wide`, bảng tổng hợp khu vực/thu nhập và các bảng đánh giá độ phủ dữ liệu.
  - **Tầng Error (`error`):** Tổng hợp mọi bản ghi lỗi từ Bronze, Silver, Gold và kết quả lỗi từ `dbt test` vào bảng `error.dq_error_logs`.

### 6.3. Nạp dữ liệu (Load) & Điều phối
- Stream trực tiếp từng file Parquet hợp lệ vào bảng `bronze` qua PostgreSQL `COPY` trong transaction nguyên tử.
- Hỗ trợ 3 chế độ nạp (`append`, `upsert`, `replace`), tự bỏ qua batch đã tồn tại (`skip_duplicate_batch: true`) và tự động kết nối lại DB khi gặp lỗi mạng tạm thời (`db_max_retries: 3`).
- Hỗ trợ chế độ **`--load-only`** (`parquet_to_bronze` trên Airflow) để nạp lại toàn bộ file Parquet có sẵn trên đĩa mà không cần gọi lại API.
- Điều phối bằng **Airflow 3.4.0** với 1 DAG thống nhất gồm **25 task**: rẽ nhánh 3 chế độ Bronze (`api_to_bronze`, `parquet_to_bronze`, `skip_bronze`) và tách riêng **17 bảng dbt thành 17 task độc lập** trong 4 `TaskGroup` (`silver_layer`, `gold_star_schema`, `gold_analytics_marts`, `quality_and_docs`), mỗi task dùng `--target-path /tmp/dbt_targets/<model>` riêng để chạy song song an toàn và cho phép retry/clear đúng từng bảng bị lỗi.

---

## 7. Mô hình hóa dữ liệu (Data Modeling)

Kho dữ liệu PostgreSQL (`WorldBank_DWH`) được chia thành **5 schema** rõ ràng:

| Schema | Vai trò | Danh sách bảng / model |
|---|---|---|
| `bronze` | Lưu dữ liệu thô nguyên bản từ API | `raw_worldbank_countries`, `raw_worldbank_indicator_metadata`, `raw_worldbank_indicators` |
| `elt_metadata` | Quản trị trạng thái & checkpoint | `ingestion_runs`, `ingestion_checkpoints` |
| `silver` | Dữ liệu đã làm sạch, chuẩn hóa & bổ sung | `stg_worldbank_countries`, `stg_worldbank_indicator_metadata`, `stg_worldbank_indicator_values` *(inc)*, `int_indicator_topics`, `int_indicator_completeness` |
| `gold` | Star Schema + Analytical Marts | **Core (6):** `dim_country`, `dim_indicator`, `dim_year`, `dim_topic`, `bridge_indicator_topic`, `fact_indicator_values` *(inc)*<br>**Marts (5):** `mart_country_macro_wide`, `mart_indicator_growth` *(inc)*, `mart_region_income_summary`, `mart_data_coverage_by_indicator`, `mart_data_coverage_by_country` |
| `error` | Cách ly lỗi & nhật ký kiểm thử DQ | `dq_error_logs` *(inc)* |

### Sơ đồ Star Schema tầng Gold

```mermaid
erDiagram
    dim_country ||--o{ fact_indicator_values : "country_key"
    dim_indicator ||--o{ fact_indicator_values : "indicator_key"
    dim_year ||--o{ fact_indicator_values : "year_key"
    dim_indicator ||--o{ bridge_indicator_topic : "indicator_key"
    dim_topic ||--o{ bridge_indicator_topic : "topic_key"

    dim_country {
        varchar country_key PK
        varchar country_iso3 UK
        varchar country_name
        varchar region_name
        varchar income_level_name
        boolean is_aggregate
    }

    dim_indicator {
        varchar indicator_key PK
        varchar indicator_code UK
        varchar indicator_name
        boolean is_additive
        varchar quality_tier
        numeric null_rate_since_2000
    }

    dim_year {
        integer year_key PK
        integer decade
        varchar period_group
    }

    dim_topic {
        varchar topic_key PK
        varchar topic_id UK
        varchar topic_name
    }

    bridge_indicator_topic {
        varchar bridge_key PK
        varchar indicator_key FK
        varchar topic_key FK
        numeric weighting_factor
    }

    fact_indicator_values {
        varchar fact_key PK
        varchar country_key FK
        varchar indicator_key FK
        integer year_key FK
        double indicator_value
        timestamptz ingested_at
    }
```

---

## 8. Chất lượng dữ liệu & Kiểm thử (Data Quality & Testing)

Chất lượng dữ liệu được kiểm soát xuyên suốt từ lúc ghi file đến khi hoàn tất tầng phân tích:

- **Kiểm tra toàn vẹn Parquet (`src/storage/parquet_io.py`):** Mọi file Parquet sau khi trích xuất đều được xác thực footer, số dòng khớp thực tế, đủ cột metadata và khớp `batch_id`. File hỏng sẽ tự động được trích xuất lại từ API.
- **Tự động khôi phục & cách ly lỗi:** Các dòng thiếu `country_iso3` ở Bronze được tầng Silver tự khôi phục bằng `country_iso2` (`action_taken = 'RECOVERED_IN_SILVER'`); các dòng không thể cứu hoặc năm ngoài khoảng `[1960, 2100]` bị cách ly (`QUARANTINED`) khỏi luồng dữ liệu sạch.
- **100 bài kiểm thử dbt tự động:**
  - **Generic tests:** Kiểm tra `not_null`, `unique`, `relationships` (toàn vẹn khóa ngoại trên toàn bộ Star Schema), `accepted_values` và khóa tổ hợp `dbt_utils.unique_combination_of_columns`.
  - **Singular SQL tests:**
    - `assert_bridge_weighting_sums_to_one.sql`: đảm bảo tổng trọng số `weighting_factor` theo từng chỉ số luôn bằng `1.0` (chống đếm trùng khi gom nhóm theo chủ đề).
    - `assert_no_orphan_topics_for_indicators.sql`: đảm bảo 100% chỉ số trong `dim_indicator` đều có liên kết trong `bridge_indicator_topic`.
- **Bảng nhật ký lỗi tập trung (`error.dq_error_logs`):** Gom toàn bộ lỗi schema ở Bronze, lỗi khóa mồ côi ở Silver, cảnh báo bất thường nghiệp vụ ở Gold (GDP/dân số âm, tỉ lệ thất nghiệp ngoài `[0, 100]`) và bản ghi `TEST_ALERT` được macro `on-run-end` `log_dbt_test_errors` tự động ghi nhận.

Chạy toàn bộ kiểm thử chất lượng dữ liệu bằng dbt:

```bash
dbt test --project-dir dbt_transform --profiles-dir dbt_transform --log-path logs
```

---

## 9. Cài đặt & Cấu hình (Installation & Configuration)

### Yêu cầu môi trường

- **Python** 3.12+ (nếu chạy CLI trực tiếp trên máy)
- **PostgreSQL** 18 cho kho dữ liệu đích `WorldBank_DWH` (Airflow DB dùng PostgreSQL 16 trong Docker Compose)
- **Docker** và **Docker Compose** (khuyến nghị để chạy Airflow 3.4.0)

### Cài đặt

1. **Clone mã nguồn:**

```bash
git clone https://github.com/phamminhtoan-de/worldbank-elt-pipeline.git
cd worldbank-elt-pipeline
```

2. **Tạo môi trường ảo Python và cài đặt thư viện (nếu chạy CLI trực tiếp trên máy):**

```bash
python -m venv .venv
# Windows (PowerShell)
.\.venv\Scripts\Activate.ps1
# Linux / macOS
source .venv/bin/activate

pip install -r requirements.txt
pip install "dbt-core==1.12.7" "dbt-postgres==1.11.0"
```

3. **Cài đặt gói mở rộng của dbt:**

```bash
dbt deps --project-dir dbt_transform --profiles-dir dbt_transform
```

### Cấu hình biến môi trường

Sao chép file mẫu `.env.example` thành `.env`:

```bash
cp .env.example .env
```

Điền thông tin kết nối PostgreSQL Data Warehouse (`TGT_DB_*`), cấu hình World Bank API (`WORLD_BANK_*`) và cấu hình Docker Airflow 3 (`AIRFLOW_*`) trong file `.env`. Đảm bảo database `WorldBank_DWH` trên PostgreSQL đã khởi chạy.

---

## 10. Hướng dẫn chạy & Giám sát (Execution & Monitoring)

### Cách 1: Chạy qua Apache Airflow + Docker Compose (Khuyến nghị)

Build và khởi chạy toàn bộ stack Airflow 3.4.0:

```bash
docker compose up -d --build
```

Truy cập giao diện Airflow Web UI tại **http://localhost:8080** (tài khoản cấu hình trong `.env`, mặc định `airflow` / `airflow`), bỏ tạm dừng (unpause) DAG `worldbank_elt_pipeline` rồi bấm **Trigger DAG w/ config** để chọn 1 trong 3 chế độ:

| `bronze_mode` | Hành vi thực thi |
|---|---|
| `api_to_bronze` | Gọi World Bank API → ghi Parquet (`data/`) → nạp PostgreSQL `bronze` → chạy 17 bảng dbt → Test & Docs |
| `parquet_to_bronze` | Không gọi API; nạp trực tiếp từ các file Parquet sẵn có (`--load-only`) → `bronze` → chạy 17 bảng dbt → Test & Docs |
| `skip_bronze` | Bỏ qua tầng Bronze; chỉ chạy lại toàn bộ các tầng dbt Silver → Gold → Error → Test & Docs |

Các tham số cấu hình thêm trên giao diện Trigger: `data_dir` (mặc định `data`), `fresh` (`false`), `max_indicators` (`500`) và `dbt_full_refresh` (`false`).

### Cách 2: Chạy trực tiếp qua CLI cục bộ

**1. Nạp dữ liệu tầng Bronze (Python):**

```bash
# Chạy đầy đủ API -> Parquet -> PostgreSQL Bronze (có auto-resume & incremental)
python main.py --max-indicators 500

# Chỉ nạp từ các file Parquet sẵn có trên đĩa (không gọi API)
python main.py --load-only --data-dir data

# Tạo phiên chạy mới hoàn toàn thay vì resume checkpoint cũ
python main.py --fresh --mode append
```

**2. Chạy biến đổi dbt, kiểm thử và xem tài liệu:**

```bash
dbt run --project-dir dbt_transform --profiles-dir dbt_transform --log-path logs
dbt test --project-dir dbt_transform --profiles-dir dbt_transform --log-path logs
dbt docs generate --project-dir dbt_transform --profiles-dir dbt_transform --log-path logs
dbt docs serve --project-dir dbt_transform --profiles-dir dbt_transform
```

### Giám sát & Nhật ký (Monitoring & Logging)

- **Airflow Web UI (`http://localhost:8080`):** Theo dõi trực quan toàn bộ **25 task** (thời gian chạy, log chi tiết và khả năng Clear/Retry độc lập từng bảng trong 17 bảng dbt qua 4 `TaskGroup`).
- **Nhật ký kiểm soát lỗi (`error.dq_error_logs`):** Truy vấn tập trung toàn bộ các dòng lỗi đã khôi phục (`RECOVERED_IN_SILVER`), cách ly (`QUARANTINED`), gắn cờ nghiệp vụ hoặc cảnh báo từ `dbt test` (`TEST_ALERT`), kèm dữ liệu gốc dạng `JSONB` và mã `dbt_invocation_id`.
- **Tài liệu tương tác (`dbt Docs`):** Xem mô tả từng bảng/cột (tích hợp `dbt_transform/models/docs.md`), SQL đã biên dịch và sơ đồ Lineage Graph qua `dbt docs serve`.
- **Hệ thống log tập trung:** Toàn bộ nhật ký chạy Python và dbt được lưu gọn tại `logs/pipeline.log` và `logs/dbt.log`.

---

## 11. Kết quả & Hướng phát triển (Results & Future Improvements)

### Kết quả đầu ra

Sau khi pipeline chạy hoàn tất, hệ thống cung cấp các đầu ra chính sau:

- **Kho dữ liệu PostgreSQL (`WorldBank_DWH`):**
  - **Star Schema tầng `gold`:** `dim_country` (phân tách 217 quốc gia thật và 79 thực thể tổng hợp qua cờ `is_aggregate`), `dim_indicator` (500+ chỉ số có gắn cờ `is_additive` và phân hạng chất lượng `quality_tier`), `dim_year`, `dim_topic`, bảng cầu có trọng số `bridge_indicator_topic` và bảng sự kiện `fact_indicator_values`.
  - **5 bảng Analytical Marts tầng `gold`:**
    - `mart_country_macro_wide`: Bảng xoay ngang các chỉ số vĩ mô chủ chốt (GDP, GDP bình quân đầu người, dân số, lạm phát, thất nghiệp, thương mại...) theo quốc gia và năm.
    - `mart_indicator_growth`: Tính toán tốc độ tăng trưởng và chênh lệch 1 năm (YoY), 5 năm và 10 năm theo cơ chế incremental `merge`.
    - `mart_region_income_summary`: Tổng hợp chỉ số theo khu vực địa lý và nhóm thu nhập (đã lọc an toàn `is_aggregate = false` và `is_additive`).
    - `mart_data_coverage_by_indicator` & `mart_data_coverage_by_country`: Báo cáo độ phủ dữ liệu và tỉ lệ NULL từ năm 2000 trở đi.
- **Nhật ký kiểm soát lỗi (`error.dq_error_logs`):** Bảng truy vấn được toàn bộ các dòng lỗi đã khôi phục, cách ly, gắn cờ hoặc cảnh báo từ `dbt test`, kèm dữ liệu gốc dạng `JSONB` và mã `dbt_invocation_id`.
- **Biểu đồ vận hành Airflow 3.4.0:** Theo dõi trực quan toàn bộ **25 task** (thời gian chạy, log chi tiết và khả năng Clear/Retry độc lập từng bảng trong 17 bảng dbt) tại `http://localhost:8080`.
- **Trang tài liệu dữ liệu tương tác (`dbt Docs`):** Mô tả đầy đủ từng bảng/cột (tích hợp `docs.md`), câu lệnh SQL đã biên dịch và sơ đồ dòng chảy dữ liệu (Lineage Graph) qua `dbt docs serve`.
- **Hệ thống log tập trung:** Toàn bộ nhật ký chạy Python và dbt được lưu gọn tại `logs/pipeline.log` và `logs/dbt.log`.

### Hướng phát triển tiếp theo

- **Lưu trữ Raw Parquet trên Object Storage (MinIO / S3):** Chuyển vùng staging từ thư mục cục bộ `data/` sang S3-compatible storage để tách biệt hoàn toàn lớp dữ liệu thô và dễ mở rộng đa node.
- **Bổ sung CI tự động trên GitHub Actions:** Thiết lập workflow kiểm thử Python và chạy `dbt build` / `dbt test` tự động trên PostgreSQL container cho mỗi Pull Request.
- **Tích hợp BI Dashboard:** Kết nối trực tiếp các bảng `mart_*` tầng `gold` với Metabase / Apache Superset / Power BI phục vụ báo cáo vĩ mô trực quan.

---

## 12. Tài liệu tham khảo & Tác giả (References & Author)

### Tài liệu tham khảo

- [World Bank Indicators API v2 Documentation](https://datahelpdesk.worldbank.org/knowledgebase/articles/889392-about-the-indicators-api-documentation)
- [Apache Airflow Documentation](https://airflow.apache.org/docs/)
- [dbt Core Documentation](https://docs.getdbt.com/docs/introduction)
- [PostgreSQL Documentation](https://www.postgresql.org/docs/)

### Tác giả

- **Tác giả:** Toan Pham (`phamminhtoan318@gmail.com`)
