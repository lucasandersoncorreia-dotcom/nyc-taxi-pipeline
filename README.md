# 🚕 NYC Taxi Data Pipeline

> **Production-grade ETL pipeline** that ingests, validates, transforms and loads
> NYC Yellow Taxi trip data to AWS S3 — fully orchestrated with Apache Airflow
> running inside Docker.

![Python](https://img.shields.io/badge/Python-3.11-blue?logo=python&logoColor=white)
![Airflow](https://img.shields.io/badge/Airflow-2.9-017CEE?logo=apacheairflow&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
![AWS S3](https://img.shields.io/badge/AWS-S3-FF9900?logo=amazonaws&logoColor=white)
![DuckDB](https://img.shields.io/badge/DuckDB-0.10-FFF000?logo=duckdb&logoColor=black)
![License](https://img.shields.io/badge/License-MIT-green)

---

## 📐 Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                     Apache Airflow (Docker)                  │
│                                                             │
│  health_check → ingest_raw → validate → transform → load_s3 │
└──────────┬──────────────────────────────────────┬───────────┘
           │                                      │
    NYC TLC Open Data                         AWS S3
    (monthly Parquet)              nyc-taxi/yellow/year=YYYY/
                                              month=MM/trips.parquet
```

**Pipeline steps:**

| Step | Task ID | Description |
|------|---------|-------------|
| 1 | `health_check` | Verify Python dependencies are available |
| 2 | `ingest_raw_data` | Download monthly `.parquet` from NYC TLC |
| 3 | `validate_and_profile` | Data quality checks + basic profiling |
| 4 | `transform_data` | Clean & enrich trips via DuckDB SQL |
| 5 | `load_to_s3` | Upload Hive-partitioned Parquet to S3 |
| 6 | `notify_success` | Log completion message |

---

## 🛠 Tech Stack

| Tool | Version | Role |
|------|---------|------|
| **Apache Airflow** | 2.9.1 | Orchestration & scheduling |
| **DuckDB** | 0.10.3 | In-process SQL transformations |
| **Docker Compose** | 3.9 | Local & CI environment |
| **AWS S3** | — | Data lake storage |
| **pandas / pyarrow** | 2.x / 16.x | DataFrame & Parquet I/O |
| **pytest** | 8.x | Unit tests |

---

## 🚀 Quick Start

### Prerequisites
- Docker ≥ 24 and Docker Compose ≥ 2.x
- AWS credentials with S3 write access

### 1. Clone & configure

```bash
git clone https://github.com/<your-user>/nyc-taxi-pipeline.git
cd nyc-taxi-pipeline
cp .env.example .env
# → Edit .env with your AWS credentials and S3 bucket name
```

### 2. Start Airflow

```bash
cd docker
echo -e "AIRFLOW_UID=$(id -u)" >> .env
docker compose up airflow-init          # first-time DB setup
docker compose up -d                    # start all services
```

### 3. Open the UI

Navigate to **http://localhost:8080** — default credentials: `admin / admin`

Enable the `nyc_taxi_etl_pipeline` DAG and trigger a run.

### 4. Run tests

```bash
pip install pytest duckdb pandas pyarrow
pytest tests/ -v
```

---

## 📁 Project Structure

```
nyc-taxi-pipeline/
├── dags/
│   └── nyc_taxi_etl.py         # Main Airflow DAG
├── sql/
│   └── transform_trips.sql     # Business logic & cleaning
├── docker/
│   └── docker-compose.yml      # Full Airflow stack
├── tests/
│   └── test_transform.py       # DuckDB-powered unit tests
├── .env.example
└── README.md
```

---

## ⚙️ Configuration

Copy `.env.example` to `.env` and fill in:

```dotenv
AWS_ACCESS_KEY_ID=your_key
AWS_SECRET_ACCESS_KEY=your_secret
AWS_DEFAULT_REGION=eu-west-1
S3_BUCKET=your-bucket-name
AIRFLOW_UID=50000
```

---

## 🧪 Data Quality Rules

The validation task enforces:

| Check | Threshold |
|-------|-----------|
| NULL pickup timestamp rate | < 1 % |
| Fare amount | > 0 |
| Trip distance | 0 < d < 200 miles |
| Passenger count | 1 – 8 |
| Dropoff after pickup | always |
| Total amount | < $500 |

Any breach raises an `AirflowException` and retries up to **2 times**.

---

## 📊 Output Schema

Transformed data is stored as **Snappy-compressed Parquet** partitioned by `year` and `month`.

Key derived columns:

- `avg_speed_mph` — inferred from distance ÷ duration
- `tip_rate` — tip / fare
- `is_weekend` — boolean from pickup DOW
- `trip_duration_min` — epoch diff in minutes
- `payment_type` — decoded from numeric code

---

## 📈 Extending the Pipeline

Ideas for next iterations:

- [ ] Add a **dbt** layer for mart-level aggregations
- [ ] Push quality metrics to **Prometheus / Grafana**
- [ ] Add **Great Expectations** for schema validation
- [ ] Deploy to **AWS MWAA** (managed Airflow) or GCP Composer
- [ ] Partition by borough using TLC zone lookup table

---

## 📄 License

MIT © 2024 — feel free to fork and extend.

---

> **Data source:** [NYC Taxi & Limousine Commission Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
