# Airflow

This repository includes example DAGs:

* `tutorial_dag.py` → basic Airflow tutorial DAG (tasks, dependencies, scheduling)
* `postgres_pipeline.py` → a simple ETL pipeline DAG demonstrating how to interact with PostgreSQL
* `production_postgres_pipeline.py` → a more production-oriented ETL pipeline with task modularization, XCom-based data passing, dynamic SQL generation, and idempotent database writes
---

## 📦 Prerequisites

* Docker
* Docker Compose

---

## 🚀 Quick Start

### 1. Clone the repository

```bash id="c1"
git clone <this-repo-url>
cd <this-repo>
```

---

### 2. Initialize Airflow (first time only)

```bash id="c2"
docker compose up airflow-init
```

---

### 3. Start all services

```bash id="c3"
docker compose up -d
```

---

### 4. Open Airflow UI and login 

```text id="c4"
http://localhost:8080
```

---
Login with username `admin` and password `admin`

## 📁 Project Structure

```id="c5"
.
├── dags/
│   ├── tutorial_dag.py
│   ├── postgres_pipeline.py
│   └── production_postgres_pipeline.py
├── logs/
├── plugins/
├── docker-compose.yml
└── .gitignore
```

---

## 🔗 Airflow Connections

👉 This connection is required for DAGs that interact with PostgreSQL. (`postgres_pipeline.py` and `production_postgres_pipeline.py`)

### 1. Optional: Create manually via:

**UI → Admin → Connections → Add**

* Conn Id: `tutorial_pg_conn`
* Conn Type: Postgres
* Host: `postgres`
* Schema: `airflow`
* Login: `airflow`
* Password: `airflow`
* Port: `5432`



---

### 2. Auto-created connections (recommended for automation)

Instead of using the UI, you can define connections using environment variables in `docker-compose.yml`:

```bash id="c6"
AIRFLOW_CONN_TUTORIAL_PG_CONN=postgresql://airflow:airflow@postgres:5432/airflow
```

👉 This will automatically create the same connection:

* Conn Id: `tutorial_pg_conn`

✔ Advantages:

* No manual UI setup
* Reproducible environment
* Production-friendly

---

## ▶️ Running DAGs

### 1. Enable DAG

* Go to **DAGs page**
* Toggle the DAG to **ON**

### 2. Trigger manually (optional)

* Click the DAG
* Click **Trigger DAG**

### 3. Automatic scheduling

* DAGs run based on their `schedule_interval`
* Examples:

  * `@daily`
  * `*/30 * * * *` (every 30 minutes)

---

## ⏱️ Testing Scheduling Faster

To test quickly:

* Modify schedule to:

  * `*/10 * * * *` (every 10 minutes)
* Or manually trigger DAG runs

---

## 🧱 Services Overview

* PostgreSQL → metadata database
* Airflow Webserver → UI
* Airflow Scheduler → executes tasks
* Airflow Init → initializes database and users

---

## 🔄 Useful Commands

### Stop services

```bash id="c7"
docker compose down
```

### Reset everything (clean slate)

```bash id="c8"
docker compose down -v
docker compose up airflow-init
docker compose up -d
```

---

## 🧪 Development Notes

* DAGs in `dags/` are auto-loaded
* Changes take effect without rebuilding
* Logs are stored in `logs/`

---

## ⚠️ Notes

* Always run `airflow-init` before first use
* Do not remove volumes unless you want to reset all data

## 🔮 Future Improvements

This project is a foundational Airflow setup. The following enhancements could be explored in the future:

- **Scalability**
  - Switch from LocalExecutor to CeleryExecutor or KubernetesExecutor

- **Data Passing**
  - Implement task communication using XCom

- **Monitoring & Alerting**
  - Add email or Slack notifications for task failures

- **Data Quality Checks**
  - Validate pipeline outputs (row counts, null checks, etc.)

- **Secrets Management**
  - Replace hardcoded credentials with environment-based or external secret stores

- **CI/CD**
  - Automate DAG testing and deployment workflows

- **Dynamic Pipelines**
  - Generate DAGs programmatically for multiple datasets
