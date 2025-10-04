# 🚀 Airflow–Snowflake ETL Pipeline (Automated Stock Data Workflow)

**Author:** Viraat Chaudhary  
**Tech Stack:** Apache Airflow | Snowflake | Python | Docker | REST API  
**Project Type:** Data Engineering / ETL Automation  

---

## 🧭 Project Overview

This project demonstrates a **fully automated ETL pipeline** designed using **Apache Airflow** and **Snowflake**, orchestrated inside a **Dockerized environment**.  
It automates the **extraction, transformation, and loading (ETL)** of stock market data from the [Alpha Vantage API](https://www.alphavantage.co/) into Snowflake, refreshing data daily at **2:30 AM UTC**.  

Traditional ETL processes are often static, manually triggered, and prone to error.  
This pipeline solves those issues by:
- **Automating the full data lifecycle** — extraction → transformation → loading.  
- **Scheduling recurring runs** using Airflow’s DAGs.  
- **Ensuring data consistency** via SQL transactions (`BEGIN; DELETE; INSERT; COMMIT;`).  
- **Maintaining reliability** with built-in error handling and rollback logic.  

The result is a **robust, production-ready ETL pipeline** that guarantees fresh, accurate, and auditable data in Snowflake for analysis.

---

## ⚙️ Workflow Summary

1. **Extraction:**  
   Uses Airflow’s Python `@task` decorator to fetch stock data (for `META` and `AAPL`) from the Alpha Vantage API for the past 90 days.

2. **Transformation:**  
   Parses the JSON response and enriches each record with metadata — date and stock symbol — for structured storage.

3. **Loading:**  
   Loads the transformed records into Snowflake using the **SnowflakeHook**, performing a **full table refresh** through SQL transactions.

4. **Automation:**  
   Scheduled to run **daily at 2:30 AM UTC**, ensuring continuous data updates without manual effort.

---

## 🧩 DAG Architecture

```text
extract_transform_last_90d_price
        ↓
load_records_into_snowflake
```

---

## 🧠 Pipeline Architecture

```text
+-----------------------+         +------------------+         +----------------------+
| Alpha Vantage API     |  --->   | Airflow DAG      |  --->   | Snowflake Data Store |
| (Stock Price Data)    |         | (ETL Orchestration) |      | (Raw + Analytics)    |
+-----------------------+         +------------------+         +----------------------+
```

---

## 📁 Folder Structure 🥅

```text
airflow-snowflake-etl-viraat/
├── dags/
│   └── DATA_226_Viraat_Chaudhary_HW_5     # Airflow DAG definition
├── docs/
│   ├── DAG_graph.png                     # DAG dependency graph
│   ├── DAG_Success_1.png                 # Successful DAG run
│   ├── DAG_event_log.png                 # Event logs
│   ├── Airflow_Variable_list.png         # Airflow Variables screenshot
│   ├── Snowflake_final_screenshot.png    # Data successfully loaded
│   └── Docker_desktop.png                # Running Airflow via Docker
├── docker-compose.yml                    # Docker setup for Airflow
├── docker-compose-celery.yml             # Celery executor configuration
├── .gitignore                            # Ignore unneeded files (logs, cache, etc.)
└── README.md                             # Project documentation
```