# 📚 Amazon Books Data Engineering Pipeline (End-to-End) — Databricks Edition
**Dui – Watcharapong Moonrin**

[Thai version](README_TH.md)

> Concise portfolio README for the Databricks proof version of the Amazon Books Data Engineering Pipeline.  
> Focus: orchestration, config-driven pipeline design, data quality handling, and serving outputs for downstream users.

## 🚀 Project Overview

This project demonstrates an end-to-end **Data Engineering pipeline** for the [Amazon Books Reviews dataset](https://www.kaggle.com/datasets/mohamedbakhet/amazon-books-reviews/data)  using **Databricks Jobs** and **PySpark**.

Dataset size: about **3 GB**

| Table | Description | Rows | Size |
|---|---|---:|---:|
| `books_data` | Book-level metadata | 212,404 | ~181 MB |
| `books_rating` | Review-level data | 3,000,000 | ~2.86 GB |

Pipeline design:

```text
Source → Bronze → Silver → Cross-check QC → Gold Serving
```

Downstream use cases:

- **Data Analyst (DA):** BI/reporting-ready datasets
- **Data Scientist (DS):** review text dataset for future NLP / ML use cases

---

## 🎯 Business Use Case

![Business Use Case](images/business_use_case.png)

**Amazon Books Data ~(3GB)** [212,404 rows * 10 columns + 3,000,000 rows * 10 columns]
- **Data Analyst (DA)** needs clean, analytics-ready outputs for dashboards and reports because the raw dataset is too large and too messy for direct spreadsheet or BI use.
- **Data Scientist (DS)** needs curated review-level text data for future NLP and sentiment analysis use cases.
- **Data Engineer (DE)** responds by defining output requirements and refresh frequency first, then designing a **batch-oriented pipeline** to serve both downstream consumers.

---

### 🧱 Entity Relationship - ERD

```mermaid
erDiagram
    Direction LR
    BOOKS_DATA ||--o{ BOOKS_RATING : joins_on_title_candidate

    BOOKS_DATA {
        string title_hash PK
        string description
        string authors
        string image_url
        string preview_link
        string publisher
        string published_date_raw
        string info_link
        string categories
        string ratings_count_raw
    }

    BOOKS_RATING {
        string title_hash FK
        string price_raw
        string user_id
        string profile_name
        string reviewhelpfulness
        string review_score
        string review_time_raw
        string review_summary
        string review_text
    }
```

---

## 🏗 Architecture

![Architecture](images/delta_lake.png)

Main components:

- **Source:** Amazon Books Reviews dataset (Batch)
- **Bronze:** Raw ingestion into Delta tables
- **Silver:** Schema cleansing, casting, timestamp enrichment, and quality checks
- **Cross-check QC:** Relationship validation between books and reviews
- **Gold:** Serving tables for DA and DS use cases
- **Downstream Demo:** Existing BigQuery views and Looker Studio dashboard from the original GCP version

> This Databricks Edition focuses on proving the workflow implementation in Databricks.  
> BigQuery and Looker Studio are kept as downstream demonstration layers from the previous version.

---

## ➡️ Databricks Jobs Workflow

![Databricks Jobs DAG](images/dags.png)

![Databricks Job's timeline](images/timeline.png)



| Task name | Notebook | Dependency | Parameter config |
|---|---|---|---|
| `bronze_books_data_ingestion` | `bronze_framework.py` | None | `books_data_bronze.json` |
| `bronze_books_rating_ingestion` | `bronze_framework.py` | None | `books_rating_bronze.json` |
| `silver_books_data_cleansing` | `silver_framework.py` | `bronze_books_data_ingestion` | `books_data_silver.json` |
| `silver_books_rating_cleansing` | `silver_framework.py` | `bronze_books_rating_ingestion` | `books_rating_silver.json` |
| `silver_cross_check_quality` | `silver_cross_check_quality.py` | both Silver tasks | `cross_check_qc.json` |
| `serve_gold_da_ready` | `serve_gold_da_ready.py` | `silver_cross_check_quality` | `serve_gold_da_ready.json` |
| `serve_gold_ds_ready` | `serve_gold_ds_ready.py` | `silver_cross_check_quality` | `serve_gold_ds_ready.json` |

Each task receives one Databricks Jobs parameter:

```text
config_path = /Volumes/workspace/amazon_books_de/config_volume/<config_file>.json
```

---

## ⚙️ Config-driven Design

All main notebooks are parameterized by JSON config files.

```text
Databricks Jobs parameter
        ↓
config_path
        ↓
JSON config
        ↓
Reusable notebook framework
        ↓
Delta output table
```

This keeps notebook logic reusable across `books_data` and `books_rating`.

---

## ✅ Data Quality Handling

Silver layer checks include:

- Column standardization
- Schema casting from JSON configuration
- Invalid type detection for `date`, `double`, and `long`
- Bad record quarantine
- Optional key null and duplicate checks
- Unix timestamp conversion for `review_time`

For `books_rating`, key uniqueness is not enforced because the dataset does not provide a reliable review ID. Review records are preserved for downstream use.

The cross-check task validates the relationship between:

- `books_data_silver`
- `books_rating_silver`

using `book_id`, generated from `xxhash64(title)`.

---

## 🥇 Gold Serving Outputs

| Output table | Source | Target user | Purpose |
|---|---|---|---|
| `gold_books_serving_da` | `books_data_silver` | Data Analyst | Book metadata for BI/reporting |
| `gold_reviews_serving_da` | `books_rating_silver` | Data Analyst | Review score/date fields for BI views |
| `gold_reviews_serving_ds` | `books_rating_silver` | Data Scientist | Review text dataset for future NLP/ML |

Gold serving in this Databricks proof version is intentionally simple:

```text
select → filter → deduplicate → publish Delta table
```

Complex BI aggregation is handled later in BigQuery views.

---

## 📊 Downstream BI Demo

Existing BigQuery views from the original GCP version demonstrate downstream BI consumption:

- `v_book_performance_bi`
- `v_review_daily_bi`
- `v_category_summary_bi`

Looker Studio is used as a sample BI output to show that the pipeline can hand off curated data to a reporting layer.

![Looker Studio Demo](images/bi_screenshot.png)

[Looker Studio Demo](https://datastudio.google.com/s/m-6cHhQy9jM)

---

## 🛠 Tech Stack

- Databricks Jobs
- PySpark
- Delta Lake
- Unity Catalog Volumes
- JSON config-driven pipeline
- BigQuery
- Looker Studio
- Git / GitHub

---

## 💼 What This Project Demonstrates

- Medallion architecture design
- Config-driven Databricks workflows
- Reusable Bronze/Silver/Gold notebooks
- Fan-in data quality checks
- Fan-out Gold serving outputs
- Data quality and bad record handling
- DA-ready and DS-ready data serving
- Practical portfolio-level Data Engineering implementation

---

## 🔮 Future Improvements

- Move shared notebook logic into Python modules
- Add row-count reconciliation across layers
- Add data quality summary tables
- Parameterize catalog/schema names for multiple environments
- Optionally integrate Databricks outputs back to BigQuery
