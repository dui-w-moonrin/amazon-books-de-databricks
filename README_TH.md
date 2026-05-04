# 📚 Amazon Books Data Engineering Pipeline — Databricks Edition

**ดุ๋ย – วัชรพงษ์ มูลรินทร์**  
**Dui – Watcharapong Moonrin**

[English version](README.md)
> README ฉบับย่อภาษาไทยสำหรับใช้เป็น portfolio / GitHub project page  
> โฟกัสของเวอร์ชันนี้คือการพิสูจน์ว่า pipeline สามารถทำงานบน **Databricks Jobs** ได้จริง ผ่านแนวคิด config-driven workflow, data quality handling และ Gold serving outputs

---

## 🚀 ภาพรวมโปรเจกต์

โปรเจกต์นี้สาธิตการทำ **Data Engineering Pipeline** สำหรับชุดข้อมูล Amazon Books Reviews โดยใช้ **Databricks Jobs** และ **PySpark**

ขนาดข้อมูลรวมประมาณ **3 GB**

| Table | Description | Rows | Size |
|---|---|---:|---:|
| `books_data` | ข้อมูลระดับหนังสือ | 212,404 | ~181 MB |
| `books_rating` | ข้อมูลระดับรีวิว | 3,000,000 | ~2.86 GB |

โครงสร้าง pipeline:

```text
Source → Bronze → Silver → Cross-check QC → Gold Serving
```

รองรับ use case ปลายทาง 2 กลุ่ม:

- **Data Analyst (DA):** ชุดข้อมูลพร้อมใช้สำหรับ BI / reporting
- **Data Scientist (DS):** ชุดข้อมูล review text สำหรับต่อยอด NLP / ML ในอนาคต

---

## 🎯 Business Use Case
![Business Use Case](images/business_use_case.png)

ข้อมูล Amazon Books raw data มีขนาดใหญ่ โครงสร้างไม่พร้อมใช้งาน และต้องผ่านการจัดการคุณภาพข้อมูลก่อนส่งต่อให้ downstream users

บทบาทของ Data Engineer ในโปรเจกต์นี้คือ:

- ingest ข้อมูลหนังสือและรีวิวจาก raw source
- standardize schema และ column names
- validate data types และแยก bad records
- enrich `review_time` จาก Unix timestamp เป็น timestamp/date
- ตรวจสอบ relationship ระหว่างข้อมูลหนังสือกับข้อมูลรีวิว
- สร้าง Gold serving outputs สำหรับ DA และ DS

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

## 🏗 Architecture

![Architecture](images/delta_lake.png)

องค์ประกอบหลัก:

- **Source:** Amazon Books Reviews dataset (Batch)
- **Bronze:** ingest raw data เข้า Delta tables
- **Silver:** clean schema, cast types, enrich timestamps, และทำ quality checks
- **Cross-check QC:** ตรวจสอบ relationship ระหว่าง book metadata และ review records
- **Gold:** serving tables สำหรับ DA และ DS
- **Downstream Demo:** ใช้ BigQuery views และ Looker Studio dashboard จาก GCP version เดิมเป็นตัวอย่าง consumption layer

> Databricks Edition นี้โฟกัสการ proof workflow บน Databricks  
> ส่วน BigQuery และ Looker Studio ใช้เป็น downstream demo จากเวอร์ชันเดิม ไม่ได้ re-implement ซ้ำในรอบนี้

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

ทุก task รับ parameter เดียวจาก Databricks Jobs:

```text
config_path = /Volumes/workspace/amazon_books_de/config_volume/<config_file>.json
```

---

## ⚙️ Config-driven Design

Notebook หลักทั้งหมดถูกออกแบบให้รับ JSON config ผ่าน `config_path`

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

ข้อดีคือ notebook เดียวกันสามารถ reuse ได้กับทั้ง `books_data` และ `books_rating` โดยไม่ hardcode logic เฉพาะ table

---

## ✅ Data Quality Handling

Silver layer มีการจัดการคุณภาพข้อมูล เช่น:

- standardize column names
- cast schema ตาม JSON configuration
- ตรวจ invalid type สำหรับ `date`, `double`, และ `long`
- แยก bad records ออกเป็น quarantine table
- optional key null / duplicate checks
- แปลง `review_time` จาก Unix timestamp เป็น `review_timestamp` และ `review_date`

สำหรับ `books_rating` จะไม่ enforce key uniqueness เพราะ dataset ไม่มี reliable review ID ชัดเจน จึงเลือกเก็บ review records ไว้ให้ครบก่อนสำหรับ downstream use case

Cross-check task ตรวจ relationship ระหว่าง:

- `books_data_silver`
- `books_rating_silver`

โดยใช้ `book_id` ที่สร้างจาก `xxhash64(title)`

---

## 🥇 Gold Serving Outputs

| Output table | Source | Target user | Purpose |
|---|---|---|---|
| `gold_books_serving_da` | `books_data_silver` | Data Analyst | ข้อมูลหนังสือสำหรับ BI / reporting |
| `gold_reviews_serving_da` | `books_rating_silver` | Data Analyst | ข้อมูลคะแนนรีวิวและวันที่สำหรับ BI views |
| `gold_reviews_serving_ds` | `books_rating_silver` | Data Scientist | ข้อมูล review text สำหรับต่อยอด NLP / ML |

Gold serving ใน Databricks proof version นี้ตั้งใจทำให้เรียบง่าย:

```text
select → filter → deduplicate → publish Delta table
```

ส่วน logic BI aggregation ที่ซับซ้อนกว่าให้ไปทำต่อใน BigQuery views

---

## 📊 Downstream BI Demo

BigQuery views จาก GCP version เดิมถูกใช้เป็นตัวอย่าง downstream BI consumption:

- `v_book_performance_bi`
- `v_review_daily_bi`
- `v_category_summary_bi`

Looker Studio ใช้เป็น sample BI output เพื่อแสดงว่า pipeline สามารถส่งต่อ curated data ไปยัง reporting layer ได้จริง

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

โปรเจกต์นี้แสดงความสามารถด้าน Data Engineering เช่น:

- ออกแบบ pipeline แบบ Medallion Architecture
- สร้าง Databricks workflow แบบ config-driven
- reuse notebook สำหรับ Bronze / Silver / Gold
- ทำ fan-in data quality check
- ทำ fan-out Gold serving outputs
- จัดการ data quality และ bad records
- เตรียมข้อมูลสำหรับ DA-ready และ DS-ready use cases
- สร้าง portfolio ที่อธิบายเชิง interview ได้จริง

---

## 🔮 Future Improvements

- ย้าย shared notebook logic ไปเป็น Python modules
- เพิ่ม row-count reconciliation ระหว่าง Bronze, Silver และ Gold
- เพิ่ม data quality summary tables
- parameterize catalog/schema สำหรับหลาย environment
- เชื่อม Databricks outputs กลับไป BigQuery เป็น future extension
