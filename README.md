# End-to-End Real-Time Streaming Pipeline Using Databricks & PySpark

## Project Overview

This project demonstrates a real-time streaming data pipeline built using Databricks, PySpark Structured Streaming, Delta Lake, and Medallion Architecture (Bronze, Silver, Gold).

The pipeline ingests live transaction JSON data using Auto Loader, performs streaming transformations, applies watermarking and window aggregations, and stores processed data into Delta tables.

---

## Technologies Used

* PySpark
* Databricks
* Structured Streaming
* Delta Lake
* Unity Catalog Volumes
* Auto Loader
* Medallion Architecture
* Watermarking
* Window Aggregation

---

## Architecture

Transaction JSON Files
↓
Auto Loader
↓
Bronze Layer (Raw Data)
↓
Silver Layer (Cleaned Data)
↓
Gold Layer (Business KPIs)
↓
Window Aggregation Layer

---

## Features Implemented

* Real-time JSON ingestion
* Structured Streaming
* Delta Lake storage
* Bronze/Silver/Gold architecture
* Streaming transformations
* Deduplication
* Watermarking
* Window-based aggregations
* Checkpointing
* Business KPI calculations

---

## Business KPIs

* Total Transactions
* Total Amount
* Average Transaction
* Highest Transaction

---

## Window Aggregation

Implemented 5-minute window aggregation using watermarking for handling late-arriving data.

---

## Sample Streaming Query

```python
window_df = gold_input_df \
    .withWatermark("event_time", "5 minutes") \
    .groupBy(
        window(col("event_time"), "5 minutes"),
        col("payment_type")
    ) \
    .agg(
        count("*").alias("transaction_count"),
        sum("amount").alias("total_amount")
    )
```

---

## Folder Structure

```text
realtime-streaming-pipeline/
│
├── notebooks/
│   └── realtime_pipeline.py
│
├── screenshots/
│
├── architecture/
│
├── README.md
│
└── requirements.txt
```

---

## Future Enhancements

* Kafka Integration
* Airflow Orchestration
* Schema Evolution
* Data Quality Framework
* Real-time Dashboard
* CI/CD Deployment

---

## Author

Kanchan Benal
