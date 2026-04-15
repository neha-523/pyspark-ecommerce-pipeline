# E-Commerce Analytics Pipeline with PySpark

A data engineering pipeline built with Apache Spark that processes 100,000+ real e-commerce orders from the [Olist Brazilian E-Commerce dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) and produces business insights around revenue, delivery performance, and customer behavior.

## What it covers

The pipeline loads 6 raw CSV files, joins and cleans them, and runs the following analyses:

- Revenue breakdown by product category (Portuguese categories translated to English)
- Monthly revenue trend from 2016 to 2018
- Revenue and order volume by Brazilian state
- Delivery performance — on-time vs late, average delay by state
- Payment method breakdown across credit card, boleto, and voucher
- Top product category per state using Spark window functions

Numbers from the dataset:
- 96,478 delivered orders processed
- R$ 15.4 million in total revenue
- 71 product categories across 27 states

## Tech stack

- Python
- PySpark 3.5
- Parquet (output format, partitioned by year)

## How to run

**Prerequisites:**
- Python 3.8+
- Java 11 (Spark requires the JVM)
- Windows only: place `winutils.exe` and `hadoop.dll` in `C:\hadoop\bin`

**Install dependencies:**
```bash
python -m venv venv
venv\Scripts\activate
pip install -r requirements.txt
```

**Windows environment setup:**
```powershell
$env:JAVA_HOME = "C:\Program Files\Microsoft\jdk-11.0.30.7-hotspot"
$env:HADOOP_HOME = "C:\hadoop"
$env:PATH = "$env:JAVA_HOME\bin;$env:HADOOP_HOME\bin;$env:PATH"
```

**Download the dataset from Kaggle and place the CSV files in `data/olist/`:**
```
https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce
```

**Run the pipeline:**
```bash
python olist_pipeline.py
```

Output is written to `output/olist/` as Parquet files partitioned by year.
