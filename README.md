# ✈️ Airline Asset, Liability & Debt Ratio Analysis (2013–2023)

## 📌 Project Overview
This project implements an end-to-end **data engineering pipeline** in **Databricks**
to analyze airline financial performance from 2013 to 2023.

The pipeline ingests airline asset, liability, and debt ratio data,
processes it using **Apache Spark**, and produces analytical KPIs
for financial trend analysis and visualization.

---

## 🏗 Architecture
Medallion Architecture (Delta Lake):

- **Bronze Layer** – Raw CSV ingestion
- **Silver Layer** – Cleaned and deduplicated datasets
- **Gold Layer** – Aggregated KPIs and financial ratios

---

## 🛠 Tech Stack
- Databricks (Free Edition)
- Apache Spark (PySpark)
- Delta Lake
- Python
- Plotly (Data Visualization)
- Git & GitHub

---

## 📂 Data Sources
CSV datasets stored in Databricks Volumes:
- Airline Assets (2013–2023)
- Airline Liabilities (2013–2023)
- Top 10 Airline Debt Ratios

---

## 🔄 Data Pipeline Flow
1. Ingest CSV files from Databricks Volumes
2. Clean and standardize column names
3. Persist raw data into **Bronze Delta tables**
4. Remove duplicates and validate schema in **Silver layer**
5. Calculate KPIs in **Gold layer**:
   - Average Assets
   - Average Liabilities
   - Asset-to-Liability Ratio
6. Generate interactive dashboards using Plotly

---

## 📊 Key KPIs
- Average Assets by Airline & Year
- Average Liabilities by Airline & Year
- Asset-to-Liability Ratio
- Debt Ratio Trends (2013–2023)

---

## 📈 Visualizations
- KPI trend dashboards
- Asset vs Liability comparison
- Debt ratio heatmaps
- Bubble charts for top airlines

---

## 🚀 How to Run
This project is designed to run inside **Databricks**:
1. Upload the notebook to Databricks Workspace
2. Ensure CSV files are available in Databricks Volumes
3. Run the notebook cells sequentially

---

## 📎 Resume Value
This project demonstrates:
- Real-world data engineering practices
- Spark & Delta Lake expertise
- Financial KPI modeling
- Production-style data pipelines
