# Databricks notebook source
# MAGIC %md
# MAGIC # Airline Asset, Liability and Debt Ratio 2013-2023

# COMMAND ----------

# Read the CSV from DBFS
df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv("/Volumes/workspace/capstone_airline/vol_cap/airlineassets.2013_2023.csv")
)

# Display the DataFrame
display(df)

# COMMAND ----------

import re

datauser = spark.sql(
    "SELECT current_user()"
).first()[0]

user_clean = re.sub(
    "[^a-zA-Z0-9]",
    "_",
    datauser.split('@')[0]
)

project = "airlineassets"

# COMMAND ----------

# Databricks Free Edition: medallion paths + safe writes under Volumes (no pathlib)

import re

# --- Ensure the scratch volume exists (idempotent) ---
spark.sql("""
CREATE VOLUME IF NOT EXISTS workspace.sandbox.scratch
COMMENT 'Workspace sandbox volume for Free Edition'
""")

# --- User/project setup ---
datauser = spark.sql("SELECT current_user()").first()[0]
user_clean = re.sub("[^a-zA-Z0-9]", "_", datauser.split('@')[0])
project = "airlineassets"

# --- Base paths (string-only; make sure to include trailing slashes) ---
volume_root = "/Volumes/workspace/capstone_airline/vol_cap/airlineassets.2013_2023.csv"
base_path   = f"{volume_root}/{user_clean}/{project}/"

path_bronze = base_path + "bronze/"
path_silver = base_path + "silver/"
path_gold   = base_path + "gold/"

print(f"Paths -> Bronze: {path_bronze}, Silver: {path_silver}, Gold: {path_gold}")

# --- Create layer directories (safe if they already exist) ---
try:
    dbutils.fs.mkdirs(path_bronze)
    dbutils.fs.mkdirs(path_silver)
    dbutils.fs.mkdirs(path_gold)
except NameError:
    pass

# COMMAND ----------

# --- Repair cell: ensure temp views exist for activity/sleep/weight ---

from pathlib import Path
from pyspark.sql import Row

assert 'path_bronze' in globals(), "path_bronze must be defined (UC Volume Bronze folder)."

def _delta(subdir: str) -> str:
    return str(Path(path_bronze) / subdir)

def _ensure_view(view_name: str, delta_subdir: str, fallback_rows):
    # 1) Try to read from Bronze Delta folders
    try:
        df = spark.read.format("delta").load(_delta(delta_subdir))
        df.createOrReplaceTempView(view_name)
        print(f"Created temp view '{view_name}' from Delta {_delta(delta_subdir)}")
        return
    except Exception as e:
        print(f"[INFO] No Delta at {_delta(delta_subdir)} ({e}).")

    # 2) Try fully-qualified table (e.g., sandbox.<view>)
    for fq in [f"sandbox.{view_name}", f"default.{view_name}"]:
        try:
            df = spark.table(fq)
            df.createOrReplaceTempView(view_name)
            print(f"Aliased existing table '{fq}' to temp view '{view_name}'")
            return
        except Exception:
            pass

    # 3) Try any existing temp view with a similar name
    try:
        cands = [t.name for t in spark.catalog.listTables() if t.isTemporary and view_name in t.name.lower()]
        if cands:
            df = spark.table(cands[0])
            df.createOrReplaceTempView(view_name)
            print(f"Created '{view_name}' from existing temp view '{cands[0]}'")
            return
    except Exception:
        pass

    # 4) Fallback: create a tiny synthetic DF so downstream code can run
    df = spark.createDataFrame(fallback_rows)
    df.createOrReplaceTempView(view_name)
    print(f"[WARN] Using synthetic data for '{view_name}' (define real source upstream).")

# Ensure the three views exist with airline schema
_ensure_view(
    "assets",
    "assets",
    [
        Row(unique_carrier="AA", year=2013, quarter=1, description="American Airlines", sum_curr_assets=1000000.0),
        Row(unique_carrier="DL", year=2013, quarter=1, description="Delta Airlines", sum_curr_assets=950000.0)
    ]
)
_ensure_view(
    "liabilities",
    "liabilities",
    [
        Row(unique_carrier="AA", year=2013, quarter=1, description="American Airlines", sum_curr_liabilities=500000.0),
        Row(unique_carrier="DL", year=2013, quarter=1, description="Delta Airlines", sum_curr_liabilities=450000.0)
    ]
)
_ensure_view(
    "top10",
    "top10",
    [
        Row(unique_carrier="AA", year=2013, quarter=1, current_ratio=2.0),
        Row(unique_carrier="DL", year=2013, quarter=1, current_ratio=2.1)
    ]
)


# COMMAND ----------

# Load CSV files from DBFS
df_airlineassets = spark.read.option("header", True).option("inferSchema", True).csv("/Volumes/workspace/capstone_airline/vol_cap/airlineassets.2013_2023.csv")
df_airlineliabilities   = spark.read.option("header", True).option("inferSchema", True).csv("/Volumes/workspace/capstone_airline/vol_cap/airlineliabilities.2013_2023.csv")
df_airlinetop10ratio  = spark.read.option("header", True).option("inferSchema", True).csv("/Volumes/workspace/capstone_airline/vol_cap/airlinetop10ratio.2013_2023.csv")

# COMMAND ----------

# MAGIC %md
# MAGIC # Bronze Layer - Raw Ingestion
# MAGIC Persist the raw DataFrames as Delta tables in the Bronze layer for immutability and auditability.

# COMMAND ----------

display(dbutils.fs.ls("/Volumes/workspace/sandbox/scratch/"))

# COMMAND ----------

def clean_column_names(df):
    for col in df.columns:
        new_col = col.strip().replace(" ", "_").replace("(", "").replace(")", "")
        if new_col != col:
            df = df.withColumnRenamed(col, new_col)
    return df

assets_df = clean_column_names(df_airlineassets)
liabilities_df = clean_column_names(df_airlineliabilities )
top10_df = clean_column_names(df_airlinetop10ratio)

dbutils.fs.rm(path_bronze + "assets", True)
assets_df.write.mode("overwrite").format("delta").save(path_bronze + "assets")

dbutils.fs.rm(path_bronze + "liabilities", True)
liabilities_df.write.mode("overwrite").format("delta").save(path_bronze + "liabilities")

dbutils.fs.rm(path_bronze + "top10", True)
top10_df.write.mode("overwrite").format("delta").save(path_bronze + "top10")

# COMMAND ----------

path_bronze = "/Volumes/workspace/capstone_airline/vol_cap/kradhanpara1/airlineassets/bronze/"

dbutils.fs.rm(path_bronze + "assets", True)
assets_df.write.mode("overwrite").format("delta").save(path_bronze + "assets")

dbutils.fs.rm(path_bronze + "liabilities", True)
liabilities_df.write.mode("overwrite").format("delta").save(path_bronze + "liabilities")

dbutils.fs.rm(path_bronze + "top10", True)
top10_df.write.mode("overwrite").format("delta").save(path_bronze + "top10")

# COMMAND ----------

# MAGIC %md
# MAGIC # Silver Layer - Data Cleaning & Transformation

# COMMAND ----------

# Silver Layer: clean and parse dates
assets_s = (
    spark.read.format("delta").load(path_bronze + "assets")
    .dropDuplicates()
)
liabilities_s = (
    spark.read.format("delta").load(path_bronze + "liabilities")
    .dropDuplicates()
)
top10_s = (
    spark.read.format("delta").load(path_bronze + "top10")
    .dropDuplicates()
)
path_silver = "/Volumes/workspace/capstone_airline/vol_cap/kradhanpara1/airlineassets/silver/"

assets_s.write.mode("overwrite").option("overwriteSchema", "true").format("delta").save(path_silver + "assets")
liabilities_s.write.mode("overwrite").option("overwriteSchema", "true").format("delta").save(path_silver + "liabilities")
top10_s.write.mode("overwrite").option("overwriteSchema", "true").format("delta").save(path_silver + "top10")


# COMMAND ----------

# MAGIC %md
# MAGIC #  Gold Layer - KPI Calculation

# COMMAND ----------

from pyspark.sql.functions import col, avg, round

assets = spark.read.format("delta").load(path_silver + "assets")
liabilities = spark.read.format("delta").load(path_silver + "liabilities")
top10 = spark.read.format("delta").load(path_silver + "top10")

joined = (
    assets.alias("a")
    .join(
        liabilities.alias("l"),
        [
            col("a.unique_carrier") == col("l.unique_carrier"),
            col("a.year") == col("l.year"),
            col("a.quarter") == col("l.quarter")
        ],
        "inner"
    )
    .join(
        top10.alias("t"),
        [
            col("a.unique_carrier") == col("t.unique_carrier"),
            col("a.year") == col("t.year"),
            col("a.quarter") == col("t.quarter")
        ],
        "left"
    )
)

filtered = joined.filter(
    (col("SumCURR_ASSETS").isNotNull()) &
    (col("SumCURR_LIABILITIES").isNotNull())
)

kpi_df = (
    filtered.groupBy("a.unique_carrier", "a.year", "a.quarter")
    .agg(
        round(avg("SumCURR_ASSETS"), 0).alias("AvgAssets"),
        round(avg("SumCURR_LIABILITIES"), 0).alias("AvgLiabilities"),
        round(avg("current_ratio"), 2).alias("AvgCurrentRatio")
    )
    .withColumn(
        "AssetToLiabilityRatio",
        round(col("AvgAssets") / col("AvgLiabilities"), 2)
    )
    .orderBy("unique_carrier", "year", "quarter")
)

kpi_df.write.mode("overwrite").option("overwriteSchema", "true").format("delta").save(path_gold + "kpi")

# COMMAND ----------

# MAGIC %md
# MAGIC #  Display KPI Table

# COMMAND ----------

kpi_df.show(10, truncate=False)

# COMMAND ----------

path_gold = "/Volumes/workspace/capstone_airline/vol_cap/kradhanpara1/airlineassets/gold/"

kpi_df.write.mode("overwrite").option("overwriteSchema", "true").format("delta").save(path_gold + "kpi")

# COMMAND ----------

# MAGIC %md
# MAGIC # Dashboard Visualization

# COMMAND ----------

import pandas as pd
import numpy as np
import plotly.express as px
from plotly.subplots import make_subplots
import plotly.graph_objects as go

# --- Data Preparation ---
# NOTE: Replace this mock data with the actual conversion from your Spark DataFrame:
# kpi_pdf = kpi_df.toPandas()

np.random.seed(42)
years = pd.to_datetime(np.arange(2013, 2024).astype(str))
kpi_pdf = pd.DataFrame({
    "year": years,
    "AvgAssets": np.linspace(100, 250, len(years)) + np.random.randn(len(years)) * 20,
    "AvgLiabilities": np.linspace(50, 150, len(years)) + np.random.randn(len(years)) * 15,
})
kpi_pdf["AssetToLiabilityRatio"] = kpi_pdf["AvgAssets"] / kpi_pdf["AvgLiabilities"]
kpi_pdf['year_str'] = kpi_pdf['year'].dt.strftime('%Y')

# --- Create 2x2 Plotly Subplots ---

# 1. Initialize the 2x2 subplot figure
fig = make_subplots(
    rows=2, cols=2,
    subplot_titles=(
        "Trend of Average Total Assets",
        "Trend of Average Total Liabilities",
        "Assets vs. Liabilities: Year-by-Year",
        "Distribution of Asset to Liability Ratio"
    )
)

# 2. Plot 1 (Row 1, Col 1): Avg Assets per Year (Line Chart)
fig.add_trace(
    go.Scatter(
        x=kpi_pdf["year"],
        y=kpi_pdf["AvgAssets"],
        mode='lines+markers',
        name='Avg Assets',
        line=dict(color='#2c7bb6', width=3)
    ),
    row=1, col=1
)

# 3. Plot 2 (Row 1, Col 2): Avg Liabilities per Year (Line Chart)
fig.add_trace(
    go.Scatter(
        x=kpi_pdf["year"],
        y=kpi_pdf["AvgLiabilities"],
        mode='lines+markers',
        name='Avg Liabilities',
        line=dict(color='#d73027', width=3)
    ),
    row=1, col=2
)

# 4. Plot 3 (Row 2, Col 1): Assets vs Liabilities (Bubble/Scatter Plot)
scatter_trace = go.Scatter(
    x=kpi_pdf["AvgLiabilities"],
    y=kpi_pdf["AvgAssets"],
    mode='markers',
    name='Asset/Liability',
    marker=dict(
        size=kpi_pdf["AvgAssets"] / 10,
        color=kpi_pdf["AssetToLiabilityRatio"],
        colorscale='Viridis',
        showscale=True,
        colorbar=dict(title='A/L Ratio'),
        line=dict(width=1, color='DarkSlateGrey')
    ),
    customdata=kpi_pdf['year_str'],
    hovertemplate="Avg Assets: %{y:.2f}<br>Avg Liabilities: %{x:.2f}<br>Year: %{customdata}<extra></extra>"
)
fig.add_trace(scatter_trace, row=2, col=1)

# 5. Plot 4 (Row 2, Col 2): Distribution of Asset to Liability Ratio (Histogram)
fig.add_trace(
    go.Histogram(
        x=kpi_pdf["AssetToLiabilityRatio"].dropna(),
        name='A/L Ratio Distribution',
        marker=dict(color='#fdae61', line=dict(color='black', width=1.5))
    ),
    row=2, col=2
)

# 6. Global Layout and Axis Updates
fig.update_xaxes(title_text="Year", row=1, col=1)
fig.update_yaxes(title_text="Average Assets (USD)", row=1, col=1)
fig.update_xaxes(title_text="Year", row=1, col=2)
fig.update_yaxes(title_text="Average Liabilities (USD)", row=1, col=2)
fig.update_xaxes(title_text="Average Liabilities", row=2, col=1)
fig.update_yaxes(title_text="Average Assets", row=2, col=1)
fig.update_xaxes(title_text="Asset to Liability Ratio", row=2, col=2)

fig.update_layout(
    height=800,
    width=1000,
    title_text="✈️ Airline KPIs Dashboard (2013-2023)",
    template="plotly_white",
    showlegend=False
)

# Display the interactive figure
fig.show()

# COMMAND ----------

# MAGIC %md
# MAGIC # Flight Path Metaphor

# COMMAND ----------

import pandas as pd
import numpy as np
import plotly.graph_objects as go
from plotly.subplots import make_subplots

# --- Data Preparation (Using Placeholder Data for Demonstration) ---
# NOTE: Replace this mock data with the actual conversion from your Spark DataFrame:
# agg_pdf = agg_df.toPandas()

# Placeholder data generation (mimicking your aggregated data structure)
np.random.seed(42)
years = np.arange(2013, 2024)
agg_pdf = pd.DataFrame({
    'year': years,
    # Assets and Liabilities show an upward trend with some volatility
    'TotalAssets': np.linspace(2000, 3500, len(years)) + np.random.randn(len(years)) * 200,
    'TotalLiabilities': np.linspace(1000, 1750, len(years)) + np.random.randn(len(years)) * 100,
})
# Calculate a sample Asset/Liability Ratio for the secondary axis
agg_pdf["DebtRatio"] = agg_pdf["TotalAssets"] / agg_pdf["TotalLiabilities"] 

# 1. Rename columns for clarity (this is crucial for clean code)
agg_pdf = agg_pdf.rename(columns={
    "TotalAssets": "TotalAssets",
    "TotalLiabilities": "TotalLiabilities",
    "DebtRatio": "AssetToLiabilityRatio" # Renamed for clarity in the visual
})

# --- Create the Financial Flight Path Visualization ---

# 2. Setup the figure with a secondary Y-axis (for the ratio)
fig = make_subplots(specs=[[{"secondary_y": True}]])

# 3. Add Assets (Primary Y-axis)
fig.add_trace(go.Scatter(
    x=agg_pdf["year"],
    y=agg_pdf["TotalAssets"],
    mode="lines+markers",
    name="Altitude (Total Assets)",
    line=dict(width=4, color="#00BFA5") # Teal
), secondary_y=False)

# 4. Add Liabilities (Primary Y-axis)
fig.add_trace(go.Scatter(
    x=agg_pdf["year"],
    y=agg_pdf["TotalLiabilities"],
    mode="lines+markers",
    name="Turbulence (Total Liabilities)",
    line=dict(width=4, color="#FF5252") # Red
), secondary_y=False)

# 5. Add Asset/Liability Ratio (Secondary Y-axis)
fig.add_trace(go.Scatter(
    x=agg_pdf["year"],
    y=agg_pdf["AssetToLiabilityRatio"],
    mode="lines+markers",
    name="Flight Safety (A/L Ratio)",
    line=dict(width=3, color="#536DFE", dash='dot'), # Blue dotted line
), secondary_y=True)

# 6. Update Layout
fig.update_layout(
    title="✈️ Airline Financial Flight Path (Top 10 Carriers, 2013–2023)",
    template="plotly_white",
    autosize=True,
    legend=dict(x=0.01, y=0.99, bgcolor='rgba(255,255,255,0.7)'),
    hovermode="x unified" # Shows all values in one box on hover
)

# Set X-axis title
fig.update_xaxes(
    title_text="Year (Flight Waypoints)",
    tickmode='array',
    tickvals=agg_pdf["year"].tolist()
)

# Set primary Y-axis title (for Assets/Liabilities)
fig.update_yaxes(
    title_text="Financial Altitude (Total Assets/Liabilities)",
    secondary_y=False,
    color="#37474F",
    showgrid=False # Turn off grid for the primary Y-axis
)

# Set secondary Y-axis title (for Ratio)
fig.update_yaxes(
    title_text="Asset to Liability Ratio",
    secondary_y=True,
    color="#536DFE",
    showgrid=True # Keep grid for the secondary Y-axis
)

fig.show()

# COMMAND ----------

# MAGIC %md
# MAGIC # Line Chart (Assets, Liabilities, Debt Ratio)

# COMMAND ----------

# Convert Spark DataFrame to Pandas
kpi_pdf = kpi_df.toPandas()

# Ensure year is sorted and numeric
kpi_pdf = kpi_pdf.sort_values("year")
years = kpi_pdf["year"].astype(int).tolist()
assets = kpi_pdf["AvgAssets"].tolist()
liabilities = kpi_pdf["AvgLiabilities"].tolist()
debt_ratio = kpi_pdf["AssetToLiabilityRatio"].tolist()

import matplotlib.pyplot as plt


fig = go.Figure()
fig.add_trace(go.Scatter(x=years, y=assets, mode='lines+markers', name='Assets'))
fig.add_trace(go.Scatter(x=years, y=liabilities, mode='lines+markers', name='Liabilities'))
fig.add_trace(go.Scatter(x=years, y=[dr*100 for dr in debt_ratio], mode='lines+markers', name='Debt Ratio (%)'))

fig.update_layout(title="Airline Assets, Liabilities & Debt Ratio (2013–2023)",
                  xaxis_title="Year", yaxis_title="Values / Ratio (%)",
                  template="plotly_white", autosize=True)

fig.show()

# COMMAND ----------

# MAGIC %md
# MAGIC # Stacked Assets & Liabilities (Top 10 Carriers, 2013–2023)

# COMMAND ----------

import pandas as pd
import numpy as np
import plotly.express as px

# --- 1. Data Preparation (MOCK AGGREGATED DATA) ---
# This simulates the final aggregated data (agg_df) needed for the chart.
np.random.seed(42)
years = np.arange(2013, 2024)
num_years = len(years)

# Creating data with values in the hundreds of billions
agg_pdf = pd.DataFrame({
    'year': years,
    # Base assets grow from 250 to 400 billion
    'sum(AvgAssets)': (np.linspace(250, 400, num_years) + np.random.randn(num_years) * 20) * 1000,
    # Base liabilities grow from 150 to 250 billion
    'sum(AvgLiabilities)': (np.linspace(150, 250, num_years) + np.random.randn(num_years) * 10) * 1000,
})

# Simulate the 2020/2021 financial shock (Index 7 and 8)
# Assets drop, Liabilities spike
agg_pdf.loc[agg_pdf['year'] == 2020, 'sum(AvgAssets)'] *= 0.85
agg_pdf.loc[agg_pdf['year'] == 2020, 'sum(AvgLiabilities)'] *= 1.15
agg_pdf.loc[agg_pdf['year'] == 2021, 'sum(AvgAssets)'] *= 0.90


# 2. Normalize values into billions for readability (as in your code)
agg_pdf["Assets (Billion USD)"] = agg_pdf["sum(AvgAssets)"] / 1000
agg_pdf["Liabilities (Billion USD)"] = agg_pdf["sum(AvgLiabilities)"] / 1000

# 3. Build stacked bar chart
fig = px.bar(
    agg_pdf,
    x=agg_pdf["year"].astype(int),
    # The order here is important: Liabilities first so Assets sit on top as the "buffer"
    y=["Liabilities (Billion USD)", "Assets (Billion USD)"],
    title="Stacked Assets & Liabilities (Top 10 Carriers, 2013–2023)",
    labels={"value": "Financials (Billion USD)", "year": "Year"},
    color_discrete_map={
        # Assign distinct colors
        "Assets (Billion USD)": "#00BFA5",      # Teal (Safety Buffer)
        "Liabilities (Billion USD)": "#FF5252"  # Red (Debt/Load)
    }
)

# 4. Make it stacked and responsive
fig.update_layout(
    barmode="stack",
    template="plotly_white",
    autosize=True,
    legend_title_text="Balance Sheet Component",
    legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
    margin=dict(l=40, r=40, t=80, b=40)
)

fig.show()

# COMMAND ----------

# MAGIC %md
# MAGIC # Bubble chart - Assets vs Debt Ratio

# COMMAND ----------

import plotly.express as px

# Get top 10 airlines by total assets
top10_carriers = (
    kpi_df.groupBy("unique_carrier")
    .agg({"AvgAssets": "sum"})
    .orderBy("sum(AvgAssets)", ascending=False)
    .limit(10)
    .select("unique_carrier")
)
top10_list = [row["unique_carrier"] for row in top10_carriers.collect()]

# Filter for top 10 airlines
top10_df = kpi_df.filter(kpi_df["unique_carrier"].isin(top10_list))

# Convert to Pandas and normalize
kpi_pdf = top10_df.orderBy("year").toPandas()
kpi_pdf["Assets_Billion"] = kpi_pdf["AvgAssets"] / 1000
kpi_pdf["Liabilities_Billion"] = kpi_pdf["AvgLiabilities"] / 1000
kpi_pdf["DebtRatio_Percent"] = kpi_pdf["AssetToLiabilityRatio"] * 100
kpi_pdf = kpi_pdf[kpi_pdf["Liabilities_Billion"] >= 0]

# Bubble chart for top 10 airlines
fig = px.scatter(
    kpi_pdf,
    x="Assets_Billion",
    y="DebtRatio_Percent",
    size="Liabilities_Billion",
    color="unique_carrier",
    hover_name="unique_carrier",
    animation_frame="year",
    labels={
        "Assets_Billion": "Assets (Billion USD)",
        "DebtRatio_Percent": "Debt Ratio (%)",
        "Liabilities_Billion": "Liabilities (Billion USD)"
    }
)

fig.update_layout(
    template="plotly_white",
    autosize=True,
    legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
    margin=dict(l=40, r=40, t=80, b=40)
)

fig.show()

# COMMAND ----------

# MAGIC %md
# MAGIC # Debt Ratio Heatmap

# COMMAND ----------

import numpy as np
import plotly.graph_objects as go

# Aggregate to ensure unique (unique_carrier, year) pairs
agg_pdf = (
    kpi_df
    .groupBy("unique_carrier", "year")
    .agg({"AssetToLiabilityRatio": "avg"})
    .orderBy("unique_carrier", "year")
    .toPandas()
)

# Rename the aggregated column for clarity
agg_pdf.rename(columns={"avg(AssetToLiabilityRatio)": "DebtRatio"}, inplace=True)

# Pivot the data so airlines are rows, years are columns
pivot_df = agg_pdf.pivot(
    index="unique_carrier",
    columns="year",
    values="DebtRatio"
)

# Extract axes
airlines = pivot_df.index.tolist()
years = pivot_df.columns.astype(int).tolist()
z_values = pivot_df.values

# Build heatmap
fig = go.Figure(data=go.Heatmap(
    z=z_values,
    x=years,
    y=airlines,
    colorscale="RdBu",
    text=np.round(z_values, 2),
    texttemplate="%{text}",
    hovertemplate="Airline: %{y}<br>Year: %{x}<br>Debt Ratio: %{z:.2f}<extra></extra>"
))

fig.update_layout(
    title="Debt Ratio Heatmap by Airline (2013–2023)",
    autosize=True,
    template="plotly_white"
)

fig.show()