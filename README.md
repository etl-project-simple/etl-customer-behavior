# ETL Customer Behavior Pipeline

## 📌 Overview
This project implements an **ETL pipeline using PySpark** to analyze customer viewing behavior from JSON log data.

The pipeline extracts raw JSON logs, transforms them into a clean schema, aggregates daily and monthly metrics, and outputs customer insights such as:

- **Most_Watch**: The most-watched content type (TV, Movie, Relax, Child, Sport, Other).
- **Customer_Taste**: Combination of all content types watched.
- **Activeness**: % active days in a month.
- **EngagementType**: Low / Normal / High engagement, based on total watch duration.

- Link souce: https://mega.nz/folder/DJMCTCbJ#LmlRdjTBGUOWuNuXoxxhcg

---

## 📂 Project Structure

```
etl_project/
│── main.py                  # Main entry point to run full ETL (daily + monthly)
│── config.py                # Configuration (paths, thresholds, report date)
│
├── etl/
│   ├── etl_read.py          # Read raw data (json/csv/parquet)
│   ├── etl_load.py          # Write clean parquet data
│   ├── etl_transform.py     # Transform raw → clean + pivot schema
│   ├── etl_daily.py         # Daily pipeline (per file → parquet partition)
│   ├── etl_monthly.py       # Monthly pipeline (aggregate + report)
│
├── json/Filejson/           # Raw JSON input (e.g., 20220401.json)
├── data-output/
│   ├── daily/               # Daily parquet outputs
│   └── monthly/             # Monthly aggregated reports
│
└── get_appname.py           # Utility: check distinct AppName from raw json
```

---

## ⚙️ How It Works

### 1. **Daily Pipeline (`etl_daily.py`)**
- Reads JSON logs from `json/Filejson/`.
- Cleans invalid contracts, normalizes `AppName`, maps to **Type**.
- Pivots durations into fixed schema (`TVDuration`, `MovieDuration`, `RelaxDuration`, `ChildDuration`, `SportDuration`, `OtherDuration`).
- Saves partitioned parquet by date in `data-output/daily/etl_date=YYYYMMDD/`.

### 2. **Monthly Pipeline (`etl_monthly.py`)**
- Aggregates daily parquet files per month.
- Calculates:
  - **Most_Watch**: category with maximum duration.
  - **Customer_Taste**: concat of all watched categories.
  - **Activeness**: active days ÷ total days.
  - **EngagementType**: classify by total duration.
- Saves parquet report in `data-output/monthly/etl_monthly_report/YYYYMM/`.

### 3. **Full Run (`main.py`)**
```bash
python main.py
```
This will:
- Run **daily ETL** for all JSON files.
- Detect available months.
- Run **monthly aggregation** and save reports.

---

## 📊 Example Output (Monthly Report)

| Contract | Most_Watch | Customer_Taste | Activeness | EngagementType    |
|----------|------------|----------------|-------------|------------------|
| A123     | Movie      | Movie-TV       | 85%         | High engagement  |
| B456     | TV         | TV-Relax       | 40%         | Normal engagement |
| C789     | Child      | Child          | 10%         | Low engagement   |

---

## 🚀 Tech Stack
- **PySpark** for ETL & transformations
- **Parquet** for optimized storage
- **Python** utilities for exploration
