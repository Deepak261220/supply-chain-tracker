# Supply Chain Tracker

An Azure lakehouse pipeline that tracks shipment delivery performance and
shipping cost: on-time %, delay by route and by warehouse (carrier-side
breakdown), and cost per shipment.

> Synthetic data note: every record in `data/sample/logistics_shipments.csv`
> is synthetic sample data generated for this portfolio project. It is not
> real shipment, customer, or carrier data, and the KPI numbers below
> describe only that sample file.

## Architecture

```
Source CSV / shipment feed
        |
        v
Azure Data Factory (ADF) - scheduled copy activity, watermark on ship_date
        |
        v
ADLS Gen2 Bronze - raw CSV landed as-is, partitioned by ingest date
  abfss://bronze@<storage-account>.dfs.core.windows.net/logistics_shipments/
        |
        v
Databricks PySpark (notebooks/01_bronze_to_silver.py)
  - cast and trim, de-duplicate on shipment_id
  - DQ checks (see below), invalid rows dropped and counted
  - derived fields: route, transit_days, ship_month, cost_per_kg, is_delayed
        |
        v
ADLS Gen2 Silver - cleaned Delta table, partitioned by ship_month
  abfss://silver@<storage-account>.dfs.core.windows.net/shipments/
        |
        v
Databricks PySpark (notebooks/02_silver_to_gold.py) + sql/gold_kpis.sql
        |
        v
ADLS Gen2 Gold - KPI Delta tables
  kpi_summary, delay_by_route, delay_by_warehouse, monthly_trend
        |
        v
Dashboard - dashboard.html in this repo (self-contained), or Power BI
  connected to the Gold Delta tables in Azure
```

The same Bronze to Silver to Gold logic also runs locally with no cloud
account: `src/run_pipeline.py` (pure Python / pandas) mirrors the
Databricks notebooks step for step and writes the Gold KPI tables as CSV
files in `output/`. The dashboard numbers come from that local run.

## Data schema

Source file: `data/sample/logistics_shipments.csv` (150 rows + header)

| Column | Type | Description |
| --- | --- | --- |
| shipment_id | string | Unique shipment identifier, for example SHP000001 |
| ship_date | date | Date the shipment left the origin |
| delivery_date | date | Date the shipment was delivered |
| origin_city | string | Origin city |
| destination_city | string | Destination city |
| warehouse_id | string | Handling warehouse, for example WH-DAL-01 |
| weight_kg | double | Shipment weight in kilograms |
| shipping_cost | double | Shipping cost in USD |
| on_time | int | 1 if delivered on time, 0 if delayed |
| delay_days | int | Days late (0 when on time) |

Derived in Silver: `route` (origin to destination), `transit_days`
(delivery_date - ship_date), `ship_month` (yyyy-MM), `cost_per_kg`
(shipping_cost / weight_kg), `is_delayed` (1 when on_time = 0).

## Data quality checks (Silver)

Each rule is counted in `output/dq_report.csv`; failing rows are dropped
from Silver, never silently kept:

- missing shipment_id
- unparseable ship or delivery dates
- delivery_date before ship_date
- non-positive or missing weight_kg
- negative or missing shipping_cost
- on_time flag outside {0, 1}
- negative or missing delay_days
- missing origin, destination, or warehouse
- duplicate shipment_id (first record kept)
- on-time / delay consistency (reported only): on-time rows should have
  delay_days = 0 and delayed rows should have delay_days of 1 or more

## KPIs (Gold)

- On-time % - share of shipments with on_time = 1, overall, by route,
  by warehouse, and by ship month
- Delay by route - delayed count and average delay days per route,
  worst first
- Delay by warehouse (carrier-side breakdown) - the sample source has no
  carrier column, so `warehouse_id` (the handling node) is the
  carrier-side breakdown until a carrier field is added at source; the
  same aggregation then groups by carrier instead
- Cost per shipment - average and total shipping cost, overall, by route,
  by warehouse, and by ship month, plus average cost per kg
- Supporting measures - average transit days, total weight, route and
  warehouse counts, ship date range

Gold tables: `kpi_summary`, `delay_by_route`, `delay_by_warehouse`,
`monthly_trend` (Delta in Azure, CSV in `output/` locally).
`sql/gold_kpis.sql` has the same KPIs as Spark SQL / Databricks SQL.

## How to run

Local run (no Azure account needed):

```bash
cd supply-chain-tracker
python3 -m pip install pandas   # only dependency
python3 src/run_pipeline.py
```

This reads `data/sample/logistics_shipments.csv`, prints a KPI summary,
and writes `silver_shipments.csv`, `dq_report.csv`, `kpi_summary.csv`,
`delay_by_route.csv`, `delay_by_warehouse.csv`, and `monthly_trend.csv`
to `output/`. Open `dashboard.html` in a browser to see the KPI cards
and charts.

Azure run:

1. Create an ADLS Gen2 storage account with `bronze`, `silver`, and
   `gold` containers.
2. Use Azure Data Factory to copy the source CSV into the Bronze path
   above on a schedule.
3. In Databricks, set `STORAGE` in both notebooks to your storage
   account name, then run `notebooks/01_bronze_to_silver.py` followed by
   `notebooks/02_silver_to_gold.py` (or schedule them as a Databricks
   Workflow triggered after the ADF copy).
4. Point Power BI (or Databricks SQL using `sql/gold_kpis.sql`) at the
   Gold Delta tables.

## Verified results (actual local run)

Ran `python3 src/run_pipeline.py` on the sample file in this repo.
All 150 Bronze rows passed every DQ check (0 dropped, 0 duplicates,
0 on-time / delay mismatches), so Silver and Gold cover all 150
shipments, ship dates 2025-01-05 to 2025-11-27.

| KPI | Value |
| --- | --- |
| Total shipments | 150 |
| On-time | 81 (54.0%) |
| Delayed | 69 |
| Avg delay, all shipments | 1.22 days |
| Avg delay, delayed shipments only | 2.65 days |
| Avg transit time | 4.08 days |
| Total shipping cost | $191,515.31 |
| Avg cost per shipment | $1,276.77 |
| Avg cost per kg | $12.20 |
| Total weight | 58,774.4 kg |
| Routes / warehouses | 5 / 3 |

Delay by route (worst first):

| Route | Shipments | On-time % | Avg delay (days) | Avg cost / shipment |
| --- | --- | --- | --- | --- |
| Austin to El Paso | 29 | 48.28% | 1.59 | $1,253.55 |
| Dallas to Oklahoma City | 27 | 59.26% | 1.26 | $1,190.58 |
| Dallas to Houston | 41 | 51.22% | 1.20 | $1,394.87 |
| Houston to San Antonio | 26 | 53.85% | 1.15 | $1,049.45 |
| Fort Worth to Austin | 27 | 59.26% | 0.89 | $1,427.46 |

Delay by warehouse (carrier-side breakdown, worst first):

| Warehouse | Shipments | On-time % | Avg delay (days) | Avg cost / shipment |
| --- | --- | --- | --- | --- |
| WH-DAL-01 | 56 | 48.21% | 1.48 | $1,229.58 |
| WH-HOU-02 | 54 | 53.70% | 1.09 | $1,349.22 |
| WH-AUS-01 | 40 | 62.50% | 1.02 | $1,245.03 |

Monthly on-time % ranged from 25.00% in 2025-07 (16 shipments) to
73.33% in 2025-10 (15 shipments); see `output/monthly_trend.csv` and
`dashboard.html` for the full trend.

## Project layout

```
supply-chain-tracker/
  README.md
  dashboard.html                  self-contained KPI dashboard
  data/sample/logistics_shipments.csv
  src/run_pipeline.py             local pandas pipeline (Bronze-Silver-Gold)
  notebooks/01_bronze_to_silver.py  Databricks PySpark, abfss paths
  notebooks/02_silver_to_gold.py    Databricks PySpark, abfss paths
  sql/gold_kpis.sql               Gold KPIs as Spark SQL
  output/                         generated by the local run
```

## Tech stack

Azure Data Factory, ADLS Gen2, Azure Databricks, PySpark, Delta Lake,
Spark SQL, Python, pandas, Power BI / HTML dashboard.
