"""Supply Chain Tracker - local pipeline.

Mirrors the Azure design (ADF -> ADLS Gen2 Bronze -> Databricks PySpark
Silver + DQ checks -> Gold KPI Delta -> dashboard) in pure Python/pandas
so it runs anywhere without a cloud account.

Input : data/sample/logistics_shipments.csv (synthetic sample data)
Output: output/silver_shipments.csv plus Gold KPI CSV files in output/
"""

from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
INPUT = ROOT / "data" / "sample" / "logistics_shipments.csv"
OUTPUT = ROOT / "output"

EXPECTED_COLUMNS = [
    "shipment_id", "ship_date", "delivery_date", "origin_city",
    "destination_city", "warehouse_id", "weight_kg", "shipping_cost",
    "on_time", "delay_days",
]


def load_bronze(path=INPUT):
    """Bronze: read the raw file exactly as landed, no business rules."""
    df = pd.read_csv(path, dtype=str, keep_default_na=False)
    missing = [c for c in EXPECTED_COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(f"Missing expected columns: {missing}")
    return df[EXPECTED_COLUMNS].copy()


def to_silver(bronze):
    """Silver: type, trim, de-duplicate, drop invalid rows, derive fields.

    Returns (silver_df, dq_report) where dq_report counts every rule.
    """
    df = bronze.copy()
    rows_in = len(df)
    for col in ["shipment_id", "origin_city", "destination_city", "warehouse_id"]:
        df[col] = df[col].astype(str).str.strip()
    df["ship_date"] = pd.to_datetime(df["ship_date"], errors="coerce")
    df["delivery_date"] = pd.to_datetime(df["delivery_date"], errors="coerce")
    for col in ["weight_kg", "shipping_cost", "on_time", "delay_days"]:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    dq = {"rows_in": rows_in}
    checks = {
        "missing_shipment_id": df["shipment_id"].eq(""),
        "unparseable_dates": df["ship_date"].isna() | df["delivery_date"].isna(),
        "delivery_before_ship": df["delivery_date"] < df["ship_date"],
        "non_positive_weight": df["weight_kg"].isna() | (df["weight_kg"] <= 0),
        "negative_cost": df["shipping_cost"].isna() | (df["shipping_cost"] < 0),
        "invalid_on_time_flag": ~df["on_time"].isin([0, 1]),
        "negative_delay": df["delay_days"].isna() | (df["delay_days"] < 0),
        "missing_route_or_warehouse": (
            df["origin_city"].eq("") | df["destination_city"].eq("")
            | df["warehouse_id"].eq("")
        ),
    }
    invalid = pd.Series(False, index=df.index)
    for name, mask in checks.items():
        dq[name] = int(mask.fillna(False).sum())
        invalid = invalid | mask.fillna(False)
    df = df[~invalid].copy()

    dupes = int(df.duplicated(subset=["shipment_id"]).sum())
    dq["duplicate_shipment_id"] = dupes
    df = df.drop_duplicates(subset=["shipment_id"], keep="first").copy()

    # Consistency check (reported, not dropped): on-time rows should have
    # zero delay days and late rows should have at least one.
    dq["on_time_delay_mismatch"] = int(
        (((df["on_time"] == 1) & (df["delay_days"] > 0))
         | ((df["on_time"] == 0) & (df["delay_days"] == 0))).sum()
    )

    df["on_time"] = df["on_time"].astype(int)
    df["delay_days"] = df["delay_days"].astype(int)
    df["route"] = df["origin_city"] + " to " + df["destination_city"]
    df["transit_days"] = (df["delivery_date"] - df["ship_date"]).dt.days
    df["ship_month"] = df["ship_date"].dt.strftime("%Y-%m")
    df["cost_per_kg"] = (df["shipping_cost"] / df["weight_kg"]).round(4)
    df["is_delayed"] = (df["on_time"] == 0).astype(int)
    df = df.sort_values(["ship_date", "shipment_id"]).reset_index(drop=True)
    dq["rows_out"] = len(df)
    dq["rows_dropped"] = rows_in - len(df)
    return df, dq


def gold_kpis(silver):
    """Gold: KPI tables that feed the dashboard / Power BI."""
    total = len(silver)
    summary = pd.DataFrame([{
        "total_shipments": total,
        "on_time_shipments": int(silver["on_time"].sum()),
        "delayed_shipments": int(silver["is_delayed"].sum()),
        "on_time_pct": round(100 * silver["on_time"].mean(), 2) if total else 0.0,
        "avg_delay_days_all": round(silver["delay_days"].mean(), 2) if total else 0.0,
        "avg_delay_days_delayed_only": round(
            silver.loc[silver["is_delayed"] == 1, "delay_days"].mean(), 2
        ) if silver["is_delayed"].sum() else 0.0,
        "avg_transit_days": round(silver["transit_days"].mean(), 2) if total else 0.0,
        "total_shipping_cost": round(silver["shipping_cost"].sum(), 2),
        "avg_cost_per_shipment": round(silver["shipping_cost"].mean(), 2) if total else 0.0,
        "avg_cost_per_kg": round(silver["cost_per_kg"].mean(), 2) if total else 0.0,
        "total_weight_kg": round(silver["weight_kg"].sum(), 2),
        "routes": int(silver["route"].nunique()),
        "warehouses": int(silver["warehouse_id"].nunique()),
        "ship_date_min": silver["ship_date"].min().date().isoformat() if total else "",
        "ship_date_max": silver["ship_date"].max().date().isoformat() if total else "",
    }])

    def agg(keys):
        out = (
            silver.groupby(keys, as_index=False)
            .agg(
                shipments=("shipment_id", "count"),
                on_time_pct=("on_time", lambda s: round(100 * s.mean(), 2)),
                delayed_shipments=("is_delayed", "sum"),
                avg_delay_days=("delay_days", "mean"),
                avg_transit_days=("transit_days", "mean"),
                avg_cost_per_shipment=("shipping_cost", "mean"),
                total_shipping_cost=("shipping_cost", "sum"),
                avg_cost_per_kg=("cost_per_kg", "mean"),
            )
            .round(2)
            .sort_values(["avg_delay_days", "shipments"], ascending=[False, False])
            .reset_index(drop=True)
        )
        return out

    by_route = agg(["route", "origin_city", "destination_city"])
    # The sample source has no carrier column, so the handling warehouse
    # (warehouse_id) is the carrier-side breakdown until a carrier field
    # is added at source. See README "KPIs" note.
    by_warehouse = agg(["warehouse_id"])
    monthly = (
        silver.groupby("ship_month", as_index=False)
        .agg(
            shipments=("shipment_id", "count"),
            on_time_pct=("on_time", lambda s: round(100 * s.mean(), 2)),
            avg_delay_days=("delay_days", "mean"),
            avg_cost_per_shipment=("shipping_cost", "mean"),
            total_shipping_cost=("shipping_cost", "sum"),
        )
        .round(2)
        .sort_values("ship_month")
        .reset_index(drop=True)
    )
    return {
        "kpi_summary": summary,
        "delay_by_route": by_route,
        "delay_by_warehouse": by_warehouse,
        "monthly_trend": monthly,
    }


def main():
    OUTPUT.mkdir(parents=True, exist_ok=True)
    bronze = load_bronze()
    silver, dq = to_silver(bronze)
    gold = gold_kpis(silver)

    silver_out = silver.copy()
    for col in ["ship_date", "delivery_date"]:
        silver_out[col] = silver_out[col].dt.strftime("%Y-%m-%d")
    silver_out.to_csv(OUTPUT / "silver_shipments.csv", index=False)
    pd.DataFrame([dq]).to_csv(OUTPUT / "dq_report.csv", index=False)
    for name, frame in gold.items():
        frame.to_csv(OUTPUT / f"{name}.csv", index=False)

    s = gold["kpi_summary"].iloc[0]
    print("Supply Chain Tracker - local pipeline (synthetic sample data)")
    print(f"Bronze rows in        : {dq['rows_in']}")
    print(f"Silver rows out       : {dq['rows_out']} (dropped {dq['rows_dropped']})")
    print(f"DQ checks             : {dq}")
    print(f"Total shipments       : {int(s['total_shipments'])}")
    print(f"On-time               : {int(s['on_time_shipments'])} ({s['on_time_pct']}%)")
    print(f"Delayed               : {int(s['delayed_shipments'])}")
    print(f"Avg delay (all)       : {s['avg_delay_days_all']} days")
    print(f"Avg delay (delayed)   : {s['avg_delay_days_delayed_only']} days")
    print(f"Avg transit           : {s['avg_transit_days']} days")
    print(f"Total shipping cost   : ${s['total_shipping_cost']:,.2f}")
    print(f"Avg cost / shipment   : ${s['avg_cost_per_shipment']:,.2f}")
    print(f"Avg cost / kg         : ${s['avg_cost_per_kg']:,.2f}")
    print(f"Routes / warehouses   : {int(s['routes'])} / {int(s['warehouses'])}")
    print(f"Ship dates            : {s['ship_date_min']} to {s['ship_date_max']}")
    print("\nDelay by route (worst first):")
    print(gold["delay_by_route"].to_string(index=False))
    print("\nDelay by warehouse (carrier-side breakdown, worst first):")
    print(gold["delay_by_warehouse"].to_string(index=False))
    print(f"\nWrote {len(gold) + 2} CSV files to {OUTPUT}")


if __name__ == "__main__":
    main()
