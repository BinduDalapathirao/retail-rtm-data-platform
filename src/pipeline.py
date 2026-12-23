"""Bronze -> Silver -> Gold medallion pipeline (pandas, runs locally).

Bronze: raw data as-is + ingestion metadata (replayable source of truth).
Silver: cleaned, deduplicated, grain-enforced, orphans quarantined.
Gold:   dimensional model + coverage KPIs for BI consumption.

The Databricks/PySpark equivalent lives in pipeline_spark.py and mirrors
these transformations 1:1 (Delta tables instead of CSVs).
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from anomaly_report import build_report
from data_quality import run_checks
from generate_data import generate

TABLES = ["territories", "cycles", "stores", "visits", "surveys"]


def bronze_layer(raw: dict[str, pd.DataFrame]) -> dict[str, pd.DataFrame]:
    ts = datetime.now(timezone.utc).isoformat()
    return {name: df.assign(_ingested_at=ts, _source="synthetic_rtm_feed")
            for name, df in raw.items()}


def silver_layer(bronze: dict[str, pd.DataFrame]) -> dict[str, pd.DataFrame]:
    # Stores: standardise, keep most recently updated record per store_id.
    stores = bronze["stores"].copy()
    stores["store_name"] = stores["store_name"].str.strip().str.title()
    stores = (stores.sort_values("updated_at")
              .drop_duplicates("store_id", keep="last")
              .reset_index(drop=True))

    # Visits: enforce store-cycle grain; quarantine orphans.
    visits = bronze["visits"].copy()
    visits = visits[visits["store_id"].isin(set(stores["store_id"]))]
    visits = (visits.sort_values("visit_date")
              .drop_duplicates(["store_id", "cycle_id"], keep="last")
              .reset_index(drop=True))

    # Surveys: enforce store-cycle-question grain.
    surveys = (bronze["surveys"]
               .drop_duplicates(["store_id", "cycle_id", "question_code"])
               .reset_index(drop=True))

    return {"territories": bronze["territories"], "cycles": bronze["cycles"],
            "stores": stores, "visits": visits, "surveys": surveys}


def gold_layer(silver: dict[str, pd.DataFrame]) -> dict[str, pd.DataFrame]:
    dim_store = silver["stores"][["store_id", "store_name", "territory_id",
                                  "store_type"]]
    dim_territory = silver["territories"][["territory_id", "territory_name",
                                           "region"]]
    dim_cycle = silver["cycles"][["cycle_id", "cycle_name",
                                  "start_date", "end_date"]]

    visits = silver["visits"].copy()
    visits["is_completed"] = (visits["visit_status"] == "COMPLETED").astype(int)
    fact = (visits.groupby(["territory_id", "cycle_id"])
            .agg(planned_stores=("store_id", "nunique"),
                 visited_stores=("is_completed", "sum"))
            .reset_index())
    fact["coverage_pct"] = (fact["visited_stores"] / fact["planned_stores"]
                            * 100).round(2)

    surveys = silver["surveys"].merge(
        dim_store[["store_id", "territory_id"]], on="store_id", how="left")
    survey_kpi = (surveys.groupby(["territory_id", "cycle_id"])
                  .agg(survey_responses=("answer", "count"),
                       positive_responses=("answer",
                                           lambda s: (s == "YES").sum()))
                  .reset_index())
    survey_kpi["positive_pct"] = (survey_kpi["positive_responses"]
                                  / survey_kpi["survey_responses"] * 100).round(2)

    kpi = fact.merge(survey_kpi, on=["territory_id", "cycle_id"], how="left")
    kpi = kpi.merge(dim_territory, on="territory_id").merge(dim_cycle, on="cycle_id")
    kpi = kpi.sort_values(["cycle_id", "territory_id"]).reset_index(drop=True)

    return {"dim_store": dim_store, "dim_territory": dim_territory,
            "dim_cycle": dim_cycle, "fact_coverage": fact,
            "kpi_coverage_by_territory_cycle": kpi}


def run_pipeline(raw: dict[str, pd.DataFrame] | None = None,
                 out_dir: str | Path = "data") -> dict:
    raw = raw if raw is not None else generate()
    out = Path(out_dir)
    bronze = bronze_layer(raw)
    silver = silver_layer(bronze)
    gold = gold_layer(silver)
    checks = run_checks(bronze, silver)
    report = build_report(checks)

    for layer_name, layer in [("bronze", bronze), ("silver", silver),
                              ("gold", gold)]:
        layer_dir = out / layer_name
        layer_dir.mkdir(parents=True, exist_ok=True)
        for name, df in layer.items():
            df.to_csv(layer_dir / f"{name}.csv", index=False)

    outputs = Path("outputs")
    outputs.mkdir(exist_ok=True)
    gold["kpi_coverage_by_territory_cycle"].to_csv(
        outputs / "coverage_by_territory_cycle.csv", index=False)
    (outputs / "data_quality_report.md").write_text(report)

    return {"bronze": bronze, "silver": silver, "gold": gold,
            "checks": checks, "report": report}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", default="data")
    args = parser.parse_args()
    result = run_pipeline(out_dir=args.out)
    print(result["report"])
    print("\nCoverage KPI (first 10 rows):")
    print(result["gold"]["kpi_coverage_by_territory_cycle"]
          [["territory_id", "cycle_id", "planned_stores", "visited_stores",
            "coverage_pct"]].head(10).to_string(index=False))


if __name__ == "__main__":
    main()
