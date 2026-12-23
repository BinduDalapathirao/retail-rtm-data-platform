"""Deterministic data-quality checks.

Design principle (also the interview talking point): deterministic checks
DECIDE whether data is bad; the AI layer only EXPLAINS the findings in
plain English. An LLM never gates production data here.
"""
from __future__ import annotations

import pandas as pd


def _check(name, passed, metric, detail):
    return {"check": name, "passed": bool(passed),
            "metric": metric, "detail": detail}


def run_checks(bronze: dict[str, pd.DataFrame],
               silver: dict[str, pd.DataFrame]) -> list[dict]:
    checks = []
    raw_stores, stores = bronze["stores"], silver["stores"]
    raw_visits, visits = bronze["visits"], silver["visits"]

    dup_stores = int(raw_stores.duplicated("store_id").sum())
    checks.append(_check(
        "duplicate_store_records", dup_stores == 0, dup_stores,
        f"{dup_stores} duplicate store_id rows in raw stores "
        f"({len(raw_stores)} rows for {raw_stores['store_id'].nunique()} stores)"))

    dup_grain = int(raw_visits.duplicated(["store_id", "cycle_id"]).sum())
    checks.append(_check(
        "store_cycle_grain_duplicates", dup_grain == 0, dup_grain,
        f"{dup_grain} duplicate (store_id, cycle_id) visit rows in raw visits"))

    orphans = int((~raw_visits["store_id"].isin(set(stores["store_id"]))).sum())
    checks.append(_check(
        "orphan_visits", orphans == 0, orphans,
        f"{orphans} visit rows reference stores that do not exist"))

    # Coverage inflation: naive row-count coverage vs grain-correct coverage.
    naive = (raw_visits[raw_visits["visit_status"] == "COMPLETED"]
             .groupby(["territory_id", "cycle_id"]).size())
    planned_naive = raw_visits.groupby(["territory_id", "cycle_id"]).size()
    naive_cov = (naive / planned_naive * 100).round(2)

    gold_cov = (visits[visits["visit_status"] == "COMPLETED"]
                .groupby(["territory_id", "cycle_id"])["store_id"].nunique()
                / visits.groupby(["territory_id", "cycle_id"])["store_id"].nunique()
                * 100).round(2)
    inflation = (naive_cov - gold_cov).abs()
    max_inflation = float(inflation.max()) if len(inflation) else 0.0
    checks.append(_check(
        "coverage_inflation", max_inflation < 0.5, round(max_inflation, 2),
        f"Naive row-count coverage differs from grain-correct coverage by "
        f"up to {max_inflation:.2f} percentage points"))

    silver_dupes = int(stores.duplicated("store_id").sum()
                       + visits.duplicated(["store_id", "cycle_id"]).sum())
    checks.append(_check(
        "silver_grain_uniqueness", silver_dupes == 0, silver_dupes,
        f"{silver_dupes} grain duplicates remain after Silver cleaning"))

    nulls = int(stores[["store_id", "territory_id"]].isna().sum().sum())
    checks.append(_check(
        "critical_nulls", nulls == 0, nulls,
        f"{nulls} nulls in critical store keys"))

    return checks
