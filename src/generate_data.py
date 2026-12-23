"""Synthetic Retail Route-to-Market (RTM) data generator.

Generates intentionally messy source data that mirrors a real production
problem: duplicate store records arriving from multiple source systems,
duplicate planned visits at the wrong grain, and orphan records. Those
defects inflate coverage metrics if joined naively -- which is exactly
what the Silver layer and data-quality checks in this project fix.

Deterministic: same seed -> same data, so tests and demos are stable.
"""
from __future__ import annotations

import argparse
import random
from pathlib import Path

import pandas as pd

REGIONS = ["North", "South", "East", "West"]
STORE_TYPES = ["General Trade", "Modern Trade", "Pharmacy", "Convenience"]
QUESTIONS = ["Q1_AVAILABILITY", "Q2_VISIBILITY", "Q3_PROMO", "Q4_PRICE"]


def generate(seed: int = 42, n_stores: int = 500, n_territories: int = 8,
             n_cycles: int = 6) -> dict[str, pd.DataFrame]:
    rng = random.Random(seed)

    territories = pd.DataFrame([
        {"territory_id": f"T{i:02d}", "territory_name": f"Territory {i:02d}",
         "region": REGIONS[(i - 1) % len(REGIONS)]}
        for i in range(1, n_territories + 1)
    ])

    cycles = pd.DataFrame([
        {"cycle_id": f"C{2026}{m:02d}", "cycle_name": f"2026-{m:02d}",
         "start_date": f"2026-{m:02d}-01", "end_date": f"2026-{m:02d}-28"}
        for m in range(1, n_cycles + 1)
    ])

    stores = []
    for i in range(1, n_stores + 1):
        stores.append({
            "store_id": f"S{i:05d}",
            "store_name": f"Store {i:05d}",
            "territory_id": f"T{rng.randint(1, n_territories):02d}",
            "store_type": rng.choice(STORE_TYPES),
            "source_system": "CRM",
            "updated_at": "2026-01-15",
        })
    # Intentional defect 1: duplicate store records from a second source
    # system, with slightly different names / territory assignments.
    n_dupes = int(n_stores * 0.08)
    for s in rng.sample(stores, n_dupes):
        dupe = dict(s)
        dupe["store_name"] = s["store_name"].upper() + " "
        dupe["source_system"] = "DISTRIBUTOR_FEED"
        dupe["updated_at"] = "2026-01-10"  # older than CRM record
        stores.append(dupe)
    stores_df = pd.DataFrame(stores)

    clean_store_ids = [f"S{i:05d}" for i in range(1, n_stores + 1)]
    store_territory = {s["store_id"]: s["territory_id"] for s in stores[:n_stores]}

    visits, surveys = [], []
    for cycle in cycles["cycle_id"]:
        for store_id in clean_store_ids:
            if rng.random() < 0.85:  # 85% of stores planned each cycle
                visited = rng.random() < 0.80
                visits.append({
                    "store_id": store_id, "cycle_id": cycle,
                    "territory_id": store_territory[store_id],
                    "rep_id": f"R{rng.randint(1, 40):03d}",
                    "visit_status": "COMPLETED" if visited else "MISSED",
                    "visit_date": f"2026-{cycle[-2:]}-{rng.randint(1, 28):02d}",
                })
                # Intentional defect 2: duplicate planned visit rows
                # (same store-cycle grain) -> coverage fan-out if counted raw.
                if rng.random() < 0.06:
                    visits.append(dict(visits[-1]))
                if visited:
                    for q in QUESTIONS:
                        if rng.random() < 0.9:
                            surveys.append({
                                "store_id": store_id, "cycle_id": cycle,
                                "question_code": q,
                                "answer": rng.choice(["YES", "NO"]),
                            })
    # Intentional defect 3: orphan visits for stores that do not exist.
    for i in range(15):
        visits.append({
            "store_id": f"S9{i:04d}", "cycle_id": cycles["cycle_id"].iloc[0],
            "territory_id": "T01", "rep_id": "R001",
            "visit_status": "COMPLETED", "visit_date": "2026-01-05",
        })

    return {
        "territories": territories,
        "cycles": cycles,
        "stores": stores_df,
        "visits": pd.DataFrame(visits),
        "surveys": pd.DataFrame(surveys),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", default="data/raw")
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    for name, df in generate(seed=args.seed).items():
        df.to_csv(out / f"{name}.csv", index=False)
        print(f"{name}: {len(df)} rows -> {out / (name + '.csv')}")


if __name__ == "__main__":
    main()
