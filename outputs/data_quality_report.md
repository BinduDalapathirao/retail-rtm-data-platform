# Data Quality & Anomaly Report

**2/6 checks passed.** 4 issue(s) found in raw data and handled in the Silver layer.

## duplicate_store_records — ISSUE FOUND
- Finding: 40 duplicate store_id rows in raw stores (540 rows for 500 stores)
- Why it matters: The same store arrived more than once, likely from two source systems (CRM + distributor feed). Silver keeps the most recently updated record per store_id, so downstream joins cannot fan out.

## store_cycle_grain_duplicates — ISSUE FOUND
- Finding: 153 duplicate (store_id, cycle_id) visit rows in raw visits
- Why it matters: Some stores have more than one planned-visit row in the same cycle. Counting rows instead of distinct stores inflates both planned and visited counts. Silver enforces one row per (store_id, cycle_id).

## orphan_visits — ISSUE FOUND
- Finding: 15 visit rows reference stores that do not exist
- Why it matters: Visit rows reference stores missing from the store master. They are quarantined in Silver rather than silently joined away, so coverage denominators stay honest.

## coverage_inflation — ISSUE FOUND
- Finding: Naive row-count coverage differs from grain-correct coverage by up to 3.19 percentage points
- Why it matters: This is the business impact: headline coverage % changes when computed at the correct grain. Reporting the naive number would mislead territory performance reviews.

## silver_grain_uniqueness — PASS
- Finding: 0 grain duplicates remain after Silver cleaning
- Why it matters: Post-cleaning grain check. Zero means Silver output is safe to join at store and store-cycle grain without fan-out.

## critical_nulls — PASS
- Finding: 0 nulls in critical store keys
- Why it matters: Null keys break joins and silently drop rows. Checked explicitly instead of relying on join behaviour.

> Guardrail: deterministic checks decide; this report only explains. Swap RuleBasedExplainer for an LLM explainer without changing any gating logic.