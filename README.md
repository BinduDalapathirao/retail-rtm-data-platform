# Retail Route-to-Market Data Platform

A medallion-architecture (Bronze → Silver → Gold) data platform for retail
Route-to-Market (RTM) data — store visits, routes, territories, cycles and
surveys — with grain-aware transformations, deterministic data-quality
checks, and an AI-style plain-English anomaly report.

Built by **Hima Bindu Dalapathirao**, Senior Data Engineer
(Python · SQL · PySpark · Azure Databricks · Snowflake · AWS).

## The problem

RTM data arrives messy. In production I found duplicate store records and
inflated coverage metrics caused by incorrect join relationships and grain
mismatches: counting visit *rows* instead of distinct *stores* at the
store-cycle grain. This project recreates that problem with synthetic data
and solves it properly:

- **40 duplicate store records** (540 rows for 500 stores) from two source systems
- **153 duplicate (store, cycle) visit rows** that fan out coverage joins
- **15 orphan visits** referencing stores that don't exist
- Headline coverage wrong by **up to 3.19 percentage points** when computed naively

## Architecture

```mermaid
flowchart LR
    A[Synthetic RTM sources<br/>stores · visits · surveys<br/>territories · cycles] --> B[Bronze<br/>raw + ingestion metadata<br/>replayable]
    B --> C[Silver<br/>dedupe · grain enforcement<br/>orphan quarantine]
    C --> D[Gold<br/>dim_store · dim_territory · dim_cycle<br/>fact_coverage · KPI table]
    C --> E[Data-quality checks<br/>deterministic gates]
    E --> F[AI-style anomaly report<br/>plain-English explanations]
    D --> G[Coverage KPI by<br/>territory & cycle]
```

| Layer | Purpose | Key rules |
|---|---|---|
| Bronze | Permanent, replayable copy of raw data | Append-only, `_ingested_at` metadata, no cleaning |
| Silver | Clean, conformed, trustworthy | One row per `store_id`; one row per `(store_id, cycle_id)`; orphans quarantined |
| Gold | Business-ready for BI | Dimensional model; coverage = distinct visited ÷ distinct planned stores |

## Stack

- **Local / runnable anywhere:** Python, pandas, pytest, GitHub Actions
- **Production equivalent:** PySpark + Delta Lake on Azure Databricks
  (`src/pipeline_spark.py` — Auto Loader bronze, Delta `MERGE` silver,
  Unity Catalog tables), mirroring the local logic 1:1
- **AI layer:** rule-based plain-English explainer by default (no API key
  needed), with an LLM-ready interface (`src/anomaly_report.py`)

> **Guardrail:** deterministic checks *decide* whether data is bad; the AI
> layer only *explains* findings. An LLM never gates production data.

## How to run

```bash
pip install -r requirements.txt

# 1. Generate synthetic (intentionally messy) source data
python src/generate_data.py

# 2. Run Bronze -> Silver -> Gold, DQ checks and the anomaly report
python src/pipeline.py

# 3. Run the test suite
pytest -q
```

Outputs land in `data/bronze|silver|gold/` and `outputs/`
(`coverage_by_territory_cycle.csv`, `data_quality_report.md`).
Sample outputs from a verified run are committed under `outputs/`.

## Sample result

```
territory_id cycle_id  planned_stores  visited_stores  coverage_pct
         T01  C202601              56              46         82.14
         T02  C202601              58              47         81.03
         T03  C202601              39              34         87.18
```

7/7 tests pass; the DQ report flags the 4 raw-data issues above and
confirms Silver grain uniqueness.

## Repo layout

```
src/generate_data.py    Synthetic RTM data with intentional defects
src/pipeline.py         Bronze/Silver/Gold pipeline (pandas, local)
src/pipeline_spark.py   Databricks/PySpark + Delta equivalent
src/data_quality.py     Deterministic DQ checks
src/anomaly_report.py   Plain-English explainer (LLM-ready interface)
tests/test_pipeline.py  Grain, dedupe, KPI and DQ tests
.github/workflows/ci.yml  CI: tests + end-to-end pipeline run
```

## Interview talking points

- **Grain first:** define the business grain (store-cycle) before writing
  joins; most "mystery metric" bugs are grain mismatches, not bad SQL.
- **Fan-out prevention:** dedupe dimensions before joining facts; count
  distinct business keys, never rows, for coverage-style KPIs.
- **Medallion design:** Bronze for replayability, Silver for trust,
  Gold for consumption speed and semantic clarity.
- **Delta MERGE / CDC:** upsert at grain for incremental loads; window
  functions (`row_number` over `updated_at`) for latest-record-wins.
- **Data quality as code:** checks are versioned, tested, and run in CI —
  not ad-hoc notebook queries.
- **AI with guardrails:** LLMs explain and summarise; deterministic rules
  decide. Keeps the platform auditable.
