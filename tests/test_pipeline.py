import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from anomaly_report import build_report  # noqa: E402
from data_quality import run_checks  # noqa: E402
from generate_data import generate  # noqa: E402
from pipeline import bronze_layer, gold_layer, silver_layer  # noqa: E402


def _layers():
    raw = generate(seed=42)
    bronze = bronze_layer(raw)
    silver = silver_layer(bronze)
    return raw, bronze, silver, gold_layer(silver)


def test_generator_has_intentional_duplicates():
    raw = generate(seed=42)
    assert raw["stores"].duplicated("store_id").sum() > 0
    assert raw["visits"].duplicated(["store_id", "cycle_id"]).sum() > 0


def test_generator_is_deterministic():
    a, b = generate(seed=7), generate(seed=7)
    assert a["stores"].equals(b["stores"])
    assert a["visits"].equals(b["visits"])


def test_silver_enforces_grain():
    _, _, silver, _ = _layers()
    assert silver["stores"].duplicated("store_id").sum() == 0
    assert silver["visits"].duplicated(["store_id", "cycle_id"]).sum() == 0
    assert silver["surveys"].duplicated(
        ["store_id", "cycle_id", "question_code"]).sum() == 0


def test_silver_removes_orphans_and_keeps_latest_store():
    _, _, silver, _ = _layers()
    assert silver["visits"]["store_id"].isin(
        set(silver["stores"]["store_id"])).all()
    # Latest (CRM, 2026-01-15) record wins over distributor feed (01-10).
    assert (silver["stores"]["updated_at"] == "2026-01-15").all()


def test_gold_coverage_is_sane():
    _, _, _, gold = _layers()
    kpi = gold["kpi_coverage_by_territory_cycle"]
    assert len(kpi) == 8 * 6  # territories x cycles
    assert kpi["coverage_pct"].between(0, 100).all()
    assert (kpi["visited_stores"] <= kpi["planned_stores"]).all()


def test_dq_detects_raw_issues_and_silver_is_clean():
    _, bronze, silver, _ = _layers()
    checks = {c["check"]: c for c in run_checks(bronze, silver)}
    assert not checks["duplicate_store_records"]["passed"]
    assert not checks["store_cycle_grain_duplicates"]["passed"]
    assert not checks["orphan_visits"]["passed"]
    assert checks["silver_grain_uniqueness"]["passed"]
    assert checks["critical_nulls"]["passed"]


def test_anomaly_report_is_plain_english():
    _, bronze, silver, _ = _layers()
    report = build_report(run_checks(bronze, silver))
    assert "duplicate_store_records" in report
    assert "Why it matters" in report
    assert "deterministic checks decide" in report
