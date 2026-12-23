"""Plain-English anomaly explanations (AI-style, no API key required).

The default RuleBasedExplainer turns deterministic DQ findings into a
readable report. The Explainer protocol is LLM-ready: swap in an
LLMExplainer that sends the same structured findings to your model of
choice -- the checks themselves stay deterministic either way.
"""
from __future__ import annotations

import os
from typing import Protocol

EXPLANATIONS = {
    "duplicate_store_records": (
        "The same store arrived more than once, likely from two source "
        "systems (CRM + distributor feed). Silver keeps the most recently "
        "updated record per store_id, so downstream joins cannot fan out."),
    "store_cycle_grain_duplicates": (
        "Some stores have more than one planned-visit row in the same "
        "cycle. Counting rows instead of distinct stores inflates both "
        "planned and visited counts. Silver enforces one row per "
        "(store_id, cycle_id)."),
    "orphan_visits": (
        "Visit rows reference stores missing from the store master. "
        "They are quarantined in Silver rather than silently joined away, "
        "so coverage denominators stay honest."),
    "coverage_inflation": (
        "This is the business impact: headline coverage % changes when "
        "computed at the correct grain. Reporting the naive number would "
        "mislead territory performance reviews."),
    "silver_grain_uniqueness": (
        "Post-cleaning grain check. Zero means Silver output is safe to "
        "join at store and store-cycle grain without fan-out."),
    "critical_nulls": (
        "Null keys break joins and silently drop rows. Checked explicitly "
        "instead of relying on join behaviour."),
}


class Explainer(Protocol):
    def explain(self, checks: list[dict]) -> str: ...


class RuleBasedExplainer:
    """Default explainer: deterministic, offline, no API key."""

    def explain(self, checks: list[dict]) -> str:
        lines = ["# Data Quality & Anomaly Report", ""]
        failed = [c for c in checks if not c["passed"]]
        lines.append(f"**{len(checks) - len(failed)}/{len(checks)} checks passed.** "
                     f"{len(failed)} issue(s) found in raw data and handled "
                     f"in the Silver layer.\n")
        for c in checks:
            status = "PASS" if c["passed"] else "ISSUE FOUND"
            lines.append(f"## {c['check']} — {status}")
            lines.append(f"- Finding: {c['detail']}")
            lines.append(f"- Why it matters: {EXPLANATIONS.get(c['check'], '')}")
            lines.append("")
        lines.append("> Guardrail: deterministic checks decide; this report "
                     "only explains. Swap RuleBasedExplainer for an LLM "
                     "explainer without changing any gating logic.")
        return "\n".join(lines)


class LLMExplainer:
    """LLM-ready interface. Requires LLM_API_KEY; not used by default."""

    def explain(self, checks: list[dict]) -> str:
        if not os.environ.get("LLM_API_KEY"):
            raise RuntimeError(
                "LLM_API_KEY not set. Use RuleBasedExplainer (default) "
                "or set the key and implement your provider call here.")
        raise NotImplementedError(
            "Plug your LLM provider here: send `checks` as structured "
            "JSON, ask for a plain-English summary, return the text.")


def build_report(checks: list[dict], explainer: Explainer | None = None) -> str:
    return (explainer or RuleBasedExplainer()).explain(checks)
