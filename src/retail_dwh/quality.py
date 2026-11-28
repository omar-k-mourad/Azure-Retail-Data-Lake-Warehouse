from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import Iterable

import pandas as pd


@dataclass
class RuleResult:
    run_id: str
    entity: str
    rule_id: str
    rule_name: str
    severity: str
    status: str
    input_rows: int
    failed_rows: int
    passed_rows: int
    failure_rate_pct: float
    executed_at_utc: str


# Severity semantics:
#   CRITICAL - failing rows are quarantined and the run is blocked from publishing curated data.
#   HIGH     - failing rows are quarantined (removed); run status becomes SUCCESS_WITH_WARNINGS.
#   WARN     - monitored observation: failing rows are flagged in the quarantine file but
#              are NOT removed from the flow, and the run status is not degraded.
FILTERING_SEVERITIES = {"CRITICAL", "HIGH"}
VALID_SEVERITIES = FILTERING_SEVERITIES | {"WARN"}


class DataQualityEngine:
    """Evaluate row-level rules and retain auditable pass/reject evidence.

    Duplicate rules use a deterministic keep-first policy: the first occurrence
    is retained and subsequent occurrences are quarantined. This is deliberate
    and should be revisited if the source introduces a trusted update timestamp.
    """

    def __init__(self, run_id: str):
        self.run_id = run_id
        self.results: list[RuleResult] = []

    def evaluate(
        self,
        df: pd.DataFrame,
        entity: str,
        rule_id: str,
        rule_name: str,
        mask: pd.Series,
        severity: str = "HIGH",
    ):
        if not isinstance(mask, pd.Series):
            mask = pd.Series(mask, index=df.index)
        else:
            mask = mask.reindex(df.index)
        mask = mask.fillna(False).astype(bool)
        severity = severity.upper()
        if severity not in VALID_SEVERITIES:
            raise ValueError(f"Unknown severity {severity!r}; expected one of {sorted(VALID_SEVERITIES)}")
        filtering = severity in FILTERING_SEVERITIES

        failed = int((~mask).sum())
        total = int(len(df))
        result = RuleResult(
            run_id=self.run_id,
            entity=entity,
            rule_id=rule_id,
            rule_name=rule_name,
            severity=severity,
            status="PASS" if failed == 0 else "FAIL",
            input_rows=total,
            failed_rows=failed,
            passed_rows=total - failed,
            failure_rate_pct=round((failed / total * 100), 4) if total else 0.0,
            executed_at_utc=datetime.now(timezone.utc).isoformat(),
        )
        self.results.append(result)

        rejected = df.loc[~mask].copy()
        if not rejected.empty:
            rejected["dq_run_id"] = self.run_id
            rejected["dq_entity"] = entity
            rejected["dq_rule_id"] = rule_id
            rejected["dq_rule_name"] = rule_name
            rejected["dq_failure_reason"] = rule_name
            rejected["dq_severity"] = severity
            rejected["dq_action"] = "REJECTED" if filtering else "FLAGGED"
        passed = df.loc[mask].copy() if filtering else df.copy()
        return passed, rejected, result

    def results_frame(self) -> pd.DataFrame:
        columns = list(RuleResult.__dataclass_fields__)
        return pd.DataFrame([asdict(x) for x in self.results], columns=columns)

    def has_critical_failures(self) -> bool:
        return any(r.status == "FAIL" and r.severity == "CRITICAL" for r in self.results)

    def summary(self) -> dict:
        frame = self.results_frame()
        return {
            "rule_count": int(len(frame)),
            "failed_rule_count": int((frame["status"] == "FAIL").sum()) if not frame.empty else 0,
            "critical_failed_rule_count": int(
                ((frame["status"] == "FAIL") & (frame["severity"] == "CRITICAL")).sum()
            ) if not frame.empty else 0,
            "high_failed_rule_count": int(
                ((frame["status"] == "FAIL") & (frame["severity"] == "HIGH")).sum()
            ) if not frame.empty else 0,
            "warn_failed_rule_count": int(
                ((frame["status"] == "FAIL") & (frame["severity"] == "WARN")).sum()
            ) if not frame.empty else 0,
        }


def not_null(df: pd.DataFrame, column: str) -> pd.Series:
    return df[column].notna() & df[column].astype("string").str.strip().ne("")


def numeric_nonnegative(df: pd.DataFrame, column: str) -> pd.Series:
    values = pd.to_numeric(df[column], errors="coerce")
    return values.notna() & values.ge(0)


def in_range(df: pd.DataFrame, column: str, low, high) -> pd.Series:
    values = pd.to_numeric(df[column], errors="coerce")
    return values.notna() & values.between(low, high)


def unique_by(df: pd.DataFrame, columns: Iterable[str]) -> pd.Series:
    return ~df.duplicated(subset=list(columns), keep="first")


def foreign_key_exists(
    child: pd.DataFrame, child_col: str, parent: pd.DataFrame, parent_col: str
) -> pd.Series:
    parent_values = parent[parent_col].dropna()
    return child[child_col].notna() & child[child_col].isin(parent_values)


def date_is_valid(df: pd.DataFrame, column: str, required: bool = False) -> pd.Series:
    parsed = pd.to_datetime(df[column], errors="coerce", utc=True)
    if required:
        return parsed.notna()
    # Optional lifecycle dates are valid when absent; populated values must parse.
    return df[column].isna() | parsed.notna()


def date_not_before(
    df: pd.DataFrame, earlier_col: str, later_col: str
) -> pd.Series:
    earlier = pd.to_datetime(df[earlier_col], errors="coerce", utc=True)
    later = pd.to_datetime(df[later_col], errors="coerce", utc=True)
    # Only compare rows where both lifecycle timestamps are present.
    comparable = earlier.notna() & later.notna()
    return ~comparable | later.ge(earlier)


def in_set(df: pd.DataFrame, column: str, allowed: Iterable[str]) -> pd.Series:
    return df[column].isin(list(allowed))


def within_bounds(df: pd.DataFrame, column: str, low: float, high: float) -> pd.Series:
    """Numeric bounds check that treats missing values as valid (use not_null separately)."""
    values = pd.to_numeric(df[column], errors="coerce")
    return df[column].isna() | values.between(low, high)


def optional_nonnegative(df: pd.DataFrame, column: str) -> pd.Series:
    values = pd.to_numeric(df[column], errors="coerce")
    return df[column].isna() | values.ge(0)


def optional_foreign_key(
    child: pd.DataFrame, child_col: str, parent: pd.DataFrame, parent_col: str
) -> pd.Series:
    """Membership check where a missing child value is allowed (e.g. uncategorised products)."""
    return child[child_col].isna() | child[child_col].isin(parent[parent_col].dropna())
