import pandas as pd

from retail_dwh.quality import (
    DataQualityEngine,
    date_is_valid,
    date_not_before,
    foreign_key_exists,
    in_range,
    not_null,
    numeric_nonnegative,
    unique_by,
)


def test_not_null_rule_rejects_null_and_blank():
    df = pd.DataFrame({"id": ["a", None, "  ", "c"]})
    engine = DataQualityEngine("test-run")
    passed, rejected, result = engine.evaluate(df, "x", "DQ01", "id required", not_null(df, "id"))
    assert len(passed) == 2
    assert len(rejected) == 2
    assert result.failed_rows == 2
    assert rejected["dq_run_id"].eq("test-run").all()


def test_unique_rule_keep_first_policy():
    df = pd.DataFrame({"id": [1, 1, 2]})
    assert unique_by(df, ["id"]).tolist() == [True, False, True]


def test_numeric_nonnegative():
    df = pd.DataFrame({"amount": [1, 0, -1, "bad"]})
    assert numeric_nonnegative(df, "amount").tolist() == [True, True, False, False]


def test_range():
    df = pd.DataFrame({"score": [1, 3, 5, 6, None]})
    assert in_range(df, "score", 1, 5).tolist() == [True, True, True, False, False]


def test_foreign_key_exists_checks_membership_not_only_not_null():
    child = pd.DataFrame({"parent_id": ["a", "missing", None]})
    parent = pd.DataFrame({"id": ["a", "b"]})
    assert foreign_key_exists(child, "parent_id", parent, "id").tolist() == [True, False, False]


def test_date_validity_required_and_optional_lifecycle_fields():
    df = pd.DataFrame({"required": ["2020-01-01", None], "optional": [None, "bad-date"]})
    assert date_is_valid(df, "required", required=True).tolist() == [True, False]
    assert date_is_valid(df, "optional", required=False).tolist() == [True, False]


def test_date_not_before_allows_missing_optional_but_rejects_inversion():
    df = pd.DataFrame({
        "purchase": ["2020-01-02", "2020-01-01", None],
        "delivery": ["2020-01-03", "2019-12-31", None],
    })
    assert date_not_before(df, "purchase", "delivery").tolist() == [True, False, True]


def test_critical_failure_is_exposed_to_gate():
    engine = DataQualityEngine("test-run")
    df = pd.DataFrame({"id": [None]})
    engine.evaluate(df, "x", "DQ01", "required", not_null(df, "id"), "CRITICAL")
    assert engine.has_critical_failures()
    assert engine.summary()["critical_failed_rule_count"] == 1
