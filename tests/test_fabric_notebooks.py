"""Runs the Fabric notebooks on local Spark against a folder laid out like the lakehouse.

The Spark star schema must equal the one the reference package (src/retail_dwh, pandas) builds from
the same extract, on the base load and on an incremental day; a rerun must change nothing; a CRITICAL
quality failure must publish nothing. Needs pyspark 3.5 + delta-spark 3.2 (the Fabric Runtime 1.3
versions, `pip install -e .[spark]`), Java 17 and data/source/archive.zip; skipped otherwise.
Takes a few minutes.
"""
import json
import os
import shutil
import zipfile
from pathlib import Path

import pytest

pyspark = pytest.importorskip("pyspark")
delta = pytest.importorskip("delta")

import fsspec
import pandas as pd

from retail_dwh.lake import Lake
from retail_dwh.pipeline import CURATED_TABLES, run
from retail_dwh.sources import LakeRawSource

REPO = Path(__file__).resolve().parents[1]
ARCHIVE = REPO / "data" / "source" / "archive.zip"
NOTEBOOKS = REPO / "fabric" / "notebooks"

pytestmark = pytest.mark.skipif(not ARCHIVE.exists(), reason="needs data/source/archive.zip")


class NotebookExit(Exception):
    pass


class FakeNotebookUtils:
    class notebook:
        @staticmethod
        def exit(value):
            raise NotebookExit(value)


@pytest.fixture(scope="module")
def env(tmp_path_factory):
    work = tmp_path_factory.mktemp("lakehouse")
    files = work / "Files"
    (files / "source").mkdir(parents=True)
    (files / "libs").mkdir()
    with zipfile.ZipFile(ARCHIVE) as zf:
        for member in zf.namelist():
            if member.endswith(".csv"):
                (files / "source" / os.path.basename(member)).write_bytes(zf.read(member))
    # The shop notebook loads the package from Files/libs: a zip of src/ is enough for zipimport.
    with zipfile.ZipFile(files / "libs" / "depi_retail_data_platform-0.0.0-py3-none-any.whl", "w") as whl:
        for path in (REPO / "src" / "retail_dwh").rglob("*.py"):
            whl.write(path, path.relative_to(REPO / "src").as_posix())

    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession
    spark = (configure_spark_with_delta_pip(
        SparkSession.builder.master("local[4]").appName("fabric-notebooks-test")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.warehouse.dir", str(work / "Tables"))
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.enabled", "false")).getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    # The reference reads the same raw extracts but writes its own processed/curated/audit.
    reference = Lake(fsspec.filesystem("file", auto_mkdir=True), {
        "source": (files / "source").as_posix(), "raw": (files / "raw").as_posix(),
        "processed": (work / "ref" / "processed").as_posix(), "curated": (work / "ref" / "curated").as_posix(),
        "audit": (work / "ref" / "audit").as_posix()}, "reference")
    yield {"spark": spark, "files": files, "reference": reference}
    spark.stop()
    shutil.rmtree(work, ignore_errors=True)


def run_notebook(env, name, **params):
    """Executes the notebook's code cells in order; returns its exit value."""
    nb = json.loads((NOTEBOOKS / name).read_text(encoding="utf-8"))
    files = env["files"].as_posix()
    ns = {"spark": env["spark"], "notebookutils": FakeNotebookUtils, "display": lambda df: df.show(truncate=False)}
    for cell in nb["cells"]:
        if cell["cell_type"] != "code":
            continue
        src = "".join(cell["source"])
        src = src.replace('"/lakehouse/default/Files"', repr(files)).replace('FILES = "Files"', f"FILES = {files!r}")
        src = src.replace('PROCESSED = "Files/processed"', f"PROCESSED = {files + '/processed'!r}")
        try:
            exec(src, ns)
        except NotebookExit as done:
            return json.loads(str(done))
        if "parameters" in cell["metadata"].get("tags", []):
            ns.update(params)
    raise AssertionError(f"{name} ended without notebookutils.notebook.exit")


def daily_run(env, **transform_params):
    exported = run_notebook(env, "nb_shop_export.ipynb")
    run_notebook(env, "nb_ingest.ipynb")
    reference = run(LakeRawSource(env["reference"]), env["reference"])
    assert reference["status"] == "SUCCESS"
    return exported, reference, run_notebook(env, "nb_transform.ipynb", **transform_params)


def assert_equals_reference(env):
    spark = env["spark"]
    for table in CURATED_TABLES:
        expected = env["reference"].read_frame("curated", f"{table}/data.parquet")
        for column in expected.columns:
            if pd.api.types.is_datetime64_any_dtype(expected[column]):
                expected[column] = expected[column].dt.date
        columns = list(expected.columns)
        ref = spark.createDataFrame(expected.astype(object).where(expected.notna(), None))
        ref = ref.select([ref[c].cast("string").alias(c) for c in columns])
        curated = spark.table(table)
        got = curated.select([curated[c].cast("string").alias(c) for c in columns])
        only_spark, only_ref = got.exceptAll(ref).count(), ref.exceptAll(got).count()
        assert (only_spark, only_ref) == (0, 0), f"{table}: {only_spark} rows only in Spark, {only_ref} only in the reference"


def test_base_load_and_incremental_day_equal_the_reference(env):
    exported, reference, result = daily_run(env)
    assert exported["extract_date"] == "2018-07-31"
    assert result["status"] == "SUCCESS" and result["fact_rows"] == reference["fact_sales_rows"] == 105_401
    assert all(c["mode"] == "rebuild" for c in result["changes"].values())
    assert_equals_reference(env)

    exported, reference, result = daily_run(env)
    assert exported["extract_date"] == "2018-08-01"
    assert result["fact_rows"] == reference["fact_sales_rows"] == 105_748
    fact = result["changes"]["fact_sales"]
    assert fact["mode"] == "merge"
    expected = reference["change_summary"]["fact_sales"]
    assert (fact["inserted"], fact["updated"]) == (expected["inserted"], expected["updated"])
    for dim in ("dim_product", "dim_customer", "dim_store", "dim_date"):
        assert result["changes"][dim]["inserted"] == reference["change_summary"][dim]["inserted"], dim
    assert_equals_reference(env)

    layout = env["spark"].sql("DESCRIBE DETAIL fact_sales").first()
    assert list(layout["partitionColumns"]) == ["year", "month"]
    zorder = [h for h in env["spark"].sql("DESCRIBE HISTORY fact_sales").collect()
              if h["operation"] == "OPTIMIZE" and "product_key" in str(h["operationParameters"])]
    assert zorder


def test_rerun_changes_nothing(env):
    run_notebook(env, "nb_ingest.ipynb")
    result = run_notebook(env, "nb_transform.ipynb")
    assert all((c["inserted"], c["updated"]) == (0, 0) for c in result["changes"].values()), result["changes"]


def test_faulty_delivery_is_stopped_and_redelivery_goes_through(env):
    spark = env["spark"]
    rows_before = spark.table("fact_sales").count()

    # The shop delivers 2 Aug with one order listed twice (DQ07, CRITICAL): nothing may be published.
    assert run_notebook(env, "nb_shop_export.ipynb", faulty=True)["extract_date"] == "2018-08-02"
    run_notebook(env, "nb_ingest.ipynb")
    with pytest.raises(RuntimeError, match="FAILED_QUALITY"):
        run_notebook(env, "nb_transform.ipynb")
    assert spark.table("fact_sales").count() == rows_before
    last = spark.table("pipeline_runs").orderBy("started_at_utc", ascending=False).first()
    assert (last["status"], last["extract_date"]) == ("FAILED_QUALITY", "2018-08-02")

    # The shop delivers 2 Aug again, correctly: it goes through.
    assert run_notebook(env, "nb_shop_export.ipynb", redeliver=True)["extract_date"] == "2018-08-02"
    run_notebook(env, "nb_ingest.ipynb")
    result = run_notebook(env, "nb_transform.ipynb")
    assert result["status"] == "SUCCESS" and result["fact_rows"] > rows_before
