import datetime as dt
import hashlib
import shutil
import uuid
from pathlib import Path
from types import SimpleNamespace

import pytest

from conf import settings as C
from src import extract as E


def manifest():
    names = [C.FACT_FILE_TEMPLATE.format(ANIO=2025, MES=7)] + [
        d["expected_file_name"] for d in C.EXPECTED_STATIC_FILES.values()
    ]
    return [
        {
            "ORIGINAL_FILE_NAME": name,
            "SOURCE_PATH": C.INCOMING_PATH + "/" + name,
            "LOGICAL_DATASET": None,
            "RUN_ID": "r",
            "FILE_SIZE": 4,
            "MODIFICATION_TIMESTAMP": dt.datetime.fromtimestamp(1, dt.timezone.utc),
        }
        for name in names
    ]


class FakeFS:
    def __init__(self, files):
        self.files = {
            f["SOURCE_PATH"]: SimpleNamespace(
                path=f["SOURCE_PATH"], name=f["ORIGINAL_FILE_NAME"], size=4, modificationTime=1000
            )
            for f in files
        }

    def ls(self, path):
        if path in self.files:
            return [self.files[path]]
        if path in (C.INCOMING_PATH, C.CURRENT_PATH):
            return [f for p, f in self.files.items() if p.rsplit("/", 1)[0] == path]
        raise FileNotFoundError("No such file")

    def rm(self, path, recursive=False):
        return self.files.pop(path, None) is not None

    def mv(self, src, dest, recursive=False):
        item = self.files.pop(src)
        self.files[dest] = SimpleNamespace(
            path=dest, name=item.name, size=item.size, modificationTime=item.modificationTime
        )
        return True


def test_discovery_case_insensitive_and_physical_name_preserved():
    files = manifest()
    files[0]["ORIGINAL_FILE_NAME"] = files[0]["ORIGINAL_FILE_NAME"].lower().replace(".csv", ".CSV")
    assert E.validate_file_batch(files, 2025) == []
    assert files[0]["LOGICAL_DATASET"] == "ECOMMERCE_FACT"
    assert files[0]["ORIGINAL_FILE_NAME"].endswith(".CSV")


@pytest.mark.parametrize("mutation", ["missing", "unexpected", "wrong_year", "duplicate"])
def test_invalid_batch(mutation):
    files = manifest()
    if mutation == "missing":
        files.pop()
    if mutation == "unexpected":
        files.append({"ORIGINAL_FILE_NAME": "unexpected.csv"})
    if mutation == "wrong_year":
        files[0]["ORIGINAL_FILE_NAME"] = C.FACT_FILE_TEMPLATE.format(ANIO=2026, MES=7)
    if mutation == "duplicate":
        files[1]["ORIGINAL_FILE_NAME"] = files[0]["ORIGINAL_FILE_NAME"]
    assert E.validate_file_batch(files, 2025)


def test_system_files_and_directories_ignored():
    files = manifest()
    fs = FakeFS(files)
    for name in ["_SUCCESS", ".hidden", "~draft.csv", "x.tmp", "x.partial"]:
        fs.files[C.INCOMING_PATH + "/" + name] = SimpleNamespace(
            path=C.INCOMING_PATH + "/" + name, name=name, size=0, modificationTime=1000
        )
    fs.files[C.INCOMING_PATH + "/dir/"] = SimpleNamespace(
        path=C.INCOMING_PATH + "/dir/", name="dir/", size=0, modificationTime=1000
    )
    assert len(E.list_incoming_files(SimpleNamespace(fs=fs), "r", 2025)) == 4


def test_failure_deletes_complete_batch_and_success_moves():
    files = manifest()
    dbutils = SimpleNamespace(fs=FakeFS(files))
    result = E.delete_submitted_batch(dbutils, files)
    assert result == {"deleted": 4, "remaining": 0, "failed_files": []}
    dbutils = SimpleNamespace(fs=FakeFS(files))
    metrics = {"files_moved_to_current": 0, "cleanup_metrics": {"current_files_updated": 0}}
    E.move_batch_to_current(dbutils, files, metrics)
    assert metrics["files_moved_to_current"] == 4
    assert dbutils.fs.ls(C.INCOMING_PATH) == []
    assert len(dbutils.fs.ls(C.CURRENT_PATH)) == 4


def test_changed_file_not_deleted():
    files = manifest()
    fs = FakeFS(files)
    fs.files[files[0]["SOURCE_PATH"]].size = 99
    result = E.delete_submitted_batch(SimpleNamespace(fs=fs), files)
    assert result["deleted"] == 3 and result["remaining"] == 1


@pytest.fixture
def spark_csv_dir(tmp_path):
    """Yield (local_dir, uri_prefix) readable by every Spark executor.

    Locally the driver's tmp_path works with a file: URI. On a Databricks cluster the
    executors cannot see the driver's /tmp, so use DBFS through its /dbfs mount.
    """
    dbfs = Path("/dbfs")
    if not dbfs.is_dir():
        yield tmp_path, tmp_path.as_uri()
        return
    relative = f"tmp/ecomm-etl-tests/{uuid.uuid4().hex}"
    local = dbfs / relative
    local.mkdir(parents=True)
    try:
        yield local, f"dbfs:/{relative}"
    finally:
        shutil.rmtree(local, ignore_errors=True)


def test_strict_csv_width_and_streamed_fingerprint(spark, spark_csv_dir):
    local_dir, uri_prefix = spark_csv_dir
    content = '\ufeff A ,B\n"hello, world",2\nextra,3,4\n"unfinished,5\n'
    (local_dir / "input.csv").write_text(content, encoding="utf-8")
    uri = f"{uri_prefix}/input.csv"
    assert E.fingerprint_file(spark, uri) == hashlib.sha256(content.encode()).hexdigest()
    assert E.read_csv_header(spark, uri) == [" A ", "B"]
    records = E.read_source_strings(spark, uri, ["A", "B"]).collect()
    assert records[0].A == "hello, world"
    assert records[1]._CSV_ERROR == "FIELD_COUNT_MISMATCH"
    assert records[2]._CSV_ERROR == "MALFORMED_CSV_RECORD"


def test_cleanup_keeps_partial_metrics_on_permission_failure():
    files = manifest()

    class FailedFS(FakeFS):
        failed = False

        def ls(self, path):
            if self.failed:
                raise PermissionError("Access denied")
            return super().ls(path)

        def rm(self, path, recursive=False):
            result = super().rm(path, recursive)
            self.failed = True
            return result

    result = E.delete_submitted_batch(SimpleNamespace(fs=FailedFS(files)), files)
    # Deletion is not counted as verified if its follow-up inspection fails.
    assert result["remaining"] is None
    assert len(result["failed_files"]) == 4


def test_names_from_databricks_incoming_screenshot():
    names = [
        "2004_TBL_BI_BQ_CAT_ECOMM_PRODUCTS_EDP.csv",
        "2006_TBL_BI_BQ_CAT_ECOMM_PRODUCTS_PET_BEC.csv",
        "TBL_BI_BQ_CAT_ECOMM_POS.csv",
        "FACT_TABLE_202611.csv",
    ]
    files = [{"ORIGINAL_FILE_NAME": name} for name in names]
    assert E.validate_file_batch(files, 2026, 11) == []
    fact = next(f for f in files if f["LOGICAL_DATASET"] == "ECOMMERCE_FACT")
    assert (fact["FILE_YEAR"], fact["FILE_MONTH"]) == (2026, 11)
    assert {f["LOGICAL_DATASET"] for f in files} == set(C.SOURCE_DEFINITIONS)
    assert all(f["DISCOVERY_STATUS"] == "PASS" for f in files)


@pytest.mark.parametrize(
    "name", ["2004_TBL_BI_BQ_CAT_ECOMM_PRODUCTS_EDP.csv", "edp_2004_TBL_BI_BQ_CAT_ECOMM_PRODUCTS_EDP.CSV"]
)
def test_edp_name_aliases_preserve_physical_name(name):
    files = manifest()
    files[1]["ORIGINAL_FILE_NAME"] = name
    assert E.validate_file_batch(files, 2025) == []
    assert files[1]["LOGICAL_DATASET"] == "EDP_CATALOG"
    assert files[1]["ORIGINAL_FILE_NAME"] == name


def test_monthly_fact_period_must_match_parameters():
    files = manifest()
    assert E.validate_file_batch(files, 2025, 7) == []
    issues = E.validate_file_batch(manifest(), 2025, 8)
    assert [rule for _, rule, _, _ in issues] == ["FILE_PERIOD"]
    issues = E.validate_file_batch(manifest(), 2024, 7)
    assert [rule for _, rule, _, _ in issues] == ["FILE_PERIOD"]


@pytest.mark.parametrize("name", ["FACT_TABLE_202613.csv", "FACT_TABLE_202600.csv"])
def test_monthly_fact_invalid_month_rejected(name):
    files = manifest()
    files[0]["ORIGINAL_FILE_NAME"] = name
    issues = E.validate_file_batch(files, 2026, 1)
    assert any(rule == "FILE_PERIOD" for _, rule, _, _ in issues)


@pytest.mark.parametrize(
    "name", ["TBL_BI_BQ_FACTS_ECOMM_ONE_DANONE_FULL_2025.csv", "FACT_TABLE_2025.csv", "FACT_TABLE_20257.csv"]
)
def test_old_or_malformed_fact_names_rejected(name):
    files = manifest()
    files[0]["ORIGINAL_FILE_NAME"] = name
    issues = E.validate_file_batch(files, 2025, 7)
    assert any(rule == "FILE_NAME" for _, rule, _, _ in issues)


def test_both_edp_aliases_in_one_batch_are_rejected():
    files = manifest() + [{"ORIGINAL_FILE_NAME": "edp_2004_TBL_BI_BQ_CAT_ECOMM_PRODUCTS_EDP.csv"}]
    issues = E.validate_file_batch(files, 2025)
    assert any(rule == "DATASET_CARDINALITY" and count == 2 for _, rule, count, _ in issues)
