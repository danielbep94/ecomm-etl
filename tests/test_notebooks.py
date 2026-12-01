import ast
import re
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from src import main as M
from src.transform import ValidationError
from tests import reset_business_tables as R

ROOT = Path(__file__).resolve().parents[1]


def execute_notebook(name, values, *, path=None):
    source = ROOT / name if "/" in name else ROOT / "notebooks" / name
    runtime = {
        "__name__": "__databricks_notebook__",
        "__file__": str(path or source),
        # No widget API: notebooks must use manual variables. restartPython is a no-op (the %pip cell is a comment).
        "dbutils": SimpleNamespace(library=SimpleNamespace(restartPython=lambda: None)),
        "spark": Mock(),
        "display": Mock(),
    }

    def run_cells(notebook):
        for cell in notebook.read_text().split("# COMMAND ----------"):
            # Databricks %run executes the referenced notebook in the caller's namespace.
            include = re.search(r"^# MAGIC %run (\S+)\s*$", cell, re.M)
            if include:
                target = (notebook.parent / include.group(1)).with_suffix(".py").resolve()
                assert target.is_relative_to(ROOT), "A notebook include must stay inside the repository"
                run_cells(target)
                continue
            tree = ast.parse(cell, str(notebook))
            # Simulate manually editing the configuration cell in the exported notebook.
            for node in tree.body:
                if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
                    key = node.targets[0].id
                    if key in values:
                        node.value = ast.parse(repr(values[key]), mode="eval").body
            ast.fix_missing_locations(tree)
            exec(compile(tree, str(notebook), "exec"), runtime)

    run_cells(source)
    return runtime


@pytest.mark.parametrize(
    "values,expected",
    [
        ({"ANIO": 2025, "MES": 7, "FORCE_REPROCESS": False}, (2025, 7, False)),
        ({"ANIO": "2026", "MES": "11", "FORCE_REPROCESS": "true"}, (2026, 11, True)),
    ],
)
def test_job_passes_manual_parameters_and_displays_summary(monkeypatch, values, expected):
    run = Mock(
        return_value={
            "RUN_ID": "run-1",
            "STATUS": "SUCCEEDED",
            "SOURCE_ROWS": 10,
            "STAGING_ROWS": 2,
            "TRANSFORMED_ROWS": 2,
            "TARGET_ROWS_BEFORE": 0,
            "TARGET_ROWS_AFTER": 2,
        }
    )
    monkeypatch.setattr(M, "run_pipeline", run)
    runtime = execute_notebook("job_ecommerce_danone.py", values)
    assert run.call_args.args == expected
    assert run.call_args.kwargs == {"spark": runtime["spark"], "dbutils": runtime["dbutils"]}
    run.assert_called_once()
    runtime["display"].assert_called_once()


def test_job_rejects_annual_load_before_starting_pipeline(monkeypatch):
    # Since 4.0 the fact file holds one month; MES="ALL" is only allowed in QA.
    run = Mock()
    monkeypatch.setattr(M, "run_pipeline", run)
    with pytest.raises(ValidationError, match="MES=ALL"):
        execute_notebook("job_ecommerce_danone.py", {"ANIO": 2026, "MES": "ALL"})
    run.assert_not_called()


def test_blank_job_parameters_do_not_start_pipeline(monkeypatch):
    run = Mock()
    monkeypatch.setattr(M, "run_pipeline", run)
    with pytest.raises(ValidationError, match="ANIO"):
        execute_notebook("job_ecommerce_danone.py", {"ANIO": ""})
    run.assert_not_called()


def test_reset_notebook_targets_business_tables_and_calls_reset_once(monkeypatch, capsys):
    from conf import credentials
    from conf import settings as C

    delta_tables = [
        C.CATALOG_EDP_TABLE,
        C.CATALOG_WATERS_TABLE,
        C.CATALOG_STORE_TABLE,
        C.FACT_STAGING_TABLE,
        C.FACT_CURATED_TABLE,
    ]
    snowflake_tables = list(C.SNOWFLAKE_CATALOG_TABLES.values()) + [C.TARGET_SNOWFLAKE_TABLE]
    targets = [("DELTA", t) for t in delta_tables] + [("SNOWFLAKE", t) for t in snowflake_tables]
    monkeypatch.setattr(
        R,
        "empty_business_tables",
        lambda _: ([(t, Mock(), None) for t in delta_tables], dict.fromkeys(snowflake_tables)),
    )
    monkeypatch.setattr(credentials, "get_snowflake_options", lambda _: {"configured": True})
    reset = Mock(return_value=[{"SYSTEM": s, "TABLE_NAME": t, "ROWS_AFTER": 0} for s, t in targets])
    monkeypatch.setattr(R, "reset_business_test_tables", reset)
    runtime = execute_notebook("tests/reset_ecommerce_test_tables.py", {})
    reset.assert_called_once()
    assert reset.call_args.args[:2] == (runtime["spark"], {"configured": True})
    assert runtime["display"].call_count == 2
    assert "EMPTY_TABLES=9" in capsys.readouterr().out


def test_notebook_bootstrap_reports_missing_clone(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    with pytest.raises(RuntimeError, match="raíz de ecomm-etl"):
        execute_notebook("job_ecommerce_danone.py", {}, path=tmp_path / "isolated" / "job.py")


@pytest.mark.parametrize(
    "status,fail_flag,raises",
    [("PASS", True, False), ("PASS_WITH_WARNINGS", True, False), ("FAIL", False, False), ("FAIL", True, True)],
)
def test_qa_displays_results_and_can_fail_task(monkeypatch, status, fail_flag, raises):
    output = {
        name: Mock()
        for name in [
            "qa_pipeline_history",
            "qa_validation_results",
            "qa_period_detection",
            "qa_catalog_duplicate_summary",
            "qa_catalog_duplicate_detail",
            "qa_cross_catalog_collisions",
            "qa_product_catalog_coverage",
            "qa_store_catalog_coverage",
            "qa_fact_duplicate_summary",
            "qa_negative_values",
            "qa_join_multiplication_check",
            "qa_source_delta_reconciliation",
            "qa_delta_snowflake_reconciliation",
            "qa_final_status",
            "qa_snowflake_catalog_reconciliation",
            "qa_snowflake_star_relationships",
            "qa_joined_ecommerce_data",
            "qa_sales_summary",
        ]
    }
    output["qa_final_status"].first.return_value = SimpleNamespace(STATUS=status)
    qa = Mock(return_value=output)
    run = Mock(side_effect=AssertionError("QA must not run an ETL"))
    monkeypatch.setattr(M, "run_qa_validation", qa)
    monkeypatch.setattr(M, "run_pipeline", run)
    values = {"ANIO": "2025", "MES": "7", "FAIL_ON_QA_ERROR": fail_flag}
    if raises:
        with pytest.raises(RuntimeError, match="QA detectó inconsistencias"):
            execute_notebook("qa_ecommerce_danone.py", values)
    else:
        runtime = execute_notebook("qa_ecommerce_danone.py", values)
        assert runtime["display"].call_count == 18
        assert runtime["display"].call_args_list[0].args == (output["qa_joined_ecommerce_data"],)
        assert runtime["display"].call_args_list[1].args == (output["qa_sales_summary"],)
        assert runtime["qa_sales_summary"] is output["qa_sales_summary"]
    qa.assert_called_once()
    assert qa.call_args.args == (2025, 7)
    assert qa.call_args.kwargs["run_id"] is None and qa.call_args.kwargs["logical_dataset"] is None
    run.assert_not_called()


def test_qa_forwards_optional_filters(monkeypatch):
    result = Mock()
    result.first.return_value = SimpleNamespace(STATUS="PASS")
    qa = Mock(return_value={"qa_final_status": result, "qa_joined_ecommerce_data": Mock(), "qa_sales_summary": Mock()})
    monkeypatch.setattr(M, "run_qa_validation", qa)
    execute_notebook(
        "qa_ecommerce_danone.py",
        {
            "ANIO": "2025",
            "MES": "7",
            "RUN_ID": "run-1",
            "LOGICAL_DATASET": "ECOMMERCE_FACT",
            "BU": "EDP",
            "ID_INTERNO": "123",
            "ID_STORE": "456",
        },
    )
    assert {key: qa.call_args.kwargs[key] for key in ["run_id", "logical_dataset", "bu", "id_interno", "id_store"]} == {
        "run_id": "run-1",
        "logical_dataset": "ECOMMERCE_FACT",
        "bu": "EDP",
        "id_interno": "123",
        "id_store": "456",
    }
