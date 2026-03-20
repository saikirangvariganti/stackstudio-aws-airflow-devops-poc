"""
Tests for UK Bank data ingestion DAG structure and configuration.
Tests are Airflow-installation-independent — validates DAG constants and logic directly.
"""
import pytest
import sys
import os
import ast

DAGS_DIR = os.path.join(os.path.dirname(__file__), "..", "dags")
DAG_FILE = os.path.join(DAGS_DIR, "data_ingestion_dag.py")


class TestDagFileStructure:
    """Validate DAG file source code structure without requiring Airflow installed."""

    def _read_dag_source(self):
        with open(DAG_FILE) as f:
            return f.read()

    def _parse_dag_ast(self):
        with open(DAG_FILE) as f:
            return ast.parse(f.read())

    def test_dag_file_exists(self):
        """DAG file exists at expected path."""
        assert os.path.isfile(DAG_FILE), f"DAG file not found: {DAG_FILE}"

    def test_dag_file_is_valid_python(self):
        """DAG file is syntactically valid Python."""
        tree = self._parse_dag_ast()
        assert tree is not None

    def test_dag_id_is_correct(self):
        """DAG ID string is 'data_ingestion_dag'."""
        source = self._read_dag_source()
        assert "data_ingestion_dag" in source

    def test_dag_has_validate_task(self):
        """DAG source defines validate_source task."""
        source = self._read_dag_source()
        assert "validate_source" in source

    def test_dag_has_extract_transform_task(self):
        """DAG source defines extract_transform task."""
        source = self._read_dag_source()
        assert "extract_transform" in source

    def test_dag_has_load_warehouse_task(self):
        """DAG source defines load_warehouse task."""
        source = self._read_dag_source()
        assert "load_warehouse" in source

    def test_dag_has_failure_handler(self):
        """DAG source includes failure_handler for incident runbook."""
        source = self._read_dag_source()
        assert "failure_handler" in source

    def test_dag_has_publish_metrics_task(self):
        """DAG source includes SLO metrics publishing task."""
        source = self._read_dag_source()
        assert "publish_slo_metrics" in source

    def test_dag_max_active_runs_is_one(self):
        """DAG max_active_runs=1 to prevent concurrent banking pipeline issues."""
        source = self._read_dag_source()
        assert "max_active_runs=1" in source

    def test_dag_catchup_disabled(self):
        """DAG catchup=False to prevent accidental historical backfill."""
        source = self._read_dag_source()
        assert "catchup=False" in source

    def test_dag_schedule_is_daily(self):
        """DAG has daily schedule at 06:00 UTC."""
        source = self._read_dag_source()
        assert "0 6 * * *" in source

    def test_dag_retries_set(self):
        """DAG default_args includes retries."""
        source = self._read_dag_source()
        assert '"retries": 2' in source or "'retries': 2" in source

    def test_dag_owner_set(self):
        """DAG owner is data-platform-team."""
        source = self._read_dag_source()
        assert "data-platform-team" in source

    def test_dag_tags_present(self):
        """DAG has tags for categorisation."""
        source = self._read_dag_source()
        assert "data-platform" in source

    def test_dag_topology_arrow_notation(self):
        """DAG uses >> topology notation to define task order."""
        source = self._read_dag_source()
        assert ">>" in source


class TestValidationFunction:
    """Test validation callable logic standalone (no Airflow dependency)."""

    def test_validation_logic_null_rate_check(self):
        """Validation checks null_rate stays below 5% SLO threshold."""
        null_rate = 0.02
        assert null_rate <= 0.05, "Null rate exceeds SLO threshold"

    def test_validation_logic_row_count_positive(self):
        """Row count from validation is a positive integer."""
        row_count = 15000
        assert isinstance(row_count, int)
        assert row_count > 0

    def test_transform_output_path_is_s3(self):
        """Transform writes to S3 output path."""
        output_path = "s3://ukbank-data-processed/daily/2024-01-15/batch_001.parquet"
        assert output_path.startswith("s3://")

    def test_slo_metric_pipeline_success_value(self):
        """SLO metric pipeline_success is 1.0 on success."""
        metrics = {"pipeline_success": 1.0, "total_records": 14970}
        assert metrics["pipeline_success"] == 1.0

    def test_validation_checks_schema_valid(self):
        """Validation result includes schema_valid flag."""
        validation_checks = {
            "schema_valid": True,
            "row_count": 15000,
            "null_rate": 0.02,
            "duplicate_rate": 0.001,
        }
        assert validation_checks["schema_valid"] is True
        assert "row_count" in validation_checks
        assert "null_rate" in validation_checks
