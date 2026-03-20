"""Tests for Lambda DAG trigger function."""
import pytest
import sys
import os
import json
from unittest.mock import patch, MagicMock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "lambda"))


class TestDagTriggerLambda:
    """Tests for the S3-triggered Lambda DAG invoker."""

    def _make_s3_event(self, bucket="ukbank-data-landing-zone", key="incoming/data.csv"):
        return {
            "Records": [
                {
                    "eventTime": "2024-01-15T06:00:00.000Z",
                    "s3": {
                        "bucket": {"name": bucket},
                        "object": {"key": key},
                    }
                }
            ]
        }

    def test_lambda_handler_returns_200(self):
        """Lambda returns HTTP 200 on successful DAG trigger."""
        import dag_trigger

        mock_response = MagicMock()
        mock_response.status = 200
        mock_response.read.return_value = b'{"status": "queued"}'
        mock_response.__enter__ = lambda s: s
        mock_response.__exit__ = MagicMock(return_value=False)

        with patch.object(dag_trigger, "get_mwaa_cli_token", return_value=("airflow.example.com", "fake-token")):
            with patch("urllib.request.urlopen", return_value=mock_response):
                result = dag_trigger.lambda_handler(self._make_s3_event(), {})

        assert result["statusCode"] == 200

    def test_lambda_handler_parses_s3_event(self):
        """Lambda correctly parses bucket and key from S3 event."""
        import dag_trigger

        captured_confs = []

        def fake_trigger(hostname, token, dag_id, conf):
            captured_confs.append(conf)
            return {"status": 200, "body": "ok"}

        with patch.object(dag_trigger, "get_mwaa_cli_token", return_value=("host", "token")):
            with patch.object(dag_trigger, "trigger_dag", side_effect=fake_trigger):
                dag_trigger.lambda_handler(
                    self._make_s3_event("my-bucket", "incoming/file.csv"), {}
                )

        assert len(captured_confs) == 1
        assert captured_confs[0]["bucket"] == "my-bucket"
        assert captured_confs[0]["key"] == "incoming/file.csv"

    def test_lambda_handler_processes_multiple_records(self):
        """Lambda processes all records in a batched S3 event."""
        import dag_trigger

        event = {
            "Records": [
                {"eventTime": "2024-01-15T06:00:00Z", "s3": {"bucket": {"name": "b"}, "object": {"key": f"incoming/f{i}.csv"}}}
                for i in range(3)
            ]
        }

        triggered = []

        def fake_trigger(h, t, dag_id, conf):
            triggered.append(conf["key"])
            return {"status": 200, "body": "ok"}

        with patch.object(dag_trigger, "get_mwaa_cli_token", return_value=("host", "token")):
            with patch.object(dag_trigger, "trigger_dag", side_effect=fake_trigger):
                result = dag_trigger.lambda_handler(event, {})

        assert len(triggered) == 3
        body = json.loads(result["body"])
        assert body["processed"] == 3

    def test_lambda_handler_handles_trigger_failure_gracefully(self):
        """Lambda returns 200 even when individual DAG trigger fails — logs error, continues."""
        import dag_trigger

        with patch.object(dag_trigger, "get_mwaa_cli_token", return_value=("host", "token")):
            with patch.object(dag_trigger, "trigger_dag", side_effect=Exception("MWAA timeout")):
                result = dag_trigger.lambda_handler(self._make_s3_event(), {})

        assert result["statusCode"] == 200
        body = json.loads(result["body"])
        assert body["results"][0]["dag_trigger"] == "failed"

    def test_lambda_handler_empty_event(self):
        """Lambda handles empty event gracefully."""
        import dag_trigger
        result = dag_trigger.lambda_handler({}, {})
        assert result["statusCode"] == 200
        body = json.loads(result["body"])
        assert body["processed"] == 0

    def test_dag_conf_includes_triggered_by(self):
        """DAG conf includes triggered_by field for audit trail."""
        import dag_trigger

        captured = []

        def fake_trigger(h, t, dag_id, conf):
            captured.append(conf)
            return {"status": 200}

        with patch.object(dag_trigger, "get_mwaa_cli_token", return_value=("host", "token")):
            with patch.object(dag_trigger, "trigger_dag", side_effect=fake_trigger):
                dag_trigger.lambda_handler(self._make_s3_event(), {})

        assert captured[0]["triggered_by"] == "s3_event"
