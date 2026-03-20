"""Slack alert helper for MWAA DAG failure notifications."""
import os
import json
import logging

logger = logging.getLogger(__name__)


def post_dag_failure_alert(context: dict) -> None:
    """Post DAG failure notification to Slack channel."""
    dag_id = context.get("dag").dag_id
    run_id = context.get("run_id", "unknown")
    task_id = context.get("task_instance").task_id if context.get("task_instance") else "unknown"
    log_url = context.get("task_instance").log_url if context.get("task_instance") else ""

    message = {
        "text": f":red_circle: *DAG Failure*",
        "attachments": [
            {
                "color": "danger",
                "fields": [
                    {"title": "DAG", "value": dag_id, "short": True},
                    {"title": "Run ID", "value": run_id, "short": True},
                    {"title": "Failed Task", "value": task_id, "short": True},
                    {"title": "Log URL", "value": log_url, "short": False},
                ],
            }
        ],
    }

    webhook_url = os.environ.get("SLACK_WEBHOOK_URL")
    if webhook_url:
        try:
            import urllib.request
            data = json.dumps(message).encode("utf-8")
            req = urllib.request.Request(webhook_url, data=data,
                                          headers={"Content-Type": "application/json"})
            urllib.request.urlopen(req, timeout=5)
            logger.info(f"Slack alert sent for DAG failure: {dag_id}/{task_id}")
        except Exception as e:
            logger.warning(f"Failed to send Slack alert: {e}")
    else:
        logger.info(f"SLACK_WEBHOOK_URL not set — skipping alert for {dag_id}/{task_id}")
        logger.info(f"Alert payload: {json.dumps(message, indent=2)}")
