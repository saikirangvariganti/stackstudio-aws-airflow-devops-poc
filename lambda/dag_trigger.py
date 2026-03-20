"""
AWS Lambda — S3-triggered MWAA DAG invoker.
Triggered by S3 ObjectCreated events on the data landing zone bucket.
"""
import os
import json
import logging
import urllib.request
import urllib.error
import boto3

logger = logging.getLogger()
logger.setLevel(logging.INFO)

MWAA_ENV_NAME = os.environ.get("MWAA_ENV_NAME", "ukbank-data-airflow")
DAG_ID = os.environ.get("DAG_ID", "data_ingestion_dag")


def get_mwaa_cli_token(env_name: str) -> tuple[str, str]:
    """Get MWAA CLI token and webserver hostname."""
    client = boto3.client("mwaa")
    response = client.create_cli_token(Name=env_name)
    return response["WebServerHostname"], response["CliToken"]


def trigger_dag(hostname: str, cli_token: str, dag_id: str, conf: dict) -> dict:
    """Trigger an Airflow DAG via MWAA CLI API."""
    conf_str = json.dumps(conf)
    url = f"https://{hostname}/aws_mwaa/cli"
    command = f"dags trigger {dag_id} --conf '{conf_str}'"

    data = command.encode("utf-8")
    req = urllib.request.Request(
        url,
        data=data,
        headers={
            "Authorization": f"Bearer {cli_token}",
            "Content-Type": "text/plain",
        },
        method="POST",
    )

    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            body = resp.read().decode("utf-8")
            logger.info(f"MWAA CLI response [{resp.status}]: {body}")
            return {"status": resp.status, "body": body}
    except urllib.error.HTTPError as e:
        error_body = e.read().decode("utf-8")
        logger.error(f"MWAA CLI HTTP error [{e.code}]: {error_body}")
        raise


def lambda_handler(event: dict, context) -> dict:
    """
    Handle S3 ObjectCreated events and trigger MWAA DAG.

    Expected S3 event structure:
    {
        "Records": [
            {
                "s3": {
                    "bucket": {"name": "ukbank-data-landing-zone"},
                    "object": {"key": "incoming/data_20240115.csv"}
                }
            }
        ]
    }
    """
    records = event.get("Records", [])
    logger.info(f"Processing {len(records)} S3 event record(s)")

    results = []
    for record in records:
        s3_info = record.get("s3", {})
        bucket = s3_info.get("bucket", {}).get("name", "")
        key = s3_info.get("object", {}).get("key", "")

        logger.info(f"New data file detected: s3://{bucket}/{key}")

        dag_conf = {
            "bucket": bucket,
            "key": key,
            "triggered_by": "s3_event",
            "event_time": record.get("eventTime", ""),
        }

        try:
            hostname, cli_token = get_mwaa_cli_token(MWAA_ENV_NAME)
            result = trigger_dag(hostname, cli_token, DAG_ID, dag_conf)
            results.append({"s3_key": key, "dag_trigger": "success", "response": result})
            logger.info(f"Successfully triggered DAG {DAG_ID} for {key}")
        except Exception as e:
            logger.error(f"Failed to trigger DAG for {key}: {str(e)}")
            results.append({"s3_key": key, "dag_trigger": "failed", "error": str(e)})

    return {
        "statusCode": 200,
        "body": json.dumps({"processed": len(records), "results": results}),
    }
