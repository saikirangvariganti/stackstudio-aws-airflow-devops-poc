# stackstudio-aws-airflow-devops-poc

AWS data pipeline DevOps POC demonstrating skills for the **DevOps Engineer** contract role at a Leading UK Bank.

## What This Demonstrates

- **Apache Airflow (MWAA)** environment provisioned via CloudFormation
- **Lambda-triggered** DAG execution with S3 event sources
- **GitHub Actions CI/CD** with GitOps gate controls and branch protection
- **CloudWatch SLO alerting** for pipeline reliability monitoring
- **Terraform** state management alongside CloudFormation IaC
- **Bash automation** for operational runbooks

## Stack

| Tool | Purpose |
|------|---------|
| AWS CloudFormation | Infrastructure as Code — MWAA, Lambda, S3, IAM |
| Apache Airflow (MWAA) | Workflow orchestration for data pipelines |
| AWS Lambda | Serverless event-driven DAG triggers |
| GitHub Actions | CI/CD pipelines with GitOps gates |
| CloudWatch | SLO alerting and pipeline monitoring |
| Terraform | State bucket and remote backend management |
| Python | DAG authoring and Lambda function code |
| Bash | Operational runbook automation |

## Repository Structure

```
stackstudio-aws-airflow-devops-poc/
├── infra/
│   ├── cloudformation/
│   │   ├── mwaa.yaml          # MWAA Airflow environment
│   │   ├── lambda.yaml        # Lambda functions + S3 event triggers
│   │   └── monitoring.yaml    # CloudWatch alarms + SLO dashboards
│   └── terraform/
│       └── backend.tf         # Remote state bucket
├── dags/
│   ├── data_ingestion_dag.py  # Main data pipeline DAG
│   └── utils/
│       └── slack_alert.py     # Alert helper
├── lambda/
│   └── dag_trigger.py         # S3-triggered Lambda DAG invoker
├── scripts/
│   └── runbook_restart.sh     # Incident runbook automation
├── tests/
│   ├── test_dag_structure.py
│   ├── test_lambda_handler.py
│   └── test_cloudformation.py
└── .github/
    └── workflows/
        └── ci.yml
```

## Running Tests

```bash
pip install pytest boto3 apache-airflow
pytest tests/ -v
```

## CI/CD

GitHub Actions pipeline validates DAGs, runs unit tests, and performs CloudFormation linting on every PR. Merges to `main` trigger a deployment gate check.
