"""Tests for CloudFormation template validation."""
import pytest
import os
import yaml

INFRA_DIR = os.path.join(os.path.dirname(__file__), "..", "infra", "cloudformation")


# Custom loader that handles CloudFormation intrinsic function tags
class CfnLoader(yaml.SafeLoader):
    pass


for tag in ["!Ref", "!Sub", "!GetAtt", "!Join", "!Select", "!Split", "!If",
            "!Equals", "!And", "!Or", "!Not", "!ImportValue", "!Base64",
            "!FindInMap", "!Condition", "!Transform"]:
    CfnLoader.add_constructor(tag, lambda loader, node: loader.construct_scalar(node))
CfnLoader.add_multi_constructor("!", lambda loader, tag_suffix, node: loader.construct_scalar(node))


def load_template(filename):
    with open(os.path.join(INFRA_DIR, filename)) as f:
        return yaml.load(f, Loader=CfnLoader)


class TestMWAATemplate:
    """Validate MWAA CloudFormation template structure."""

    def test_mwaa_template_loads(self):
        """MWAA template parses without error."""
        template = load_template("mwaa.yaml")
        assert template is not None

    def test_mwaa_template_has_required_sections(self):
        """MWAA template has AWSTemplateFormatVersion, Resources, Outputs."""
        template = load_template("mwaa.yaml")
        assert "AWSTemplateFormatVersion" in template
        assert "Resources" in template
        assert "Outputs" in template

    def test_mwaa_environment_resource_present(self):
        """MWAA Environment resource is defined."""
        template = load_template("mwaa.yaml")
        resources = template["Resources"]
        mwaa_resources = [k for k, v in resources.items() if v.get("Type") == "AWS::MWAA::Environment"]
        assert len(mwaa_resources) >= 1

    def test_mwaa_dags_bucket_resource_present(self):
        """S3 Bucket for DAGs is defined."""
        template = load_template("mwaa.yaml")
        resources = template["Resources"]
        s3_resources = [k for k, v in resources.items() if v.get("Type") == "AWS::S3::Bucket"]
        assert len(s3_resources) >= 1

    def test_mwaa_iam_role_present(self):
        """IAM execution role for MWAA is defined."""
        template = load_template("mwaa.yaml")
        resources = template["Resources"]
        iam_resources = [k for k, v in resources.items() if v.get("Type") == "AWS::IAM::Role"]
        assert len(iam_resources) >= 1

    def test_mwaa_s3_bucket_encryption_enabled(self):
        """DAGs S3 bucket has encryption configured."""
        template = load_template("mwaa.yaml")
        bucket = template["Resources"]["DagsBucket"]
        assert "BucketEncryption" in bucket["Properties"]

    def test_mwaa_s3_public_access_blocked(self):
        """DAGs S3 bucket blocks all public access."""
        template = load_template("mwaa.yaml")
        bucket = template["Resources"]["DagsBucket"]
        pac = bucket["Properties"]["PublicAccessBlockConfiguration"]
        assert pac["BlockPublicAcls"] is True
        assert pac["BlockPublicPolicy"] is True

    def test_mwaa_logging_enabled(self):
        """MWAA environment has logging configuration."""
        template = load_template("mwaa.yaml")
        env = template["Resources"]["MWAAEnvironment"]
        assert "LoggingConfiguration" in env["Properties"]


class TestLambdaTemplate:
    """Validate Lambda CloudFormation template."""

    def test_lambda_template_loads(self):
        template = load_template("lambda.yaml")
        assert template is not None

    def test_lambda_function_resource_present(self):
        """Lambda function resource is defined."""
        template = load_template("lambda.yaml")
        resources = template["Resources"]
        lambda_resources = [k for k, v in resources.items() if v.get("Type") == "AWS::Lambda::Function"]
        assert len(lambda_resources) >= 1

    def test_lambda_s3_permission_present(self):
        """S3 permission for Lambda invocation is defined."""
        template = load_template("lambda.yaml")
        resources = template["Resources"]
        perm_resources = [k for k, v in resources.items() if v.get("Type") == "AWS::Lambda::Permission"]
        assert len(perm_resources) >= 1


class TestMonitoringTemplate:
    """Validate CloudWatch monitoring template."""

    def test_monitoring_template_loads(self):
        template = load_template("monitoring.yaml")
        assert template is not None

    def test_cloudwatch_alarms_present(self):
        """At least one CloudWatch alarm is defined."""
        template = load_template("monitoring.yaml")
        resources = template["Resources"]
        alarms = [k for k, v in resources.items() if v.get("Type") == "AWS::CloudWatch::Alarm"]
        assert len(alarms) >= 1

    def test_sns_topic_present(self):
        """SNS alert topic is defined."""
        template = load_template("monitoring.yaml")
        resources = template["Resources"]
        sns = [k for k, v in resources.items() if v.get("Type") == "AWS::SNS::Topic"]
        assert len(sns) >= 1

    def test_dashboard_present(self):
        """CloudWatch dashboard is defined."""
        template = load_template("monitoring.yaml")
        resources = template["Resources"]
        dashboards = [k for k, v in resources.items() if v.get("Type") == "AWS::CloudWatch::Dashboard"]
        assert len(dashboards) >= 1
