"""Deploy FinPulse as an EventBridge Scheduler-triggered Lambda container."""
import json
import os
import time

import boto3
from botocore.exceptions import ClientError
from dotenv import load_dotenv

load_dotenv()

REGION = os.getenv("AWS_REGION", "ap-southeast-2")
BUCKET = os.getenv("S3_BUCKET", "finpulse-lake")
FUNCTION_NAME = "finpulse-microbatch-pipeline"
# Keep the deployed schedule identifier configurable.  The legacy default name
# is retained so an existing schedule is updated instead of creating a second
# concurrent trigger.
SCHEDULE_NAME = os.getenv("SCHEDULE_NAME", "finpulse-pipeline-every-5-min")
SCHEDULE_EXPRESSION = os.getenv("SCHEDULE_EXPRESSION", "rate(2 hours)")
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "10"))
LAMBDA_ROLE = "finpulse-microbatch-lambda-role"
SCHEDULER_ROLE = "finpulse-microbatch-scheduler-role"
IMAGE_URI = os.environ["FINPULSE_IMAGE_URI"]

iam = boto3.client("iam")
lambda_client = boto3.client("lambda", region_name=REGION)
scheduler = boto3.client("scheduler", region_name=REGION)


def ensure_role(name: str, service: str, policy: dict) -> str:
    trust = {
        "Version": "2012-10-17",
        "Statement": [{"Effect": "Allow", "Principal": {"Service": service}, "Action": "sts:AssumeRole"}],
    }
    try:
        role = iam.get_role(RoleName=name)["Role"]
    except iam.exceptions.NoSuchEntityException:
        role = iam.create_role(RoleName=name, AssumeRolePolicyDocument=json.dumps(trust))["Role"]
        time.sleep(10)
    iam.put_role_policy(RoleName=name, PolicyName=f"{name}-policy", PolicyDocument=json.dumps(policy))
    return role["Arn"]


lambda_policy = {
    "Version": "2012-10-17",
    "Statement": [
        {"Effect": "Allow", "Action": ["s3:ListBucket"], "Resource": f"arn:aws:s3:::{BUCKET}"},
        {"Effect": "Allow", "Action": ["s3:GetObject", "s3:PutObject"], "Resource": f"arn:aws:s3:::{BUCKET}/*"},
        {"Effect": "Allow", "Action": ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"], "Resource": "*"},
    ],
}

lambda_role_arn = ensure_role(LAMBDA_ROLE, "lambda.amazonaws.com", lambda_policy)
environment = {
    "Variables": {
        "S3_BUCKET": BUCKET,
        "BATCH_SIZE": str(BATCH_SIZE),
        "SCHEDULER_MANAGED": "true",
    }
}
for name, default in {
    "S3_PREFIX_BRONZE": "v2/bronze/", "S3_PREFIX_SILVER": "v2/silver/",
    "S3_PREFIX_GOLD": "v2/gold/", "S3_PREFIX_QUARANTINE": "v2/quarantine/",
    "S3_PREFIX_STATE": "v2/state/", "S3_STATE_KEY": "v2/state/state.json",
    "RAW_TRANSACTIONS_KEY": "raw/transactions.parquet",
    "RAW_USERS_KEY": "raw/users.parquet", "RAW_CARDS_KEY": "raw/cards.parquet",
}.items():
    environment["Variables"][name] = os.getenv(name, default)

try:
    function_arn = lambda_client.get_function(FunctionName=FUNCTION_NAME)["Configuration"]["FunctionArn"]
    lambda_client.update_function_code(FunctionName=FUNCTION_NAME, ImageUri=IMAGE_URI, Publish=True)
    lambda_client.get_waiter("function_updated").wait(FunctionName=FUNCTION_NAME)
    lambda_client.update_function_configuration(
        FunctionName=FUNCTION_NAME,
        Role=lambda_role_arn,
        Timeout=300,
        MemorySize=2048,
        Environment=environment,
    )
except lambda_client.exceptions.ResourceNotFoundException:
    function_arn = lambda_client.create_function(
        FunctionName=FUNCTION_NAME,
        Role=lambda_role_arn,
        PackageType="Image",
        Code={"ImageUri": IMAGE_URI},
        Timeout=300,
        MemorySize=2048,
        Environment=environment,
        Architectures=["x86_64"],
    )["FunctionArn"]

lambda_client.get_waiter("function_active").wait(FunctionName=FUNCTION_NAME)

try:
    lambda_client.put_function_concurrency(FunctionName=FUNCTION_NAME, ReservedConcurrentExecutions=1)
except ClientError as error:
    detail = error.response.get("Error", {})
    if detail.get("Code") != "InvalidParameterValueException" or "UnreservedConcurrentExecution" not in detail.get("Message", ""):
        raise
    print("Reserved concurrency unavailable at this account quota; S3 conditional lease protects each namespace.")


scheduler_policy = {
    "Version": "2012-10-17",
    "Statement": [{"Effect": "Allow", "Action": "lambda:InvokeFunction", "Resource": function_arn}],
}
scheduler_role_arn = ensure_role(SCHEDULER_ROLE, "scheduler.amazonaws.com", scheduler_policy)
schedule = {
    "Name": SCHEDULE_NAME,
    # Every two hours is the cost-safe default for this educational micro-batch
    # prototype.  Override SCHEDULE_EXPRESSION only after reviewing Lambda
    # duration and Free Tier usage.
    "ScheduleExpression": SCHEDULE_EXPRESSION,
    "FlexibleTimeWindow": {"Mode": "OFF"},
    "State": "ENABLED",
    "Target": {
        "Arn": function_arn,
        "RoleArn": scheduler_role_arn,
        "Input": json.dumps({"batch_size_override": BATCH_SIZE}),
    },
}
try:
    scheduler.create_schedule(**schedule)
except scheduler.exceptions.ConflictException:
    scheduler.update_schedule(**schedule)

print(
    json.dumps(
        {
            "function": FUNCTION_NAME,
            "schedule": SCHEDULE_NAME,
            "schedule_expression": SCHEDULE_EXPRESSION,
            "region": REGION,
            "batch_size": BATCH_SIZE,
        },
        indent=2,
    )
)
