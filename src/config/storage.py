"""S3 discovery: an empty prefix is different from a failed read."""
from src.config.aws_client import get_s3_client
from src.config.settings import get_settings

def object_paths(prefix: str, suffix: str) -> list[str]:
    settings = get_settings()
    paginator = get_s3_client().get_paginator("list_objects_v2")
    return sorted(f"s3://{settings.s3_bucket}/{obj['Key']}"
        for page in paginator.paginate(Bucket=settings.s3_bucket, Prefix=prefix)
        for obj in page.get("Contents", []) if obj["Key"].endswith(suffix))

def sql_files(paths: list[str]) -> str:
    return "[" + ",".join("'" + p.replace("'", "''") + "'" for p in paths) + "]"
