"""S3 compare-and-swap lease; no extra service or DeleteObject permission needed.

Lambda leases outlive the invocation's hard deadline by 60 seconds. Local runners
must finish within one hour and must not share this namespace with an unbounded
external writer. An expired lease can be reclaimed with IfMatch on its ETag.
"""
import json
import time
import uuid
from contextlib import contextmanager
from botocore.exceptions import ClientError
from src.config.aws_client import get_s3_client
from src.config.settings import get_settings


class LeaseBusy(RuntimeError):
    pass


def _conflict(error):
    return isinstance(error, ClientError) and error.response['Error']['Code'] in (
        'PreconditionFailed', '412', 'ConditionalRequestConflict', '409')


@contextmanager
def pipeline_lease(context=None):
    settings = get_settings()
    client = get_s3_client()
    key = settings.s3_state_key + '.lease'
    seconds = (context.get_remaining_time_in_millis() / 1000 + 60
               if context is not None and hasattr(context, 'get_remaining_time_in_millis')
               else 3600)
    owner = uuid.uuid4().hex
    expires = time.time() + seconds
    payload = json.dumps({'owner': owner, 'expires_at': expires}).encode()
    try:
        current = client.get_object(Bucket=settings.s3_bucket, Key=key)
    except client.exceptions.NoSuchKey:
        condition = {'IfNoneMatch': '*'}
    else:
        record = json.loads(current['Body'].read())
        if record['expires_at'] > time.time():
            raise LeaseBusy('Another cycle holds the namespace lease')
        condition = {'IfMatch': current['ETag']}
    try:
        response = client.put_object(Bucket=settings.s3_bucket, Key=key, Body=payload,
                                     ContentType='application/json', **condition)
    except ClientError as error:
        if _conflict(error):
            raise LeaseBusy('Another cycle acquired the namespace lease') from error
        raise
    try:
        yield
    finally:
        # A killed Lambda cannot execute finally; the deadline-based expiry then
        # permits recovery. Never clear a replacement owner's lease.
        try:
            client.put_object(Bucket=settings.s3_bucket, Key=key,
                Body=json.dumps({'owner': owner, 'expires_at': 0}).encode(),
                ContentType='application/json', IfMatch=response['ETag'])
        except ClientError as error:
            if not _conflict(error):
                raise
