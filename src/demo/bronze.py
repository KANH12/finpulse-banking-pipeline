"""Demo-only Bronze writer. Never reads raw replay files or calls its producer."""
import io
import polars as pl
from botocore.exceptions import ClientError
from src.config.settings import get_settings
from src.config.aws_client import get_s3_client
from src.producer.detector import attach_detection_flags

def write_demo_bronze(request) -> str:
    settings=get_settings()
    if not settings.s3_prefix_bronze.startswith('demo-interactive/'):
        raise ValueError('Demo Bronze requires an isolated demo namespace')
    key=settings.s3_prefix_bronze+'manual_batch.parquet'
    rows=[{'User':t.user_id,'Card':t.card_id,'Amount':t.amount,
           'transaction_timestamp':t.timestamp,'source_row_id':i,
           'Use Chip':'Chip Transaction','Merchant Name':t.merchant,
           'Merchant City':'Synthetic demo','Merchant State':'DEMO','MCC':t.mcc,
           'errors':t.source_error,'is_fraud':'Unknown'}
          for i,t in enumerate(request.transactions)]
    schema={'User':pl.Int64,'Card':pl.Int64,'Amount':pl.Float64,
            'transaction_timestamp':pl.Datetime('us','UTC'),'source_row_id':pl.Int64,
            **{k:pl.String for k in ['Use Chip','Merchant Name','Merchant City','Merchant State','errors','is_fraud']},'MCC':pl.Int64}
    df=attach_detection_flags(pl.DataFrame(rows,schema=schema))
    buf=io.BytesIO();df.write_parquet(buf,compression='snappy')
    try:
        get_s3_client().put_object(Bucket=settings.s3_bucket,Key=key,Body=buf.getvalue(),IfNoneMatch='*')
    except ClientError as error:
        if error.response['Error']['Code'] not in ('PreconditionFailed','412'):raise
        # The request fingerprint is checked by the caller before reusing Bronze.
    return key
