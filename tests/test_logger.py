import json
import logging
from datetime import datetime, timezone
from src.config.logger import JsonFormatter


def test_json_logger_retains_structured_fields_and_serializes_timestamps():
    record=logging.makeLogRecord(dict(name='test',levelname='INFO',msg='done',
        rows=42,batch_id='batch-1',completed_at=datetime(2024,1,1,tzinfo=timezone.utc)))
    data=json.loads(JsonFormatter().format(record))
    assert data['rows']==42
    assert data['batch_id']=='batch-1'
    assert '2024-01-01' in data['completed_at']
