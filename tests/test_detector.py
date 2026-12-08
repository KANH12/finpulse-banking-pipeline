from datetime import datetime, timezone

import polars as pl

from src.producer.detector import attach_detection_flags


def _transactions() -> pl.DataFrame:
    return pl.DataFrame(
        {
            "User": [1, None, 3, 4],
            "Card": [0, 1, 2, 3],
            "Amount": [50.0, 12.0, -1.0, 10.0],
            "transaction_timestamp": [
                datetime(2024, 1, 1, tzinfo=timezone.utc),
                datetime(2024, 1, 1, tzinfo=timezone.utc),
                datetime(2024, 1, 1, tzinfo=timezone.utc),
                datetime(2999, 1, 1, tzinfo=timezone.utc),
            ],
        }
    )


def test_detector_adds_ingestion_metadata_and_marks_critical_input_errors():
    result = attach_detection_flags(_transactions())

    assert "ingestion_timestamp" in result.columns
    assert result["flag_null_field"].to_list() == [False, True, False, False]
    assert result["flag_negative_amount"].to_list() == [False, False, True, False]
    assert result["flag_future_timestamp"].to_list() == [False, False, False, True]
    assert result["flag_high_velocity"].to_list() == [False, False, False, False]
    assert result["detection_summary"].to_list() == ["CLEAN", "TECHNICAL_ANOMALY", "TECHNICAL_ANOMALY", "TECHNICAL_ANOMALY"]


def test_velocity_does_not_mix_users_with_same_card_index():
    source = _transactions().with_columns(pl.Series('User',[1,2,3,4]), pl.lit(0).alias('Card'))
    assert not any(attach_detection_flags(source)['flag_high_velocity'])
    source = source.with_columns(pl.lit(1).alias('User'))
    assert all(attach_detection_flags(source)['flag_high_velocity'])


def test_nonfinite_amount_and_null_timestamp_are_flagged():
    source = _transactions().with_columns(
        pl.Series('Amount',[float('nan'),float('inf'),1.,1.]),
        pl.Series('transaction_timestamp',[None,datetime(2024,1,1,tzinfo=timezone.utc),datetime(2024,1,1,tzinfo=timezone.utc),datetime(2024,1,1,tzinfo=timezone.utc)]))
    result=attach_detection_flags(source)
    assert result['flag_negative_amount'].to_list()==[True,True,False,False]
    assert result['flag_null_field'].item(0)
