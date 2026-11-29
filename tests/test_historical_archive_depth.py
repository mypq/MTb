from datetime import datetime, timedelta, timezone
import sqlite3

from backend.market_data.historical_archive import HistoricalArchiveRepository
from backend.market_data.historical_depth import HistoricalArchiveDepthAuditor
from tests.test_historical_archive_repository import IDENTITY, create_utc_archive


UTC = timezone.utc


def test_historical_depth_report_describes_archive_without_readiness_claims(tmp_path):
    path = tmp_path / "archive.sqlite3"
    base = create_utc_archive(path, candles_per_identity=3)
    before = path.read_bytes()

    report = HistoricalArchiveDepthAuditor(
        HistoricalArchiveRepository(path)
    ).audit()

    assert report.account_login == IDENTITY.account_login
    assert report.symbol == "GOLD"
    assert report.timeframe == "M5"
    assert report.candle_count == 3
    assert report.first_candle_at == base
    assert report.last_candle_at == base + timedelta(minutes=10)
    assert report.observed_span_seconds == 600
    assert report.broker_offset_counts == ((7200, 3),)
    assert report.conversion_rule_counts == (("xm-eu-dst-utc2-utc3-v1", 3),)
    assert report.spread.minimum == 20
    assert report.spread.median == 20.0
    assert report.tick_volume.minimum == 100
    assert report.tick_volume.maximum == 102
    assert report.real_volume_nonzero_candle_count == 0
    assert report.duplicate_timestamp_row_count == 0
    assert report.invalid_ohlc_candle_count == 0
    assert report.longer_observed_interval_count == 0
    assert any("not confirmed missing candles" in item for item in report.limitations)
    assert path.read_bytes() == before


def test_historical_depth_report_counts_observed_long_intervals_and_duplicates(tmp_path):
    path = tmp_path / "archive.sqlite3"
    base = create_utc_archive(path, candles_per_identity=2)
    connection = sqlite3.connect(path)
    row = connection.execute("SELECT * FROM utc_candles LIMIT 1").fetchone()
    connection.execute("INSERT INTO utc_candles VALUES (" + ",".join("?" for _ in row) + ")", row)
    connection.commit()
    connection.close()

    report = HistoricalArchiveDepthAuditor(
        HistoricalArchiveRepository(path)
    ).audit()

    assert report.candle_count == 3
    assert report.duplicate_timestamp_row_count == 1
    assert report.longer_observed_interval_count == 1
    assert report.maximum_observed_interval_seconds == 300
