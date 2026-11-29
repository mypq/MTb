from datetime import datetime, timedelta, timezone
import sqlite3

from backend.market_data.historical_archive import (
    HistoricalArchiveIdentity,
    HistoricalArchiveRepository,
)
from backend.market_data.historical_depth import HistoricalArchiveDepthAuditor


UTC = timezone.utc
IDENTITY = HistoricalArchiveIdentity(
    account_login=337260380,
    broker_server="XMGlobal-MT5 9",
    terminal_build=6316,
    symbol="GOLD",
    timeframe="M5",
)
FETCHED_AT = "2026-11-28T23:00:00+00:00"


def create_archive(path, *, count=3):
    connection = sqlite3.connect(path)
    connection.execute(
        """
        CREATE TABLE utc_candles (
            account_login INTEGER NOT NULL, broker_server TEXT NOT NULL,
            terminal_build INTEGER NOT NULL, symbol TEXT NOT NULL,
            timeframe TEXT NOT NULL, raw_time_epoch INTEGER NOT NULL,
            utc_time_epoch INTEGER NOT NULL, broker_utc_offset_seconds INTEGER NOT NULL,
            conversion_rule_version TEXT NOT NULL, open REAL NOT NULL,
            high REAL NOT NULL, low REAL NOT NULL, close REAL NOT NULL,
            tick_volume INTEGER NOT NULL, spread INTEGER NOT NULL,
            real_volume INTEGER NOT NULL, fetched_at_utc TEXT NOT NULL
        )
        """
    )
    base = datetime(2026, 1, 1, 10, 0, tzinfo=UTC)
    for index in range(count):
        epoch = int((base + timedelta(minutes=5 * index)).timestamp())
        connection.execute(
            "INSERT INTO utc_candles VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                IDENTITY.account_login, IDENTITY.broker_server,
                IDENTITY.terminal_build, IDENTITY.symbol, IDENTITY.timeframe,
                epoch + 7200, epoch, 7200, "xm-eu-dst-utc2-utc3-v1",
                2000.0, 2005.0, 1995.0, 2002.0, 100 + index, 20, 0,
                FETCHED_AT,
            ),
        )
    connection.commit()
    connection.close()
    return base


def test_historical_depth_report_describes_archive_without_readiness_claims(tmp_path):
    path = tmp_path / "archive.sqlite3"
    base = create_archive(path)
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


def test_historical_depth_report_counts_duplicates_and_long_intervals(tmp_path):
    path = tmp_path / "archive.sqlite3"
    base = create_archive(path, count=2)
    connection = sqlite3.connect(path)
    row = connection.execute("SELECT * FROM utc_candles LIMIT 1").fetchone()
    connection.execute(
        "INSERT INTO utc_candles VALUES (" + ",".join("?" for _ in row) + ")",
        row,
    )
    later = int((base + timedelta(minutes=20)).timestamp())
    values = list(row)
    values[5] = later + 7200
    values[6] = later
    connection.execute(
        "INSERT INTO utc_candles VALUES (" + ",".join("?" for _ in values) + ")",
        values,
    )
    connection.commit()
    connection.close()

    report = HistoricalArchiveDepthAuditor(
        HistoricalArchiveRepository(path)
    ).audit()

    assert report.candle_count == 4
    assert report.duplicate_timestamp_row_count == 1
    assert report.longer_observed_interval_count == 1
    assert report.maximum_observed_interval_seconds == 900


def test_archive_reader_offset_pagination_keeps_duplicate_timestamp_rows(tmp_path):
    path = tmp_path / "archive.sqlite3"
    base = create_archive(path, count=2)
    connection = sqlite3.connect(path)
    row = connection.execute("SELECT * FROM utc_candles LIMIT 1").fetchone()
    connection.execute(
        "INSERT INTO utc_candles VALUES (" + ",".join("?" for _ in row) + ")",
        row,
    )
    connection.commit()
    connection.close()

    repository = HistoricalArchiveRepository(path)
    page1 = repository.get_candles(
        start_at=base, end_at=base + timedelta(hours=1), limit=1
    )
    page2 = repository.get_candles(
        start_at=base, end_at=base + timedelta(hours=1), limit=1, offset=1
    )
    assert len(page1) == len(page2) == 1
    assert page1[0].utc_time_epoch == page2[0].utc_time_epoch
