from datetime import datetime, timezone
import sqlite3

import pytest

from backend.mt5.historical_utc_converter import (
    CONVERSION_RULE_VERSION,
    HistoricalUtcConversionError,
    HistoricalUtcConverter,
    convert_raw_epoch,
)


IDENTITY = (337260380, "XMGlobal-MT5 9", 6316, "GOLD", "M5")


def epoch(value: str) -> int:
    return int(datetime.fromisoformat(value).replace(
        tzinfo=timezone.utc
    ).timestamp())


def raw_epoch(utc_value: str, offset: int) -> int:
    return epoch(utc_value) + offset


def create_raw_database(path, timestamps):
    db = sqlite3.connect(path)
    db.execute(
        """
        CREATE TABLE raw_candles (
            account_login INTEGER NOT NULL,
            broker_server TEXT NOT NULL,
            terminal_build INTEGER NOT NULL,
            symbol TEXT NOT NULL,
            timeframe TEXT NOT NULL,
            raw_time_epoch INTEGER NOT NULL,
            open REAL NOT NULL,
            high REAL NOT NULL,
            low REAL NOT NULL,
            close REAL NOT NULL,
            tick_volume INTEGER NOT NULL,
            spread INTEGER NOT NULL,
            real_volume INTEGER NOT NULL,
            fetched_at_utc TEXT NOT NULL,
            PRIMARY KEY (
                account_login, broker_server, terminal_build,
                symbol, timeframe, raw_time_epoch
            )
        )
        """
    )
    rows = []
    for timestamp in timestamps:
        rows.append((
            *IDENTITY, timestamp, 2000.0, 2005.0, 1995.0, 2002.0,
            100, 20, 0, "2026-11-28T00:00:00+00:00",
        ))
    db.executemany(
        """
        INSERT INTO raw_candles VALUES (
            ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
        )
        """,
        rows,
    )
    db.commit()
    db.close()


def test_converts_winter_and_summer_without_changing_raw_archive(tmp_path):
    source = tmp_path / "raw.sqlite3"
    output = tmp_path / "utc.sqlite3"
    winter_utc = epoch("2026-01-15T12:00:00")
    summer_utc = epoch("2026-07-15T12:00:00")
    timestamps = sorted((
        winter_utc + 7200,
        summer_utc + 10800,
    ))
    create_raw_database(source, timestamps)

    result = HistoricalUtcConverter(source, output).convert()

    assert result["completed"] is True
    assert result["total"] == 2
    assert result["source_total"] == 2
    assert result["conversion_rule_version"] == CONVERSION_RULE_VERSION

    db = sqlite3.connect(output)
    converted = db.execute(
        """
        SELECT raw_time_epoch, utc_time_epoch, broker_utc_offset_seconds
        FROM utc_candles ORDER BY utc_time_epoch
        """
    ).fetchall()
    db.close()

    assert converted == [
        (winter_utc + 7200, winter_utc, 7200),
        (summer_utc + 10800, summer_utc, 10800),
    ]

    raw = sqlite3.connect(source)
    assert raw.execute(
        "SELECT raw_time_epoch FROM raw_candles ORDER BY raw_time_epoch"
    ).fetchall() == [(value,) for value in timestamps]
    raw.close()


def test_european_spring_transition_uses_correct_offsets():
    before = raw_epoch("2026-03-29T00:55:00", 7200)
    after = raw_epoch("2026-03-29T01:00:00", 10800)

    assert convert_raw_epoch(before) == (epoch("2026-03-29T00:55:00"), 7200)
    assert convert_raw_epoch(after) == (epoch("2026-03-29T01:00:00"), 10800)


def test_autumn_rollback_ambiguous_timestamp_fails_closed():
    ambiguous_raw = epoch("2026-10-25T03:30:00")

    with pytest.raises(HistoricalUtcConversionError, match="Ambiguous autumn"):
        convert_raw_epoch(ambiguous_raw)


def test_conversion_resumes_without_duplicate_rows(tmp_path):
    source = tmp_path / "raw.sqlite3"
    output = tmp_path / "utc.sqlite3"
    utc_times = [
        epoch("2026-01-15T12:00:00"),
        epoch("2026-01-15T12:05:00"),
        epoch("2026-01-15T12:10:00"),
    ]
    create_raw_database(source, [value + 7200 for value in utc_times])
    converter = HistoricalUtcConverter(source, output)

    first = converter.convert(batch_size=2, max_batches=1)
    assert first["completed"] is False
    assert first["total"] == 2

    second = converter.convert(batch_size=2, max_batches=1)
    assert second["completed"] is True
    assert second["inserted"] == 1
    assert second["total"] == 3

    third = converter.convert()
    assert third["completed"] is True
    assert third["inserted"] == 0
    assert third["total"] == 3


def test_ambiguous_timestamp_does_not_write_partial_batch(tmp_path):
    source = tmp_path / "raw.sqlite3"
    output = tmp_path / "utc.sqlite3"
    ambiguous_raw = epoch("2026-10-25T03:30:00")
    create_raw_database(source, [ambiguous_raw])
    converter = HistoricalUtcConverter(source, output)

    with pytest.raises(HistoricalUtcConversionError, match="Ambiguous autumn"):
        converter.convert()

    db = sqlite3.connect(output)
    assert db.execute("SELECT COUNT(*) FROM utc_candles").fetchone()[0] == 0
    state = db.execute(
        "SELECT last_raw_time_epoch, processed_count, completed "
        "FROM conversion_state"
    ).fetchone()
    db.close()
    assert state == (0, 0, 0)
