from datetime import datetime, timedelta, timezone
import sqlite3

import pytest

from backend.market_data.historical_archive import (
    HistoricalArchiveError,
    HistoricalArchiveIdentity,
    HistoricalArchiveRepository,
)


UTC = timezone.utc
IDENTITY = HistoricalArchiveIdentity(
    account_login=337260380,
    broker_server="XMGlobal-MT5 9",
    terminal_build=6316,
    symbol="GOLD",
    timeframe="M5",
)
FETCHED_AT = "2026-11-28T23:00:00+00:00"


def epoch(value: datetime) -> int:
    return int(value.timestamp())


def create_utc_archive(path, *, identities=(IDENTITY,), candles_per_identity=3):
    connection = sqlite3.connect(path)
    connection.execute(
        """
        CREATE TABLE utc_candles (
            account_login INTEGER NOT NULL,
            broker_server TEXT NOT NULL,
            terminal_build INTEGER NOT NULL,
            symbol TEXT NOT NULL,
            timeframe TEXT NOT NULL,
            raw_time_epoch INTEGER NOT NULL,
            utc_time_epoch INTEGER NOT NULL,
            broker_utc_offset_seconds INTEGER NOT NULL,
            conversion_rule_version TEXT NOT NULL,
            open REAL NOT NULL,
            high REAL NOT NULL,
            low REAL NOT NULL,
            close REAL NOT NULL,
            tick_volume INTEGER NOT NULL,
            spread INTEGER NOT NULL,
            real_volume INTEGER NOT NULL,
            fetched_at_utc TEXT NOT NULL
        )
        """
    )
    base = datetime(2026, 1, 1, 10, 0, tzinfo=UTC)
    for identity_index, identity in enumerate(identities):
        for index in range(candles_per_identity):
            utc_epoch = epoch(base + timedelta(minutes=5 * index))
            connection.execute(
                """
                INSERT INTO utc_candles VALUES (
                    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
                )
                """,
                (
                    identity.account_login,
                    identity.broker_server,
                    identity.terminal_build,
                    identity.symbol,
                    identity.timeframe,
                    utc_epoch + 7200,
                    utc_epoch,
                    7200,
                    "xm-eu-dst-utc2-utc3-v1",
                    2000.0 + identity_index,
                    2005.0 + identity_index,
                    1995.0 + identity_index,
                    2002.0 + identity_index,
                    100 + index,
                    20,
                    0,
                    FETCHED_AT,
                ),
            )
    connection.commit()
    connection.close()
    return base


def test_reads_historical_candles_in_utc_order_without_changing_archive(tmp_path):
    database_path = tmp_path / "gold_history_utc.sqlite3"
    base = create_utc_archive(database_path)
    before = database_path.read_bytes()

    repository = HistoricalArchiveRepository(database_path)
    candles = repository.get_candles(
        start_at=base,
        end_at=base + timedelta(minutes=15),
    )

    assert repository.identity == IDENTITY
    assert len(candles) == 3
    assert [item.event_time for item in candles] == [
        base,
        base + timedelta(minutes=5),
        base + timedelta(minutes=10),
    ]
    assert candles[0].raw_time_epoch == epoch(base) + 7200
    assert candles[0].broker_utc_offset_seconds == 7200
    assert candles[0].conversion_rule_version == "xm-eu-dst-utc2-utc3-v1"
    assert candles[0].tick_volume == 100
    assert candles[0].spread == 20
    assert candles[0].fetched_at == datetime.fromisoformat(FETCHED_AT)
    assert database_path.read_bytes() == before


def test_repository_connection_rejects_write_operations(tmp_path):
    database_path = tmp_path / "gold_history_utc.sqlite3"
    create_utc_archive(database_path)
    repository = HistoricalArchiveRepository(database_path)

    with repository._connect() as connection:
        with pytest.raises(sqlite3.OperationalError):
            connection.execute(
                "DELETE FROM utc_candles WHERE account_login=?",
                (IDENTITY.account_login,),
            )


def test_range_is_start_inclusive_end_exclusive_and_limit_is_respected(tmp_path):
    database_path = tmp_path / "gold_history_utc.sqlite3"
    base = create_utc_archive(database_path)
    repository = HistoricalArchiveRepository(database_path)

    candles = repository.get_candles(
        start_at=base + timedelta(minutes=5),
        end_at=base + timedelta(minutes=15),
        limit=1,
    )

    assert len(candles) == 1
    assert candles[0].event_time == base + timedelta(minutes=5)


def test_rejects_non_utc_or_invalid_ranges_and_other_timeframes(tmp_path):
    database_path = tmp_path / "gold_history_utc.sqlite3"
    base = create_utc_archive(database_path)
    repository = HistoricalArchiveRepository(database_path)

    with pytest.raises(ValueError, match="timezone-aware UTC"):
        repository.get_candles(
            start_at=base.replace(tzinfo=None),
            end_at=base + timedelta(minutes=5),
        )
    with pytest.raises(ValueError, match="earlier"):
        repository.get_candles(
            start_at=base + timedelta(minutes=5),
            end_at=base,
        )
    with pytest.raises(HistoricalArchiveError, match="timeframe"):
        repository.get_candles(
            start_at=base,
            end_at=base + timedelta(minutes=5),
            timeframe="M15",
        )


def test_multiple_dataset_identities_require_explicit_selection(tmp_path):
    database_path = tmp_path / "gold_history_utc.sqlite3"
    other_identity = HistoricalArchiveIdentity(
        account_login=222222,
        broker_server=IDENTITY.broker_server,
        terminal_build=IDENTITY.terminal_build,
        symbol=IDENTITY.symbol,
        timeframe=IDENTITY.timeframe,
    )
    base = create_utc_archive(
        database_path,
        identities=(IDENTITY, other_identity),
        candles_per_identity=1,
    )

    with pytest.raises(HistoricalArchiveError, match="multiple dataset identities"):
        HistoricalArchiveRepository(database_path)

    repository = HistoricalArchiveRepository(
        database_path,
        identity=other_identity,
    )
    candles = repository.get_candles(
        start_at=base,
        end_at=base + timedelta(minutes=5),
    )

    assert repository.identity == other_identity
    assert len(candles) == 1
    assert candles[0].identity == other_identity


def test_missing_archive_and_missing_identity_fail_closed(tmp_path):
    missing_path = tmp_path / "missing.sqlite3"
    with pytest.raises(HistoricalArchiveError, match="does not exist"):
        HistoricalArchiveRepository(missing_path)

    database_path = tmp_path / "gold_history_utc.sqlite3"
    create_utc_archive(database_path)
    unknown_identity = HistoricalArchiveIdentity(
        account_login=1,
        broker_server="Other",
        terminal_build=1,
        symbol="GOLD",
        timeframe="M5",
    )
    with pytest.raises(HistoricalArchiveError, match="not present"):
        HistoricalArchiveRepository(
            database_path,
            identity=unknown_identity,
        )
