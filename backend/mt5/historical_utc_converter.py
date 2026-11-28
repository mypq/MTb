"""Convert archived raw MT5 candle epochs to UTC using the approved DST rule.

The raw archive is never modified. Ambiguous timestamps at the autumn clock
rollback fail closed rather than receiving a guessed offset.
"""

from __future__ import annotations

import sqlite3
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any


CONVERSION_RULE_VERSION = "xm-eu-dst-utc2-utc3-v1"
WINTER_OFFSET_SECONDS = 2 * 60 * 60
SUMMER_OFFSET_SECONDS = 3 * 60 * 60
DEFAULT_BATCH_SIZE = 50_000


class HistoricalUtcConversionError(RuntimeError):
    """Raised when historical MT5 timestamps cannot be converted safely."""


def _last_sunday(year: int, month: int) -> int:
    """Return the day number of the month's last Sunday."""
    if month == 12:
        first_next_month = datetime(year + 1, 1, 1, tzinfo=timezone.utc)
    else:
        first_next_month = datetime(year, month + 1, 1, tzinfo=timezone.utc)
    last_day = first_next_month - timedelta(days=1)
    return last_day.day - ((last_day.weekday() + 1) % 7)


def expected_broker_offset(raw_candidate_utc: datetime) -> int:
    """Return UTC+2/UTC+3 using EU transitions at 01:00 UTC."""
    if (
        raw_candidate_utc.tzinfo is None
        or raw_candidate_utc.utcoffset() != timedelta(0)
    ):
        raise ValueError("raw_candidate_utc must be timezone-aware UTC.")

    instant = raw_candidate_utc.astimezone(timezone.utc)
    year = instant.year
    summer_start = datetime(
        year, 3, _last_sunday(year, 3), 1, tzinfo=timezone.utc
    )
    summer_end = datetime(
        year, 10, _last_sunday(year, 10), 1, tzinfo=timezone.utc
    )
    if summer_start <= instant < summer_end:
        return SUMMER_OFFSET_SECONDS
    return WINTER_OFFSET_SECONDS


def convert_raw_epoch(raw_time_epoch: int) -> tuple[int, int]:
    """Return (UTC epoch, applied offset); reject ambiguous fall-back times."""
    if isinstance(raw_time_epoch, bool) or not isinstance(raw_time_epoch, int):
        raise HistoricalUtcConversionError("Raw candle epoch must be an integer.")
    if raw_time_epoch <= 0:
        raise HistoricalUtcConversionError("Raw candle epoch must be positive.")

    matches: list[tuple[int, int]] = []
    for offset in (WINTER_OFFSET_SECONDS, SUMMER_OFFSET_SECONDS):
        utc_epoch = raw_time_epoch - offset
        try:
            utc_time = datetime.fromtimestamp(utc_epoch, timezone.utc)
        except (OverflowError, OSError, ValueError) as exc:
            raise HistoricalUtcConversionError(
                f"Raw candle epoch is outside the supported range: {raw_time_epoch}."
            ) from exc
        if expected_broker_offset(utc_time) == offset:
            matches.append((utc_epoch, offset))

    if len(matches) == 1:
        return matches[0]
    if not matches:
        raise HistoricalUtcConversionError(
            f"No approved seasonal offset matches raw epoch {raw_time_epoch}."
        )
    raise HistoricalUtcConversionError(
        "Ambiguous autumn DST rollback timestamp; refusing to guess an offset "
        f"for raw epoch {raw_time_epoch}."
    )


class HistoricalUtcConverter:
    """Build a separate, resumable UTC database from the immutable raw archive."""

    def __init__(
        self,
        source_database: str | Path,
        output_database: str | Path,
    ) -> None:
        self.source_database = Path(source_database)
        self.output_database = Path(output_database)
        if not self.source_database.is_file():
            raise HistoricalUtcConversionError(
                f"Raw history database does not exist: {self.source_database}"
            )
        if self.source_database.resolve() == self.output_database.resolve():
            raise HistoricalUtcConversionError(
                "Source and output databases must be different files."
            )
        self.output_database.parent.mkdir(parents=True, exist_ok=True)
        self._initialize_output()

    def _connect_source(self) -> sqlite3.Connection:
        uri = f"{self.source_database.resolve().as_posix()}?mode=ro"
        return sqlite3.connect(f"file:{uri}", uri=True, timeout=30)

    def _connect_output(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.output_database, timeout=30)
        connection.execute("PRAGMA journal_mode=WAL")
        connection.execute("PRAGMA synchronous=FULL")
        return connection

    def _initialize_output(self) -> None:
        with self._connect_output() as db:
            db.executescript(
                """
                CREATE TABLE IF NOT EXISTS utc_candles (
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
                    fetched_at_utc TEXT NOT NULL,
                    PRIMARY KEY (
                        account_login, broker_server, terminal_build,
                        symbol, timeframe, raw_time_epoch
                    ),
                    UNIQUE (
                        account_login, broker_server, terminal_build,
                        symbol, timeframe, utc_time_epoch
                    )
                );
                CREATE INDEX IF NOT EXISTS ix_utc_candles_time
                ON utc_candles(symbol, timeframe, utc_time_epoch);
                CREATE TABLE IF NOT EXISTS conversion_state (
                    account_login INTEGER NOT NULL,
                    broker_server TEXT NOT NULL,
                    terminal_build INTEGER NOT NULL,
                    symbol TEXT NOT NULL,
                    timeframe TEXT NOT NULL,
                    rule_version TEXT NOT NULL,
                    last_raw_time_epoch INTEGER NOT NULL DEFAULT 0,
                    processed_count INTEGER NOT NULL DEFAULT 0,
                    completed INTEGER NOT NULL DEFAULT 0,
                    updated_at_utc TEXT NOT NULL,
                    PRIMARY KEY (
                        account_login, broker_server, terminal_build,
                        symbol, timeframe
                    )
                );
                """
            )

    def convert(
        self,
        *,
        batch_size: int = DEFAULT_BATCH_SIZE,
        max_batches: int | None = None,
    ) -> dict[str, Any]:
        if isinstance(batch_size, bool) or not 1 <= batch_size <= 50_000:
            raise ValueError("batch_size must be between 1 and 50000.")
        if max_batches is not None and (
            isinstance(max_batches, bool) or max_batches < 1
        ):
            raise ValueError("max_batches must be a positive integer.")

        with self._connect_source() as source:
            identities = source.execute(
                """
                SELECT account_login, broker_server, terminal_build,
                       symbol, timeframe, COUNT(*)
                FROM raw_candles
                GROUP BY account_login, broker_server, terminal_build,
                         symbol, timeframe
                """
            ).fetchall()
            if len(identities) != 1:
                raise HistoricalUtcConversionError(
                    "Raw archive must contain exactly one dataset identity; "
                    f"found {len(identities)}."
                )
            identity_row = identities[0]
            login, server, build, symbol, timeframe, source_count = identity_row
            if source_count <= 0:
                raise HistoricalUtcConversionError("Raw archive contains no candles.")

            with self._connect_output() as target:
                state = target.execute(
                    """
                    SELECT rule_version, last_raw_time_epoch, processed_count,
                           completed
                    FROM conversion_state
                    WHERE account_login=? AND broker_server=?
                      AND terminal_build=? AND symbol=? AND timeframe=?
                    """,
                    (login, server, build, symbol, timeframe),
                ).fetchone()
                if state is None:
                    target.execute(
                        """
                        INSERT INTO conversion_state (
                            account_login, broker_server, terminal_build,
                            symbol, timeframe, rule_version, updated_at_utc
                        ) VALUES (?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            login, server, build, symbol, timeframe,
                            CONVERSION_RULE_VERSION,
                            datetime.now(timezone.utc).isoformat(),
                        ),
                    )
                    last_raw_epoch = 0
                    processed_count = 0
                    completed = False
                else:
                    saved_rule, last_raw_epoch, processed_count, completed = state
                    if saved_rule != CONVERSION_RULE_VERSION:
                        raise HistoricalUtcConversionError(
                            "Existing UTC output uses a different conversion rule; "
                            "use a new output database."
                        )
                    if completed:
                        return self._result(
                            target, identity_row, inserted=0,
                            batches=0, source_count=source_count,
                        )

        inserted_total = 0
        batches = 0
        offset_counts: Counter[int] = Counter()

        while max_batches is None or batches < max_batches:
            with self._connect_source() as source:
                rows = source.execute(
                    """
                    SELECT raw_time_epoch, open, high, low, close,
                           tick_volume, spread, real_volume, fetched_at_utc
                    FROM raw_candles
                    WHERE account_login=? AND broker_server=?
                      AND terminal_build=? AND symbol=? AND timeframe=?
                      AND raw_time_epoch>?
                    ORDER BY raw_time_epoch
                    LIMIT ?
                    """,
                    (
                        login, server, build, symbol, timeframe,
                        last_raw_epoch, batch_size,
                    ),
                ).fetchall()

                if rows:
                    has_remaining_rows = source.execute(
                        """
                        SELECT 1 FROM raw_candles
                        WHERE account_login=? AND broker_server=?
                          AND terminal_build=? AND symbol=? AND timeframe=?
                          AND raw_time_epoch>?
                        LIMIT 1
                        """,
                        (
                            login, server, build, symbol, timeframe,
                            rows[-1][0],
                        ),
                    ).fetchone() is not None
                else:
                    has_remaining_rows = False

            if not rows:
                with self._connect_output() as target:
                    target.execute(
                        """
                        UPDATE conversion_state
                        SET completed=1, updated_at_utc=?
                        WHERE account_login=? AND broker_server=?
                          AND terminal_build=? AND symbol=? AND timeframe=?
                        """,
                        (
                            datetime.now(timezone.utc).isoformat(),
                            login, server, build, symbol, timeframe,
                        ),
                    )
                completed = True
                break

            converted_rows = []
            for row in rows:
                raw_epoch = row[0]
                utc_epoch, offset = convert_raw_epoch(raw_epoch)
                converted_rows.append((
                    login, server, build, symbol, timeframe,
                    raw_epoch, utc_epoch, offset, CONVERSION_RULE_VERSION,
                    *row[1:],
                ))
                offset_counts[offset] += 1

            next_last_raw = rows[-1][0]
            with self._connect_output() as target:
                before = target.total_changes
                target.executemany(
                    """
                    INSERT INTO utc_candles (
                        account_login, broker_server, terminal_build,
                        symbol, timeframe, raw_time_epoch, utc_time_epoch,
                        broker_utc_offset_seconds, conversion_rule_version,
                        open, high, low, close, tick_volume, spread,
                        real_volume, fetched_at_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    converted_rows,
                )
                inserted_total += target.total_changes - before
                processed_count += len(rows)
                target.execute(
                    """
                    UPDATE conversion_state
                    SET last_raw_time_epoch=?, processed_count=?,
                        completed=?, updated_at_utc=?
                    WHERE account_login=? AND broker_server=?
                      AND terminal_build=? AND symbol=? AND timeframe=?
                    """,
                    (
                        next_last_raw, processed_count, int(not has_remaining_rows),
                        datetime.now(timezone.utc).isoformat(),
                        login, server, build, symbol, timeframe,
                    ),
                )
            last_raw_epoch = next_last_raw
            batches += 1
            if not has_remaining_rows:
                completed = True
                break

        with self._connect_output() as target:
            result = self._result(
                target, identity_row, inserted=inserted_total,
                batches=batches, source_count=source_count,
            )
        result["offset_counts_this_run"] = dict(offset_counts)
        return result

    @staticmethod
    def _result(
        target: sqlite3.Connection,
        identity_row: tuple[Any, ...],
        *,
        inserted: int,
        batches: int,
        source_count: int,
    ) -> dict[str, Any]:
        login, server, build, symbol, timeframe, _ = identity_row
        total, oldest_utc, newest_utc = target.execute(
            """
            SELECT COUNT(*), MIN(utc_time_epoch), MAX(utc_time_epoch)
            FROM utc_candles
            WHERE account_login=? AND broker_server=?
              AND terminal_build=? AND symbol=? AND timeframe=?
            """,
            (login, server, build, symbol, timeframe),
        ).fetchone()
        state = target.execute(
            """
            SELECT last_raw_time_epoch, processed_count, completed
            FROM conversion_state
            WHERE account_login=? AND broker_server=?
              AND terminal_build=? AND symbol=? AND timeframe=?
            """,
            (login, server, build, symbol, timeframe),
        ).fetchone()
        return {
            "inserted": inserted,
            "batches": batches,
            "total": total,
            "source_total": source_count,
            "completed": bool(state[2]),
            "last_raw_time_epoch": state[0],
            "processed_count": state[1],
            "oldest_utc_epoch": oldest_utc,
            "newest_utc_epoch": newest_utc,
            "conversion_rule_version": CONVERSION_RULE_VERSION,
        }
