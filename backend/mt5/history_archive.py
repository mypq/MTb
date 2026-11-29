"""Resumable raw MT5 history archive; deliberately performs no UTC conversion."""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timezone
from math import isfinite
from operator import index
from pathlib import Path
from typing import Any

from backend.market_data.broker_offset_registry import (
    BrokerOffsetRegistryError,
)
from backend.mt5.timeframes import normalize_timeframe, resolve_mt5_timeframe


DEFAULT_START_RAW_EPOCH = 1_577_844_000  # 2020-01-01 00:00 UTC + winter UTC+2
DEFAULT_BATCH_SIZE = 50_000
DEFAULT_OVERLAP = 500


class RawHistoryArchiveError(RuntimeError):
    """Raised when raw MT5 history cannot be archived safely."""


class RawHistoryArchive:
    """Persist original MT5 candle epochs without consulting the UTC registry."""

    def __init__(
        self,
        database_path: str | Path,
        *,
        offset_registry: Any | None = None,
    ) -> None:
        self.database_path = Path(database_path)
        self.offset_registry = offset_registry
        self.database_path.parent.mkdir(parents=True, exist_ok=True)
        self._initialize()

    def _connect_db(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.database_path, timeout=30)
        connection.execute("PRAGMA journal_mode=WAL")
        connection.execute("PRAGMA synchronous=FULL")
        return connection

    def _initialize(self) -> None:
        with self._connect_db() as db:
            db.executescript(
                """
                CREATE TABLE IF NOT EXISTS raw_candles (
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
                );
                CREATE INDEX IF NOT EXISTS ix_raw_candles_time
                ON raw_candles(symbol, timeframe, raw_time_epoch);
                CREATE TABLE IF NOT EXISTS archive_state (
                    account_login INTEGER NOT NULL,
                    broker_server TEXT NOT NULL,
                    terminal_build INTEGER NOT NULL,
                    symbol TEXT NOT NULL,
                    timeframe TEXT NOT NULL,
                    start_raw_epoch INTEGER NOT NULL,
                    next_start_pos INTEGER NOT NULL,
                    completed INTEGER NOT NULL DEFAULT 0,
                    oldest_raw_epoch INTEGER,
                    newest_raw_epoch INTEGER,
                    updated_at_utc TEXT NOT NULL,
                    PRIMARY KEY (
                        account_login, broker_server, terminal_build,
                        symbol, timeframe
                    )
                );
                CREATE TABLE IF NOT EXISTS archive_existing_batch_offset_audit (
                    audit_run_id TEXT NOT NULL,
                    account_login INTEGER NOT NULL,
                    broker_server TEXT NOT NULL,
                    terminal_build INTEGER NOT NULL,
                    symbol TEXT NOT NULL,
                    timeframe TEXT NOT NULL,
                    batch_index INTEGER NOT NULL,
                    raw_min_epoch INTEGER NOT NULL,
                    raw_max_epoch INTEGER NOT NULL,
                    candle_count INTEGER NOT NULL,
                    covered_count INTEGER NOT NULL,
                    unresolved_count INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    offset_seconds_json TEXT NOT NULL,
                    registry_sequences_json TEXT NOT NULL,
                    registry_error TEXT,
                    checked_at_utc TEXT NOT NULL,
                    PRIMARY KEY (
                        audit_run_id, account_login, broker_server,
                        terminal_build, symbol, timeframe, batch_index
                    )
                );
                CREATE TABLE IF NOT EXISTS archive_batch_offset_audit (
                    account_login INTEGER NOT NULL,
                    broker_server TEXT NOT NULL,
                    terminal_build INTEGER NOT NULL,
                    symbol TEXT NOT NULL,
                    timeframe TEXT NOT NULL,
                    batch_start_pos INTEGER NOT NULL,
                    raw_min_epoch INTEGER NOT NULL,
                    raw_max_epoch INTEGER NOT NULL,
                    candle_count INTEGER NOT NULL,
                    covered_count INTEGER NOT NULL,
                    unresolved_count INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    offset_seconds_json TEXT NOT NULL,
                    registry_sequences_json TEXT NOT NULL,
                    registry_error TEXT,
                    checked_at_utc TEXT NOT NULL,
                    PRIMARY KEY (
                        account_login, broker_server, terminal_build,
                        symbol, timeframe, batch_start_pos
                    )
                );
                """
            )


    def audit_existing_batches(
        self,
        *,
        batch_size: int = DEFAULT_BATCH_SIZE,
        symbol: str = "GOLD",
        timeframe: str = "M5",
        identity: tuple[int, str, str, int] | None = None,
    ) -> dict[str, int | str]:
        """Audit existing raw candles against registry evidence without changing candles."""
        if self.offset_registry is None:
            raise ValueError("An offset_registry is required for existing-archive audit.")
        if isinstance(batch_size, bool) or not 1 <= batch_size <= 50_000:
            raise ValueError("batch_size must be between 1 and 50000.")

        normalized_symbol = symbol.strip()
        normalized_timeframe = normalize_timeframe(timeframe)
        if not normalized_symbol:
            raise ValueError("Symbol name cannot be empty.")
        with self._connect_db() as db:
            identities = db.execute(
                """
                SELECT DISTINCT account_login, broker_server, symbol, terminal_build
                FROM raw_candles
                WHERE symbol=? AND timeframe=?
                ORDER BY account_login, broker_server, symbol, terminal_build
                """,
                (normalized_symbol, normalized_timeframe),
            ).fetchall()
        if identity is None:
            if len(identities) != 1:
                raise RawHistoryArchiveError(
                    "Existing-archive audit requires exactly one archive identity; "
                    "supply identity when the database contains zero or multiple identities."
                )
            login, server, symbol, build = identities[0]
            identity = (login, server, symbol, build)
        login, server, symbol, build = identity
        if (login, server, symbol, build) not in identities:
            raise RawHistoryArchiveError(
                "Requested identity does not exist in the raw archive."
            )

        from uuid import uuid4
        audit_run_id = uuid4().hex
        batch_index = 0
        total_candles = 0
        total_covered = 0
        total_unresolved = 0

        while True:
            with self._connect_db() as db:
                rows = db.execute(
                    """
                    SELECT raw_time_epoch FROM raw_candles
                    WHERE account_login=? AND broker_server=?
                      AND symbol=? AND terminal_build=? AND timeframe=?
                    ORDER BY raw_time_epoch
                    LIMIT ?
                    OFFSET ?
                    """,
                    (login, server, symbol, build, normalized_timeframe, batch_size,
                     batch_index * batch_size),
                ).fetchall()
            if not rows:
                break
            raw_times = tuple(row[0] for row in rows)
            covered_count = 0
            offset_counts: dict[int, int] = {}
            registry_sequences: set[int] = set()
            registry_error = None
            try:
                records = self.offset_registry.for_broker_times(
                    (login, server, symbol, build), raw_times
                )
                if len(records) != len(raw_times):
                    raise BrokerOffsetRegistryError(
                        "Historical offset lookup returned an incomplete result."
                    )
                for record in records:
                    if record is None:
                        continue
                    ntp_evidence = record.ntp_evidence
                    if (
                        record.event_type not in {"BASELINE", "CONFIRMATION", "OFFSET_CHANGE"}
                        or record.evidence_sample_count != 3
                        or len(record.evidence_samples) != 3
                        or not isinstance(ntp_evidence, dict)
                        or ntp_evidence.get("verified") is not True
                        or ntp_evidence.get("sample_count", 0) < 3
                    ):
                        continue
                    covered_count += 1
                    offset_counts[record.offset_seconds] = (
                        offset_counts.get(record.offset_seconds, 0) + 1
                    )
                    registry_sequences.add(record.record_sequence)
                status = (
                    "COVERED" if covered_count == len(raw_times)
                    else "UNRESOLVED" if covered_count == 0
                    else "PARTIAL"
                )
            except BrokerOffsetRegistryError as exc:
                registry_error = str(exc)
                status = (
                    "CONFLICT" if "conflict" in registry_error.lower()
                    else "REGISTRY_ERROR"
                )
                covered_count = 0

            checked_at = datetime.now(timezone.utc).isoformat()
            with self._connect_db() as db:
                db.execute(
                    """
                    INSERT INTO archive_existing_batch_offset_audit (
                        audit_run_id, account_login, broker_server,
                        terminal_build, symbol, timeframe, batch_index,
                        raw_min_epoch, raw_max_epoch, candle_count,
                        covered_count, unresolved_count, status,
                        offset_seconds_json, registry_sequences_json,
                        registry_error, checked_at_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        audit_run_id, login, server, build, symbol, normalized_timeframe,
                        batch_index, raw_times[0], raw_times[-1], len(raw_times),
                        covered_count, len(raw_times) - covered_count, status,
                        json.dumps(
                            {str(k): offset_counts[k] for k in sorted(offset_counts)},
                            sort_keys=True, separators=(",", ":"),
                        ),
                        json.dumps(sorted(registry_sequences), separators=(",", ":")),
                        registry_error, checked_at,
                    ),
                )
            total_candles += len(raw_times)
            total_covered += covered_count
            total_unresolved += len(raw_times) - covered_count
            batch_index += 1

        return {
            "audit_run_id": audit_run_id,
            "batches": batch_index,
            "candles": total_candles,
            "covered": total_covered,
            "unresolved": total_unresolved,
        }

    def download(
        self,
        adapter: Any,
        *,
        symbol: str = "GOLD",
        timeframe: str = "M5",
        start_raw_epoch: int = DEFAULT_START_RAW_EPOCH,
        batch_size: int = DEFAULT_BATCH_SIZE,
        overlap: int = DEFAULT_OVERLAP,
        max_batches: int | None = None,
    ) -> dict[str, int | bool | str | None]:
        normalized_symbol = symbol.strip()
        normalized_timeframe = normalize_timeframe(timeframe)
        if not normalized_symbol:
            raise ValueError("Symbol name cannot be empty.")
        if isinstance(start_raw_epoch, bool) or start_raw_epoch <= 0:
            raise ValueError("start_raw_epoch must be a positive epoch.")
        if isinstance(batch_size, bool) or not 1 <= batch_size <= 50_000:
            raise ValueError("batch_size must be between 1 and 50000.")
        if isinstance(overlap, bool) or not 0 <= overlap < batch_size:
            raise ValueError("overlap must be smaller than batch_size.")
        if max_batches is not None and (
            isinstance(max_batches, bool) or max_batches < 1
        ):
            raise ValueError("max_batches must be a positive integer.")

        inserted_total = 0
        batches = 0
        fetched_at = datetime.now(timezone.utc).isoformat()

        # The adapter lock serializes this raw read with every other MT5 call.
        with adapter._lock:
            mt5 = adapter._require_connection()
            account = mt5.account_info()
            terminal = mt5.terminal_info()
            if account is None or terminal is None:
                raise RawHistoryArchiveError(
                    "MT5 account or terminal identity is unavailable."
                )
            try:
                login = index(account.login)
                server = str(account.server).strip()
                build = index(terminal.build)
                mt5_timeframe = resolve_mt5_timeframe(
                    mt5, normalized_timeframe
                )
            except Exception as exc:
                raise RawHistoryArchiveError(
                    "MT5 archive identity or timeframe is invalid."
                ) from exc
            if login <= 0 or not server or build <= 0:
                raise RawHistoryArchiveError("MT5 archive identity is invalid.")

            with self._connect_db() as db:
                state = db.execute(
                    """
                    SELECT next_start_pos, completed, start_raw_epoch
                    FROM archive_state
                    WHERE account_login=? AND broker_server=?
                      AND terminal_build=? AND symbol=? AND timeframe=?
                    """,
                    (login, server, build, normalized_symbol, normalized_timeframe),
                ).fetchone()
                if state is None:
                    next_start_pos = 1
                    db.execute(
                        """
                        INSERT INTO archive_state (
                            account_login, broker_server, terminal_build,
                            symbol, timeframe, start_raw_epoch,
                            next_start_pos, updated_at_utc
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            login, server, build, normalized_symbol,
                            normalized_timeframe, start_raw_epoch,
                            next_start_pos, fetched_at,
                        ),
                    )
                else:
                    next_start_pos, completed, saved_start_epoch = state
                    if saved_start_epoch != start_raw_epoch:
                        raise RawHistoryArchiveError(
                            "The archive already exists with a different start epoch."
                        )
                    if completed:
                        count = db.execute(
                            """
                            SELECT COUNT(*) FROM raw_candles
                            WHERE account_login=? AND broker_server=?
                              AND terminal_build=? AND symbol=? AND timeframe=?
                            """,
                            (login, server, build, normalized_symbol, normalized_timeframe),
                        ).fetchone()[0]
                        return {
                            "inserted": 0, "batches": 0, "total": count,
                            "completed": True, "next_start_pos": next_start_pos,
                            "oldest_raw_epoch": None, "newest_raw_epoch": None,
                        }

        while max_batches is None or batches < max_batches:
            try:
                with adapter._lock:
                    mt5 = adapter._require_connection()
                    current_account = mt5.account_info()
                    current_terminal = mt5.terminal_info()
                    if (
                        current_account is None
                        or current_terminal is None
                        or index(current_account.login) != login
                        or str(current_account.server).strip() != server
                        or index(current_terminal.build) != build
                    ):
                        raise RawHistoryArchiveError(
                            "MT5 broker identity changed during raw archive."
                        )
                    rates = mt5.copy_rates_from_pos(
                        normalized_symbol,
                        mt5_timeframe,
                        next_start_pos,
                        batch_size,
                    )
            except RawHistoryArchiveError:
                raise
            except Exception as exc:
                raise RawHistoryArchiveError(
                    f"MT5 raw history request failed at position "
                    f"{next_start_pos}: {type(exc).__name__}."
                ) from exc
            if rates is None:
                raise RawHistoryArchiveError(
                    "MT5 returned no result for raw history request: "
                    f"{mt5.last_error()}."
                )
            if len(rates) == 0:
                break

            rows = []
            raw_times = []
            try:
                for rate in rates:
                    raw_epoch = rate["time"]
                    if isinstance(raw_epoch, bool):
                        raise ValueError("boolean timestamp")
                    raw_epoch = index(raw_epoch)
                    if raw_epoch <= 0:
                        raise ValueError("non-positive timestamp")
                    values = (
                        float(rate["open"]), float(rate["high"]),
                        float(rate["low"]), float(rate["close"]),
                    )
                    if not all(isfinite(value) and value > 0 for value in values):
                        raise ValueError("non-positive OHLC value")
                    if not (
                        values[1] >= max(values[0], values[2], values[3])
                        and values[2] <= min(values[0], values[1], values[3])
                    ):
                        raise ValueError("invalid OHLC range")
                    tick_volume = index(rate["tick_volume"])
                    spread = index(rate["spread"])
                    real_volume = index(rate["real_volume"])
                    if min(tick_volume, spread, real_volume) < 0:
                        raise ValueError("negative volume or spread")
                    raw_times.append(raw_epoch)
                    if raw_epoch >= start_raw_epoch:
                        rows.append((
                            login, server, build, normalized_symbol,
                            normalized_timeframe, raw_epoch, *values,
                            tick_volume, spread, real_volume, fetched_at,
                        ))
            except Exception as exc:
                raise RawHistoryArchiveError(
                    f"MT5 raw candle validation failed: {exc}"
                ) from exc

            if raw_times != sorted(raw_times) or len(raw_times) != len(set(raw_times)):
                raise RawHistoryArchiveError(
                    "MT5 raw history timestamps are duplicated or unordered."
                )

            oldest = raw_times[0]
            newest = raw_times[-1]

            covered_count = 0
            unresolved_count = len(raw_times)
            offset_counts: dict[int, int] = {}
            registry_sequences: set[int] = set()
            registry_error: str | None = None
            if self.offset_registry is None:
                audit_status = "NOT_CHECKED"
            else:
                try:
                    identity = (login, server, normalized_symbol, build)
                    historical_records = self.offset_registry.for_broker_times(
                        identity,
                        tuple(raw_times),
                    )
                    if len(historical_records) != len(raw_times):
                        raise BrokerOffsetRegistryError(
                            "Historical offset lookup returned an incomplete result."
                        )
                    for record in historical_records:
                        if record is None:
                            continue
                        ntp_evidence = record.ntp_evidence
                        if (
                            record.event_type
                            not in {"BASELINE", "CONFIRMATION", "OFFSET_CHANGE"}
                            or record.evidence_sample_count != 3
                            or len(record.evidence_samples) != 3
                            or not isinstance(ntp_evidence, dict)
                            or ntp_evidence.get("verified") is not True
                            or ntp_evidence.get("sample_count", 0) < 3
                        ):
                            continue
                        covered_count += 1
                        offset_counts[record.offset_seconds] = (
                            offset_counts.get(record.offset_seconds, 0) + 1
                        )
                        registry_sequences.add(record.record_sequence)
                    unresolved_count = len(raw_times) - covered_count
                    if covered_count == len(raw_times):
                        audit_status = "COVERED"
                    elif covered_count == 0:
                        audit_status = "UNRESOLVED"
                    else:
                        audit_status = "PARTIAL"
                except BrokerOffsetRegistryError as exc:
                    registry_error = str(exc)
                    audit_status = (
                        "CONFLICT"
                        if "conflict" in registry_error.lower()
                        else "REGISTRY_ERROR"
                    )
                    covered_count = 0
                    unresolved_count = len(raw_times)

            checked_at = datetime.now(timezone.utc).isoformat()
            offset_json = json.dumps(
                {str(key): offset_counts[key] for key in sorted(offset_counts)},
                sort_keys=True,
                separators=(",", ":"),
            )
            sequences_json = json.dumps(
                sorted(registry_sequences),
                separators=(",", ":"),
            )

            with self._connect_db() as db:
                before = db.total_changes
                db.executemany(
                    """
                    INSERT OR IGNORE INTO raw_candles (
                        account_login, broker_server, terminal_build,
                        symbol, timeframe, raw_time_epoch, open, high,
                        low, close, tick_volume, spread, real_volume,
                        fetched_at_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    rows,
                )
                inserted_total += db.total_changes - before
                db.execute(
                    """
                    INSERT INTO archive_batch_offset_audit (
                        account_login, broker_server, terminal_build,
                        symbol, timeframe, batch_start_pos, raw_min_epoch,
                        raw_max_epoch, candle_count, covered_count,
                        unresolved_count, status, offset_seconds_json,
                        registry_sequences_json, registry_error,
                        checked_at_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        login, server, build, normalized_symbol,
                        normalized_timeframe, next_start_pos, oldest, newest,
                        len(raw_times), covered_count, unresolved_count,
                        audit_status, offset_json, sequences_json,
                        registry_error, checked_at,
                    ),
                )
                batches += 1
                reached_start = oldest <= start_raw_epoch
                next_pos = (
                    next_start_pos + max(1, len(rates) - overlap)
                )
                db.execute(
                    """
                    UPDATE archive_state
                    SET next_start_pos=?, completed=?,
                        oldest_raw_epoch=?, newest_raw_epoch=?,
                        updated_at_utc=?
                    WHERE account_login=? AND broker_server=?
                      AND terminal_build=? AND symbol=? AND timeframe=?
                    """,
                    (
                        next_pos, int(reached_start), oldest, newest,
                        datetime.now(timezone.utc).isoformat(),
                        login, server, build, normalized_symbol, normalized_timeframe,
                    ),
                )
            next_start_pos = next_pos
            if reached_start:
                break
            if len(rates) < batch_size:
                raise RawHistoryArchiveError(
                    "MT5 history ended before the requested start epoch; "
                    "increase the terminal's Max. bars in chart setting, "
                    "then resume the archive."
                )

        with self._connect_db() as db:
            total, oldest_saved, newest_saved = db.execute(
                """
                SELECT COUNT(*), MIN(raw_time_epoch), MAX(raw_time_epoch)
                FROM raw_candles
                WHERE account_login=? AND broker_server=?
                  AND terminal_build=? AND symbol=? AND timeframe=?
                """,
                (login, server, build, normalized_symbol, normalized_timeframe),
            ).fetchone()
            completed = db.execute(
                """
                SELECT completed FROM archive_state
                WHERE account_login=? AND broker_server=?
                  AND terminal_build=? AND symbol=? AND timeframe=?
                """,
                (login, server, build, normalized_symbol, normalized_timeframe),
            ).fetchone()[0]
        return {
            "inserted": inserted_total,
            "batches": batches,
            "total": total,
            "completed": bool(completed),
            "next_start_pos": next_start_pos,
            "oldest_raw_epoch": oldest_saved,
            "newest_raw_epoch": newest_saved,
        }
