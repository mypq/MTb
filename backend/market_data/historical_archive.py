"""Read-only access to the approved historical UTC candle archive.

This adapter deliberately does not manufacture ingestion, validation, clock,
or evaluation evidence that the historical archive does not contain.
"""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from backend.mt5.timeframes import normalize_timeframe


class HistoricalArchiveError(RuntimeError):
    """Raised when the historical UTC archive cannot be read safely."""


@dataclass(frozen=True, slots=True)
class HistoricalArchiveIdentity:
    account_login: int
    broker_server: str
    terminal_build: int
    symbol: str
    timeframe: str


@dataclass(frozen=True, slots=True)
class HistoricalArchiveCandle:
    identity: HistoricalArchiveIdentity
    raw_time_epoch: int
    utc_time_epoch: int
    event_time: datetime
    broker_utc_offset_seconds: int
    conversion_rule_version: str
    open: float
    high: float
    low: float
    close: float
    tick_volume: int
    spread: int
    real_volume: int
    fetched_at: datetime


class HistoricalArchiveRepository:
    """Read-only repository for one explicitly identified UTC archive."""

    REQUIRED_COLUMNS = frozenset({
        "account_login",
        "broker_server",
        "terminal_build",
        "symbol",
        "timeframe",
        "raw_time_epoch",
        "utc_time_epoch",
        "broker_utc_offset_seconds",
        "conversion_rule_version",
        "open",
        "high",
        "low",
        "close",
        "tick_volume",
        "spread",
        "real_volume",
        "fetched_at_utc",
    })

    def __init__(
        self,
        database_path: str | Path,
        *,
        identity: HistoricalArchiveIdentity | None = None,
    ) -> None:
        self._database_path = Path(database_path).expanduser().resolve()
        if not self._database_path.is_file():
            raise HistoricalArchiveError(
                f"Historical UTC archive does not exist: {self._database_path}"
            )
        self._requested_identity = identity
        self._validate_schema()
        self._identity = self._load_identity()

    @property
    def identity(self) -> HistoricalArchiveIdentity:
        return self._identity

    def get_candles(
        self,
        *,
        start_at: datetime,
        end_at: datetime,
        timeframe: str | None = None,
        limit: int | None = None,
        offset: int = 0,
    ) -> tuple[HistoricalArchiveCandle, ...]:
        """Return UTC candles in [start_at, end_at), preserving archive fields."""
        self._require_utc(start_at, "start_at")
        self._require_utc(end_at, "end_at")
        if start_at >= end_at:
            raise ValueError("start_at must be earlier than end_at.")

        selected_timeframe = (
            normalize_timeframe(timeframe)
            if timeframe is not None
            else self._identity.timeframe
        )
        if selected_timeframe != self._identity.timeframe:
            raise HistoricalArchiveError(
                "Requested timeframe does not match the archive identity."
            )
        if limit is not None and (
            isinstance(limit, bool) or not isinstance(limit, int) or limit < 1
        ):
            raise ValueError("limit must be a positive integer or None.")
        if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
            raise ValueError("offset must be a non-negative integer.")

        query = """
            SELECT account_login, broker_server, terminal_build, symbol,
                   timeframe, raw_time_epoch, utc_time_epoch,
                   broker_utc_offset_seconds, conversion_rule_version,
                   open, high, low, close, tick_volume, spread, real_volume,
                   fetched_at_utc
            FROM utc_candles
            WHERE account_login=? AND broker_server=? AND terminal_build=?
              AND symbol=? AND timeframe=?
              AND utc_time_epoch>=? AND utc_time_epoch<?
            ORDER BY utc_time_epoch ASC
        """
        params: list[Any] = [
            self._identity.account_login,
            self._identity.broker_server,
            self._identity.terminal_build,
            self._identity.symbol,
            self._identity.timeframe,
            int(start_at.timestamp()),
            int(end_at.timestamp()),
        ]
        if limit is not None:
            query += " LIMIT ? OFFSET ?"
            params.extend((limit, offset))
        elif offset:
            query += " LIMIT -1 OFFSET ?"
            params.append(offset)

        with self._connect() as connection:
            rows = connection.execute(query, params).fetchall()

        candles: list[HistoricalArchiveCandle] = []
        for row in rows:
            row_identity = HistoricalArchiveIdentity(
                account_login=int(row[0]),
                broker_server=str(row[1]),
                terminal_build=int(row[2]),
                symbol=str(row[3]),
                timeframe=str(row[4]),
            )
            fetched_at = self._parse_utc(row[16])
            utc_epoch = int(row[6])
            candles.append(HistoricalArchiveCandle(
                identity=row_identity,
                raw_time_epoch=int(row[5]),
                utc_time_epoch=utc_epoch,
                event_time=datetime.fromtimestamp(utc_epoch, timezone.utc),
                broker_utc_offset_seconds=int(row[7]),
                conversion_rule_version=str(row[8]),
                open=float(row[9]),
                high=float(row[10]),
                low=float(row[11]),
                close=float(row[12]),
                tick_volume=int(row[13]),
                spread=int(row[14]),
                real_volume=int(row[15]),
                fetched_at=fetched_at,
            ))
        return tuple(candles)

    def _connect(self) -> sqlite3.Connection:
        uri = f"{self._database_path.as_uri()}?mode=ro"
        connection = sqlite3.connect(uri, uri=True, timeout=10)
        connection.execute("PRAGMA query_only=ON")
        return connection

    def _validate_schema(self) -> None:
        try:
            with self._connect() as connection:
                columns = {
                    row[1] for row in connection.execute(
                        "PRAGMA table_info(utc_candles)"
                    )
                }
        except sqlite3.Error as exc:
            raise HistoricalArchiveError(
                "Unable to inspect the historical UTC archive."
            ) from exc
        missing = self.REQUIRED_COLUMNS - columns
        if missing:
            raise HistoricalArchiveError(
                "Historical UTC archive schema is incomplete: "
                + ", ".join(sorted(missing))
            )

    def _load_identity(self) -> HistoricalArchiveIdentity:
        try:
            with self._connect() as connection:
                rows = connection.execute(
                    """
                    SELECT DISTINCT account_login, broker_server,
                                    terminal_build, symbol, timeframe
                    FROM utc_candles
                    ORDER BY account_login, broker_server, terminal_build,
                             symbol, timeframe
                    """
                ).fetchall()
        except sqlite3.Error as exc:
            raise HistoricalArchiveError(
                "Unable to read historical archive identity."
            ) from exc

        identities = tuple(
            HistoricalArchiveIdentity(
                account_login=int(row[0]),
                broker_server=str(row[1]),
                terminal_build=int(row[2]),
                symbol=str(row[3]),
                timeframe=str(row[4]),
            )
            for row in rows
        )
        if not identities:
            raise HistoricalArchiveError("Historical UTC archive is empty.")
        if self._requested_identity is not None:
            if self._requested_identity not in identities:
                raise HistoricalArchiveError(
                    "Requested account/dataset identity is not present "
                    "in the historical UTC archive."
                )
            return self._requested_identity
        if len(identities) != 1:
            raise HistoricalArchiveError(
                "Archive contains multiple dataset identities; select one "
                "explicitly before reading."
            )
        return identities[0]

    @staticmethod
    def _require_utc(value: datetime, field: str) -> None:
        if (
            not isinstance(value, datetime)
            or value.tzinfo is None
            or value.utcoffset() is None
            or value.utcoffset().total_seconds() != 0
        ):
            raise ValueError(f"{field} must be timezone-aware UTC.")

    @classmethod
    def _parse_utc(cls, value: str) -> datetime:
        try:
            parsed = datetime.fromisoformat(value)
        except (TypeError, ValueError) as exc:
            raise HistoricalArchiveError(
                "Archive fetched_at_utc contains an invalid timestamp."
            ) from exc
        cls._require_utc(parsed, "fetched_at_utc")
        return parsed.astimezone(timezone.utc)
