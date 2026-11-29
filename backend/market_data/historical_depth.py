"""Descriptive, read-only depth report for the historical UTC archive.

This report describes archived observations only. It does not infer missing
market candles, ingestion validation, execution readiness, or strategy quality.
"""
from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from statistics import median
from typing import Iterable

from backend.market_data.historical_archive import (
    HistoricalArchiveCandle,
    HistoricalArchiveRepository,
)
from backend.mt5.timeframes import timeframe_seconds


@dataclass(frozen=True, slots=True)
class NumericDistribution:
    minimum: int
    median: float
    maximum: int


@dataclass(frozen=True, slots=True)
class HistoricalArchiveDepthReport:
    account_login: int
    broker_server: str
    terminal_build: int
    symbol: str
    timeframe: str
    generated_at: datetime
    candle_count: int
    first_candle_at: datetime | None
    last_candle_at: datetime | None
    observed_span_seconds: int | None
    broker_offset_counts: tuple[tuple[int, int], ...]
    conversion_rule_counts: tuple[tuple[str, int], ...]
    spread: NumericDistribution | None
    tick_volume: NumericDistribution | None
    real_volume_nonzero_candle_count: int
    duplicate_timestamp_row_count: int
    invalid_ohlc_candle_count: int
    longer_observed_interval_count: int
    maximum_observed_interval_seconds: int | None
    limitations: tuple[str, ...]


class HistoricalArchiveDepthAuditor:
    """Build descriptive depth statistics without writing to the archive."""

    PAGE_SIZE = 10000
    LIMITATIONS = (
        "This report describes the selected historical archive identity only.",
        "Longer timestamp intervals are observations, not confirmed missing candles; market closures and sessions are not modeled.",
        "No ingestion validation, live-clock evidence, quote/tick history, slippage, or evaluation outcomes are inferred.",
        "Historical archive data is not marked operationally VERIFIED or analysis-eligible by this report.",
    )

    def __init__(self, repository: HistoricalArchiveRepository) -> None:
        if not isinstance(repository, HistoricalArchiveRepository):
            raise TypeError("repository must be a HistoricalArchiveRepository.")
        self._repository = repository

    def audit(self) -> HistoricalArchiveDepthReport:
        identity = self._repository.identity
        start = datetime(1970, 1, 1, tzinfo=timezone.utc)
        end = datetime(2100, 1, 1, tzinfo=timezone.utc)
        candles: list[HistoricalArchiveCandle] = []
        cursor = start
        while cursor < end:
            page = self._repository.get_candles(
                start_at=cursor,
                end_at=end,
                limit=self.PAGE_SIZE,
            )
            if not page:
                break
            candles.extend(page)
            if len(page) < self.PAGE_SIZE:
                break
            next_cursor = page[-1].event_time + timedelta(seconds=1)
            if next_cursor <= cursor:
                raise RuntimeError("Historical archive pagination did not advance.")
            cursor = next_cursor

        offsets = Counter(item.broker_utc_offset_seconds for item in candles)
        rules = Counter(item.conversion_rule_version for item in candles)
        spreads = [item.spread for item in candles]
        volumes = [item.tick_volume for item in candles]
        intervals = [
            (candles[index].utc_time_epoch - candles[index - 1].utc_time_epoch)
            for index in range(1, len(candles))
        ]
        nominal_seconds = timeframe_seconds(identity.timeframe)
        unique_timestamps = len({item.utc_time_epoch for item in candles})
        invalid_ohlc = sum(
            item.high < max(item.open, item.close, item.low)
            or item.low > min(item.open, item.close, item.high)
            for item in candles
        )

        def distribution(values: list[int]) -> NumericDistribution | None:
            if not values:
                return None
            return NumericDistribution(
                minimum=min(values),
                median=float(median(values)),
                maximum=max(values),
            )

        first = candles[0].event_time if candles else None
        last = candles[-1].event_time if candles else None
        return HistoricalArchiveDepthReport(
            account_login=identity.account_login,
            broker_server=identity.broker_server,
            terminal_build=identity.terminal_build,
            symbol=identity.symbol,
            timeframe=identity.timeframe,
            generated_at=datetime.now(timezone.utc),
            candle_count=len(candles),
            first_candle_at=first,
            last_candle_at=last,
            observed_span_seconds=(
                int((last - first).total_seconds())
                if first is not None and last is not None else None
            ),
            broker_offset_counts=tuple(sorted(offsets.items())),
            conversion_rule_counts=tuple(sorted(rules.items())),
            spread=distribution(spreads),
            tick_volume=distribution(volumes),
            real_volume_nonzero_candle_count=sum(
                item.real_volume != 0 for item in candles
            ),
            duplicate_timestamp_row_count=len(candles) - unique_timestamps,
            invalid_ohlc_candle_count=invalid_ohlc,
            longer_observed_interval_count=sum(
                interval > nominal_seconds for interval in intervals
            ),
            maximum_observed_interval_seconds=max(intervals) if intervals else None,
            limitations=self.LIMITATIONS,
        )
