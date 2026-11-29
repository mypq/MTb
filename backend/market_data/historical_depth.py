"""Descriptive, read-only depth report for the historical UTC archive.

This report describes archived observations only. It does not infer missing
market candles, ingestion validation, execution readiness, or strategy quality.
"""
from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timezone
from statistics import median

from backend.market_data.historical_archive import HistoricalArchiveRepository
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
        offset = 0
        candle_count = 0
        first = last = None
        previous_epoch = None
        offsets: Counter[int] = Counter()
        rules: Counter[str] = Counter()
        spreads: list[int] = []
        volumes: list[int] = []
        real_volume_count = 0
        duplicate_count = 0
        invalid_ohlc_count = 0
        longer_interval_count = 0
        maximum_interval = None
        nominal_seconds = timeframe_seconds(identity.timeframe)

        while True:
            page = self._repository.get_candles(
                start_at=start,
                end_at=end,
                limit=self.PAGE_SIZE,
                offset=offset,
            )
            if not page:
                break
            for candle in page:
                candle_count += 1
                if first is None:
                    first = candle.event_time
                last = candle.event_time
                offsets[candle.broker_utc_offset_seconds] += 1
                rules[candle.conversion_rule_version] += 1
                spreads.append(candle.spread)
                volumes.append(candle.tick_volume)
                real_volume_count += candle.real_volume != 0
                invalid_ohlc_count += (
                    candle.high < max(candle.open, candle.close, candle.low)
                    or candle.low > min(candle.open, candle.close, candle.high)
                )
                current_epoch = candle.utc_time_epoch
                if previous_epoch is not None:
                    interval = current_epoch - previous_epoch
                    if interval == 0:
                        duplicate_count += 1
                    if interval > nominal_seconds:
                        longer_interval_count += 1
                    maximum_interval = (
                        interval if maximum_interval is None
                        else max(maximum_interval, interval)
                    )
                previous_epoch = current_epoch
            offset += len(page)
            if len(page) < self.PAGE_SIZE:
                break

        def distribution(values: list[int]) -> NumericDistribution | None:
            if not values:
                return None
            return NumericDistribution(
                minimum=min(values),
                median=float(median(values)),
                maximum=max(values),
            )

        return HistoricalArchiveDepthReport(
            account_login=identity.account_login,
            broker_server=identity.broker_server,
            terminal_build=identity.terminal_build,
            symbol=identity.symbol,
            timeframe=identity.timeframe,
            generated_at=datetime.now(timezone.utc),
            candle_count=candle_count,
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
            real_volume_nonzero_candle_count=real_volume_count,
            duplicate_timestamp_row_count=duplicate_count,
            invalid_ohlc_candle_count=invalid_ohlc_count,
            longer_observed_interval_count=longer_interval_count,
            maximum_observed_interval_seconds=maximum_interval,
            limitations=self.LIMITATIONS,
        )
