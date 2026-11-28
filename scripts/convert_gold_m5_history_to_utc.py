"""Convert the raw GOLD M5 archive into a separate UTC analysis database."""

from __future__ import annotations

import argparse
from pathlib import Path

from backend.mt5.historical_utc_converter import HistoricalUtcConverter


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--source",
        default="data/gold_history_raw.sqlite3",
        help="Immutable raw MT5 history database.",
    )
    parser.add_argument(
        "--output",
        default="data/gold_history_utc.sqlite3",
        help="Separate database for converted UTC candles.",
    )
    parser.add_argument("--batch-size", type=int, default=50_000)
    parser.add_argument("--max-batches", type=int)
    args = parser.parse_args()

    converter = HistoricalUtcConverter(
        Path(args.source),
        Path(args.output),
    )
    result = converter.convert(
        batch_size=args.batch_size,
        max_batches=args.max_batches,
    )
    for key, value in result.items():
        print(f"{key}: {value}")
    return 0 if result["completed"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
