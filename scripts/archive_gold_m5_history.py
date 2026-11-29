"""Download GOLD M5 candles into the separate raw-history SQLite archive."""

from __future__ import annotations

import argparse
from pathlib import Path

from backend.config import get_settings
from backend.market_data.broker_offset_registry import BrokerOffsetRegistry
from backend.mt5 import MT5Adapter, MT5ConnectionState
from backend.mt5.history_archive import RawHistoryArchive


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--symbol", default="GOLD")
    parser.add_argument("--timeframe", default="M5")
    parser.add_argument("--database", default="data/gold_history_raw.sqlite3")
    parser.add_argument("--offset-registry", default="data/broker_offsets.jsonl")
    parser.add_argument("--start-raw-epoch", type=int, default=1_577_844_000)
    parser.add_argument("--batch-size", type=int, default=50_000)
    parser.add_argument("--overlap", type=int, default=500)
    parser.add_argument("--max-batches", type=int)
    parser.add_argument(
        "--audit-existing",
        action="store_true",
        help="Read-only audit of already archived candles against BrokerOffsetRegistry.",
    )
    parser.add_argument("--audit-batch-size", type=int, default=50_000)
    args = parser.parse_args()

    registry = BrokerOffsetRegistry(Path(args.offset_registry))
    archive = RawHistoryArchive(
        Path(args.database),
        offset_registry=registry,
    )
    if args.audit_existing:
        result = archive.audit_existing_batches(
            batch_size=args.audit_batch_size,
            symbol=args.symbol,
            timeframe=args.timeframe,
        )
        for key, value in result.items():
            print(f"{key}: {value}")
        return 0

    adapter = MT5Adapter(settings=get_settings())
    try:
        status = adapter.connect()
        if status.state != MT5ConnectionState.CONNECTED:
            raise RuntimeError(f"MT5 connection failed: {status.message}")
        result = archive.download(
            adapter,
            symbol=args.symbol,
            timeframe=args.timeframe,
            start_raw_epoch=args.start_raw_epoch,
            batch_size=args.batch_size,
            overlap=args.overlap,
            max_batches=args.max_batches,
        )
        for key, value in result.items():
            print(f"{key}: {value}")
        return 0 if result["completed"] else 2
    finally:
        adapter.shutdown()


if __name__ == "__main__":
    raise SystemExit(main())
