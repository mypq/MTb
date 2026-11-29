"""Print a read-only depth report for the approved historical UTC archive."""

from __future__ import annotations

import argparse
import json
from dataclasses import asdict
from pathlib import Path

from backend.market_data.historical_archive import (
    HistoricalArchiveIdentity,
    HistoricalArchiveRepository,
)
from backend.market_data.historical_depth import HistoricalArchiveDepthAuditor


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Audit historical UTC archive depth without modifying it."
    )
    parser.add_argument(
        "--database",
        type=Path,
        default=Path("data/gold_history_utc.sqlite3"),
    )
    parser.add_argument("--account-login", type=int, default=337260380)
    parser.add_argument("--broker-server", default="XMGlobal-MT5 9")
    parser.add_argument("--terminal-build", type=int, default=6316)
    parser.add_argument("--symbol", default="GOLD")
    parser.add_argument("--timeframe", default="M5")
    args = parser.parse_args()

    identity = HistoricalArchiveIdentity(
        account_login=args.account_login,
        broker_server=args.broker_server,
        terminal_build=args.terminal_build,
        symbol=args.symbol,
        timeframe=args.timeframe,
    )
    repository = HistoricalArchiveRepository(
        args.database,
        identity=identity,
    )
    report = HistoricalArchiveDepthAuditor(repository).audit()
    print(json.dumps(asdict(report), indent=2, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
