from threading import RLock
from types import SimpleNamespace

from backend.mt5.history_archive import RawHistoryArchive


def rate(timestamp):
    return {
        "time": timestamp,
        "open": 2000.0,
        "high": 2005.0,
        "low": 1995.0,
        "close": 2002.0,
        "tick_volume": 100,
        "spread": 20,
        "real_volume": 0,
    }


class FakeMT5:
    TIMEFRAME_M5 = 5

    def __init__(self, batches):
        self.batches = iter(batches)
        self.calls = []

    def account_info(self):
        return SimpleNamespace(login=123456, server="Test-Broker")

    def terminal_info(self):
        return SimpleNamespace(build=6316)

    def copy_rates_from_pos(self, symbol, timeframe, start_pos, count):
        self.calls.append((symbol, timeframe, start_pos, count))
        return next(self.batches)

    def last_error(self):
        return (1, "Success")


class FakeAdapter:
    def __init__(self, mt5):
        self._lock = RLock()
        self.mt5 = mt5

    def _require_connection(self):
        return self.mt5


def test_archive_keeps_raw_epoch_and_stops_at_requested_boundary(tmp_path):
    mt5 = FakeMT5([[rate(100), rate(200)]])
    archive = RawHistoryArchive(tmp_path / "raw.sqlite3")

    result = archive.download(
        FakeAdapter(mt5),
        symbol="GOLD",
        timeframe="M5",
        start_raw_epoch=150,
        batch_size=2,
        overlap=0,
    )

    assert result["completed"] is True
    assert result["total"] == 1
    assert result["oldest_raw_epoch"] == 200
    assert mt5.calls == [("GOLD", 5, 1, 2)]


def test_archive_resume_uses_saved_position_and_deduplicates_overlap(tmp_path):
    mt5 = FakeMT5([
        [rate(300), rate(400)],
        [rate(100), rate(300)],
    ])
    archive = RawHistoryArchive(tmp_path / "raw.sqlite3")
    adapter = FakeAdapter(mt5)

    first = archive.download(
        adapter, start_raw_epoch=50, batch_size=2, overlap=1, max_batches=1
    )
    assert first["completed"] is False
    assert first["total"] == 2

    second = archive.download(
        adapter, start_raw_epoch=50, batch_size=2, overlap=1, max_batches=1
    )
    assert second["total"] == 3
    assert mt5.calls == [
        ("GOLD", 5, 1, 2),
        ("GOLD", 5, 2, 2),
    ]


def test_completed_archive_is_idempotent(tmp_path):
    mt5 = FakeMT5([[rate(100), rate(200)]])
    archive = RawHistoryArchive(tmp_path / "raw.sqlite3")
    adapter = FakeAdapter(mt5)

    archive.download(adapter, start_raw_epoch=150, batch_size=2, overlap=0)
    result = archive.download(
        adapter, start_raw_epoch=150, batch_size=2, overlap=0
    )

    assert result["inserted"] == 0
    assert result["total"] == 1
    assert len(mt5.calls) == 1



def test_archive_fails_clearly_if_mt5_history_ends_before_boundary(tmp_path):
    import pytest

    from backend.mt5.history_archive import RawHistoryArchiveError

    mt5 = FakeMT5([[rate(300)]])
    archive = RawHistoryArchive(tmp_path / "raw.sqlite3")

    with pytest.raises(RawHistoryArchiveError, match="history ended before"):
        archive.download(
            FakeAdapter(mt5),
            start_raw_epoch=50,
            batch_size=2,
            overlap=0,
        )



def test_archive_resumes_from_last_committed_position_after_mt5_failure(tmp_path):
    import pytest

    from backend.mt5.history_archive import RawHistoryArchiveError

    first_mt5 = FakeMT5([[rate(300), rate(400)], None])
    archive = RawHistoryArchive(tmp_path / "raw.sqlite3")

    with pytest.raises(RawHistoryArchiveError, match="MT5 returned no result"):
        archive.download(
            FakeAdapter(first_mt5),
            start_raw_epoch=50,
            batch_size=2,
            overlap=1,
        )

    with archive._connect_db() as db:
        state = db.execute(
            "SELECT next_start_pos, completed FROM archive_state"
        ).fetchone()
        saved_count = db.execute(
            "SELECT COUNT(*) FROM raw_candles"
        ).fetchone()[0]

    assert state == (2, 0)
    assert saved_count == 2

    resumed_mt5 = FakeMT5([[rate(50), rate(300)]])
    result = archive.download(
        FakeAdapter(resumed_mt5),
        start_raw_epoch=50,
        batch_size=2,
        overlap=1,
    )

    assert result["completed"] is True
    assert result["total"] == 3
    assert resumed_mt5.calls == [("GOLD", 5, 2, 2)]



def test_partial_batch_write_rolls_back_candles_and_archive_checkpoint(tmp_path):
    import sqlite3

    mt5 = FakeMT5([[rate(300), rate(400)]])
    archive = RawHistoryArchive(tmp_path / "raw.sqlite3")

    # Force failure after candle inserts but before the checkpoint update.
    # The SQLite transaction must roll back both sides together.
    with archive._connect_db() as db:
        db.execute(
            """
            CREATE TRIGGER fail_archive_checkpoint
            BEFORE UPDATE OF next_start_pos ON archive_state
            WHEN NEW.next_start_pos > OLD.next_start_pos
            BEGIN
                SELECT RAISE(ABORT, 'simulated interruption before checkpoint');
            END;
            """
        )

    try:
        archive.download(
            FakeAdapter(mt5),
            start_raw_epoch=300,
            batch_size=2,
            overlap=0,
        )
    except sqlite3.IntegrityError as exc:
        assert "simulated interruption" in str(exc)
    else:
        raise AssertionError("simulated database interruption did not occur")

    with archive._connect_db() as db:
        saved_count = db.execute(
            "SELECT COUNT(*) FROM raw_candles"
        ).fetchone()[0]
        state = db.execute(
            "SELECT next_start_pos, completed FROM archive_state"
        ).fetchone()
        db.execute("DROP TRIGGER fail_archive_checkpoint")

    assert saved_count == 0
    assert state == (1, 0)

    # Retry the same batch: it must be written once and completed normally.
    resumed_mt5 = FakeMT5([[rate(300), rate(400)]])
    result = archive.download(
        FakeAdapter(resumed_mt5),
        start_raw_epoch=300,
        batch_size=2,
        overlap=0,
    )

    with archive._connect_db() as db:
        final_count = db.execute(
            "SELECT COUNT(*) FROM raw_candles"
        ).fetchone()[0]
        final_state = db.execute(
            "SELECT next_start_pos, completed FROM archive_state"
        ).fetchone()
        integrity = db.execute("PRAGMA integrity_check").fetchone()[0]

    assert result["completed"] is True
    assert result["inserted"] == 2
    assert final_count == 2
    assert final_state == (3, 1)
    assert integrity == "ok"
    assert resumed_mt5.calls == [("GOLD", 5, 1, 2)]

def test_empty_mt5_history_response_leaves_archive_incomplete(tmp_path):
    mt5 = FakeMT5([[]])
    archive = RawHistoryArchive(tmp_path / "raw.sqlite3")

    result = archive.download(
        FakeAdapter(mt5),
        start_raw_epoch=50,
        batch_size=2,
        overlap=0,
    )

    assert result["completed"] is False
    assert result["total"] == 0
    assert result["next_start_pos"] == 1
    assert mt5.calls == [("GOLD", 5, 1, 2)]



def test_changed_mt5_identity_starts_isolated_archive_instead_of_resuming(tmp_path):
    first_mt5 = FakeMT5([[rate(300), rate(400)]])
    archive = RawHistoryArchive(tmp_path / "raw.sqlite3")

    first = archive.download(
        FakeAdapter(first_mt5),
        start_raw_epoch=50,
        batch_size=2,
        overlap=1,
        max_batches=1,
    )
    assert first["completed"] is False
    assert first["next_start_pos"] == 2

    changed_mt5 = FakeMT5([[rate(50), rate(200)]])
    changed_mt5.account_info = lambda: SimpleNamespace(
        login=654321, server="Test-Broker"
    )

    changed = archive.download(
        FakeAdapter(changed_mt5),
        start_raw_epoch=50,
        batch_size=2,
        overlap=0,
    )

    assert changed["completed"] is True
    assert changed["total"] == 2
    assert changed_mt5.calls == [("GOLD", 5, 1, 2)]

    with archive._connect_db() as db:
        states = db.execute(
            """
            SELECT account_login, broker_server, symbol, timeframe,
                   next_start_pos, completed
            FROM archive_state
            ORDER BY account_login
            """
        ).fetchall()
        counts = db.execute(
            """
            SELECT account_login, COUNT(*)
            FROM raw_candles
            GROUP BY account_login
            ORDER BY account_login
            """
        ).fetchall()

    assert states == [
        (123456, "Test-Broker", "GOLD", "M5", 2, 0),
        (654321, "Test-Broker", "GOLD", "M5", 3, 1),
    ]
    assert counts == [(123456, 2), (654321, 2)]



def test_process_crash_during_batch_transaction_recovers_and_resumes(tmp_path):
    import subprocess
    import sys
    from pathlib import Path

    database_path = tmp_path / "crash-recovery.sqlite3"
    child_script = r"""
import os
import sys
from threading import RLock
from types import SimpleNamespace

from backend.mt5.history_archive import RawHistoryArchive


class CrashArchive(RawHistoryArchive):
    def _connect_db(self):
        connection = super()._connect_db()
        connection.create_function("crash_now", 0, lambda: os._exit(73))
        return connection


class Adapter:
    def __init__(self):
        self._lock = RLock()

    def _require_connection(self):
        return self


class MT5:
    TIMEFRAME_M5 = 5

    def account_info(self):
        return SimpleNamespace(login=123456, server="Test-Broker")

    def terminal_info(self):
        return SimpleNamespace(build=6316)

    def copy_rates_from_pos(self, symbol, timeframe, start_pos, count):
        return [
            {"time": 300, "open": 2000.0, "high": 2005.0,
             "low": 1995.0, "close": 2002.0, "tick_volume": 100,
             "spread": 20, "real_volume": 0},
            {"time": 400, "open": 2000.0, "high": 2005.0,
             "low": 1995.0, "close": 2002.0, "tick_volume": 100,
             "spread": 20, "real_volume": 0},
        ]

    def last_error(self):
        return (1, "Success")


archive = CrashArchive(sys.argv[1])
with archive._connect_db() as db:
    db.execute('''
        CREATE TRIGGER crash_before_checkpoint
        BEFORE UPDATE OF next_start_pos ON archive_state
        WHEN NEW.next_start_pos > OLD.next_start_pos
        BEGIN
            SELECT crash_now();
        END;
    ''')

adapter = Adapter()
adapter._require_connection = lambda: MT5()
archive.download(
    adapter, start_raw_epoch=300, batch_size=2, overlap=0
)
raise SystemExit("The simulated process crash did not occur.")
"""

    completed_child = subprocess.run(
        [sys.executable, "-c", child_script, str(database_path)],
        cwd=Path.cwd(),
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed_child.returncode == 73, (
        completed_child.stdout + completed_child.stderr
    )

    # Reopening the database after an abrupt process exit must recover the
    # uncommitted batch and leave the previously committed initial checkpoint.
    archive = RawHistoryArchive(database_path)
    with archive._connect_db() as db:
        saved_count = db.execute(
            "SELECT COUNT(*) FROM raw_candles"
        ).fetchone()[0]
        state = db.execute(
            "SELECT next_start_pos, completed FROM archive_state"
        ).fetchone()
        integrity = db.execute("PRAGMA integrity_check").fetchone()[0]
        db.execute("DROP TRIGGER crash_before_checkpoint")

    assert saved_count == 0
    assert state == (1, 0)
    assert integrity == "ok"

    resumed_mt5 = FakeMT5([[rate(300), rate(400)]])
    result = archive.download(
        FakeAdapter(resumed_mt5),
        start_raw_epoch=300,
        batch_size=2,
        overlap=0,
    )

    with archive._connect_db() as db:
        final_rows = db.execute(
            "SELECT raw_time_epoch FROM raw_candles ORDER BY raw_time_epoch"
        ).fetchall()
        final_state = db.execute(
            "SELECT next_start_pos, completed FROM archive_state"
        ).fetchone()
        final_integrity = db.execute("PRAGMA integrity_check").fetchone()[0]

    assert result["completed"] is True
    assert result["inserted"] == 2
    assert final_rows == [(300,), (400,)]
    assert final_state == (3, 1)
    assert final_integrity == "ok"
    assert resumed_mt5.calls == [("GOLD", 5, 1, 2)]


def test_archive_resumes_after_temporary_empty_response_between_batches(tmp_path):
    first_mt5 = FakeMT5([
        [rate(300), rate(400)],
        [],
    ])
    archive = RawHistoryArchive(tmp_path / "raw.sqlite3")

    interrupted = archive.download(
        FakeAdapter(first_mt5),
        start_raw_epoch=50,
        batch_size=2,
        overlap=1,
    )

    assert interrupted["completed"] is False
    assert interrupted["total"] == 2
    assert interrupted["next_start_pos"] == 2
    assert first_mt5.calls == [
        ("GOLD", 5, 1, 2),
        ("GOLD", 5, 2, 2),
    ]

    resumed_mt5 = FakeMT5([[rate(50), rate(300)]])
    resumed = archive.download(
        FakeAdapter(resumed_mt5),
        start_raw_epoch=50,
        batch_size=2,
        overlap=1,
    )

    with archive._connect_db() as db:
        saved_times = db.execute(
            "SELECT raw_time_epoch FROM raw_candles ORDER BY raw_time_epoch"
        ).fetchall()
        state = db.execute(
            "SELECT next_start_pos, completed FROM archive_state"
        ).fetchone()
        integrity = db.execute("PRAGMA integrity_check").fetchone()[0]

    assert resumed["completed"] is True
    assert resumed["total"] == 3
    assert saved_times == [(50,), (300,), (400,)]
    assert state == (3, 1)
    assert integrity == "ok"
    assert resumed_mt5.calls == [("GOLD", 5, 2, 2)]


def test_archive_stops_if_mt5_identity_changes_between_batches(tmp_path):
    import pytest

    from backend.mt5.history_archive import RawHistoryArchiveError

    class IdentityChangingMT5(FakeMT5):
        def __init__(self):
            super().__init__([[rate(300), rate(400)]])
            self.login = 123456

        def account_info(self):
            return SimpleNamespace(login=self.login, server="Test-Broker")

        def copy_rates_from_pos(self, symbol, timeframe, start_pos, count):
            result = super().copy_rates_from_pos(
                symbol, timeframe, start_pos, count
            )
            self.login = 654321
            return result

    mt5 = IdentityChangingMT5()
    archive = RawHistoryArchive(tmp_path / "raw.sqlite3")

    with pytest.raises(
        RawHistoryArchiveError, match="broker identity changed"
    ):
        archive.download(
            FakeAdapter(mt5),
            start_raw_epoch=50,
            batch_size=2,
            overlap=1,
        )

    with archive._connect_db() as db:
        saved = db.execute(
            "SELECT account_login, raw_time_epoch FROM raw_candles "
            "ORDER BY raw_time_epoch"
        ).fetchall()
        state = db.execute(
            "SELECT account_login, next_start_pos, completed "
            "FROM archive_state"
        ).fetchall()
        integrity = db.execute("PRAGMA integrity_check").fetchone()[0]

    assert saved == [(123456, 300), (123456, 400)]
    assert state == [(123456, 2, 0)]
    assert integrity == "ok"
    assert mt5.calls == [("GOLD", 5, 1, 2)]


def test_invalid_or_unordered_mt5_candles_are_rejected_without_writes(tmp_path):
    import pytest

    from backend.mt5.history_archive import RawHistoryArchiveError

    invalid_timestamp = rate(300)
    invalid_timestamp["time"] = 0

    invalid_ohlc = rate(400)
    invalid_ohlc["high"] = 1990.0

    negative_volume = rate(400)
    negative_volume["tick_volume"] = -1

    cases = [
        ([rate(300), invalid_timestamp], "raw candle validation failed"),
        ([rate(300), invalid_ohlc], "raw candle validation failed"),
        ([rate(300), negative_volume], "raw candle validation failed"),
        ([rate(400), rate(300)], "duplicated or unordered"),
        ([rate(300), rate(300)], "duplicated or unordered"),
    ]

    for index, (rates, message) in enumerate(cases):
        archive = RawHistoryArchive(tmp_path / f"invalid-{index}.sqlite3")
        mt5 = FakeMT5([rates])

        with pytest.raises(RawHistoryArchiveError, match=message):
            archive.download(
                FakeAdapter(mt5),
                start_raw_epoch=50,
                batch_size=2,
                overlap=0,
            )

        with archive._connect_db() as db:
            saved_count = db.execute(
                "SELECT COUNT(*) FROM raw_candles"
            ).fetchone()[0]
            state = db.execute(
                "SELECT next_start_pos, completed FROM archive_state"
            ).fetchone()
            integrity = db.execute("PRAGMA integrity_check").fetchone()[0]

        assert saved_count == 0
        assert state == (1, 0)
        assert integrity == "ok"



def test_archive_resumes_after_connection_exception_between_batches(tmp_path):
    import pytest

    from backend.mt5.history_archive import RawHistoryArchiveError

    class DisconnectingMT5(FakeMT5):
        def copy_rates_from_pos(self, symbol, timeframe, start_pos, count):
            if len(self.calls) == 1:
                self.calls.append((symbol, timeframe, start_pos, count))
                raise ConnectionError("simulated MT5 disconnect")
            return super().copy_rates_from_pos(
                symbol, timeframe, start_pos, count
            )

    mt5 = DisconnectingMT5([[rate(300), rate(400)]])
    archive = RawHistoryArchive(tmp_path / "raw.sqlite3")

    with pytest.raises(
        RawHistoryArchiveError, match="raw history request failed"
    ):
        archive.download(
            FakeAdapter(mt5),
            start_raw_epoch=50,
            batch_size=2,
            overlap=1,
        )

    with archive._connect_db() as db:
        saved_times = db.execute(
            "SELECT raw_time_epoch FROM raw_candles ORDER BY raw_time_epoch"
        ).fetchall()
        state = db.execute(
            "SELECT next_start_pos, completed FROM archive_state"
        ).fetchone()
        integrity = db.execute("PRAGMA integrity_check").fetchone()[0]

    assert saved_times == [(300,), (400,)]
    assert state == (2, 0)
    assert integrity == "ok"
    assert mt5.calls == [
        ("GOLD", 5, 1, 2),
        ("GOLD", 5, 2, 2),
    ]

    resumed_mt5 = FakeMT5([[rate(50), rate(300)]])
    resumed = archive.download(
        FakeAdapter(resumed_mt5),
        start_raw_epoch=50,
        batch_size=2,
        overlap=1,
    )

    with archive._connect_db() as db:
        final_times = db.execute(
            "SELECT raw_time_epoch FROM raw_candles ORDER BY raw_time_epoch"
        ).fetchall()
        final_state = db.execute(
            "SELECT next_start_pos, completed FROM archive_state"
        ).fetchone()
        final_integrity = db.execute("PRAGMA integrity_check").fetchone()[0]

    assert resumed["completed"] is True
    assert resumed["total"] == 3
    assert final_times == [(50,), (300,), (400,)]
    assert final_state == (3, 1)
    assert final_integrity == "ok"
    assert resumed_mt5.calls == [("GOLD", 5, 2, 2)]



def test_archive_resumes_when_adapter_disconnects_before_next_batch(tmp_path):
    import pytest

    from backend.mt5.history_archive import RawHistoryArchiveError

    class DisconnectingAdapter(FakeAdapter):
        def __init__(self, mt5):
            super().__init__(mt5)
            self.connection_checks = 0

        def _require_connection(self):
            self.connection_checks += 1
            if self.connection_checks == 3:
                raise ConnectionError("simulated adapter disconnect")
            return self.mt5

    mt5 = FakeMT5([[rate(300), rate(400)]])
    adapter = DisconnectingAdapter(mt5)
    archive = RawHistoryArchive(tmp_path / "raw.sqlite3")

    with pytest.raises(
        RawHistoryArchiveError, match="raw history request failed"
    ):
        archive.download(
            adapter,
            start_raw_epoch=50,
            batch_size=2,
            overlap=1,
        )

    with archive._connect_db() as db:
        saved_times = db.execute(
            "SELECT raw_time_epoch FROM raw_candles ORDER BY raw_time_epoch"
        ).fetchall()
        state = db.execute(
            "SELECT next_start_pos, completed FROM archive_state"
        ).fetchone()
        integrity = db.execute("PRAGMA integrity_check").fetchone()[0]

    assert saved_times == [(300,), (400,)]
    assert state == (2, 0)
    assert integrity == "ok"
    assert mt5.calls == [("GOLD", 5, 1, 2)]

    resumed_mt5 = FakeMT5([[rate(50), rate(300)]])
    resumed = archive.download(
        FakeAdapter(resumed_mt5),
        start_raw_epoch=50,
        batch_size=2,
        overlap=1,
    )

    with archive._connect_db() as db:
        final_times = db.execute(
            "SELECT raw_time_epoch FROM raw_candles ORDER BY raw_time_epoch"
        ).fetchall()
        final_state = db.execute(
            "SELECT next_start_pos, completed FROM archive_state"
        ).fetchone()
        final_integrity = db.execute("PRAGMA integrity_check").fetchone()[0]

    assert resumed["completed"] is True
    assert resumed["total"] == 3
    assert final_times == [(50,), (300,), (400,)]
    assert final_state == (3, 1)
    assert final_integrity == "ok"
    assert resumed_mt5.calls == [("GOLD", 5, 2, 2)]



def test_archive_stops_if_broker_server_or_terminal_build_changes_between_batches(
    tmp_path,
):
    import pytest

    from backend.mt5.history_archive import RawHistoryArchiveError

    @pytest.mark.parametrize(
        ("changed_field", "expected_server", "expected_build"),
        [
            ("server", "Different-Broker", 6316),
            ("build", "Test-Broker", 7000),
        ],
    )
    def run_case(changed_field, expected_server, expected_build, case_path):
        class IdentityChangingMT5(FakeMT5):
            def __init__(self):
                super().__init__([[rate(300), rate(400)]])
                self.server = "Test-Broker"
                self.build = 6316

            def account_info(self):
                return SimpleNamespace(login=123456, server=self.server)

            def terminal_info(self):
                return SimpleNamespace(build=self.build)

            def copy_rates_from_pos(self, symbol, timeframe, start_pos, count):
                result = super().copy_rates_from_pos(
                    symbol, timeframe, start_pos, count
                )
                if changed_field == "server":
                    self.server = expected_server
                else:
                    self.build = expected_build
                return result

        mt5 = IdentityChangingMT5()
        archive = RawHistoryArchive(case_path)

        with pytest.raises(
            RawHistoryArchiveError, match="broker identity changed"
        ):
            archive.download(
                FakeAdapter(mt5),
                start_raw_epoch=50,
                batch_size=2,
                overlap=1,
            )

        with archive._connect_db() as db:
            saved = db.execute(
                "SELECT account_login, broker_server, terminal_build, raw_time_epoch "
                "FROM raw_candles ORDER BY raw_time_epoch"
            ).fetchall()
            state = db.execute(
                "SELECT account_login, broker_server, terminal_build, "
                "next_start_pos, completed FROM archive_state"
            ).fetchall()
            integrity = db.execute("PRAGMA integrity_check").fetchone()[0]

        assert saved == [
            (123456, "Test-Broker", 6316, 300),
            (123456, "Test-Broker", 6316, 400),
        ]
        assert state == [(123456, "Test-Broker", 6316, 2, 0)]
        assert integrity == "ok"
        assert mt5.calls == [("GOLD", 5, 1, 2)]

    run_case(
        "server", "Different-Broker", 6316,
        tmp_path / "server-change.sqlite3",
    )
    run_case(
        "build", "Test-Broker", 7000,
        tmp_path / "build-change.sqlite3",
    )



def test_invalid_archive_arguments_are_rejected_before_mt5_or_database_writes(
    tmp_path,
):
    import pytest

    invalid_cases = [
        ({"start_raw_epoch": 0}, "start_raw_epoch"),
        ({"start_raw_epoch": True}, "start_raw_epoch"),
        ({"batch_size": 0}, "batch_size"),
        ({"batch_size": 50_001}, "batch_size"),
        ({"batch_size": True}, "batch_size"),
        ({"batch_size": 2, "overlap": -1}, "overlap"),
        ({"batch_size": 2, "overlap": 2}, "overlap"),
        ({"batch_size": 2, "overlap": True}, "overlap"),
        ({"max_batches": 0}, "max_batches"),
        ({"max_batches": True}, "max_batches"),
    ]

    for index, (arguments, message) in enumerate(invalid_cases):
        mt5 = FakeMT5([])
        archive = RawHistoryArchive(tmp_path / f"invalid-args-{index}.sqlite3")

        download_arguments = {
            "start_raw_epoch": 50,
            "batch_size": 2,
            "overlap": 0,
        }
        download_arguments.update(arguments)

        with pytest.raises(ValueError, match=message):
            archive.download(FakeAdapter(mt5), **download_arguments)

        with archive._connect_db() as db:
            state_count = db.execute(
                "SELECT COUNT(*) FROM archive_state"
            ).fetchone()[0]
            candle_count = db.execute(
                "SELECT COUNT(*) FROM raw_candles"
            ).fetchone()[0]
            integrity = db.execute("PRAGMA integrity_check").fetchone()[0]

        assert mt5.calls == []
        assert state_count == 0
        assert candle_count == 0
        assert integrity == "ok"



def test_archive_rejects_different_start_epoch_without_mutating_existing_state(
    tmp_path,
):
    import pytest

    from backend.mt5.history_archive import RawHistoryArchiveError

    archive = RawHistoryArchive(tmp_path / "different-start.sqlite3")
    first_mt5 = FakeMT5([[rate(300), rate(400)]])
    first = archive.download(
        FakeAdapter(first_mt5),
        start_raw_epoch=50,
        batch_size=2,
        overlap=1,
        max_batches=1,
    )
    assert first["completed"] is False

    changed_mt5 = FakeMT5([[rate(50), rate(300)]])
    with pytest.raises(
        RawHistoryArchiveError, match="different start epoch"
    ):
        archive.download(
            FakeAdapter(changed_mt5),
            start_raw_epoch=100,
            batch_size=2,
            overlap=1,
        )

    with archive._connect_db() as db:
        state = db.execute(
            "SELECT start_raw_epoch, next_start_pos, completed "
            "FROM archive_state"
        ).fetchone()
        saved_times = db.execute(
            "SELECT raw_time_epoch FROM raw_candles ORDER BY raw_time_epoch"
        ).fetchall()
        integrity = db.execute("PRAGMA integrity_check").fetchone()[0]

    assert state == (50, 2, 0)
    assert saved_times == [(300,), (400,)]
    assert changed_mt5.calls == []
    assert integrity == "ok"


def test_short_mt5_batch_is_committed_before_incomplete_history_error_and_resumes(
    tmp_path,
):
    import pytest

    from backend.mt5.history_archive import RawHistoryArchiveError

    archive = RawHistoryArchive(tmp_path / "short-batch.sqlite3")
    short_mt5 = FakeMT5([[rate(300)]])

    with pytest.raises(
        RawHistoryArchiveError, match="history ended before"
    ):
        archive.download(
            FakeAdapter(short_mt5),
            start_raw_epoch=50,
            batch_size=2,
            overlap=1,
        )

    with archive._connect_db() as db:
        saved_times = db.execute(
            "SELECT raw_time_epoch FROM raw_candles ORDER BY raw_time_epoch"
        ).fetchall()
        state = db.execute(
            "SELECT next_start_pos, completed FROM archive_state"
        ).fetchone()
        integrity = db.execute("PRAGMA integrity_check").fetchone()[0]

    assert saved_times == [(300,)]
    assert state == (2, 0)
    assert integrity == "ok"

    resumed_mt5 = FakeMT5([[rate(50), rate(300)]])
    resumed = archive.download(
        FakeAdapter(resumed_mt5),
        start_raw_epoch=50,
        batch_size=2,
        overlap=1,
    )

    with archive._connect_db() as db:
        final_times = db.execute(
            "SELECT raw_time_epoch FROM raw_candles ORDER BY raw_time_epoch"
        ).fetchall()
        final_state = db.execute(
            "SELECT next_start_pos, completed FROM archive_state"
        ).fetchone()

    assert resumed["completed"] is True
    assert resumed["total"] == 2
    assert final_times == [(50,), (300,)]
    assert final_state == (3, 1)
    assert resumed_mt5.calls == [("GOLD", 5, 2, 2)]


def test_missing_mt5_account_or_terminal_identity_fails_before_archive_creation(
    tmp_path,
):
    import pytest

    from backend.mt5.history_archive import RawHistoryArchiveError

    for index, missing in enumerate(("account", "terminal")):
        mt5 = FakeMT5([])
        if missing == "account":
            mt5.account_info = lambda: None
        else:
            mt5.terminal_info = lambda: None

        archive = RawHistoryArchive(tmp_path / f"missing-{missing}.sqlite3")
        with pytest.raises(
            RawHistoryArchiveError, match="identity is unavailable"
        ):
            archive.download(
                FakeAdapter(mt5),
                start_raw_epoch=50,
                batch_size=2,
                overlap=0,
            )

        with archive._connect_db() as db:
            state_count = db.execute(
                "SELECT COUNT(*) FROM archive_state"
            ).fetchone()[0]
            candle_count = db.execute(
                "SELECT COUNT(*) FROM raw_candles"
            ).fetchone()[0]
            integrity = db.execute("PRAGMA integrity_check").fetchone()[0]

        assert state_count == 0
        assert candle_count == 0
        assert mt5.calls == []
        assert integrity == "ok"


def test_invalid_mt5_identity_values_are_rejected_without_archive_state(
    tmp_path,
):
    import pytest

    from backend.mt5.history_archive import RawHistoryArchiveError

    cases = [
        (0, "Test-Broker", 6316),
        (123456, "   ", 6316),
        (123456, "Test-Broker", 0),
    ]

    for index, (login, server, build) in enumerate(cases):
        mt5 = FakeMT5([])
        mt5.account_info = lambda login=login, server=server: SimpleNamespace(
            login=login, server=server
        )
        mt5.terminal_info = lambda build=build: SimpleNamespace(build=build)
        archive = RawHistoryArchive(tmp_path / f"invalid-identity-{index}.sqlite3")

        with pytest.raises(
            RawHistoryArchiveError, match="identity is invalid"
        ):
            archive.download(
                FakeAdapter(mt5),
                start_raw_epoch=50,
                batch_size=2,
                overlap=0,
            )

        with archive._connect_db() as db:
            state_count = db.execute(
                "SELECT COUNT(*) FROM archive_state"
            ).fetchone()[0]
            candle_count = db.execute(
                "SELECT COUNT(*) FROM raw_candles"
            ).fetchone()[0]
            integrity = db.execute("PRAGMA integrity_check").fetchone()[0]

        assert state_count == 0
        assert candle_count == 0
        assert mt5.calls == []
        assert integrity == "ok"


def test_symbol_and_timeframe_are_normalized_before_mt5_request(tmp_path):
    mt5 = FakeMT5([[rate(100), rate(200)]])
    archive = RawHistoryArchive(tmp_path / "normalization.sqlite3")

    result = archive.download(
        FakeAdapter(mt5),
        symbol=" GOLD ",
        timeframe="m5",
        start_raw_epoch=150,
        batch_size=2,
        overlap=0,
    )

    assert result["completed"] is True
    assert result["total"] == 1
    assert mt5.calls == [("GOLD", 5, 1, 2)]

    with archive._connect_db() as db:
        identity = db.execute(
            "SELECT symbol, timeframe FROM archive_state"
        ).fetchone()

    assert identity == ("GOLD", "M5")


def test_two_account_identities_keep_same_timestamp_candles_separate(tmp_path):
    class AccountMT5(FakeMT5):
        def __init__(self, login):
            super().__init__([[rate(100), rate(200)]])
            self.login = login

        def account_info(self):
            return SimpleNamespace(login=self.login, server="XMGlobal-MT5 9")

    archive = RawHistoryArchive(tmp_path / "shared-accounts.sqlite3")

    demo = archive.download(
        FakeAdapter(AccountMT5(111111)),
        start_raw_epoch=150,
        batch_size=2,
        overlap=0,
    )
    live = archive.download(
        FakeAdapter(AccountMT5(222222)),
        start_raw_epoch=150,
        batch_size=2,
        overlap=0,
    )

    with archive._connect_db() as db:
        candles = db.execute(
            """
            SELECT account_login, broker_server, terminal_build,
                   symbol, timeframe, raw_time_epoch, COUNT(*)
            FROM raw_candles
            GROUP BY account_login, broker_server, terminal_build,
                     symbol, timeframe, raw_time_epoch
            ORDER BY account_login, raw_time_epoch
            """
        ).fetchall()
        states = db.execute(
            """
            SELECT account_login, completed
            FROM archive_state
            ORDER BY account_login
            """
        ).fetchall()
        integrity = db.execute("PRAGMA integrity_check").fetchone()[0]

    assert demo["completed"] is True
    assert live["completed"] is True
    assert demo["total"] == live["total"] == 1
    assert candles == [
        (111111, "XMGlobal-MT5 9", 6316, "GOLD", "M5", 200, 1),
        (222222, "XMGlobal-MT5 9", 6316, "GOLD", "M5", 200, 1),
    ]
    assert states == [(111111, 1), (222222, 1)]
    assert integrity == "ok"

class FakeOffsetRegistry:
    def __init__(self, records=None, error=None):
        self.records = records
        self.error = error
        self.calls = []

    def for_broker_times(self, identity, raw_timestamps):
        self.calls.append((identity, tuple(raw_timestamps)))
        if self.error is not None:
            raise self.error
        return tuple(
            self.records.get(timestamp)
            for timestamp in raw_timestamps
        )


def offset_record(sequence, offset):
    return SimpleNamespace(
        record_sequence=sequence,
        offset_seconds=offset,
        event_type="CONFIRMATION",
        evidence_sample_count=3,
        evidence_samples=(1, 2, 3),
        ntp_evidence={"verified": True, "sample_count": 3},
    )


def read_batch_audit(database_path):
    import sqlite3

    with sqlite3.connect(database_path) as db:
        return db.execute(
            """
            SELECT batch_start_pos, candle_count, covered_count,
                   unresolved_count, status, offset_seconds_json,
                   registry_sequences_json
            FROM archive_batch_offset_audit
            ORDER BY batch_start_pos
            """
        ).fetchall()


def test_archive_audits_batch_with_complete_registry_coverage(tmp_path):
    database = tmp_path / "raw.sqlite3"
    mt5 = FakeMT5([[rate(100), rate(200)]])
    registry = FakeOffsetRegistry({
        100: offset_record(7, 7200),
        200: offset_record(7, 7200),
    })
    archive = RawHistoryArchive(database, offset_registry=registry)

    result = archive.download(
        FakeAdapter(mt5), start_raw_epoch=150, batch_size=2, overlap=0
    )

    assert result["completed"] is True
    assert registry.calls == [
        ((123456, "Test-Broker", "GOLD", 6316), (100, 200))
    ]
    assert read_batch_audit(database) == [
        (1, 2, 2, 0, "COVERED", '{"7200":2}', '[7]')
    ]


def test_archive_keeps_raw_batch_and_audits_partial_registry_coverage(tmp_path):
    database = tmp_path / "raw.sqlite3"
    mt5 = FakeMT5([[rate(100), rate(200)]])
    registry = FakeOffsetRegistry({
        100: offset_record(8, 7200),
    })
    archive = RawHistoryArchive(database, offset_registry=registry)

    result = archive.download(
        FakeAdapter(mt5), start_raw_epoch=150, batch_size=2, overlap=0
    )

    assert result["total"] == 1
    assert read_batch_audit(database) == [
        (1, 2, 1, 1, "PARTIAL", '{"7200":1}', '[8]')
    ]


def test_archive_keeps_raw_batch_and_audits_uncovered_registry_window(tmp_path):
    database = tmp_path / "raw.sqlite3"
    mt5 = FakeMT5([[rate(100), rate(200)]])
    registry = FakeOffsetRegistry({})
    archive = RawHistoryArchive(database, offset_registry=registry)

    archive.download(
        FakeAdapter(mt5), start_raw_epoch=150, batch_size=2, overlap=0
    )

    assert read_batch_audit(database) == [
        (1, 2, 0, 2, "UNRESOLVED", '{}', '[]')
    ]


def test_archive_keeps_raw_batch_and_audits_conflicting_registry_evidence(tmp_path):
    from backend.market_data.broker_offset_registry import (
        BrokerOffsetRegistryError,
    )

    database = tmp_path / "raw.sqlite3"
    mt5 = FakeMT5([[rate(100), rate(200)]])
    registry = FakeOffsetRegistry(
        error=BrokerOffsetRegistryError("Conflicting historical offset evidence.")
    )
    archive = RawHistoryArchive(database, offset_registry=registry)

    result = archive.download(
        FakeAdapter(mt5), start_raw_epoch=150, batch_size=2, overlap=0
    )

    assert result["total"] == 1
    assert read_batch_audit(database) == [
        (1, 2, 0, 2, "CONFLICT", '{}', '[]')
    ]


def test_archive_audit_and_checkpoint_commit_atomically(tmp_path):
    import sqlite3
    import pytest

    database = tmp_path / "raw.sqlite3"
    mt5 = FakeMT5([[rate(300), rate(400)]])
    registry = FakeOffsetRegistry({
        300: offset_record(9, 7200),
        400: offset_record(9, 7200),
    })
    archive = RawHistoryArchive(database, offset_registry=registry)

    with archive._connect_db() as db:
        db.execute(
            """
            CREATE TRIGGER fail_archive_checkpoint
            BEFORE UPDATE OF next_start_pos ON archive_state
            BEGIN
                SELECT RAISE(ABORT, 'forced checkpoint failure');
            END;
            """
        )

    with pytest.raises(sqlite3.IntegrityError, match="forced checkpoint failure"):
        archive.download(
            FakeAdapter(mt5), start_raw_epoch=50, batch_size=2,
            overlap=1, max_batches=1,
        )

    with archive._connect_db() as db:
        assert db.execute("SELECT COUNT(*) FROM raw_candles").fetchone()[0] == 0
        assert db.execute(
            "SELECT COUNT(*) FROM archive_batch_offset_audit"
        ).fetchone()[0] == 0
        assert db.execute(
            "SELECT next_start_pos FROM archive_state"
        ).fetchone()[0] == 1




def test_existing_archive_audit_is_read_only_and_preserves_each_run(tmp_path):
    database = tmp_path / "existing-raw.sqlite3"
    mt5 = FakeMT5([[rate(100), rate(200), rate(300)]])
    archive = RawHistoryArchive(database)
    downloaded = archive.download(
        FakeAdapter(mt5),
        start_raw_epoch=100,
        batch_size=3,
        overlap=0,
    )
    assert downloaded["completed"] is True

    with archive._connect_db() as db:
        before = db.execute(
            """
            SELECT account_login, broker_server, terminal_build, symbol,
                   timeframe, raw_time_epoch, open, high, low, close,
                   tick_volume, spread, real_volume, fetched_at_utc
            FROM raw_candles ORDER BY raw_time_epoch
            """
        ).fetchall()

    registry = FakeOffsetRegistry({
        100: offset_record(21, 7200),
        200: offset_record(21, 7200),
    })
    archive.offset_registry = registry
    first = archive.audit_existing_batches(batch_size=2)
    second = archive.audit_existing_batches(batch_size=2)

    with archive._connect_db() as db:
        after = db.execute(
            """
            SELECT account_login, broker_server, terminal_build, symbol,
                   timeframe, raw_time_epoch, open, high, low, close,
                   tick_volume, spread, real_volume, fetched_at_utc
            FROM raw_candles ORDER BY raw_time_epoch
            """
        ).fetchall()
        audits = db.execute(
            """
            SELECT audit_run_id, batch_index, candle_count, covered_count,
                   unresolved_count, status
            FROM archive_existing_batch_offset_audit
            ORDER BY audit_run_id, batch_index
            """
        ).fetchall()
        integrity = db.execute("PRAGMA integrity_check").fetchone()[0]

    assert first["batches"] == 2
    assert first["candles"] == 3
    assert first["covered"] == 2
    assert first["unresolved"] == 1
    assert second["batches"] == 2
    assert first["audit_run_id"] != second["audit_run_id"]
    assert before == after
    assert len(audits) == 4
    assert {row[0] for row in audits} == {
        first["audit_run_id"], second["audit_run_id"]
    }
    assert integrity == "ok"
