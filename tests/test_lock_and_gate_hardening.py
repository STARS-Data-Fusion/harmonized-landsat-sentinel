import errno
import json
import os
import socket
import time
from unittest.mock import patch
import pytest

from harmonized_landsat_sentinel.HLS_CMR_query import _CrossProcessConcurrencyGate, _FileLock


def test_file_lock_strict_timeout_raises(tmp_path):
    lock_path = tmp_path / "sample.lock"
    excl_path = tmp_path / "sample.lock.excl"
    excl_path.write_text(json.dumps({"pid": os.getpid(), "host": "other-host", "ts": time.time()}))

    lock = _FileLock(str(lock_path), timeout_seconds=0.1, stale_seconds=3600.0, strict=True)
    with patch(
        "harmonized_landsat_sentinel.HLS_CMR_query.fcntl.flock",
        side_effect=OSError(errno.ENOLCK, "No locks available"),
    ):
        with pytest.raises(TimeoutError):
            with lock:
                pass


def test_file_lock_evicts_dead_local_pid_lock(tmp_path):
    lock_path = tmp_path / "dead.lock"
    excl_path = tmp_path / "dead.lock.excl"
    payload = {
        "pid": 99999999,
        "host": socket.gethostname(),
        "token": "old",
        "ts": time.time() - 10,
    }
    excl_path.write_text(json.dumps(payload))
    old_ts = time.time() - 10
    os.utime(excl_path, (old_ts, old_ts))

    lock = _FileLock(str(lock_path), timeout_seconds=0.5, stale_seconds=3600.0, strict=True)
    with patch(
        "harmonized_landsat_sentinel.HLS_CMR_query.fcntl.flock",
        side_effect=OSError(errno.ENOLCK, "No locks available"),
    ):
        with lock:
            assert excl_path.exists()
    assert not excl_path.exists()


def test_gate_does_not_remove_foreign_lease(tmp_path):
    slots_dir = tmp_path / ".cmr_slots"
    slots_dir.mkdir(parents=True)
    foreign_slot = slots_dir / "slot_000.lease"
    foreign_slot.write_text(
        json.dumps(
            {
                "pid": os.getpid(),
                "host": socket.gethostname(),
                "token": "foreign",
                "ts": time.time(),
            }
        )
    )

    gate = _CrossProcessConcurrencyGate(str(tmp_path), concurrency_quota=2, timeout_seconds=0.2)
    with gate:
        assert foreign_slot.exists()
