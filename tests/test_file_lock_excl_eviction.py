"""Regression tests for _FileLock._acquire_excl_lock stale-lock eviction.

A process checks the age of <lock>.excl, decides it is stale, and removes it. If
another process has replaced the file with a fresh lock in between, a plain remove
deletes the live lock and lets two holders in. These tests force that interleaving.

The _FileLock source is loaded from HLS_CMR_query.py by AST so this file needs only
the standard library (importing the package pulls in GDAL-backed dependencies).
"""

import ast
import errno
import json
import logging
import os
import random
import socket
import time
import types
from pathlib import Path

import pytest

_SRC = Path(__file__).resolve().parents[1] / "harmonized_landsat_sentinel" / "HLS_CMR_query.py"


def _load_file_lock():
    src = _SRC.read_text(encoding="utf-8")
    tree = ast.parse(src)
    parts = []
    for node in tree.body:
        if isinstance(node, ast.ClassDef) and node.name == "_FileLock":
            parts.append(ast.get_source_segment(src, node))
        if isinstance(node, ast.Assign) and any(
            getattr(t, "id", "") == "_FLOCK_UNSUPPORTED_ERRNOS" for t in node.targets
        ):
            parts.append(ast.get_source_segment(src, node))
    ns = {
        "errno": errno,
        "json": json,
        "logging": logging,
        "os": os,
        "random": random,
        "socket": socket,
        "time": time,
        "Optional": __import__("typing").Optional,
        "fcntl": None,
        "logger": logging.getLogger("hls-test"),
        "DEFAULT_LOCK_TIMEOUT_SECONDS": 60.0,
        "DEFAULT_STALE_LOCK_SECONDS": 180.0,
    }
    exec("\n\n".join(parts), ns)
    return ns["_FileLock"], ns


FileLock, NS = _load_file_lock()
STALE = 180.0


def _age(path, seconds):
    t = time.time() - seconds
    os.utime(path, (t, t))


def test_stale_excl_lock_is_still_evicted(tmp_path):
    lock = FileLock(str(tmp_path / "cache.lock"), timeout_seconds=1.0, stale_seconds=STALE)
    excl = str(tmp_path / "cache.lock.excl")
    with open(excl, "w") as f:
        f.write("stale")
    _age(excl, 3600)

    assert lock._acquire_excl_lock(excl, time.monotonic() + 2.0) is True
    assert os.path.exists(excl)
    assert time.time() - os.path.getmtime(excl) < STALE


def test_fresh_lock_taken_after_age_check_is_not_deleted(tmp_path):
    lock = FileLock(str(tmp_path / "cache.lock"), timeout_seconds=1.0, stale_seconds=STALE)
    excl = str(tmp_path / "cache.lock.excl")
    with open(excl, "w") as f:
        f.write("stale")
    _age(excl, 3600)

    real_os = NS["os"]

    class _PathShim:
        def __init__(self, real):
            self._real = real
            self._raced = False

        def __getattr__(self, name):
            return getattr(self._real, name)

        def getmtime(self, p):
            if p == excl and not self._raced:
                # Another process evicts the stale file and takes a fresh lock
                # between our age check and our remove.
                self._raced = True
                real_os.remove(p)
                with open(p, "w") as f:
                    f.write("fresh-owner")
                return time.time() - 3600  # what our check saw: the stale file
            return self._real.getmtime(p)

    shim = types.SimpleNamespace()
    for name in dir(real_os):
        if not name.startswith("__"):
            setattr(shim, name, getattr(real_os, name))
    shim.path = _PathShim(real_os.path)

    NS["os"] = shim
    try:
        ok = lock._acquire_excl_lock(excl, time.monotonic() + 0.3)
    finally:
        NS["os"] = real_os

    assert ok is False, "a second holder was admitted while a fresh lock existed"
    assert os.path.exists(excl)
    with open(excl) as f:
        assert f.read() == "fresh-owner"
