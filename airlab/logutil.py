"""Tiny logging helpers: timestamped, always flushed (CI pipes are block-buffered by default),
and GitHub-Actions log groups so long output stays collapsible."""
from __future__ import annotations

import os
import sys
import time
from contextlib import contextmanager

_T0 = time.time()


def log(msg: str, level: str = "INFO") -> None:
    print(f"[airlab +{time.time() - _T0:6.1f}s {level}] {msg}", flush=True)


def warn(msg: str) -> None:
    print(f"::warning::{msg}", flush=True)
    log(msg, "WARN")


def error(msg: str) -> None:
    print(f"::error::{msg}", flush=True)
    log(msg, "ERROR")


@contextmanager
def group(title: str):
    print(f"::group::{title}", flush=True)
    try:
        yield
    finally:
        print("::endgroup::", flush=True)


def summary(md: str) -> None:
    """Append markdown to the GitHub job summary (no-op locally)."""
    path = os.environ.get("GITHUB_STEP_SUMMARY")
    if path:
        with open(path, "a") as f:
            f.write(md + "\n")
    else:
        print(md, file=sys.stderr, flush=True)
