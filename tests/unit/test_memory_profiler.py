"""workers.memory_profiler : diagnostic optionnel, ne doit rien changer par defaut."""

import tracemalloc

from ckpool_share_exporter.settings import Settings
from ckpool_share_exporter.workers.memory_profiler import top_growth


def test_profiling_is_disabled_by_default(monkeypatch):
    monkeypatch.delenv("MEMORY_PROFILE", raising = False)
    assert Settings().memory_profile is False


def test_top_growth_reports_only_what_grew():
    tracemalloc.start(4)
    try:
        before = tracemalloc.take_snapshot()
        kept = [bytes(1000) for _ in range(500)]  # ~500 KB conserves
        after = tracemalloc.take_snapshot()
    finally:
        tracemalloc.stop()

    lines = top_growth(before, after, limit = 3)

    assert lines and "KiB" in lines[0] and lines[0].startswith("+")
    assert len(kept) == 500
