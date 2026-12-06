"""Diagnostic memoire optionnel, desactive par defaut (MEMORY_PROFILE=true).

tracemalloc est lance au demarrage ; un premier instantane est pris une fois les
caches chauds (WARMUP_SECONDS), puis chaque tick logge, en INFO, les lignes qui ont
le plus grossi depuis cet instantane. Une fuite se lit comme une ligne dont la
taille croit tick apres tick ; un cache borne se stabilise.

Ralentit le processus (x1,5 a x2) : reserve au staging.
"""

import tracemalloc

from chauff_cmn.logging import logger as log

TOP = 15
FRAMES = 8
WARMUP_SECONDS = 120

_baseline: tracemalloc.Snapshot | None = None
_started_at: float | None = None


def top_growth(old: tracemalloc.Snapshot, new: tracemalloc.Snapshot, limit: int = TOP) -> list[str]:
    """Les `limit` lignes dont la taille a le plus augmente, une par ligne de log."""
    diffs = new.compare_to(old, "lineno")
    return [
        f"{stat.size_diff / 1024:+.0f} KiB (total {stat.size / 1024:.0f} KiB, "
        f"{stat.count_diff:+d} blocs) {stat.traceback.format()[-1].strip()}"
        for stat in diffs[:limit]
        if stat.size_diff > 0
    ]


async def log_memory_growth(_pg=None) -> None:
    import time

    global _baseline, _started_at
    if not tracemalloc.is_tracing():
        tracemalloc.start(FRAMES)
        _started_at = time.monotonic()
        return
    if _baseline is None:
        if time.monotonic() - (_started_at or 0) >= WARMUP_SECONDS:
            _baseline = tracemalloc.take_snapshot()
            log.info("memory-profile: baseline taken")
        return
    current, peak = tracemalloc.get_traced_memory()
    lines = top_growth(_baseline, tracemalloc.take_snapshot())
    log.info(f"memory-profile: traced={current / 2**20:.1f}MiB peak={peak / 2**20:.1f}MiB")
    for rank, line in enumerate(lines, 1):
        log.info(f"memory-profile: #{rank} {line}")
