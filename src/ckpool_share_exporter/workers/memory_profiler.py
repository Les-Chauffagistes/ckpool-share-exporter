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


# --- Diagnostic natif (MEMORY_NATIVE_LOG=true), sans tracemalloc ---------------
#
# tracemalloc ne voit que les allocations du tas Python. Quand le RSS grimpe sans
# lui, la question est : la memoire est-elle UTILISEE par du code natif (fuite
# d'une extension C/Rust), ou LIBRE mais retenue par malloc (fragmentation) ?
# mallinfo2 repond : uordblks = octets en usage, fordblks = octets libres retenus.
# Si fordblks suit le RSS, malloc_trim(0) rend la memoire ; si c'est uordblks, non.

import ctypes
import gc
import os


class _MallInfo2(ctypes.Structure):
    _fields_ = [(name, ctypes.c_size_t) for name in (
        "arena", "ordblks", "smblks", "hblks", "hblkhd", "usmblks", "fsmblks",
        "uordblks", "fordblks", "keepcost")]


def _libc():
    try:
        return ctypes.CDLL("libc.so.6")
    except OSError:
        return None


def read_status(path: str = "/proc/self/status") -> dict[str, int]:
    """VmRSS, RssAnon, RssFile, Threads (kB, sauf Threads)."""
    wanted = ("VmRSS", "RssAnon", "RssFile", "Threads")
    values: dict[str, int] = {}
    with open(path) as status:
        for row in status:
            key, _, rest = row.partition(":")
            if key in wanted:
                values[key] = int(rest.split()[0])
    return values


async def log_native_memory(_pg=None) -> None:
    status = read_status()
    parts = [f"{key}={value / 1024:.0f}MiB" if key != "Threads" else f"Threads={value}"
             for key, value in status.items()]
    libc = _libc()
    if libc is not None and hasattr(libc, "mallinfo2"):
        libc.mallinfo2.restype = _MallInfo2
        info = libc.mallinfo2()
        parts += [
            f"malloc_in_use={info.uordblks / 2**20:.0f}MiB",
            f"malloc_free_retained={info.fordblks / 2**20:.0f}MiB",
            f"malloc_arena={info.arena / 2**20:.0f}MiB",
            f"malloc_mmap={info.hblkhd / 2**20:.0f}MiB",
        ]
    parts += [f"py_objects={len(gc.get_objects())}", f"fds={len(os.listdir('/proc/self/fd'))}"]
    log.info("memory-native: " + " ".join(parts))
    # Experience : rend a l'OS la memoire libre retenue par malloc.
    if os.environ.get("MALLOC_TRIM_EXPERIMENT") == "true" and libc is not None:
        released = libc.malloc_trim(0)
        log.info(f"memory-native: malloc_trim(0) -> {released}")
