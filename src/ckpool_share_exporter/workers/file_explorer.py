import re
import stat
import time
from pathlib import Path
from typing import AsyncIterator, NamedTuple

from aiofiles import os
import asyncpg

from chauff_cmn.logging import logger as log
from ckpool_share_exporter.dao import FileDAO
from ckpool_share_exporter.settings import settings

_BLOCK_DIR = re.compile(r"[0-9a-f]{8}")

# Taille d'un lot d'INSERT. unnest encaisse sans difficulte: le decoupage borne la
# taille d'une requete, pas celle de la memoire -- le scan est deja materialise.
_REGISTER_BATCH = 4096

# Marge de fiabilite du mtime d'un repertoire : l'horloge noyau des mtime est grossiere
# (quelques ms), donc une creation de fichier juste apres notre listage peut laisser
# le mtime inchange. Un repertoire modifie depuis moins que ca est relu au tick suivant.
_SETTLE_NS = 2_000_000_000


class _Block(NamedTuple):
    # Noms des sharelogs du bloc deja vus (str, pas Path : un Path pese ~10x une str ;
    # le nom seul, pas le chemin complet : le prefixe du bloc est la cle du cache).
    names: frozenset[str]
    # mtime du repertoire au moment du listage, SEULEMENT s'il etait assez ancien pour
    # etre fiable. None : a relister au prochain tick.
    settled_mtime_ns: int | None


# Etat conserve d'un tick a l'autre : repertoire de bloc -> ce qu'on y a vu.
#
# Un sharelog n'a besoin d'etre decouvert qu'une fois: detecter ses updates est le
# travail de ingest_sharelogs. Et un repertoire de bloc dont le mtime n'a pas bouge
# n'a recu aucun nouveau fichier (creer un fichier modifie le mtime du repertoire) :
# on ne le relit pas. Sur une pool en service (~47 000 sharelogs repartis sur ~2 400
# blocs sur ckpool-A), presque tous les blocs sont figes : le tick ne liste que les
# quelques blocs actifs au lieu des dizaines de milliers de fichiers, ce qui evitait
# des pics de plusieurs dizaines de Mo (RSS) et des milliers d'appels au thread pool.
#
# Purement une optimisation: vide (premier tick, redeploiement), le resultat est
# identique, au prix d'un listage complet. La garde d'idempotence reste le
# ON CONFLICT DO NOTHING de _INSERT_FILES.
_known: dict[str, _Block] = {}


async def register_new_sharelogs(pg: asyncpg.Pool):
    files = FileDAO(pg)
    base_log_dir = Path(settings.base_log_dir)
    cutoff_seconds = settings.monitor_window_days * 24 * 3600
    scan_ns = time.time_ns()

    # Le mtime du repertoire de bloc ne dit rien de l'age de ses sharelogs: un
    # bloc peut mettre des heures a tomber. Sans le filtre sur l'age des FICHIERS
    # ci-dessous, le premier scan d'une instance ancienne enregistre tout
    # l'historique du bloc, hors fenetre.
    #
    # `state` est ce qui deviendra le cache : les blocs encore dans la fenetre, avec
    # leurs chemins. `fresh` ne tient que les chemins nouveaux ET dans la fenetre d'age.
    state: dict[str, _Block] = {}
    fresh: list[str] = []
    for block in await os.listdir(base_log_dir):
        block_dir = base_log_dir / block
        mtime_ns = await block_mtime_ns(block_dir, cutoff_seconds)
        if mtime_ns is None:
            continue

        key = str(block_dir)
        previous = _known.get(key)
        if previous is not None and previous.settled_mtime_ns == mtime_ns:
            state[key] = previous
            continue

        names = frozenset(name for name in await os.listdir(block_dir) if name.endswith(".sharelog"))
        known = previous.names if previous is not None else frozenset()
        for name in names - known:
            path = f"{key}/{name}"
            if time.time() - await os.path.getmtime(path) <= cutoff_seconds:
                fresh.append(path)
        settled = mtime_ns if scan_ns - mtime_ns > _SETTLE_NS else None
        state[key] = _Block(names, settled)
    fresh.sort()

    discovered = 0
    for start in range(0, len(fresh), _REGISTER_BATCH):
        discovered += await files.register(
            fresh[start:start + _REGISTER_BATCH], settings.pool_instance_name)

    # Le cache devient ce qui vient d'etre vu: les blocs sortis de la fenetre partent
    # avec leur repertoire, ce qui borne sa taille a celle de la fenetre. Les fichiers
    # ecartes par le filtre d'age y entrent aussi: hors fenetre, ils ne rajeuniront pas.
    #
    # Mis a jour seulement apres l'enregistrement: si register() leve, le cache
    # reste intact et le tick suivant retente les memes fichiers.
    _known.clear()
    _known.update(state)

    if discovered:
        log.debug(f"{discovered} new sharelogs")


async def block_mtime_ns(block_dir: Path, cutoff_seconds: float) -> int | None:
    """mtime (ns) d'un repertoire de bloc ckpool encore dans la fenetre, sinon None.

    Un bloc ckpool : 8 caracteres hexadecimaux, modifie recemment. Le filtre sur le
    nom evite de scanner tout repertoire etranger depose dans logs/ (ckpool y met
    aussi `pool` et `user`). Un repertoire disparu entre le listdir et le stat vaut
    None : le tick continue avec les autres.
    """
    if not _BLOCK_DIR.fullmatch(block_dir.name):
        return None
    try:
        st = await os.stat(block_dir)
    except OSError:
        return None
    if not stat.S_ISDIR(st.st_mode) or time.time() - st.st_mtime > cutoff_seconds:
        return None
    return st.st_mtime_ns


async def iter_sharelogs(base_log_dir: Path, window_days: int) -> AsyncIterator[str]:
    """Chemins (str) des sharelogs des repertoires de blocs encore dans la fenetre.

    Ne stat aucun fichier: seul le mtime des repertoires est consulte, ce qui
    ecarte un bloc entier d'un seul appel.
    """
    cutoff_seconds = window_days * 24 * 3600
    for block in await os.listdir(base_log_dir):
        block_dir = base_log_dir / block
        if await block_mtime_ns(block_dir, cutoff_seconds) is None:
            continue
        prefix = f"{block_dir}/"
        for sharelog in await os.listdir(block_dir):
            if sharelog.endswith(".sharelog"):
                yield prefix + sharelog


async def list_sharelogs(base_log_dir: Path, window_days: int) -> set[Path]:
    """Sharelogs des repertoires de blocs encore dans la fenetre, en Path.

    Reserve aux appelants qui veulent un ensemble complet (tests, outils) :
    register_new_sharelogs ne materialise jamais cet ensemble.
    """
    return {Path(path) async for path in iter_sharelogs(base_log_dir, window_days)}


async def is_block_dir(block_dir: Path, cutoff_seconds: float) -> bool:
    """Un bloc ckpool : 8 caracteres hexadecimaux, modifie recemment."""
    return await block_mtime_ns(block_dir, cutoff_seconds) is not None
