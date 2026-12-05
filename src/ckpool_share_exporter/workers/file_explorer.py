import re
import time
from pathlib import Path
from typing import AsyncIterator

from aiofiles import os
import asyncpg

from chauff_cmn.logging import logger as log
from ckpool_share_exporter.dao import FileDAO
from ckpool_share_exporter.settings import settings

_BLOCK_DIR = re.compile(r"[0-9a-f]{8}")

# Taille d'un lot d'INSERT. unnest encaisse sans difficulte: le decoupage borne la
# taille d'une requete, pas celle de la memoire -- le scan est deja materialise.
_REGISTER_BATCH = 4096

# Chemins deja vus, conserves d'un tick a l'autre.
#
# Un sharelog n'a besoin d'etre decouvert qu'une fois: detecter ses updates est le
# travail de ingest_sharelogs. Sans ce cache, chaque tick stat les milliers de sharelogs
# de la fenetre pour n'en retenir aucun.
#
# Purement une optimisation: vide (premier tick, redeploiement), le resultat est
# identique, au prix d'un stat par fichier. La garde d'idempotence reste le
# ON CONFLICT DO NOTHING de _INSERT_FILES.
#
# Des str et non des Path : un Path pese ~10x une str (objet + cache de parties), et
# une pool en service en suit des dizaines de milliers (~47 000 sur ckpool-A pour une
# fenetre de 16 jours). Les garder en Path coutait plusieurs dizaines de Mo, plus un
# pic du double a chaque tick.
_known: set[str] = set()


async def register_new_sharelogs(pg: asyncpg.Pool):
    files = FileDAO(pg)
    cutoff_seconds = settings.monitor_window_days * 24 * 3600

    # Le mtime du repertoire de bloc ne dit rien de l'age de ses sharelogs: un
    # bloc peut mettre des heures a tomber. Sans ce filtre, le premier scan d'une
    # instance ancienne enregistre tout l'historique du bloc, hors fenetre.
    #
    # Un seul passage, sans jamais materialiser l'ensemble des chemins en Path:
    # `listed` tient les chemins vus ce tick (ils deviennent le cache), `fresh`
    # seulement ceux qui sont nouveaux ET dans la fenetre d'age.
    listed: set[str] = set()
    fresh: list[str] = []
    async for path in iter_sharelogs(Path(settings.base_log_dir), settings.monitor_window_days):
        listed.add(path)
        if path in _known:
            continue
        if time.time() - await os.path.getmtime(path) <= cutoff_seconds:
            fresh.append(path)
    fresh.sort()

    discovered = 0
    for start in range(0, len(fresh), _REGISTER_BATCH):
        discovered += await files.register(
            fresh[start:start + _REGISTER_BATCH], settings.pool_instance_name)

    # Le cache devient ce qui vient d'etre liste: les chemins des blocs sortis de
    # la fenetre partent avec leur repertoire, ce qui borne sa taille a celle de
    # la fenetre. Les fichiers ecartes par le filtre d'age y entrent aussi: hors
    # fenetre, ils ne rajeuniront pas.
    #
    # Mis a jour seulement apres l'enregistrement: si register() leve, le cache
    # reste intact et le tick suivant retente les memes fichiers.
    _known.clear()
    _known.update(listed)

    if discovered:
        log.debug(f"{discovered} new sharelogs")


async def iter_sharelogs(base_log_dir: Path, window_days: int) -> AsyncIterator[str]:
    """Chemins (str) des sharelogs des repertoires de blocs encore dans la fenetre.

    Ne stat aucun fichier: seul le mtime des repertoires est consulte, ce qui
    ecarte un bloc entier d'un seul appel.
    """
    cutoff_seconds = window_days * 24 * 3600
    for block in await os.listdir(base_log_dir):
        block_dir = base_log_dir / block
        if not await is_block_dir(block_dir, cutoff_seconds):
            continue
        prefix = f"{block_dir}/"
        for sharelog in await os.listdir(block_dir):
            if sharelog.endswith(".sharelog"):
                yield prefix + sharelog


async def list_sharelogs(base_log_dir: Path, window_days: int) -> set[Path]:
    """Sharelogs des repertoires de blocs encore dans la fenetre, en Path.

    Reserve aux appelants qui veulent un ensemble complet (tests, outils) :
    register_new_sharelogs passe par iter_sharelogs, pour ne pas payer un Path par
    fichier.
    """
    return {Path(path) async for path in iter_sharelogs(base_log_dir, window_days)}


async def is_block_dir(block_dir: Path, cutoff_seconds: float) -> bool:
    """Un bloc ckpool: 8 caracteres hexadecimaux, modifie recemment.

    Le mtime du repertoire ecarte un bloc entier d'un seul stat, sans lister son
    contenu. Le filtre sur le nom evite de scanner tout repertoire etranger
    depose dans logs/ (ckpool y met aussi `pool` et `user`).
    """
    if not _BLOCK_DIR.fullmatch(block_dir.name):
        return False
    if not await os.path.isdir(block_dir):
        return False
    return time.time() - await os.path.getmtime(block_dir) <= cutoff_seconds
