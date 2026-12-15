"""Diffusion de l'event 'record du mois battu sur le serveur'.

L'ingestor depose le record avec offer(); broadcast_server_best, lance par
run_forever toutes les 60 s (voir __main__), envoie le plus recent. Tous
les records d'un meme intervalle se fondent ainsi en un seul envoi: c'est le
debounce.
"""

import asyncpg
from aiohttp import ClientSession, ClientTimeout

from chauff_cmn.logging import logger as log
from chauff_cmn.models import BestShareEvent
from ckpool_share_exporter.models import ServerBest
from ckpool_share_exporter.settings import settings

_TIMEOUT = ClientTimeout(total = 10)
_BEST_DIFF_PATH = "best-diff"

_latest: ServerBest | None = None
_unsent = False


def offer(record: ServerBest) -> None:
    """Depose un record a diffuser. Appele par l'ingestor juste apres le commit."""
    global _latest, _unsent
    # Deux replicas peuvent annoncer dans le desordre: ne jamais revenir en
    # arriere dans un meme mois. Un nouveau mois remplace toujours.
    if _latest is not None and _latest.month == record.month and record.best_diff <= _latest.best_diff:
        return
    _latest, _unsent = record, True


def server_best_event(record: ServerBest) -> BestShareEvent:
    """Traduit le record vers le modele partage avec bitbot (chauff_cmn).

    Les noms different (user -> address, best_diff -> bestdiff, ...): la
    correspondance est explicite. pool_instance est le node dont le sharelog
    contenait la share.
    """
    return BestShareEvent(
        month = record.month,
        address = record.user,
        workername = record.workername,
        bestdiff = record.best_diff,
        previous_bestdiff = record.previous_best,
        pool_instance = settings.pool_instance_name,
    )


async def send_server_best(record: ServerBest) -> None:
    """POST du record vers bitbot.

    bitbot_api_url est une base (avec ou sans '/' final, chemin eventuel
    accepte): _BEST_DIFF_PATH lui est ajoute a la main, car ClientSession
    exige un base_url termine par '/' et un chemin absolu ecraserait celui de
    la base. raise_for_status: une reponse en erreur
    doit remonter a run_forever, sinon le record serait tenu pour diffuse et
    jamais retente. Le timeout borne un bitbot qui ne repond pas, qui sinon
    bloquerait le worker 5 minutes (defaut aiohttp).
    """
    async with ClientSession(timeout = _TIMEOUT) as session:
        async with session.post(
                f"{settings.bitbot_api_url.rstrip('/')}/{_BEST_DIFF_PATH}",
                # aiohttp ne serialise pas un modele pydantic: mode json pour la date.
                json = server_best_event(record).model_dump(mode = "json"),
                headers = {"X-API-Key": settings.bitbot_api_key},
        ) as response:
            response.raise_for_status()
    log.info(
        f"Sent server best for {record.month:%Y-%m}: {record.best_diff} "
        f"by {record.workername} (previous: {record.previous_best})")


async def broadcast_server_best(pg: asyncpg.Pool):
    """Envoie le dernier record non diffuse.

    Le record n'est marque diffuse qu'apres un envoi reussi: sur echec,
    l'exception remonte a run_forever et le tick suivant retente. Sans risque,
    le consommateur est idempotent.
    """
    global _unsent
    record = _latest
    if not _unsent or record is None:
        return
    await send_server_best(record)
    # Un record plus recent a pu arriver pendant l'envoi: il reste a diffuser.
    if _latest is record:
        _unsent = False
