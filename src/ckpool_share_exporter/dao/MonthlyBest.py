from datetime import UTC, date, datetime

import asyncpg

from ckpool_share_exporter.models import MonthlyBestDiff, ServerBest

# Le WHERE ne garde que les records strictement battus: un mois couvre de
# nombreux sharelogs, chacun ne connaissant que son propre meilleur. Rejouable
# sans effet de bord: une relecture (ou une egalite) ne reecrit pas la ligne,
# donc updated_at reste la date du dernier changement du record. best_diff et
# workername sont remplaces ensemble, ils decrivent le meme share.
UPSERT_MONTHLY_BESTS = """
                       INSERT INTO monthly_bests (month, "user", best_diff, workername, updated_at)
                       VALUES ($1, $2, $3, $4, NOW())
                       ON CONFLICT (month, "user") DO UPDATE
                           SET best_diff = excluded.best_diff,
                               workername = excluded.workername,
                               updated_at = NOW()
                           WHERE excluded.best_diff > monthly_bests.best_diff
                       """


def monthly_best_records(diffs: MonthlyBestDiff) -> list[tuple]:
    """Lignes a upserter, triees par (month, user).

    Le tri n'est pas cosmetique: plusieurs replicas ecrivent les memes lignes
    (une adresse a des shares dans les sharelogs de tous les nodes). Chaque
    upsert verrouille sa ligne jusqu'au commit; dans des ordres differents, deux
    transactions s'attendent mutuellement (deadlock). Un ordre total commun
    l'exclut.
    """
    return sorted((month, user, diff.best_diff, diff.workername)
                  for (user, month), diff in diffs.items())


def current_month(now: datetime | None = None) -> date:
    now = now or datetime.now(UTC)
    return date(now.year, now.month, 1)


def new_server_best(diffs: MonthlyBestDiff, month: date, previous: float | None) -> ServerBest | None:
    """Record serveur du mois battu par ce sharelog, s'il y en a un.

    previous est le max de monthly_bests pour ce mois AVANT l'upsert. Strictement
    superieur, comme l'upsert: une relecture ou une egalite n'annonce rien.
    """
    candidates = [(diff.best_diff, user, diff.workername)
                  for (user, diff_month), diff in diffs.items() if diff_month == month]
    if not candidates:
        return None
    # max garde le premier ex aequo: a egalite, l'adresse la plus petite.
    best_diff, user, workername = max(sorted(candidates, key = lambda c: c[1]), key = lambda c: c[0])
    if previous is not None and best_diff <= previous:
        return None
    return ServerBest(month, user, workername, best_diff, previous)


async def upsert_monthly_bests(
        connection: asyncpg.Connection, diffs: MonthlyBestDiff, month: date | None = None,
) -> ServerBest | None:
    """Fusionne les best diffs et renvoie le record serveur du mois courant s'il est battu.

    Seul le mois courant est regarde: les mois passes ne sont plus en jeu.

    Pas de serialisation entre replicas, volontairement: deux commits
    concurrents peuvent lire le meme max anterieur et annoncer tous deux un
    record (le second annonce alors un record deja depasse). Le consommateur
    est idempotent et debounce: un doublon ne coute rien, alors qu'un verrou
    serialiserait tous les commits du mois. Aucun record n'est manque en
    revanche: le max lu ne peut qu'etre inferieur ou egal au max reel.
    """
    month = month or current_month()
    previous = None
    if any(diff_month == month for _, diff_month in diffs):
        previous = await connection.fetchval(
            "SELECT max(best_diff) FROM monthly_bests WHERE month = $1", month)
    await connection.executemany(UPSERT_MONTHLY_BESTS, monthly_best_records(diffs))
    return new_server_best(diffs, month, previous)
