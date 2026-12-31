"""commit_sharelog renvoie le record du mois courant s'il est battu sur tout le serveur."""

from datetime import UTC, date, datetime

import pytest

from ckpool_share_exporter.dao import FileDAO, LeaseLost, ShareWeightDAO
from ckpool_share_exporter.dao.MonthlyBest import current_month
from ckpool_share_exporter.models import MonthlyBest, ServerBest

MONTH = current_month()
PAST = date(2000, 1, 1)
_counter = iter(range(10**6))


async def commit(pg, diffs, pool_instance = "ckpool01", *, lease = True):
    weights = ShareWeightDAO(pg)
    path = f"/logs/{next(_counter)}.sharelog"
    if lease:
        files = FileDAO(pg)
        await files.register([path], pool_instance)
        await files.claim(path, pool_instance)
    return await weights.commit_sharelog(
        {}, path, pool_instance, datetime(2026, 1, 1, tzinfo = UTC), 1, diffs)


def best(user, diff, month = MONTH):
    return {(user, month): MonthlyBest(workername = f"{user}.rig", best_diff = diff)}


async def test_first_record_of_the_month_is_announced(pg):
    assert await commit(pg, best("addr0", 10.0)) == ServerBest(MONTH, "addr0", "addr0.rig", 10.0, None)


async def test_another_address_on_another_node_beating_the_server_best_is_announced(pg):
    await commit(pg, best("addr0", 10.0))

    assert await commit(pg, best("addr1", 20.0), "debian") == ServerBest(MONTH, "addr1", "addr1.rig", 20.0, 10.0)


async def test_personal_record_below_the_server_best_is_not_announced(pg):
    await commit(pg, best("addr0", 100.0))
    await commit(pg, best("addr1", 10.0))

    assert await commit(pg, best("addr1", 50.0)) is None
    assert await pg.fetchval(
        """SELECT best_diff FROM monthly_bests WHERE month = $1 AND "user" = 'addr1'""", MONTH) == 50.0


async def test_past_months_are_written_but_never_announced(pg):
    assert await commit(pg, best("addr0", 10.0, PAST)) is None
    assert await pg.fetchval("SELECT best_diff FROM monthly_bests WHERE month = $1", PAST) == 10.0


async def test_replaying_the_same_sharelog_announces_nothing(pg):
    await commit(pg, best("addr0", 10.0))

    assert await commit(pg, best("addr0", 10.0)) is None


async def test_lost_lease_writes_nothing(pg):
    with pytest.raises(LeaseLost):
        await commit(pg, best("addr0", 10.0), lease = False)

    assert await pg.fetchval("SELECT count(*) FROM monthly_bests") == 0
