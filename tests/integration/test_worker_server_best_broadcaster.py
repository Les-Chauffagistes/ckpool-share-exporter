"""Record du mois, du sharelog jusqu'a bitbot.

Toute la chaine reelle: register_new_sharelogs, ingest_sharelogs (base
TimescaleDB), puis broadcast_server_best qui POST vers un faux bitbot HTTP.
"""

import time
from datetime import UTC, datetime, timedelta

import pytest
from aiohttp import ClientResponseError, web
from aiohttp.test_utils import TestServer

from chauff_cmn.models import BestShareEvent

from ckpool_share_exporter.dao.MonthlyBest import current_month
from ckpool_share_exporter.settings import settings
from ckpool_share_exporter.workers.file_explorer import register_new_sharelogs
from ckpool_share_exporter.workers.server_best_broadcaster import broadcast_server_best
from ckpool_share_exporter.workers.share_ingestor import ingest_sharelogs
from tests.helpers import ADDRESS_A, ADDRESS_B, line, worker_name, write_sharelog

NOW = int(time.time())
LAST_MONTH = int((datetime.combine(current_month(), datetime.min.time(), UTC) - timedelta(days = 1)).timestamp())
_counter = iter(range(10**6))


class FakeBitbot:
    def __init__(self):
        self.received: list[tuple[str | None, dict]] = []
        # Statuts a renvoyer, dans l'ordre; 200 une fois la liste epuisee.
        self.statuses: list[int] = []

    async def best_diff(self, request: web.Request) -> web.Response:
        status = self.statuses.pop(0) if self.statuses else 200
        if status == 200:
            self.received.append((request.headers.get("X-API-Key"), await request.json()))
        return web.json_response({}, status = status)


@pytest.fixture
async def bitbot(monkeypatch):
    fake = FakeBitbot()
    app = web.Application()
    app.router.add_post("/best-diff", fake.best_diff)
    async with TestServer(app) as server:
        monkeypatch.setattr(settings, "bitbot_api_url", str(server.make_url("/best-diff")))
        monkeypatch.setattr(settings, "bitbot_api_key", "secret")
        yield fake


async def ingest(pg, directory, *lines):
    write_sharelog(directory / f"{next(_counter)}.sharelog", lines)
    await register_new_sharelogs(pg)
    await ingest_sharelogs(pg)


async def test_a_new_server_best_reaches_bitbot(pg, round_dir, pool_instance, bitbot):
    await ingest(pg, round_dir,
                 line(address = ADDRESS_A, rig = "rig1", sdiff = 500.0, createdate = NOW),
                 line(address = ADDRESS_B, rig = "rig2", sdiff = 900.0, createdate = NOW))

    await broadcast_server_best(pg)

    assert bitbot.received == [("secret", {
        "month": current_month().isoformat(),
        "address": ADDRESS_B,
        "workername": worker_name(ADDRESS_B, "rig2"),
        "bestdiff": 900.0,
        "previous_bestdiff": None,
        "pool_instance": pool_instance,
    })]
    # Le contrat: bitbot doit pouvoir relire ce qu'on envoie avec le modele commun.
    BestShareEvent.model_validate(bitbot.received[0][1])


async def test_a_record_is_sent_once_and_a_lower_one_never(pg, round_dir, bitbot):
    await ingest(pg, round_dir, line(address = ADDRESS_A, sdiff = 900.0, createdate = NOW))
    await broadcast_server_best(pg)
    await ingest(pg, round_dir, line(address = ADDRESS_B, sdiff = 100.0, createdate = NOW))
    await broadcast_server_best(pg)

    assert [payload["bestdiff"] for _, payload in bitbot.received] == [900.0]


async def test_records_between_two_ticks_collapse_into_the_latest(pg, round_dir, bitbot):
    await ingest(pg, round_dir, line(address = ADDRESS_A, sdiff = 100.0, createdate = NOW))
    await ingest(pg, round_dir, line(address = ADDRESS_B, sdiff = 200.0, createdate = NOW))

    await broadcast_server_best(pg)

    assert [(p["bestdiff"], p["previous_bestdiff"]) for _, p in bitbot.received] == [(200.0, 100.0)]


async def test_a_rejected_share_is_never_a_record(pg, round_dir, bitbot):
    await ingest(pg, round_dir, line(sdiff = 1e12, result = False, createdate = NOW))

    await broadcast_server_best(pg)

    assert bitbot.received == []


async def test_a_record_of_last_month_is_not_sent(pg, round_dir, bitbot):
    await ingest(pg, round_dir, line(sdiff = 900.0, createdate = LAST_MONTH))

    await broadcast_server_best(pg)

    assert bitbot.received == []


async def test_a_bitbot_error_is_raised_and_retried_on_the_next_tick(pg, round_dir, bitbot):
    bitbot.statuses = [500]
    await ingest(pg, round_dir, line(sdiff = 900.0, createdate = NOW))

    with pytest.raises(ClientResponseError):
        await broadcast_server_best(pg)
    await broadcast_server_best(pg)

    assert [payload["bestdiff"] for _, payload in bitbot.received] == [900.0]
