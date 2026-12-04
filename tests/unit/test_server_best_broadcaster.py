from datetime import date

import pytest

from ckpool_share_exporter.models import ServerBest
from ckpool_share_exporter.workers import server_best_broadcaster as broadcaster
from ckpool_share_exporter.workers.server_best_broadcaster import broadcast_server_best, offer

NOV = date(2026, 11, 1)
DEC = date(2026, 12, 1)


def record(diff, month = DEC):
    return ServerBest(month, "addr", "addr.rig", diff, None)


@pytest.fixture(autouse = True)
def sent(monkeypatch):
    sent = []

    async def send(r):
        sent.append((r.month, r.best_diff))

    monkeypatch.setattr(broadcaster, "_latest", None)
    monkeypatch.setattr(broadcaster, "_unsent", False)
    monkeypatch.setattr(broadcaster, "send_server_best", send)
    return sent


async def test_nothing_offered_sends_nothing(sent):
    await broadcast_server_best(None)

    assert sent == []


async def test_records_of_one_tick_collapse_into_the_latest(sent):
    offer(record(10))
    offer(record(20))
    offer(record(30))
    await broadcast_server_best(None)

    assert sent == [(DEC, 30)]


async def test_a_record_is_sent_only_once(sent):
    offer(record(10))
    await broadcast_server_best(None)
    await broadcast_server_best(None)

    assert sent == [(DEC, 10)]


async def test_a_lower_record_of_the_same_month_is_ignored_even_after_sending(sent):
    offer(record(30))
    await broadcast_server_best(None)
    offer(record(20))
    await broadcast_server_best(None)

    assert sent == [(DEC, 30)]


async def test_a_new_month_replaces_even_with_a_lower_diff(sent):
    offer(record(30, NOV))
    await broadcast_server_best(None)
    offer(record(1, DEC))
    await broadcast_server_best(None)

    assert sent == [(NOV, 30), (DEC, 1)]


async def test_a_failed_send_is_retried_on_the_next_tick(monkeypatch, sent):
    async def down(r):
        raise RuntimeError("down")

    offer(record(10))
    with monkeypatch.context() as m:
        m.setattr(broadcaster, "send_server_best", down)
        with pytest.raises(RuntimeError):
            await broadcast_server_best(None)
    await broadcast_server_best(None)

    assert sent == [(DEC, 10)]


async def test_a_record_offered_during_the_send_is_kept_for_the_next_tick(monkeypatch, sent):
    async def send_while_a_new_record_arrives(r):
        sent.append((r.month, r.best_diff))
        offer(record(20))

    offer(record(10))
    with monkeypatch.context() as m:
        m.setattr(broadcaster, "send_server_best", send_while_a_new_record_arrives)
        await broadcast_server_best(None)
    await broadcast_server_best(None)

    assert sent == [(DEC, 10), (DEC, 20)]
