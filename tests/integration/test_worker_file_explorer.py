"""Decouverte et enregistrement des sharelogs (workers.file_explorer.register_new_sharelogs)."""

import time

import pytest

from ckpool_share_exporter.workers import file_explorer
from ckpool_share_exporter.workers.file_explorer import register_new_sharelogs
from tests.helpers import line, set_mtime, write_sharelog

OLD = time.time() - 40 * 24 * 3600


async def registered(pg, pool_instance):
    return {
        row["path"]
        for row in await pg.fetch(
            "SELECT path FROM file WHERE pool_instance = $1", pool_instance)
    }


async def test_file_explorer_registers_the_sharelogs_of_valid_rounds(pg, log_dir, pool_instance):
    write_sharelog(log_dir / "0000000f" / "0.sharelog", [line()])
    write_sharelog(log_dir / "0000000e" / "0.sharelog", [line()])

    await register_new_sharelogs(pg)

    assert await registered(pg, pool_instance) == {
        str(log_dir / "0000000f" / "0.sharelog"),
        str(log_dir / "0000000e" / "0.sharelog"),
    }


async def test_file_explorer_ignores_foreign_directories(pg, log_dir, pool_instance):
    write_sharelog(log_dir / "pool" / "0.sharelog", [line()])
    write_sharelog(log_dir / "user" / "0.sharelog", [line()])
    # Nom en majuscules distinct de 0000000f: sur un systeme de fichiers
    # insensible a la casse (APFS), "0000000F" designerait le meme repertoire.
    write_sharelog(log_dir / "ABCDEF01" / "0.sharelog", [line()])
    write_sharelog(log_dir / "0000000f" / "0.sharelog", [line()])

    await register_new_sharelogs(pg)

    assert await registered(pg, pool_instance) == {str(log_dir / "0000000f" / "0.sharelog")}


async def test_file_explorer_ignores_an_old_sharelog_inside_a_fresh_block(
        pg, log_dir, pool_instance):
    """Un bloc peut mettre des heures a tomber: le mtime du repertoire ne dit rien
    de l'age de ses sharelogs. Ce filtre est dans register_new_sharelogs et non dans
    list_sharelogs, parce qu'il coute un stat et ne vaut que pour un chemin
    encore inconnu."""
    write_sharelog(log_dir / "0000000f" / "old.sharelog", [line()], mtime = OLD)
    write_sharelog(log_dir / "0000000f" / "new.sharelog", [line()])

    await register_new_sharelogs(pg)

    assert await registered(pg, pool_instance) == {str(log_dir / "0000000f" / "new.sharelog")}


async def test_file_explorer_records_the_block_directory(pg, log_dir, pool_instance):
    """Le bloc est ce qui permet a get_monitored de ne surveiller que les
    sharelogs encore susceptibles de grossir."""
    write_sharelog(log_dir / "0000000f" / "0.sharelog", [line()])

    await register_new_sharelogs(pg)

    assert await pg.fetchval(
        "SELECT block FROM file WHERE pool_instance = $1", pool_instance) == "0000000f"


async def test_file_explorer_does_not_restat_an_already_known_sharelog(pg, log_dir, pool_instance,
                                                                  monkeypatch):
    """Raison d'etre du cache: en regime normal un tick ne stat que les nouveaux
    chemins. Sans lui, chaque tick stat les milliers de sharelogs de la fenetre
    pour n'en retenir aucun."""
    known = write_sharelog(log_dir / "0000000f" / "0.sharelog", [line()])
    await register_new_sharelogs(pg)

    statted: list[str] = []
    original = file_explorer.os.path.getmtime

    async def counting(path):
        statted.append(str(path))
        return await original(path)

    monkeypatch.setattr(file_explorer.os.path, "getmtime", counting)
    fresh = write_sharelog(log_dir / "0000000f" / "1.sharelog", [line()])
    await register_new_sharelogs(pg)

    assert str(fresh) in statted
    assert str(known) not in statted


async def test_file_explorer_ignores_rounds_outside_the_monitor_window(pg, log_dir, pool_instance):
    write_sharelog(log_dir / "0000000e" / "0.sharelog", [line()])
    set_mtime(log_dir / "0000000e", OLD)
    write_sharelog(log_dir / "0000000f" / "0.sharelog", [line()])

    await register_new_sharelogs(pg)

    assert await registered(pg, pool_instance) == {str(log_dir / "0000000f" / "0.sharelog")}


async def test_file_explorer_is_idempotent_across_ticks(pg, log_dir, pool_instance):
    write_sharelog(log_dir / "0000000f" / "0.sharelog", [line()])

    await register_new_sharelogs(pg)
    await register_new_sharelogs(pg)
    await register_new_sharelogs(pg)

    assert await pg.fetchval(
        "SELECT count(*) FROM file WHERE pool_instance = $1", pool_instance) == 1


async def test_file_explorer_does_not_resurrect_a_quarantined_file(pg, log_dir, pool_instance):
    path = write_sharelog(log_dir / "0000000f" / "0.sharelog", [line()])
    await register_new_sharelogs(pg)
    await pg.execute(
        "UPDATE file SET status = 'QUARANTINED' WHERE path = $1 AND pool_instance = $2",
        str(path), pool_instance)

    await register_new_sharelogs(pg)

    assert await pg.fetchval(
        "SELECT status::text FROM file WHERE path = $1 AND pool_instance = $2",
        str(path), pool_instance) == "QUARANTINED"


async def test_file_explorer_registers_a_new_file_appearing_later(pg, log_dir, pool_instance):
    write_sharelog(log_dir / "0000000f" / "0.sharelog", [line()])
    await register_new_sharelogs(pg)

    write_sharelog(log_dir / "0000000f" / "1.sharelog", [line()])
    await register_new_sharelogs(pg)

    assert len(await registered(pg, pool_instance)) == 2


def known_paths() -> set[str]:
    return {f"{directory}/{name}" for directory, block in file_explorer._known.items() for name in block.names}


async def test_file_explorer_keeps_its_cache_as_plain_strings(pg, log_dir):
    """Un Path par fichier suivi coutait des dizaines de Mo sur une pool en service."""
    path = write_sharelog(log_dir / "0000000f" / "0.sharelog", [line()])

    await register_new_sharelogs(pg)

    assert known_paths() == {str(path)}
    assert all(isinstance(known, str) for known in known_paths())


async def test_file_explorer_registers_new_files_in_path_order(pg, log_dir, pool_instance):
    """discovered_at ordonne get_monitored : l'ordre d'enregistrement doit rester stable."""
    for block in ("0000000e", "0000000f", "0000000d"):
        write_sharelog(log_dir / block / "0.sharelog", [line()])

    await register_new_sharelogs(pg)

    rows = await pg.fetch(
        "SELECT path FROM file WHERE pool_instance = $1 ORDER BY discovered_at, path", pool_instance)
    assert [row["path"] for row in rows] == sorted(row["path"] for row in rows)


async def test_file_explorer_keeps_its_cache_when_registration_fails(
        pg, log_dir, pool_instance, monkeypatch):
    """Si register() leve, le tick suivant doit retenter les memes fichiers."""
    path = write_sharelog(log_dir / "0000000f" / "0.sharelog", [line()])

    async def boom(self, paths, instance):
        raise ConnectionError("db down")

    with monkeypatch.context() as patch:
        patch.setattr(file_explorer.FileDAO, "register", boom)
        with pytest.raises(ConnectionError):
            await register_new_sharelogs(pg)
    assert file_explorer._known == {}

    await register_new_sharelogs(pg)

    assert await registered(pg, pool_instance) == {str(path)}


# --- saut des blocs figes ----------------------------------------------------

def settle(directory):
    """Vieillit le mtime du repertoire : au-dela de la marge, son mtime est fiable."""
    set_mtime(directory, time.time() - 60)


class ListdirSpy:
    def __init__(self, monkeypatch):
        self.calls: list[str] = []
        original = file_explorer.os.listdir

        async def spy(path):
            self.calls.append(str(path))
            return await original(path)

        monkeypatch.setattr(file_explorer.os, "listdir", spy)


async def test_file_explorer_does_not_relist_a_settled_unchanged_block(
        pg, log_dir, pool_instance, monkeypatch):
    block = log_dir / "0000000f"
    write_sharelog(block / "0.sharelog", [line()])
    settle(block)
    await register_new_sharelogs(pg)

    spy = ListdirSpy(monkeypatch)
    await register_new_sharelogs(pg)

    assert str(block) not in spy.calls
    assert len(await registered(pg, pool_instance)) == 1


async def test_file_explorer_relists_a_block_whose_mtime_is_too_recent_to_trust(
        pg, log_dir, pool_instance, monkeypatch):
    """Une creation juste apres le listage peut laisser le mtime inchange (horloge grossiere)."""
    block = log_dir / "0000000f"
    write_sharelog(block / "0.sharelog", [line()])  # mtime = maintenant : pas fiable
    await register_new_sharelogs(pg)

    spy = ListdirSpy(monkeypatch)
    write_sharelog(block / "1.sharelog", [line()])
    await register_new_sharelogs(pg)

    assert str(block) in spy.calls
    assert len(await registered(pg, pool_instance)) == 2


async def test_file_explorer_registers_a_file_added_to_a_settled_block(pg, log_dir, pool_instance):
    block = log_dir / "0000000f"
    write_sharelog(block / "0.sharelog", [line()])
    settle(block)
    await register_new_sharelogs(pg)

    write_sharelog(block / "1.sharelog", [line()])  # remet le mtime du repertoire a maintenant
    await register_new_sharelogs(pg)

    assert await registered(pg, pool_instance) == {
        str(block / "0.sharelog"), str(block / "1.sharelog")}


async def test_file_explorer_drops_blocks_that_leave_the_window_from_its_cache(pg, log_dir):
    old = log_dir / "0000000e"
    write_sharelog(old / "0.sharelog", [line()])
    write_sharelog(log_dir / "0000000f" / "0.sharelog", [line()])
    await register_new_sharelogs(pg)
    assert str(old) in file_explorer._known

    set_mtime(old, OLD)
    await register_new_sharelogs(pg)

    assert str(old) not in file_explorer._known


async def test_file_explorer_survives_a_block_vanishing_between_listing_and_stat(
        pg, log_dir, pool_instance, monkeypatch):
    write_sharelog(log_dir / "0000000f" / "0.sharelog", [line()])
    original = file_explorer.os.listdir

    async def with_ghost(path):
        names = await original(path)
        return [*names, "0000000e"] if str(path) == str(log_dir) else names  # n'existe pas

    monkeypatch.setattr(file_explorer.os, "listdir", with_ghost)
    await register_new_sharelogs(pg)

    assert await registered(pg, pool_instance) == {str(log_dir / "0000000f" / "0.sharelog")}
