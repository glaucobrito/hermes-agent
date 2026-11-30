"""Per-group memory: a scoped WhatsApp group reads and writes only its own directory."""

import asyncio
import json
import threading

import pytest

from hermes_constants import get_hermes_home
from tools.memory_tool import (
    MemoryStore,
    get_memory_dir,
    memory_tool,
    reset_memory_scope,
    set_memory_scope,
)

GROUP = "120363433458879409@g.us"
OTHER_GROUP = "120363000000000001@g.us"


@pytest.fixture
def hermes_home():
    return get_hermes_home()


def _store():
    store = MemoryStore()
    store.load_from_disk()
    return store


def _scoped_store(jid):
    token = set_memory_scope(jid)
    try:
        return _store()
    finally:
        reset_memory_scope(token)


def _add(store, content):
    result = json.loads(memory_tool(action="add", target="memory", content=content, store=store))
    assert result["success"] is True
    return result


def _read(path):
    return path.read_text(encoding="utf-8") if path.exists() else ""


def test_default_dir_is_unchanged(hermes_home):
    assert get_memory_dir() == hermes_home / "memories"


def test_scoped_dir_is_per_group_and_restored(hermes_home):
    token = set_memory_scope(GROUP)
    assert get_memory_dir() == hermes_home / "memories" / "groups" / "120363433458879409"
    reset_memory_scope(token)
    assert get_memory_dir() == hermes_home / "memories"


def test_none_scope_is_the_default_dir(hermes_home):
    outer = set_memory_scope(GROUP)
    inner = set_memory_scope(None)
    assert get_memory_dir() == hermes_home / "memories"
    reset_memory_scope(inner)
    reset_memory_scope(outer)


@pytest.mark.parametrize("jid", ["../../etc@g.us", "@g.us", "abc@g.us", "", "abc@123", "١٢٣@g.us", 5])
def test_jid_without_digits_is_refused(jid, hermes_home):
    with pytest.raises(ValueError):
        set_memory_scope(jid)
    assert get_memory_dir() == hermes_home / "memories"


def test_path_characters_never_escape_the_groups_dir(hermes_home):
    token = set_memory_scope("12/../34@g.us")
    assert get_memory_dir() == hermes_home / "memories" / "groups" / "1234"
    reset_memory_scope(token)


@pytest.mark.asyncio
async def test_concurrent_sessions_do_not_share_scope(hermes_home):
    group_built = asyncio.Event()
    dm_built = asyncio.Event()

    async def group_session():
        token = set_memory_scope(GROUP)
        try:
            store = _store()
            group_built.set()
            await dm_built.wait()
            _add(store, "nota do grupo de licenças")
            return _store().memory_entries
        finally:
            reset_memory_scope(token)

    async def dm_session():
        await group_built.wait()
        store = _store()
        dm_built.set()
        await asyncio.sleep(0)
        _add(store, "nota do privado")
        return _store().memory_entries

    group_entries, dm_entries = await asyncio.gather(group_session(), dm_session())

    assert group_entries == ["nota do grupo de licenças"]
    assert dm_entries == ["nota do privado"]
    group_file = hermes_home / "memories" / "groups" / "120363433458879409" / "MEMORY.md"
    assert _read(group_file) == "nota do grupo de licenças"
    assert _read(hermes_home / "memories" / "MEMORY.md") == "nota do privado"


def test_group_store_keeps_its_dir_when_used_from_a_thread_without_scope(hermes_home):
    """The background review reuses the agent's store from a fresh thread (empty context)."""
    store = _scoped_store(GROUP)
    assert get_memory_dir() == hermes_home / "memories"

    worker = threading.Thread(target=_add, args=(store, "escrita pela revisão de fundo"))
    worker.start()
    worker.join()

    group_file = hermes_home / "memories" / "groups" / "120363433458879409" / "MEMORY.md"
    assert _read(group_file) == "escrita pela revisão de fundo"
    assert not (hermes_home / "memories" / "MEMORY.md").exists()


def test_group_store_reload_never_reads_the_private_memory(hermes_home):
    _add(_store(), "segredo do privado")
    store = _scoped_store(GROUP)

    assert store.memory_entries == []
    assert "segredo do privado" not in (store.format_for_system_prompt("memory") or "")
    store.load_from_disk()
    assert store.memory_entries == []


def test_private_store_stays_private_inside_a_group_context(hermes_home):
    store = _store()
    token = set_memory_scope(GROUP)
    try:
        _add(store, "nota do privado")
    finally:
        reset_memory_scope(token)

    assert _read(hermes_home / "memories" / "MEMORY.md") == "nota do privado"
    assert not (hermes_home / "memories" / "groups").exists()


def test_two_groups_do_not_see_each_other(hermes_home):
    first = _scoped_store(GROUP)
    second = _scoped_store(OTHER_GROUP)

    _add(first, "do primeiro grupo")
    _add(second, "do segundo grupo")
    json.loads(memory_tool(action="add", target="user", content="perfil visto no primeiro grupo", store=first))

    assert _scoped_store(GROUP).memory_entries == ["do primeiro grupo"]
    assert _scoped_store(OTHER_GROUP).memory_entries == ["do segundo grupo"]
    assert _scoped_store(OTHER_GROUP).user_entries == []
    assert _store().memory_entries == [] and _store().user_entries == []
