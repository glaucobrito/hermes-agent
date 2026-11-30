"""Per-group toolsets for WhatsApp (``whatsapp.channel_toolsets``)."""

import asyncio
import sys
import types
from unittest.mock import AsyncMock, MagicMock

import pytest

import gateway.run as gateway_run
from gateway.channel_scope import resolve_channel_toolsets as resolve
from gateway.config import Platform
from gateway.session import SessionSource

GROUP = "120363433458879409@g.us"
OTHER_GROUP = "120363000000000001@g.us"
DM = "5511999990000@s.whatsapp.net"
CFG = {"whatsapp": {"channel_toolsets": {GROUP: ["memory"]}}}


@pytest.fixture(autouse=True)
def _forget_remembered_policy(monkeypatch):
    import gateway.channel_scope as channel_scope

    monkeypatch.setattr(channel_scope, "_last_section", channel_scope._UNSEEN)


def test_configured_group_gets_exactly_its_toolsets():
    assert resolve(CFG, "whatsapp", "group", GROUP) == ["memory"]


def test_group_without_entry_gets_the_explicit_empty_toolset():
    assert resolve(CFG, "whatsapp", "group", OTHER_GROUP) == ["hermes-group-none"]


def test_dm_and_other_platforms_keep_today_behaviour():
    assert resolve(CFG, "whatsapp", "dm", DM) is None
    assert resolve(CFG, "telegram", "group", GROUP) is None


@pytest.mark.parametrize("config", [{"whatsapp": {}}, {}, {"whatsapp": None}, {"whatsapp": "x"}, None])
def test_absent_section_keeps_today_behaviour(config):
    assert resolve(config, "whatsapp", "group", GROUP) is None


@pytest.mark.parametrize(
    "bad",
    ["memory", 5, None, {"a": 1}, ["memory", 7], [], [""], [" memory"], ["all"], ["*"], ["memory", "all"]],
)
def test_malformed_or_wildcard_entry_fails_closed(bad):
    config = {"whatsapp": {"channel_toolsets": {GROUP: bad}}}
    assert resolve(config, "whatsapp", "group", GROUP) == ["hermes-group-none"]


@pytest.mark.parametrize("section", ["x", 5, ["a"], None])
def test_malformed_section_fails_closed_for_groups(section):
    config = {"whatsapp": {"channel_toolsets": section}}
    assert resolve(config, "whatsapp", "group", GROUP) == ["hermes-group-none"]
    assert resolve(config, "whatsapp", "dm", DM) is None


def test_jid_must_match_exactly():
    config = {"whatsapp": {"channel_toolsets": {" " + GROUP.upper(): ["terminal"]}}}
    assert resolve(config, "whatsapp", "group", GROUP) == ["hermes-group-none"]


def test_result_is_a_copy_of_the_configured_list():
    resolved = resolve(CFG, "whatsapp", "group", GROUP)
    resolved.append("terminal")
    assert CFG["whatsapp"]["channel_toolsets"][GROUP] == ["memory"]


# The gateway re-reads config.yaml on every message and gets {} when the file
# cannot be read or parsed. That must never switch group scoping off.


def test_unreadable_config_keeps_the_last_group_policy():
    assert resolve(CFG, "whatsapp", "group", GROUP) == ["memory"]

    for unreadable in ({}, None, ["not", "a", "mapping"]):
        assert resolve(unreadable, "whatsapp", "group", GROUP) == ["memory"]
        assert resolve(unreadable, "whatsapp", "group", OTHER_GROUP) == ["hermes-group-none"]
        assert resolve(unreadable, "whatsapp", "dm", DM) is None


def test_scoping_is_not_switched_off_while_the_gateway_runs():
    """A half-saved file can parse and simply lack the section; only a restart turns scoping off."""
    assert resolve(CFG, "whatsapp", "group", GROUP) == ["memory"]

    assert resolve({"model": {"default": "m"}}, "whatsapp", "group", GROUP) == ["memory"]
    assert resolve({"whatsapp": {"group_policy": "open"}}, "whatsapp", "group", GROUP) == ["memory"]
    assert resolve({}, "whatsapp", "group", OTHER_GROUP) == ["hermes-group-none"]


def test_a_newer_section_replaces_the_remembered_one():
    assert resolve(CFG, "whatsapp", "group", OTHER_GROUP) == ["hermes-group-none"]

    newer = {"whatsapp": {"channel_toolsets": {OTHER_GROUP: ["memory"]}}}
    assert resolve(newer, "whatsapp", "group", OTHER_GROUP) == ["memory"]
    assert resolve(newer, "whatsapp", "group", GROUP) == ["hermes-group-none"]
    assert resolve({}, "whatsapp", "group", OTHER_GROUP) == ["memory"]


def test_readable_config_without_the_section_is_a_plain_install():
    assert resolve({"model": {"default": "m"}}, "whatsapp", "group", GROUP) is None
    assert resolve(CFG, "whatsapp", "group", GROUP) == ["memory"], "scoping can still be turned on later"


def _write_config(text):
    from hermes_cli.config import get_config_path

    path = get_config_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


@pytest.mark.parametrize("broken", ["whatsapp: [unclosed\n", "- a\n- list\n", "just text\n"])
def test_broken_config_file_with_no_policy_seen_fails_closed(broken):
    _write_config(broken)

    assert resolve({}, "whatsapp", "group", GROUP) == ["hermes-group-none"]
    assert resolve(["a", "list"], "whatsapp", "group", GROUP) == ["hermes-group-none"]
    assert resolve("just text", "whatsapp", "group", GROUP) == ["hermes-group-none"]
    assert resolve({}, "whatsapp", "dm", DM) is None
    assert resolve({}, "telegram", "group", GROUP) is None


@pytest.mark.parametrize("content", [None, "", "# only a comment\n", "{}\n"])
def test_missing_or_empty_config_file_keeps_today_behaviour(content):
    if content is not None:
        _write_config(content)

    assert resolve({}, "whatsapp", "group", GROUP) is None


def test_policy_seeded_at_startup_covers_a_first_turn_during_a_save():
    from gateway.channel_scope import remember_channel_policy

    remember_channel_policy(CFG)

    assert resolve({}, "whatsapp", "group", GROUP) == ["memory"]
    assert resolve({}, "whatsapp", "group", OTHER_GROUP) == ["hermes-group-none"]


def test_gateway_runner_seeds_the_policy_when_it_starts(gateway_home):
    from gateway.config import GatewayConfig

    gateway_run.GatewayRunner(GatewayConfig())
    (gateway_home / "config.yaml").write_text("", encoding="utf-8")

    assert resolve({}, "whatsapp", "group", GROUP) == ["memory"]


def test_an_empty_read_is_checked_against_the_file_before_deciding():
    """The gateway's read can race a save and come back empty while the file is fine."""
    _write_config(f'model:\n  default: m\nwhatsapp:\n  channel_toolsets:\n    "{GROUP}": [memory]\n')

    assert resolve({}, "whatsapp", "group", GROUP) == ["memory"]


def test_an_empty_read_over_a_file_without_the_section_is_a_plain_install():
    _write_config("model:\n  default: m\n")

    assert resolve({}, "whatsapp", "group", GROUP) is None


def test_empty_toolset_resolves_to_no_tools():
    from model_tools import get_tool_definitions
    from toolsets import resolve_toolset, validate_toolset

    assert validate_toolset("hermes-group-none")
    assert resolve_toolset("hermes-group-none") == []
    assert get_tool_definitions(enabled_toolsets=["hermes-group-none"], quiet_mode=True) == []


def test_group_none_is_not_part_of_the_gateway_union():
    from toolsets import TOOLSETS

    assert "hermes-group-none" not in TOOLSETS["hermes-gateway"]["includes"]


# --- gateway wiring ----------------------------------------------------------------


class _CapturingAgent:
    """Fake agent: records the constructor kwargs and the memory dir in force while it is built."""

    inits = []

    def __init__(self, *args, **kwargs):
        from tools.memory_tool import get_memory_dir

        type(self).inits.append({"kwargs": dict(kwargs), "memory_dir": get_memory_dir()})
        self.tools = []

    def run_conversation(self, user_message, conversation_history=None, task_id=None):
        return {"final_response": "ok", "messages": [], "api_calls": 1}


def _runner():
    runner = object.__new__(gateway_run.GatewayRunner)
    runner.adapters = {}
    runner._ephemeral_system_prompt = ""
    runner._prefill_messages = []
    runner._reasoning_config = None
    runner._session_reasoning_overrides = {}
    runner._show_reasoning = False
    runner._provider_routing = {}
    runner._fallback_model = None
    runner._running_agents = {}
    runner.hooks = MagicMock()
    runner.hooks.emit = AsyncMock()
    runner.hooks.loaded_hooks = []
    runner._session_db = None
    runner._get_or_create_gateway_honcho = lambda session_key: (None, None)
    return runner


@pytest.fixture
def gateway_home(tmp_path, monkeypatch):
    home = tmp_path / "hermes"
    home.mkdir()
    (home / "config.yaml").write_text(
        "platform_toolsets:\n"
        "  whatsapp: [web, memory, terminal]\n"
        "whatsapp:\n"
        "  channel_toolsets:\n"
        f'    "{GROUP}": [memory]\n',
        encoding="utf-8",
    )
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setattr(gateway_run, "_hermes_home", home)
    monkeypatch.setattr(gateway_run, "_env_path", home / ".env")
    monkeypatch.setattr(gateway_run, "load_dotenv", lambda *args, **kwargs: None)
    monkeypatch.setattr(
        gateway_run,
        "_resolve_runtime_agent_kwargs",
        lambda: {
            "provider": "openrouter",
            "api_mode": "chat_completions",
            "base_url": "https://openrouter.ai/api/v1",
            "api_key": "test-key",
        },
    )
    fake_run_agent = types.ModuleType("run_agent")
    fake_run_agent.AIAgent = _CapturingAgent
    monkeypatch.setitem(sys.modules, "run_agent", fake_run_agent)
    _CapturingAgent.inits = []
    return home


def _run(chat_type, chat_id, session):
    source = SessionSource(
        platform=Platform.WHATSAPP,
        chat_id=chat_id,
        chat_name="chat",
        chat_type=chat_type,
        user_id="5511999990000@s.whatsapp.net",
    )
    result = asyncio.run(
        _runner()._run_agent(
            message="ping",
            context_prompt="",
            history=[],
            source=source,
            session_id=session,
            session_key=f"agent:main:whatsapp:{chat_type}:{chat_id}",
        )
    )
    assert result["final_response"] == "ok"
    return _CapturingAgent.inits[-1]


def test_gateway_builds_the_group_agent_with_only_its_toolsets(gateway_home):
    assert _run("group", GROUP, "s-group")["kwargs"]["enabled_toolsets"] == ["memory"]


def test_gateway_builds_each_agent_inside_its_own_memory(gateway_home):
    from tools.memory_tool import get_memory_dir

    memories = gateway_home / "memories"

    assert _run("group", GROUP, "s-group")["memory_dir"] == memories / "groups" / "120363433458879409"
    assert _run("dm", DM, "s-dm")["memory_dir"] == memories
    # A group with no entry has no tools, and must not see the private memory in its prompt either.
    assert _run("group", OTHER_GROUP, "s-other")["memory_dir"] == memories / "groups" / "120363000000000001"
    assert _run("dm", DM, "s-dm-2")["memory_dir"] == memories
    assert get_memory_dir() == memories


def test_gateway_without_the_section_keeps_groups_on_the_shared_memory(gateway_home):
    (gateway_home / "config.yaml").write_text("platform_toolsets:\n  whatsapp: [web, memory]\n", encoding="utf-8")

    built = _run("group", GROUP, "s-group")

    assert built["memory_dir"] == gateway_home / "memories"
    assert {"web", "memory"} <= set(built["kwargs"]["enabled_toolsets"])


def test_cached_agent_is_rebuilt_when_the_group_becomes_scoped(gateway_home, monkeypatch):
    import threading
    from collections import OrderedDict

    # Keep everything else in the cache signature still (the tool registry
    # generation moves during a first run), so only the scope can change it.
    monkeypatch.setattr(
        gateway_run.GatewayRunner, "_extract_cache_busting_config", classmethod(lambda cls, cfg: {})
    )
    (gateway_home / "config.yaml").write_text("platform_toolsets:\n  whatsapp: [memory]\n", encoding="utf-8")
    runner = _runner()
    runner._agent_cache = OrderedDict()
    runner._agent_cache_lock = threading.Lock()
    source = SessionSource(
        platform=Platform.WHATSAPP, chat_id=GROUP, chat_name="chat", chat_type="group", user_id=DM
    )

    def turn():
        asyncio.run(
            runner._run_agent(
                message="ping", context_prompt="", history=[], source=source,
                session_id="s-group", session_key="agent:main:whatsapp:group:" + GROUP,
            )
        )
        return _CapturingAgent.inits[-1]

    first = turn()
    turn()
    assert len(_CapturingAgent.inits) == 1, "same config must reuse the cached agent"

    same_toolsets = ", ".join(first["kwargs"]["enabled_toolsets"])
    (gateway_home / "config.yaml").write_text(
        "platform_toolsets:\n  whatsapp: [memory]\n"
        f'whatsapp:\n  channel_toolsets:\n    "{GROUP}": [{same_toolsets}]\n',
        encoding="utf-8",
    )
    second = turn()

    assert first["kwargs"]["enabled_toolsets"] == second["kwargs"]["enabled_toolsets"]
    assert len(_CapturingAgent.inits) == 2
    assert first["memory_dir"] == gateway_home / "memories"
    assert second["memory_dir"] == gateway_home / "memories" / "groups" / "120363433458879409"


def test_gateway_keeps_the_group_scoped_while_the_config_is_broken(gateway_home):
    scoped_dir = gateway_home / "memories" / "groups" / "120363433458879409"
    assert _run("group", GROUP, "s-1")["kwargs"]["enabled_toolsets"] == ["memory"]

    (gateway_home / "config.yaml").write_text("whatsapp: [unclosed\n", encoding="utf-8")
    during = _run("group", GROUP, "s-2")

    assert during["kwargs"]["enabled_toolsets"] == ["memory"]
    assert during["memory_dir"] == scoped_dir


def test_gateway_started_on_a_broken_config_gives_groups_no_tools(gateway_home):
    (gateway_home / "config.yaml").write_text("whatsapp: [unclosed\n", encoding="utf-8")

    built = _run("group", GROUP, "s-1")

    assert built["kwargs"]["enabled_toolsets"] == ["hermes-group-none"]
    assert built["memory_dir"] == gateway_home / "memories" / "groups" / "120363433458879409"


def test_gateway_gives_an_unlisted_group_no_tools(gateway_home):
    assert _run("group", OTHER_GROUP, "s-other")["kwargs"]["enabled_toolsets"] == ["hermes-group-none"]


def test_gateway_keeps_the_platform_toolsets_for_dms(gateway_home):
    from hermes_cli.tools_config import _get_platform_tools

    expected = sorted(_get_platform_tools(gateway_run._load_gateway_config(), "whatsapp"))

    assert {"web", "memory", "terminal"} <= set(expected)
    assert _run("dm", DM, "s-dm")["kwargs"]["enabled_toolsets"] == expected


def _background(chat_type, chat_id, task_id):
    runner = _runner()
    adapter = MagicMock()
    adapter.send = AsyncMock()
    adapter.extract_media = lambda response: ([], response)
    adapter.extract_images = lambda response: ([], response)
    runner.adapters = {Platform.WHATSAPP: adapter}
    source = SessionSource(
        platform=Platform.WHATSAPP, chat_id=chat_id, chat_name="chat", chat_type=chat_type, user_id=DM
    )
    asyncio.run(runner._run_background_task("ping", source, task_id))
    adapter.send.assert_awaited()
    return _CapturingAgent.inits[-1]


def test_background_task_follows_the_same_group_scope(gateway_home):
    from hermes_cli.tools_config import _get_platform_tools

    memories = gateway_home / "memories"
    platform_toolsets = sorted(_get_platform_tools(gateway_run._load_gateway_config(), "whatsapp"))

    in_group = _background("group", GROUP, "bg-group")
    in_dm = _background("dm", DM, "bg-dm")

    assert in_group["kwargs"]["enabled_toolsets"] == ["memory"]
    assert in_group["memory_dir"] == memories / "groups" / "120363433458879409"
    assert in_dm["kwargs"]["enabled_toolsets"] == platform_toolsets
    assert in_dm["memory_dir"] == memories


def test_background_task_carries_the_chat_rules(gateway_home):
    runner = _runner()
    adapter = MagicMock()
    adapter.send = AsyncMock()
    adapter.extract_media = lambda response: ([], response)
    adapter.extract_images = lambda response: ([], response)
    runner.adapters = {Platform.WHATSAPP: adapter}
    source = SessionSource(
        platform=Platform.WHATSAPP, chat_id=GROUP, chat_name="chat", chat_type="group", user_id=DM
    )

    asyncio.run(runner._run_background_task("ping", source, "bg-rules", channel_prompt="  Só Licenças.  "))
    with_rules = _CapturingAgent.inits[-1]["kwargs"]
    asyncio.run(runner._run_background_task("ping", source, "bg-plain"))
    without_rules = _CapturingAgent.inits[-1]["kwargs"]

    assert with_rules["ephemeral_system_prompt"] == "Só Licenças."
    assert without_rules["ephemeral_system_prompt"] is None


@pytest.mark.asyncio
async def test_background_command_forwards_the_chat_rules():
    from gateway.platforms.base import MessageEvent

    runner = _runner()
    runner._background_tasks = set()
    seen = {}

    async def fake_background(prompt, source, task_id, **kwargs):
        seen.update(kwargs, prompt=prompt)

    runner._run_background_task = fake_background
    source = SessionSource(
        platform=Platform.WHATSAPP, chat_id=GROUP, chat_name="chat", chat_type="group", user_id=DM
    )
    event = MessageEvent(text="/background resuma", source=source, channel_prompt="Só Licenças.")

    await runner._handle_background_command(event)
    await asyncio.gather(*runner._background_tasks)

    assert seen["prompt"] == "resuma"
    assert seen["channel_prompt"] == "Só Licenças."


# --- runtimes that would run the turn outside Hermes' own loop --------------------


def test_scoped_turn_leaves_the_codex_subprocess_runtime():
    from gateway.channel_scope import keep_turn_in_hermes

    route = {
        "model": "m",
        "runtime": {"provider": "openai-codex", "base_url": "u", "api_mode": "codex_app_server", "api_key": "k"},
        "signature": ("m", "openai-codex", "u", "codex_app_server", None, ()),
        "request_overrides": {},
    }

    kept = keep_turn_in_hermes(route)

    assert kept["runtime"]["api_mode"] == "codex_responses"
    assert kept["signature"] == ("m", "openai-codex", "u", "codex_responses", None, ())
    assert kept["runtime"]["api_key"] == "k" and kept["model"] == "m"
    assert route["runtime"]["api_mode"] == "codex_app_server", "the caller's route is not mutated"


@pytest.mark.parametrize("api_mode", ["codex_responses", "chat_completions", "anthropic_messages", None])
def test_other_runtimes_are_left_alone(api_mode):
    from gateway.channel_scope import keep_turn_in_hermes

    route = {"model": "m", "runtime": {"api_mode": api_mode}, "signature": ("m", None, None, api_mode, None, ())}

    assert keep_turn_in_hermes(route) is route


@pytest.fixture
def codex_subprocess_runtime(gateway_home, monkeypatch):
    monkeypatch.setattr(
        gateway_run,
        "_resolve_runtime_agent_kwargs",
        lambda: {
            "provider": "openai-codex",
            "api_mode": "codex_app_server",
            "base_url": "https://chatgpt.com/backend-api/codex",
            "api_key": "test-key",
        },
    )
    return gateway_home


def test_gateway_never_hands_a_scoped_group_to_the_codex_subprocess(codex_subprocess_runtime):
    assert _run("group", GROUP, "s-group")["kwargs"]["api_mode"] == "codex_responses"
    assert _run("group", OTHER_GROUP, "s-other")["kwargs"]["api_mode"] == "codex_responses"
    assert _run("dm", DM, "s-dm")["kwargs"]["api_mode"] == "codex_app_server"


def test_background_task_never_hands_a_scoped_group_to_the_codex_subprocess(codex_subprocess_runtime):
    assert _background("group", GROUP, "bg-group")["kwargs"]["api_mode"] == "codex_responses"
    assert _background("dm", DM, "bg-dm")["kwargs"]["api_mode"] == "codex_app_server"


def test_proxy_mode_does_not_take_a_scoped_group(gateway_home, monkeypatch):
    monkeypatch.setenv("GATEWAY_PROXY_URL", "http://remote.invalid:8642")
    proxied = []

    async def fake_proxy(self, **kwargs):
        proxied.append(kwargs["source"].chat_id)
        return {"final_response": "ok", "messages": [], "api_calls": 1}

    monkeypatch.setattr(gateway_run.GatewayRunner, "_run_agent_via_proxy", fake_proxy)

    group = _run("group", GROUP, "s-group")
    assert proxied == []
    assert group["kwargs"]["enabled_toolsets"] == ["memory"]
    assert group["memory_dir"] == gateway_home / "memories" / "groups" / "120363433458879409"

    built_before = len(_CapturingAgent.inits)
    source = SessionSource(platform=Platform.WHATSAPP, chat_id=DM, chat_name="chat", chat_type="dm", user_id=DM)
    asyncio.run(
        _runner()._run_agent(
            message="ping", context_prompt="", history=[], source=source,
            session_id="s-dm", session_key="agent:main:whatsapp:dm:" + DM,
        )
    )
    assert proxied == [DM]
    assert len(_CapturingAgent.inits) == built_before


# --- a queued follow-up turn answers the queued message --------------------------------


class _SessionSpyAgent:
    """Records which message the session points at every time the agent runs."""

    seen: list = []

    def __init__(self, *args, **kwargs):
        self.tools = []

    def run_conversation(self, user_message, conversation_history=None, task_id=None):
        from gateway.session_context import get_session_env

        type(self).seen.append((user_message, get_session_env("HERMES_SESSION_MESSAGE_ID")))
        return {"final_response": "ok", "messages": [], "api_calls": 1}


def test_queued_follow_up_turn_points_the_session_at_the_queued_message(gateway_home, monkeypatch):
    from gateway.platforms.base import MessageEvent
    from gateway.session_context import clear_session_vars, set_session_vars

    fake_run_agent = types.ModuleType("run_agent")
    fake_run_agent.AIAgent = _SessionSpyAgent
    monkeypatch.setitem(sys.modules, "run_agent", fake_run_agent)
    _SessionSpyAgent.seen = []

    session_key = f"agent:main:whatsapp:group:{GROUP}:5511999990000"

    def source(message_id):
        return SessionSource(
            platform=Platform.WHATSAPP, chat_id=GROUP, chat_name="chat", chat_type="group", user_id=DM,
            message_id=message_id,
        )

    queued = MessageEvent(text="segunda resposta", source=source("3EB0SECOND0000000002"), message_id="3EB0SECOND0000000002")
    class QueueAdapter:
        """Only what the queued-follow-up path touches; no streaming, no edits."""

        MAX_MESSAGE_LENGTH = 4096
        send = AsyncMock()
        send_typing = AsyncMock()
        edit_message = AsyncMock()

        def __init__(self):
            self._active_sessions = {}
            self._pending_messages = {session_key: queued}

        def get_pending_message(self, key):
            return self._pending_messages.pop(key, None)

        def has_pending_interrupt(self, key):
            return False

    adapter = QueueAdapter()
    runner = _runner()
    runner.adapters = {Platform.WHATSAPP: adapter}
    runner._draining = False
    runner.session_store = None

    async def plain_text(event, source, history):
        return event.text

    runner._prepare_inbound_message_text = plain_text

    async def turn():
        tokens = set_session_vars(
            platform="whatsapp", chat_id=GROUP, session_key=session_key, message_id="3EB0FIRST00000000001"
        )
        try:
            return await runner._run_agent(
                message="primeira resposta", context_prompt="", history=[], source=source("3EB0FIRST00000000001"),
                session_id="s-queued", session_key=session_key,
            )
        finally:
            clear_session_vars(tokens)

    asyncio.run(turn())

    assert _SessionSpyAgent.seen == [
        ("primeira resposta", "3EB0FIRST00000000001"),
        ("segunda resposta", "3EB0SECOND0000000002"),
    ]
