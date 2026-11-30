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


def test_gateway_gives_an_unlisted_group_no_tools(gateway_home):
    assert _run("group", OTHER_GROUP, "s-other")["kwargs"]["enabled_toolsets"] == ["hermes-group-none"]


def test_gateway_keeps_the_platform_toolsets_for_dms(gateway_home):
    from hermes_cli.tools_config import _get_platform_tools

    expected = sorted(_get_platform_tools(gateway_run._load_gateway_config(), "whatsapp"))

    assert {"web", "memory", "terminal"} <= set(expected)
    assert _run("dm", DM, "s-dm")["kwargs"]["enabled_toolsets"] == expected
