"""Per-chat rules for WhatsApp groups: the ``channel_prompts`` Telegram already has."""

from unittest.mock import AsyncMock

import pytest

from gateway.config import Platform, PlatformConfig, load_gateway_config

GROUP = "120363433458879409@g.us"
OTHER_GROUP = "120363000000000001@g.us"


def _adapter(extra):
    from gateway.platforms.whatsapp import WhatsAppAdapter

    adapter = object.__new__(WhatsAppAdapter)
    adapter.platform = Platform.WHATSAPP
    adapter.config = PlatformConfig(enabled=True, extra=dict(extra, require_mention=False))
    adapter._message_handler = AsyncMock()
    adapter._dm_policy = "open"
    adapter._allow_from = set()
    adapter._group_policy = "open"
    adapter._group_allow_from = set()
    adapter._mention_patterns = adapter._compile_mention_patterns()
    adapter._free_response_chats = adapter._whatsapp_free_response_chats()
    return adapter


def _group_message(chat_id):
    return {
        "isGroup": True,
        "body": "o alvará da filial 3 saiu",
        "chatId": chat_id,
        "senderId": "5511999990000@s.whatsapp.net",
        "messageId": "3EB0A1B2C3D4E5F60718",
        "mentionedIds": [],
        "botIds": ["15551230000@s.whatsapp.net"],
        "quotedParticipant": "",
    }


def _dm_message():
    return {
        "isGroup": False,
        "body": "oi",
        "chatId": "5511999990000@s.whatsapp.net",
        "senderId": "5511999990000@s.whatsapp.net",
        "from": "5511999990000@s.whatsapp.net",
        "messageId": "3EB0A1B2C3D4E5F60719",
        "botIds": [],
        "mentionedIds": [],
    }


@pytest.mark.asyncio
async def test_group_message_carries_its_channel_prompt():
    adapter = _adapter({"channel_prompts": {GROUP: "Só Licenças."}})

    event = await adapter._build_message_event(_group_message(GROUP))

    assert event is not None
    assert event.channel_prompt == "Só Licenças."


@pytest.mark.asyncio
async def test_other_chats_get_no_channel_prompt():
    adapter = _adapter({"channel_prompts": {GROUP: "Só Licenças."}})

    other = await adapter._build_message_event(_group_message(OTHER_GROUP))
    dm = await adapter._build_message_event(_dm_message())

    assert other is not None and other.channel_prompt is None
    assert dm is not None and dm.channel_prompt is None


@pytest.mark.asyncio
async def test_no_channel_prompts_section_keeps_today_behaviour():
    event = await _adapter({})._build_message_event(_group_message(GROUP))

    assert event is not None
    assert event.channel_prompt is None


@pytest.mark.asyncio
@pytest.mark.parametrize("section", ["texto", 5, ["a"], {GROUP: "   "}, {GROUP: None}])
async def test_malformed_or_blank_prompt_is_treated_as_absent(section):
    event = await _adapter({"channel_prompts": section})._build_message_event(_group_message(GROUP))

    assert event is not None
    assert event.channel_prompt is None


def test_config_yaml_channel_prompts_reach_the_adapter(monkeypatch, tmp_path):
    hermes_home = tmp_path / ".hermes"
    hermes_home.mkdir()
    (hermes_home / "config.yaml").write_text(
        "whatsapp:\n"
        "  channel_prompts:\n"
        f'    "{GROUP}": |\n'
        "      Só Licenças.\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("HERMES_HOME", str(hermes_home))

    config = load_gateway_config()

    assert config.platforms[Platform.WHATSAPP].extra["channel_prompts"] == {GROUP: "Só Licenças.\n"}


# --- who may talk in a group: WHATSAPP_GROUP_ALLOWED_CHATS ---------------------------


def _authorizing_runner(monkeypatch, **env):
    import gateway.run as gateway_run
    from gateway.config import GatewayConfig

    for name in (
        "WHATSAPP_ALLOWED_USERS", "WHATSAPP_ALLOW_ALL_USERS", "WHATSAPP_GROUP_ALLOWED_CHATS",
        "GATEWAY_ALLOWED_USERS", "GATEWAY_ALLOW_ALL_USERS",
    ):
        monkeypatch.delenv(name, raising=False)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    return gateway_run.GatewayRunner(GatewayConfig())


def _source(chat_type, chat_id, user_id):
    from gateway.session import SessionSource

    return SessionSource(
        platform=Platform.WHATSAPP, chat_id=chat_id, chat_type=chat_type, user_id=user_id, user_name="x"
    )


OWNER = "5511999990000@s.whatsapp.net"
COLLEAGUE = "5511888880000@s.whatsapp.net"


def test_listed_group_admits_its_participants_and_nothing_else(monkeypatch):
    runner = _authorizing_runner(
        monkeypatch, WHATSAPP_ALLOWED_USERS="5511999990000", WHATSAPP_GROUP_ALLOWED_CHATS=GROUP
    )

    assert runner._is_user_authorized(_source("group", GROUP, COLLEAGUE)) is True
    assert runner._is_user_authorized(_source("group", OTHER_GROUP, COLLEAGUE)) is False
    assert runner._is_user_authorized(_source("dm", COLLEAGUE, COLLEAGUE)) is False


def test_without_the_group_list_only_allowed_users_talk_in_groups(monkeypatch):
    runner = _authorizing_runner(monkeypatch, WHATSAPP_ALLOWED_USERS="5511999990000")

    assert runner._is_user_authorized(_source("group", GROUP, COLLEAGUE)) is False
    assert runner._is_user_authorized(_source("group", GROUP, OWNER)) is True


def test_group_list_wildcard_opens_nothing_on_whatsapp(monkeypatch):
    runner = _authorizing_runner(
        monkeypatch, WHATSAPP_ALLOWED_USERS="5511999990000", WHATSAPP_GROUP_ALLOWED_CHATS="*"
    )

    assert runner._is_user_authorized(_source("group", GROUP, COLLEAGUE)) is False


# --- group messages are remembered for the group tools -------------------------------


@pytest.mark.asyncio
async def test_group_event_carries_its_message_id_and_is_remembered():
    import gateway.licencas_gestor as lg

    lg._recent.clear()
    adapter = _adapter({})

    event = await adapter._build_message_event(_group_message(GROUP))

    assert event.source.message_id == "3EB0A1B2C3D4E5F60718"
    remembered = lg.recent_message(GROUP, "3EB0A1B2C3D4E5F60718")
    assert remembered is not None and remembered.text == "o alvará da filial 3 saiu"


@pytest.mark.asyncio
async def test_dm_event_is_left_as_it_was():
    import gateway.licencas_gestor as lg

    lg._recent.clear()

    event = await _adapter({})._build_message_event(_dm_message())

    assert event.source.message_id is None
    assert len(lg._recent) == 0


@pytest.mark.asyncio
async def test_a_failure_to_remember_never_drops_the_message(monkeypatch):
    import gateway.licencas_gestor as lg

    def boom(_data):
        raise RuntimeError("x")

    monkeypatch.setattr(lg, "remember_group_message", boom)

    event = await _adapter({})._build_message_event(_group_message(GROUP))

    assert event is not None and event.text == "o alvará da filial 3 saiu"


# --- a chat with rules may stay quiet -------------------------------------------------


def _sending_adapter(extra):
    from unittest.mock import MagicMock

    from tests.gateway.test_whatsapp_formatting import _AsyncCM, _make_adapter

    adapter = _make_adapter()
    adapter.config.extra = dict(extra)
    response = MagicMock(status=200)
    response.json = AsyncMock(return_value={"messageId": "3EB0OUT0000000000001"})
    adapter._http_session.post = MagicMock(return_value=_AsyncCM(response))
    return adapter


@pytest.mark.asyncio
@pytest.mark.parametrize("reply", ["[SILENT]", " [silent]\n", "[SILENT]\n\n— modelo · 1.2s", "[SILENT] nada a dizer"])
async def test_silent_reply_is_not_sent_to_a_chat_with_rules(reply):
    adapter = _sending_adapter({"channel_prompts": {GROUP: "Só Licenças."}})

    result = await adapter.send(GROUP, reply)

    assert result.success is True and result.message_id is None
    assert adapter._http_session.post.call_count == 0


@pytest.mark.asyncio
async def test_ordinary_replies_and_chats_without_rules_are_sent_as_before():
    owner_dm = "5511999990000@s.whatsapp.net"
    adapter = _sending_adapter({"channel_prompts": {GROUP: "Só Licenças.", owner_dm: "Regras do privado."}})

    assert (await adapter.send(GROUP, "Registrado. Próxima cobrança em 15/12/2026.")).success is True
    assert (await adapter.send(GROUP, "Sobre [SILENT]: não é um comando.")).success is True
    assert (await adapter.send(OTHER_GROUP, "[SILENT]")).success is True
    assert (await adapter.send("5511888880000@s.whatsapp.net", "[SILENT]")).success is True
    # A DM never goes quiet, even when it has rules of its own.
    assert (await adapter.send(owner_dm, "[SILENT]")).success is True

    assert adapter._http_session.post.call_count == 5


@pytest.mark.asyncio
async def test_messages_the_bot_sends_to_a_group_are_remembered_as_its_own():
    import gateway.licencas_gestor as lg

    lg._bot_messages.clear()
    adapter = _sending_adapter({})

    await adapter.send(GROUP, "Daqui quantos dias posso retornar para cobrar sobre esse tema?")
    await adapter.send("5511999990000@s.whatsapp.net", "oi")

    assert lg.is_bot_message(GROUP, "3EB0OUT0000000000001") is True
    assert len(lg._bot_messages) == 1
