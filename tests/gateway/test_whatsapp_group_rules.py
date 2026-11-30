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
