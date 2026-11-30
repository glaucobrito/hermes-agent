"""Ferramentas do gestor de Licenças: só valem na conversa do grupo configurado."""

from __future__ import annotations

import json
import pytest

import gateway.licencas_gestor as lg
import tools.licencas_tool as lt
from gateway.session_context import clear_session_vars, set_session_vars

GROUP = "120363433458879409@g.us"
OTHER_GROUP = "120363000000000001@g.us"
MESSAGE_ID = "3EB0REPLY00000000001"


class FakeGestor:
    group_jid = GROUP

    def __init__(self) -> None:
        self.calls: list[tuple] = []
        self.error: lg.GestorError | None = None

    async def registrar(self, message, **kwargs):
        self.calls.append(("registrar", message, kwargs))
        if self.error:
            raise self.error
        return {"registrado": True, "ja_estava_registrado": False, "proxima_cobranca": "15/12/2026"}

    async def consultar(self, message):
        self.calls.append(("consultar", message))
        return {"resumo": "Documentos na fila: 2"}

    def cobrancas_abertas(self):
        self.calls.append(("abertas",))
        return [{"codigo": "a1" * 20, "enviada_em": "30/11/2026", "texto": "Cobrança X"}]


@pytest.fixture
def gestor(monkeypatch):
    fake = FakeGestor()
    monkeypatch.setattr(lg, "load_config", lambda: object())
    monkeypatch.setattr(lg, "Gestor", lambda config: fake)
    lg._recent.clear()
    lg.remember_group_message({
        "messageId": MESSAGE_ID, "chatId": GROUP, "senderId": "5527990000052@s.whatsapp.net",
        "senderName": "Ana", "isGroup": True, "body": "15 dias", "timestamp": 1795870800,
    })
    return fake


@pytest.fixture
def session():
    tokens: list = []

    def enter(platform="whatsapp", chat_id=GROUP, message_id=MESSAGE_ID, session_key=None):
        key = session_key if session_key is not None else f"agent:main:whatsapp:group:{chat_id}:267383306489914@lid"
        tokens.extend(
            set_session_vars(platform=platform, chat_id=chat_id, message_id=message_id, session_key=key)
        )

    yield enter
    clear_session_vars(tokens)


def call(handler, args=None):
    return json.loads(handler(args or {}))


def test_registrar_passes_the_model_arguments_and_the_transport_message(gestor, session):
    session()

    result = call(lt._registrar, {"resumo": "Retornar em 15 dias.", "retorno_em_dias": 15, "situacao": "em_andamento"})

    name, message, kwargs = gestor.calls[0]
    assert name == "registrar"
    assert message.message_id == MESSAGE_ID and message.text == "15 dias"
    assert kwargs == {
        "resumo": "Retornar em 15 dias.", "retorno_em_dias": 15, "data_retorno": None,
        "situacao": "em_andamento", "codigo": None,
    }
    assert result == {"ok": True, "registrado": True, "ja_estava_registrado": False, "proxima_cobranca": "15/12/2026"}


def test_consultar_and_abertas_answer_in_the_group(gestor, session):
    session()

    assert call(lt._consultar) == {"ok": True, "resumo": "Documentos na fila: 2"}
    assert call(lt._cobrancas_abertas)["cobrancas"][0]["codigo"] == "a1" * 20


@pytest.mark.parametrize(
    "where",
    [
        {"chat_id": OTHER_GROUP},
        {"chat_id": "5527990000052@s.whatsapp.net"},
        {"platform": "telegram"},
        {"platform": "", "chat_id": ""},
    ],
)
def test_every_tool_refuses_outside_the_licencas_group(gestor, session, where):
    session(**where)

    for handler in (lt._registrar, lt._consultar, lt._cobrancas_abertas):
        result = call(handler, {"resumo": "x"})
        assert result["ok"] is False and result["erro"] == "fora_do_grupo"
    assert gestor.calls == []


@pytest.mark.parametrize("shared_key", [f"agent:main:whatsapp:group:{GROUP}", "", f"agent:main:whatsapp:group:{GROUP}:"])
def test_tools_refuse_a_session_shared_by_the_whole_group(gestor, session, shared_key):
    """One session for everyone lets the gateway merge messages of different people into one turn,
    keeping only the first sender. The tools then cannot tell who said what."""
    session(session_key=shared_key)

    for handler in (lt._registrar, lt._consultar, lt._cobrancas_abertas):
        assert call(handler, {"resumo": "x"})["erro"] == "sessao_compartilhada"
    assert gestor.calls == []


def test_tools_need_the_current_group_message(gestor, session):
    session(message_id="3EB0UNKNOWN000000001")

    for handler in (lt._registrar, lt._consultar):
        assert call(handler, {"resumo": "x"})["erro"] == "mensagem_nao_encontrada"
    assert gestor.calls == []


def test_gestor_error_reaches_the_model_as_a_plain_message(gestor, session):
    session()
    gestor.error = lg.GestorError("cobranca_ja_respondida", "Essa cobrança já teve resposta registrada.")

    result = call(lt._registrar, {"resumo": "Em andamento."})

    assert result == {"ok": False, "erro": "cobranca_ja_respondida", "mensagem": "Essa cobrança já teve resposta registrada."}


def test_unavailable_integration_is_reported_not_raised(monkeypatch, session):
    def off():
        raise lg.GestorError("desligado", "A integração de Licenças está desligada.")

    monkeypatch.setattr(lg, "load_config", off)
    session()

    assert call(lt._consultar)["erro"] == "desligado"


def test_toolset_holds_exactly_the_three_tools_and_no_platform_includes_it(monkeypatch, tmp_path):
    from model_tools import get_tool_definitions
    from toolsets import TOOLSETS, resolve_toolset

    config = tmp_path / "connector.json"
    config.write_text("{}", encoding="utf-8")
    monkeypatch.setenv(lg.CONFIG_ENV, str(config))

    names = {t["function"]["name"] for t in get_tool_definitions(enabled_toolsets=["licencas"], quiet_mode=True)}

    assert names == {"licencas_registrar", "licencas_consultar", "licencas_cobrancas_abertas"}
    for name, definition in TOOLSETS.items():
        if name != "licencas":
            assert "licencas" not in definition.get("includes", []), name
    assert not set(resolve_toolset("hermes-whatsapp")) & names
    assert not set(resolve_toolset("hermes-cli")) & names


def test_tools_are_hidden_when_the_host_has_no_licencas_configuration(monkeypatch, tmp_path):
    monkeypatch.setenv(lg.CONFIG_ENV, str(tmp_path / "absent.json"))

    assert lt._available() is False


def test_registrar_schema_cannot_close_or_dismiss_a_document():
    properties = lt.REGISTRAR_SCHEMA["parameters"]["properties"]

    assert set(properties["situacao"]["enum"]) == set(lg.SITUACOES)
    assert lg.SITUACOES.keys().isdisjoint({"concluido", "sem_acao_necessaria"})
    assert set(lg.SITUACOES.values()).isdisjoint({lg.lc.OperationalStatus.COMPLETED, lg.lc.OperationalStatus.NO_ACTION_NEEDED})
    assert lt.REGISTRAR_SCHEMA["parameters"]["required"] == ["resumo"]


def test_session_is_read_in_the_calling_thread_not_inside_the_async_part(gestor, session):
    """The Portal call runs on another loop; the chat it belongs to is decided before that."""
    import threading

    session()
    seen = {}

    async def registrar(message, **kwargs):
        seen["thread"] = threading.current_thread().name
        seen["message"] = message.message_id
        return {"registrado": True, "ja_estava_registrado": False, "proxima_cobranca": None}

    gestor.registrar = registrar

    assert call(lt._registrar, {"resumo": "Em andamento."})["ok"] is True
    assert seen["message"] == MESSAGE_ID
