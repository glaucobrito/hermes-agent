"""Ferramentas do gestor de Alvarás/Licenças (toolset ``licencas``).

Só fazem sentido na conversa do grupo configurado para Licenças: cada chamada confere a plataforma e
a conversa da sessão antes de falar com o Portal. O modelo fornece a interpretação (resumo, situação,
dias até o retorno); quem falou, qual mensagem e qual cobrança vêm do transporte.
"""

from __future__ import annotations

import json
from typing import Any

from tools.registry import registry

_NOT_HERE = "Estas ferramentas só funcionam no grupo de Alvarás/Licenças."


def _fail(code: str, detail: str) -> str:
    return json.dumps({"ok": False, "erro": code, "mensagem": detail}, ensure_ascii=False)


def _gestor_for_this_chat() -> tuple[Any, Any]:
    """``(gestor, mensagem atual)`` quando a sessão é a conversa do grupo de Licenças."""
    from gateway import licencas_gestor as lg
    from gateway.session_context import get_session_env

    gestor = lg.Gestor(lg.load_config())
    platform = get_session_env("HERMES_SESSION_PLATFORM")
    chat_id = get_session_env("HERMES_SESSION_CHAT_ID")
    if platform != "whatsapp" or chat_id != gestor.group_jid:
        raise lg.GestorError("fora_do_grupo", _NOT_HERE)
    # Uma sessão por participante (group_sessions_per_user, o padrão). Numa sessão única do grupo
    # o gateway junta mensagens de pessoas diferentes num turno e guarda só o primeiro remetente.
    own_session = f"agent:main:whatsapp:group:{chat_id}:"
    session_key = get_session_env("HERMES_SESSION_KEY")
    if not session_key.startswith(own_session) or session_key == own_session:
        raise lg.GestorError(
            "sessao_compartilhada",
            "As ferramentas de Licenças exigem uma conversa por participante (group_sessions_per_user).",
        )
    message = lg.recent_message(chat_id, get_session_env("HERMES_SESSION_MESSAGE_ID"))
    return gestor, message


def _need_message(message: Any) -> Any:
    from gateway import licencas_gestor as lg

    if message is None:
        raise lg.GestorError(
            "mensagem_nao_encontrada",
            "Não encontrei a mensagem atual do grupo. Peça para a pessoa enviar de novo.",
        )
    return message


def _answer(operation: Any) -> str:
    """Roda ``operation(gestor, mensagem)`` para a conversa desta sessão e devolve o JSON da ferramenta.

    A sessão (plataforma, conversa, mensagem) é lida AQUI, na thread que chamou a ferramenta; só a
    conversa com o Portal vai para o laço assíncrono.
    """
    from gateway import licencas_gestor as lg
    from model_tools import _run_async

    try:
        gestor, message = _gestor_for_this_chat()
        result = operation(gestor, message)
        if hasattr(result, "__await__"):
            result = _run_async(result)
    except lg.GestorError as error:
        return _fail(error.code, error.detail)
    return json.dumps({"ok": True, **result}, ensure_ascii=False)


def _registrar(args: dict, **_kw: Any) -> str:
    return _answer(
        lambda gestor, message: gestor.registrar(
            _need_message(message),
            resumo=args.get("resumo"),
            retorno_em_dias=args.get("retorno_em_dias"),
            data_retorno=args.get("data_retorno"),
            situacao=args.get("situacao"),
            codigo=args.get("codigo"),
        )
    )


def _consultar(_args: dict, **_kw: Any) -> str:
    return _answer(lambda gestor, message: gestor.consultar(_need_message(message)))


def _cobrancas_abertas(_args: dict, **_kw: Any) -> str:
    return _answer(lambda gestor, _message: {"cobrancas": gestor.cobrancas_abertas()})


def _available() -> bool:
    from gateway import licencas_gestor as lg

    return lg.is_configured()


REGISTRAR_SCHEMA = {
    "name": "licencas_registrar",
    "description": (
        "Registra no Portal a resposta que um participante acabou de dar a uma cobrança de "
        "Alvará/Licença. Use UMA vez por cobrança, quando já souber a situação e em quantos dias "
        "voltar a cobrar: depois do primeiro registro a cobrança não aceita outro. Quem respondeu "
        "(vira o responsável) e a mensagem são os da mensagem atual do grupo. A cobrança é a que "
        "a pessoa citou, a do código que ela colou, ou a que ela vinha respondendo nesta conversa. "
        "Se nada disso existir a ferramenta recusa: aí veja licencas_cobrancas_abertas e informe o "
        "código da cobrança que corresponde ao que a pessoa disse. Não altera validade nem conclui "
        "documento: isso é feito no Portal."
    ),
    "parameters": {
        "type": "object",
        "properties": {
            "resumo": {
                "type": "string",
                "description": "O que a pessoa informou, em uma ou duas frases fiéis ao que ela disse.",
            },
            "retorno_em_dias": {
                "type": "integer",
                "minimum": 1,
                "maximum": 365,
                "description": "Em quantos dias voltar a cobrar, quando a pessoa respondeu em dias.",
            },
            "data_retorno": {
                "type": "string",
                "description": "Data em que voltar a cobrar (AAAA-MM-DD), quando a pessoa respondeu com uma data. Use este ou retorno_em_dias, nunca os dois.",
            },
            "situacao": {
                "type": "string",
                "enum": ["em_andamento", "aguardando_terceiro", "aguardando_orgao_publico", "bloqueado"],
                "description": "Só quando a resposta deixar a situação clara. Omita na dúvida.",
            },
            "codigo": {
                "type": "string",
                "description": "Código da cobrança (40 caracteres, de licencas_cobrancas_abertas). Só quando a pessoa não citou nenhuma cobrança nem vinha respondendo a uma; nunca para contrariar a citação.",
            },
        },
        "required": ["resumo"],
    },
}

CONSULTAR_SCHEMA = {
    "name": "licencas_consultar",
    "description": (
        "Consulta no Portal o resumo da fila de Alvarás/Licenças (quantos documentos em cada "
        "situação, risco crítico, sem cobrança agendada). Use quando alguém do grupo pedir o "
        "resumo ou a situação geral. Não traz nome de documento."
    ),
    "parameters": {"type": "object", "properties": {}},
}

ABERTAS_SCHEMA = {
    "name": "licencas_cobrancas_abertas",
    "description": (
        "Lista as cobranças já enviadas ao grupo que ainda não tiveram resposta registrada, com o "
        "texto e o código de cada uma. Use para saber a qual cobrança uma resposta sem citação se refere."
    ),
    "parameters": {"type": "object", "properties": {}},
}

registry.register(
    name="licencas_registrar",
    toolset="licencas",
    schema=REGISTRAR_SCHEMA,
    handler=_registrar,
    check_fn=_available,
    emoji="📋",
)
registry.register(
    name="licencas_consultar",
    toolset="licencas",
    schema=CONSULTAR_SCHEMA,
    handler=_consultar,
    check_fn=_available,
    emoji="📋",
)
registry.register(
    name="licencas_cobrancas_abertas",
    toolset="licencas",
    schema=ABERTAS_SCHEMA,
    handler=_cobrancas_abertas,
    check_fn=_available,
    emoji="📋",
)
