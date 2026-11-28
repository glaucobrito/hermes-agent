"""Textos puros do bot de Licenças no grupo (unidade U6 do isolamento).

Requisito -> spec (docs/plans/licencas-connector-messages-bdd.md; DELTA-ISOLAMENTO-2026-11-28 U6,
A2-CONSUMER-COMPLEMENTO §4 T-01…T-19, §5 T-20…T-22, §10 ``licencas_messages`` e BEC §4 janela D2):

* Funções puras de valores já tipados. Sem E/S, sem ambiente, sem relógio (nem ``datetime.now``), sem
  modelo, sem rede, sem log. O instante a avaliar entra sempre como argumento (``datetime`` aware).
* Os textos são literais do contrato, sem nome, número, data, status ou documento inventados. Só entram
  datas do recibo do banco (T-01/T-02) ou a data que o parser resolveu (T-17), em Brasília. Nunca
  entram texto de pessoa, código, JID, UUID, nome exibido nem mensagem de erro do Portal.
* ``delivery_window_open`` é a janela D2 (segunda a sexta, 07:30 <= hora < 18:00, ``America/Sao_Paulo``,
  feriado útil incluído) avaliada em Brasília, nunca no fuso do processo.
* Quem fala, quando fala e quando silencia (B2.1) é do chamador (U7); aqui só se renderiza. Combinação
  de argumentos que o contrato não prevê falha com ``MessageError`` (só o nome do campo; nunca o valor)
  em vez de gerar um texto que o banco não confirmou.
* Tipos e validações vêm de ``licencas_client`` (``_instant``, ``_ERROR_CODE``) e de
  ``licencas_reply_parser`` (``TIMEZONE``, enums); nada é copiado.

Não há entrada (U7), cobrança (U8) nem ciclo (U9) aqui. Importar não faz E/S: o ``zoneinfo`` só lê o
banco de fusos na primeira avaliação de data.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime, time
from typing import Final, NoReturn
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from gateway import licencas_client as lc
from gateway import licencas_reply_parser as rp
from gateway.licencas_client import AppliedReceipt, ClarificationReason, FollowupItem
from gateway.licencas_reply_parser import DateStatus, NoCommand, ParsedReply

MAX_OUTBOUND_CHARS: Final = 3500

_WINDOW_OPENS: Final = time(7, 30)
_WINDOW_CLOSES: Final = time(18, 0)
_LAST_BUSINESS_WEEKDAY: Final = 4  # sexta (``datetime.weekday``: segunda = 0)
_SUMMARY_MAX_ITEMS: Final = 500
_WEEKDAYS: Final = (
    "segunda-feira",
    "terça-feira",
    "quarta-feira",
    "quinta-feira",
    "sexta-feira",
    "sábado",
    "domingo",
)

# T-01, T-01b, T-02, T-03 (§4 B2.7)
_APPLIED: Final = "Registrado no Portal."
_DATE_ONLY: Final = "Data registrada no Portal. Não encontrei andamento nesta mensagem."
_PROGRESS_ONLY: Final = "Andamento registrado no Portal."
_OUTSIDE_WINDOW: Final = (
    "Essa data fica fora do horário de cobrança (segunda a sexta, 7h30 às 18h); "
    "a mensagem sai na abertura seguinte."
)
_OWNER: Final = "Você ficou como responsável por este acompanhamento."
_NO_SCHEDULE: Final = (
    "Este documento está sem cobrança agendada. Para agendar, defina a data no Portal."
)
_NOT_SCHEDULED_REASON: Final = {
    DateStatus.NONE: "a mensagem não traz a data",
    DateStatus.MULTIPLE: "a mensagem traz mais de uma data",
    DateStatus.INVALID: "a data informada não existe",
    DateStatus.DECLARED_NONE: "você informou que não há data",
    DateStatus.UNRECOGNIZED: "não entendi a data (use dd/mm/aaaa)",
}

# T-10…T-19 (§4 B2.7)
_BY_REASON: Final = {
    ClarificationReason.TEXT_TRUNCATED: (
        "Não registrei: a mensagem é longa demais e chegou cortada. "
        "Envie um resumo de até 2.000 caracteres, citando a mensagem de cobrança."
    ),
    ClarificationReason.MISSING_CORRELATION: (
        "Não registrei: não sei a qual documento esta mensagem se refere. "
        "Responda citando a mensagem de cobrança ou cole o código dela."
    ),
    ClarificationReason.CORRELATION_INVALID: (
        "Não registrei: o código ou a mensagem citada não correspondem a uma cobrança "
        "deste grupo. Confira o código ou cite a mensagem de cobrança."
    ),
    ClarificationReason.CORRELATION_STALE: (
        "Não registrei: esta cobrança já foi respondida ou o acompanhamento mudou "
        "depois dela. Para atualizar agora, use o Portal; aqui no grupo, responda à "
        "próxima cobrança."
    ),
}
_BY_DETAIL: Final = {
    NoCommand.MULTIPLE_CODES: (
        "Não registrei: a mensagem traz mais de um código. Envie uma resposta por documento."
    ),
    NoCommand.EMPTY: (
        "Não registrei: não encontrei andamento nem data na mensagem. "
        "Responda com o andamento e a data da próxima cobrança (dd/mm/aaaa)."
    ),
    NoCommand.TEXT_TOO_LONG: (
        "Não registrei: o texto passa de 2.000 caracteres. "
        "Envie um resumo, citando a mensagem de cobrança."
    ),
}
_PAST_DATE_REFUSAL: Final = "invalid_date"
_PAST_DATE: Final = (
    "Não registrei: a data informada ({date}) não é futura. Responda de novo citando a "
    "cobrança, com uma data a partir de amanhã; se for de outro ano, escreva o ano "
    "(dd/mm/aaaa)."
)
_PATCH_REFUSED: Final = (
    "Não registrei: o Portal recusou os dados desta resposta. Responda de novo citando "
    "a cobrança, com o andamento e a data (dd/mm/aaaa)."
)
_NOT_RECORDED: Final = (
    "Não registrei esta mensagem. Para registrar, responda citando a mensagem de "
    "cobrança, com o andamento e a data (dd/mm/aaaa)."
)

# T-20…T-22 (§5 B3.5)
_SUMMARY_TITLE: Final = "*Acompanhamento de licenças — resumo*"
_SUMMARY_STATUSES: Final = (
    (lc.OperationalStatus.NEEDS_UPDATE, "Precisa atualização"),
    (lc.OperationalStatus.IN_PROGRESS, "Em andamento"),
    (lc.OperationalStatus.WAITING_THIRD_PARTY, "Aguardando terceiro"),
    (lc.OperationalStatus.WAITING_PUBLIC_AGENCY, "Aguardando órgão"),
    (lc.OperationalStatus.BLOCKED, "Bloqueado"),
)
_SUMMARY_MORE: Final = (
    "A fila tem mais de 500 documentos; este resumo cobre os 500 primeiros."
)
_SUMMARY_FOOTER: Final = "Os documentos e os detalhes estão no Portal."
_SUMMARY_EMPTY: Final = "Nenhum documento na fila de acompanhamento neste momento."
_QUERY_UNAVAILABLE: Final = (
    "Não consegui consultar o Portal agora. Tente de novo em alguns minutos."
)


class MessageError(Exception):
    """Argumento fora do contrato. Nomeia só o campo; nunca o valor recebido."""

    def __init__(self, field_name: str) -> None:
        super().__init__(f"licencas messages: invalid field={field_name}")
        self.field = field_name


def _reject(field_name: str) -> NoReturn:
    raise MessageError(field_name) from None


def _brasilia_zone() -> ZoneInfo:
    try:
        return ZoneInfo(rp.TIMEZONE)
    except ZoneInfoNotFoundError:  # sweep-ok: vira MessageError
        _reject("timezone")


def _in_brasilia(moment: datetime, field_name: str) -> datetime:
    try:
        return moment.astimezone(_brasilia_zone())
    except (OverflowError, ValueError):  # sweep-ok: vira MessageError
        _reject(field_name)


def _local_instant(value: object, field_name: str) -> datetime:
    """Instante ISO-8601 (forma e calendário do cliente) no relógio de parede de Brasília."""
    raw = lc._instant(value, field_name, _reject)
    try:
        moment = datetime.fromisoformat(raw)
    except ValueError:  # sweep-ok: vira MessageError
        _reject(field_name)
    return _in_brasilia(moment, field_name)


def _day(local: datetime) -> str:
    return f"{local.day:02d}/{local.month:02d}/{local.year:04d}"


def delivery_window_open(at: datetime) -> bool:
    """Janela D2: segunda a sexta, 07:30 <= hora < 18:00 em Brasília (``at`` aware, de qualquer fuso)."""
    if not isinstance(at, datetime) or at.utcoffset() is None:
        _reject("at")
    local = _in_brasilia(at, "at")
    return (
        local.weekday() <= _LAST_BUSINESS_WEEKDAY
        and _WINDOW_OPENS <= local.time() < _WINDOW_CLOSES
    )


def _checked_reply(parsed: object) -> ParsedReply:
    if not isinstance(parsed, ParsedReply) or not isinstance(
        parsed.date_status, DateStatus
    ):
        _reject("parsed")
    if parsed.summary is not None and (
        not isinstance(parsed.summary, str) or not parsed.summary
    ):
        _reject("parsed")
    scheduled = parsed.date_status is DateStatus.OK
    if scheduled != (parsed.due_at is not None):
        _reject("parsed")
    if parsed.due_at is not None:
        lc._instant(parsed.due_at, "parsed", _reject)
    if not scheduled and parsed.summary is None:
        _reject("parsed.summary")
    return parsed


def render_applied(receipt: AppliedReceipt, parsed: ParsedReply) -> str:
    """T-01/T-01b (agendou) ou T-02 (andamento sem agendamento), com a agenda do recibo do banco."""
    if not isinstance(receipt, AppliedReceipt):
        _reject("receipt")
    reply = _checked_reply(parsed)
    contact = receipt.current_next_contact
    if contact is not None and not isinstance(contact, lc.ScheduledContact):
        _reject("receipt.current_next_contact")
    when = (
        None
        if contact is None
        else _local_instant(contact.due_at, "receipt.current_next_contact.due_at")
    )
    if reply.date_status is DateStatus.OK:
        if when is None:
            _reject("receipt.current_next_contact")
        lines = [
            _APPLIED if reply.summary is not None else _DATE_ONLY,
            f"Próxima cobrança: {_day(when)} ({_WEEKDAYS[when.weekday()]}), "
            f"{when.hour}h{when.minute:02d}.",
        ]
        if not delivery_window_open(when):
            lines.append(_OUTSIDE_WINDOW)
    else:
        lines = [
            _PROGRESS_ONLY,
            f"Não agendei a próxima cobrança: {_NOT_SCHEDULED_REASON[reply.date_status]}.",
            _NO_SCHEDULE
            if when is None
            else f"A cobrança já agendada para {_day(when)} continua valendo.",
        ]
    lines.append(_OWNER)
    return "\n".join(lines)


def render_applied_plain() -> str:
    """T-03: repetição em que o recibo não pôde ser relido."""
    return _APPLIED


def render_clarification(
    reason: ClarificationReason,
    *,
    detail: NoCommand | None,
    refusal_code: str | None,
    due_at: str | None,
) -> str:
    """T-10…T-18. ``detail`` só em ``unrecognized_command``; ``refusal_code``/``due_at`` só em ``patch_rejected``."""
    if not isinstance(reason, ClarificationReason):
        _reject("reason")
    if reason is not ClarificationReason.UNRECOGNIZED_COMMAND and detail is not None:
        _reject("detail")
    if reason is not ClarificationReason.PATCH_REJECTED:
        if refusal_code is not None:
            _reject("refusal_code")
        if due_at is not None:
            _reject("due_at")
    if reason is ClarificationReason.UNRECOGNIZED_COMMAND:
        if not isinstance(detail, NoCommand):
            _reject("detail")
        return _BY_DETAIL[detail]
    if reason is ClarificationReason.PATCH_REJECTED:
        return _patch_rejected(refusal_code, due_at)
    return _BY_REASON[reason]


def _patch_rejected(refusal_code: object, due_at: object) -> str:
    code = lc._text(refusal_code, "refusal_code", _reject, lc._ERROR_CODE)
    if code != _PAST_DATE_REFUSAL:
        if due_at is not None:
            _reject("due_at")
        return _PATCH_REFUSED
    return _PAST_DATE.format(date=_day(_local_instant(due_at, "due_at")))


def render_not_recorded() -> str:
    """T-19: repetição após reinício sem motivo conhecido."""
    return _NOT_RECORDED


def render_summary(items: Sequence[FollowupItem], *, more_pages: bool) -> str:
    """T-20 (contagens) ou T-21 (fila vazia). ``more_pages``: o limite de 500 itens foi atingido."""
    if not isinstance(more_pages, bool):
        _reject("more_pages")
    if (
        not isinstance(items, Sequence)
        or isinstance(items, str | bytes)
        or len(items) > _SUMMARY_MAX_ITEMS
    ):
        _reject("items")
    allowed = {status for status, _ in _SUMMARY_STATUSES}
    for entry in items:
        if (
            not isinstance(entry, FollowupItem)
            or entry.operational_status not in allowed
        ):
            _reject("items")
    if more_pages and len(items) != _SUMMARY_MAX_ITEMS:
        _reject("more_pages")
    if not items:
        return _SUMMARY_EMPTY
    lines = [_SUMMARY_TITLE, f"Documentos na fila: {len(items)}"]
    for status, label in _SUMMARY_STATUSES:
        count = sum(1 for entry in items if entry.operational_status is status)
        if count:
            lines.append(f"{label}: {count}")
    critical = sum(1 for entry in items if entry.risk_level is lc.RiskLevel.CRITICAL)
    if critical:
        lines.append(f"Risco crítico: {critical}")
    unscheduled = sum(1 for entry in items if entry.current_next_contact is None)
    if unscheduled:
        lines.append(f"Sem cobrança agendada: {unscheduled}")
    if more_pages:
        lines.append(_SUMMARY_MORE)
    lines.append(_SUMMARY_FOOTER)
    return "\n".join(lines)


def render_query_unavailable() -> str:
    """T-22: consulta ao Portal sem resposta."""
    return _QUERY_UNAVAILABLE
