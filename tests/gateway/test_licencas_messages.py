"""Textos puros do grupo de Licenças (U6), contra calendário e ``zoneinfo`` reais.

Nenhum dublê substitui renderização, calendário ou fuso: os objetos de entrada são os tipos reais do
cliente (``AppliedReceipt``, ``FollowupItem``) e do parser (``ParsedReply``); as datas esperadas são
escritas à mão (calendário de 2026) ou calculadas pelo ``zoneinfo`` do próprio Python. Os textos
esperados são literais copiados de A2-CONSUMER-COMPLEMENTO §4 (T-01…T-19) e §5 (T-20…T-22) — nunca
reconstruídos pelo mesmo código que o teste verifica. Requisito -> spec:
docs/plans/licencas-connector-messages-bdd.md (A2-CONSUMER-COMPLEMENTO §4, §5, §10 e §12.2).
"""

from __future__ import annotations

import ast
import dataclasses
import inspect
import itertools
import json
import os
import re
import subprocess
import sys
import unicodedata
from datetime import UTC, date, datetime, time, timedelta, timezone, tzinfo
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

import gateway.licencas_client as lc
import gateway.licencas_messages as msg
import gateway.licencas_reply_parser as rp
from gateway.licencas_messages import (
    MAX_OUTBOUND_CHARS,
    MessageError,
    delivery_window_open,
    render_applied,
    render_applied_plain,
    render_clarification,
    render_not_recorded,
    render_query_unavailable,
    render_summary,
)

REPO = Path(__file__).resolve().parents[2]
SOURCE = REPO / "gateway" / "licencas_messages.py"
ZONE = ZoneInfo("America/Sao_Paulo")
SENTINEL = "SEGREDO-SINTETICO-NAO-VAZAR"
CODE = "0123456789abcdef0123456789abcdef01234567"
UUID_A = "11111111-2222-4333-8444-555555555555"
UUID_B = "66666666-7777-4888-9999-aaaaaaaaaaaa"
UUID_C = "bbbbbbbb-cccc-4ddd-8eee-ffffffffffff"
ENVELOPE = "ab" * 32
DUE_UTC = "2026-12-15T10:30:00.000000Z"  # terça 15/12/2026, 07:30 em Brasília
DUE_LOCAL = "2026-12-15T07:30:00-03:00"
SATURDAY_UTC = "2026-12-05T15:00:00.000000Z"  # sábado 05/12/2026, 12:00 em Brasília
WEEKDAY_NAMES = (
    "segunda-feira",
    "terça-feira",
    "quarta-feira",
    "quinta-feira",
    "sexta-feira",
    "sábado",
    "domingo",
)
WINDOW_LINE = (
    "Essa data fica fora do horário de cobrança (segunda a sexta, 7h30 às 18h); "
    "a mensagem sai na abertura seguinte."
)
OWNER_LINE = "Você ficou como responsável por este acompanhamento."
NO_SCHEDULE_LINE = (
    "Este documento está sem cobrança agendada. Para agendar, defina a data no Portal."
)

OK = rp.DateStatus.OK
NOT_OK = (
    rp.DateStatus.NONE,
    rp.DateStatus.DECLARED_NONE,
    rp.DateStatus.UNRECOGNIZED,
    rp.DateStatus.INVALID,
    rp.DateStatus.MULTIPLE,
)
REASON_BY_STATUS = {
    rp.DateStatus.NONE: "a mensagem não traz a data",
    rp.DateStatus.MULTIPLE: "a mensagem traz mais de uma data",
    rp.DateStatus.INVALID: "a data informada não existe",
    rp.DateStatus.DECLARED_NONE: "você informou que não há data",
    rp.DateStatus.UNRECOGNIZED: "não entendi a data (use dd/mm/aaaa)",
}


# ---------------------------------------------------------------- construtores reais


def applied(
    due_at: str | None = DUE_UTC,
    *,
    outcome: lc.ApplyOutcome = lc.ApplyOutcome.APPLIED,
    identity: lc.IdentityState = lc.IdentityState.PENDING,
) -> lc.AppliedReceipt:
    contact = None if due_at is None else lc.ScheduledContact(UUID_C, due_at)
    return lc.AppliedReceipt(
        outcome=outcome,
        document_id=UUID_A,
        followup_id=UUID_B,
        event_ids=(UUID_C,),
        revision=3,
        agenda_effect=lc.AgendaEffect.SCHEDULED,
        current_next_contact=contact,
        recorded_at="2026-11-27T14:00:01.000000Z",
        envelope_id=ENVELOPE,
        identity_state=identity,
    )


def parsed(
    summary: str | None = "Protocolado na prefeitura.",
    status: rp.DateStatus = OK,
    *,
    due_at: str | None | bool = True,
) -> rp.ParsedReply:
    if due_at is True:
        due_at = DUE_LOCAL if status is OK else None
    return rp.ParsedReply(summary=summary, due_at=due_at, date_status=status, code=None)


def item(
    status: lc.OperationalStatus = lc.OperationalStatus.IN_PROGRESS,
    *,
    risk: lc.RiskLevel = lc.RiskLevel.LOW,
    scheduled: bool = True,
    owner: str | None = None,
    action: str | None = None,
) -> lc.FollowupItem:
    contact = lc.ScheduledContact(UUID_C, DUE_UTC) if scheduled else None
    return lc.FollowupItem(
        document_id=UUID_A,
        followup_id=UUID_B,
        revision=1,
        operational_status=status,
        risk_level=risk,
        owner_display_name=owner,
        identity_state=lc.IdentityState.PENDING,
        next_action=action,
        next_action_due_at=None,
        current_next_contact=contact,
    )


def brasilia(year, month, day, hour=12, minute=0, second=0, micro=0) -> datetime:
    return datetime(year, month, day, hour, minute, second, micro, tzinfo=ZONE)


def utc_text(moment: datetime) -> str:
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def fail_field(call) -> str:
    with pytest.raises(MessageError) as raised:
        call()
    return raised.value.field


# ---------------------------------------------------------------- textos literais do contrato

T01 = (
    "Registrado no Portal.\n"
    "Próxima cobrança: 15/12/2026 (terça-feira), 7h30.\n"
    f"{OWNER_LINE}"
)
T01B = (
    "Data registrada no Portal. Não encontrei andamento nesta mensagem.\n"
    "Próxima cobrança: 15/12/2026 (terça-feira), 7h30.\n"
    f"{OWNER_LINE}"
)
T03 = "Registrado no Portal."
T10 = "Não registrei: a mensagem é longa demais e chegou cortada. Envie um resumo de até 2.000 caracteres, citando a mensagem de cobrança."
T11 = "Não registrei: não sei a qual documento esta mensagem se refere. Responda citando a mensagem de cobrança ou cole o código dela."
T12 = "Não registrei: a mensagem traz mais de um código. Envie uma resposta por documento."
T13 = "Não registrei: não encontrei andamento nem data na mensagem. Responda com o andamento e a data da próxima cobrança (dd/mm/aaaa)."
T14 = "Não registrei: o texto passa de 2.000 caracteres. Envie um resumo, citando a mensagem de cobrança."
T15 = "Não registrei: o código ou a mensagem citada não correspondem a uma cobrança deste grupo. Confira o código ou cite a mensagem de cobrança."
T16 = "Não registrei: esta cobrança já foi respondida ou o acompanhamento mudou depois dela. Para atualizar agora, use o Portal; aqui no grupo, responda à próxima cobrança."
T17 = "Não registrei: a data informada (27/11/2026) não é futura. Responda de novo citando a cobrança, com uma data a partir de amanhã; se for de outro ano, escreva o ano (dd/mm/aaaa)."
T18 = "Não registrei: o Portal recusou os dados desta resposta. Responda de novo citando a cobrança, com o andamento e a data (dd/mm/aaaa)."
T19 = "Não registrei esta mensagem. Para registrar, responda citando a mensagem de cobrança, com o andamento e a data (dd/mm/aaaa)."
T21 = "Nenhum documento na fila de acompanhamento neste momento."
T22 = "Não consegui consultar o Portal agora. Tente de novo em alguns minutos."
MORE_LINE = "A fila tem mais de 500 documentos; este resumo cobre os 500 primeiros."
PORTAL_LINE = "Os documentos e os detalhes estão no Portal."

Reason = lc.ClarificationReason
NoCommand = rp.NoCommand


def clarify(reason, *, detail=None, code=None, due=None) -> str:
    return render_clarification(reason, detail=detail, refusal_code=code, due_at=due)


# ---------------------------------------------------------------- M01-M06: aplicado


def test_m01_applied_with_summary_and_date_is_t01() -> None:
    assert render_applied(applied(), parsed()) == T01


def test_m02_applied_with_date_only_is_t01b() -> None:
    assert render_applied(applied(), parsed(summary=None)) == T01B


def test_t01_date_comes_from_the_receipt_not_from_the_parser() -> None:
    other = "2026-12-22T10:30:00.000000Z"  # 22/12/2026, terça, 07:30
    text = render_applied(applied(other), parsed())
    assert "Próxima cobrança: 22/12/2026 (terça-feira), 7h30." in text
    assert "15/12" not in text


@pytest.mark.parametrize("offset", range(7))
def test_t01_names_every_weekday_in_portuguese(offset: int) -> None:
    day = date(2026, 11, 30) + timedelta(days=offset)  # segunda..domingo
    text = render_applied(
        applied(utc_text(brasilia(day.year, day.month, day.day))), parsed()
    )
    expected = f"Próxima cobrança: {day:%d/%m/%Y} ({WEEKDAY_NAMES[offset]}), 12h00."
    assert expected in text.splitlines()


@pytest.mark.parametrize(
    ("hour", "minute", "label"),
    [
        (7, 30, "7h30"),
        (9, 5, "9h05"),
        (14, 0, "14h00"),
        (17, 59, "17h59"),
        (0, 0, "0h00"),
    ],
)
def test_t01_hour_format_has_no_leading_zero_and_two_digit_minutes(
    hour: int, minute: int, label: str
) -> None:
    text = render_applied(
        applied(utc_text(brasilia(2026, 12, 15, hour, minute))), parsed()
    )
    assert f"(terça-feira), {label}." in text


def test_t01_converts_the_receipt_instant_to_brasilia_calendar_day() -> None:
    # 23:30 em Brasília de 15/12 é 02:30Z de 16/12: o dia mostrado é o de Brasília.
    text = render_applied(applied("2026-12-16T02:30:00.000000Z"), parsed())
    assert "Próxima cobrança: 15/12/2026 (terça-feira), 23h30." in text


def test_t01_accepts_an_offset_instant_in_another_zone() -> None:
    text = render_applied(applied("2026-12-15T19:30:00+09:00"), parsed())
    assert "Próxima cobrança: 15/12/2026 (terça-feira), 7h30." in text


@pytest.mark.parametrize("due_utc", [SATURDAY_UTC, "2026-12-06T15:00:00.000000Z"])
def test_m03_weekend_adds_the_window_line_right_after_the_next_contact(
    due_utc: str,
) -> None:
    lines = render_applied(applied(due_utc), parsed()).splitlines()
    assert lines[1].startswith("Próxima cobrança: ")
    assert lines[2] == WINDOW_LINE
    assert lines[3] == OWNER_LINE
    assert len(lines) == 4


def test_m03_window_line_also_applies_to_t01b() -> None:
    lines = render_applied(applied(SATURDAY_UTC), parsed(summary=None)).splitlines()
    assert lines[0].startswith("Data registrada no Portal.")
    assert lines[2] == WINDOW_LINE


@pytest.mark.parametrize(
    ("hour", "minute", "second", "has_line"),
    [
        (7, 29, 59, True),
        (7, 30, 0, False),
        (12, 0, 0, False),
        (17, 59, 59, False),
        (18, 0, 0, True),
        (19, 0, 0, True),
    ],
)
def test_m04_window_line_follows_the_minute_boundaries(
    hour: int, minute: int, second: int, has_line: bool
) -> None:
    due = utc_text(brasilia(2026, 12, 14, hour, minute, second))  # segunda 14/12
    assert (
        WINDOW_LINE in render_applied(applied(due), parsed()).splitlines()
    ) is has_line


def test_window_line_on_a_business_holiday_is_absent() -> None:
    due = utc_text(
        brasilia(2026, 12, 25, 10, 0)
    )  # Natal, sexta: D2 cobra em feriado útil
    assert WINDOW_LINE not in render_applied(applied(due), parsed())


@pytest.mark.parametrize("status", NOT_OK)
@pytest.mark.parametrize("scheduled", [False, True])
def test_m05_m06_t02_for_every_unscheduled_date_state(
    status: rp.DateStatus, scheduled: bool
) -> None:
    agenda = (
        "A cobrança já agendada para 15/12/2026 continua valendo."
        if scheduled
        else NO_SCHEDULE_LINE
    )
    expected = (
        "Andamento registrado no Portal.\n"
        f"Não agendei a próxima cobrança: {REASON_BY_STATUS[status]}.\n"
        f"{agenda}\n"
        f"{OWNER_LINE}"
    )
    receipt = applied(DUE_UTC if scheduled else None)
    assert render_applied(receipt, parsed(status=status)) == expected


def test_m06_existing_contact_date_uses_the_brasilia_day() -> None:
    text = render_applied(
        applied("2026-12-16T02:30:00.000000Z"), parsed(status=rp.DateStatus.NONE)
    )
    assert "A cobrança já agendada para 15/12/2026 continua valendo." in text


def test_t02_never_adds_the_window_line() -> None:
    text = render_applied(applied(SATURDAY_UTC), parsed(status=rp.DateStatus.NONE))
    assert WINDOW_LINE not in text


def test_t03_plain_text() -> None:
    assert render_applied_plain() == T03


@pytest.mark.parametrize("outcome", list(lc.ApplyOutcome))
@pytest.mark.parametrize("identity", list(lc.IdentityState))
def test_applied_text_does_not_depend_on_outcome_or_identity(
    outcome: lc.ApplyOutcome, identity: lc.IdentityState
) -> None:
    receipt = applied(outcome=outcome, identity=identity)
    assert render_applied(receipt, parsed()) == T01


# ---- combinações receipt/parser: cada uma vira texto ou falha tipada, sem terceira via

_SUMMARIES = (None, "Em análise.")
_CONTACTS = (None, DUE_UTC)


@pytest.mark.parametrize(
    ("status", "summary", "contact"),
    list(itertools.product((OK, *NOT_OK), _SUMMARIES, _CONTACTS)),
)
def test_receipt_parser_combination_matrix(
    status: rp.DateStatus, summary: str | None, contact: str | None
) -> None:
    receipt = applied(contact)
    reply = parsed(summary, status)

    def call() -> str:
        return render_applied(receipt, reply)

    if status is OK and contact is None:
        assert fail_field(call) == "receipt.current_next_contact"
    elif status is not OK and summary is None:
        assert fail_field(call) == "parsed.summary"
    else:
        first = call().splitlines()[0]
        if status is OK:
            assert first == (
                "Registrado no Portal."
                if summary
                else "Data registrada no Portal. Não encontrei andamento nesta mensagem."
            )
        else:
            assert first == "Andamento registrado no Portal."


def test_applied_output_never_echoes_person_text_code_or_ids() -> None:
    reply = rp.ParsedReply(
        summary=f"{SENTINEL} {CODE}", due_at=DUE_LOCAL, date_status=OK, code=CODE
    )
    for text in (
        render_applied(applied(), reply),
        render_applied(applied(), parsed(f"{SENTINEL}", rp.DateStatus.NONE)),
    ):
        for secret in (SENTINEL, CODE, UUID_A, UUID_B, UUID_C, ENVELOPE):
            assert secret not in text


def test_render_applied_rejects_wrong_argument_types() -> None:
    assert fail_field(lambda: render_applied(object(), parsed())) == "receipt"  # type: ignore[arg-type]  # sweep-ok: tipo errado de propósito
    assert fail_field(lambda: render_applied(applied(), None)) == "parsed"  # type: ignore[arg-type]  # sweep-ok: tipo errado de propósito
    query = rp.ParsedQuery(rp.QueryKind.SUMMARY)
    assert fail_field(lambda: render_applied(applied(), query)) == "parsed"  # type: ignore[arg-type]  # sweep-ok: tipo errado de propósito


def test_render_applied_rejects_inconsistent_parser_results() -> None:
    cases = [
        parsed(status=OK, due_at=None),  # OK sem instante
        parsed(status=rp.DateStatus.NONE, due_at=DUE_LOCAL),  # sem data com instante
        rp.ParsedReply(summary="", due_at=DUE_LOCAL, date_status=OK, code=None),
        rp.ParsedReply(summary=5, due_at=DUE_LOCAL, date_status=OK, code=None),  # type: ignore[arg-type]  # sweep-ok: tipo errado de propósito
        rp.ParsedReply(summary="a", due_at=DUE_LOCAL, date_status="ok", code=None),  # type: ignore[arg-type]  # sweep-ok: tipo errado de propósito
    ]
    for reply in cases:
        assert (
            fail_field(lambda reply=reply: render_applied(applied(), reply)) == "parsed"
        )


@pytest.mark.parametrize(
    "bad_due",
    [
        "",
        "2026-12-15",
        "2026-12-15T10:30:00",
        "2026-02-30T10:30:00.000000Z",
        "ontem",
        "0001-01-01T00:00:00.000000Z",
        SENTINEL,
    ],
)
def test_render_applied_rejects_a_malformed_or_unconvertible_receipt_instant(
    bad_due: str,
) -> None:
    with pytest.raises(MessageError) as raised:
        render_applied(applied(bad_due), parsed())
    assert raised.value.field == "receipt.current_next_contact.due_at"
    assert SENTINEL not in str(raised.value) + repr(raised.value)


def test_render_applied_rejects_a_non_string_receipt_instant() -> None:
    receipt = dataclasses.replace(
        applied(), current_next_contact=lc.ScheduledContact(UUID_C, 123)
    )  # type: ignore[arg-type]  # sweep-ok: tipo errado de propósito
    assert (
        fail_field(lambda: render_applied(receipt, parsed()))
        == "receipt.current_next_contact.due_at"
    )


# ---------------------------------------------------------------- M07/M08: esclarecimentos


@pytest.mark.parametrize(
    ("reason", "detail", "expected"),
    [
        (Reason.TEXT_TRUNCATED, None, T10),
        (Reason.MISSING_CORRELATION, None, T11),
        (Reason.UNRECOGNIZED_COMMAND, NoCommand.MULTIPLE_CODES, T12),
        (Reason.UNRECOGNIZED_COMMAND, NoCommand.EMPTY, T13),
        (Reason.UNRECOGNIZED_COMMAND, NoCommand.TEXT_TOO_LONG, T14),
        (Reason.CORRELATION_INVALID, None, T15),
        (Reason.CORRELATION_STALE, None, T16),
    ],
)
def test_m07_clarification_texts_are_the_contract_literals(
    reason, detail, expected
) -> None:
    assert clarify(reason, detail=detail) == expected


def test_m08_t17_carries_the_date_the_parser_resolved() -> None:
    text = clarify(
        Reason.PATCH_REJECTED, code="invalid_date", due="2026-11-27T07:30:00-03:00"
    )
    assert text == T17


def test_t17_uses_the_brasilia_day_of_the_instant() -> None:
    text = clarify(
        Reason.PATCH_REJECTED, code="invalid_date", due="2026-11-28T01:00:00Z"
    )
    assert "a data informada (27/11/2026) não é futura." in text


@pytest.mark.parametrize(
    "code",
    [
        "invalid_next_contact",
        "invalid_operational_status",
        "invalid_timezone",
        "invalid_provenance",
        "missing_due_date",
        "text_too_long",
        "some_other_refusal",
    ],
)
def test_t18_for_every_other_patch_refusal(code: str) -> None:
    assert clarify(Reason.PATCH_REJECTED, code=code) == T18


def test_t19_not_recorded() -> None:
    assert render_not_recorded() == T19


def test_unrecognized_command_has_exactly_the_three_spoken_details() -> None:
    spoken = {
        detail: clarify(Reason.UNRECOGNIZED_COMMAND, detail=detail)
        for detail in NoCommand
    }
    assert set(spoken.values()) == {T12, T13, T14}
    assert len(spoken) == len(NoCommand) == 3


@pytest.mark.parametrize(
    ("kwargs", "field"),
    [
        ({"reason": "text_truncated"}, "reason"),
        ({"reason": None}, "reason"),
        ({"reason": Reason.UNRECOGNIZED_COMMAND}, "detail"),
        ({"reason": Reason.UNRECOGNIZED_COMMAND, "detail": "empty"}, "detail"),
        ({"reason": Reason.TEXT_TRUNCATED, "detail": NoCommand.EMPTY}, "detail"),
        (
            {
                "reason": Reason.PATCH_REJECTED,
                "detail": NoCommand.EMPTY,
                "code": "x_code",
            },
            "detail",
        ),
        ({"reason": Reason.PATCH_REJECTED}, "refusal_code"),
        ({"reason": Reason.PATCH_REJECTED, "code": ""}, "refusal_code"),
        ({"reason": Reason.PATCH_REJECTED, "code": "Invalid_Date"}, "refusal_code"),
        ({"reason": Reason.PATCH_REJECTED, "code": f"x {SENTINEL}"}, "refusal_code"),
        ({"reason": Reason.PATCH_REJECTED, "code": 400}, "refusal_code"),
        ({"reason": Reason.TEXT_TRUNCATED, "code": "invalid_date"}, "refusal_code"),
        ({"reason": Reason.CORRELATION_STALE, "due": DUE_LOCAL}, "due_at"),
        ({"reason": Reason.PATCH_REJECTED, "code": "invalid_date"}, "due_at"),
        (
            {
                "reason": Reason.PATCH_REJECTED,
                "code": "invalid_date",
                "due": "27/11/2026",
            },
            "due_at",
        ),
        (
            {
                "reason": Reason.PATCH_REJECTED,
                "code": "invalid_date",
                "due": "2026-02-30T07:30:00-03:00",
            },
            "due_at",
        ),
        ({"reason": Reason.PATCH_REJECTED, "code": "invalid_date", "due": 5}, "due_at"),
        (
            {
                "reason": Reason.PATCH_REJECTED,
                "code": "text_too_long",
                "due": DUE_LOCAL,
            },
            "due_at",
        ),
    ],
)
def test_clarification_rejects_invalid_or_ambiguous_arguments(kwargs, field) -> None:
    with pytest.raises(MessageError) as raised:
        render_clarification(
            kwargs["reason"],
            detail=kwargs.get("detail"),
            refusal_code=kwargs.get("code"),
            due_at=kwargs.get("due"),
        )
    assert raised.value.field == field
    assert SENTINEL not in str(raised.value) + repr(raised.value)


def test_every_clarification_reason_is_covered_by_the_matrix() -> None:
    spoken = {
        Reason.TEXT_TRUNCATED,
        Reason.MISSING_CORRELATION,
        Reason.UNRECOGNIZED_COMMAND,
        Reason.CORRELATION_INVALID,
        Reason.CORRELATION_STALE,
        Reason.PATCH_REJECTED,
    }
    assert spoken == set(Reason)


# ---------------------------------------------------------------- integração real com o parser

TS = "2026-11-27T14:00:00Z"


def test_real_parser_reply_flows_into_t01_and_t02() -> None:
    reply = rp.parse_message(
        "Protocolado na prefeitura.\n15/12", has_quote=True, message_timestamp=TS
    )
    assert isinstance(reply, rp.ParsedReply)
    assert render_applied(applied(), reply) == T01
    no_date = rp.parse_message(
        "Em análise.\nsem data", has_quote=True, message_timestamp=TS
    )
    assert isinstance(no_date, rp.ParsedReply)
    assert (
        render_applied(applied(None), no_date).splitlines()[1]
        == "Não agendei a próxima cobrança: você informou que não há data."
    )


def test_real_parser_past_date_yields_the_t17_text() -> None:
    reply = rp.parse_message("27/11", has_quote=True, message_timestamp=TS)
    assert isinstance(reply, rp.ParsedReply)
    assert clarify(Reason.PATCH_REJECTED, code="invalid_date", due=reply.due_at) == T17


@pytest.mark.parametrize(
    ("text", "detail", "expected"),
    [
        ("ok", NoCommand.EMPTY, T13),
        (f"{CODE}", NoCommand.EMPTY, T13),
        (f"a {CODE} b {'f' * 40}", NoCommand.MULTIPLE_CODES, T12),
        ("x" * 2001, NoCommand.TEXT_TOO_LONG, T14),
    ],
)
def test_real_parser_nothing_flows_into_the_unrecognized_texts(
    text, detail, expected
) -> None:
    result = rp.parse_message(text, has_quote=True, message_timestamp=TS)
    assert isinstance(result, rp.ParsedNothing)
    assert result.detail is detail
    assert clarify(Reason.UNRECOGNIZED_COMMAND, detail=result.detail) == expected


# ---------------------------------------------------------------- M09/M10: resumo


def test_m09_summary_lists_only_nonzero_lines_in_the_fixed_order() -> None:
    S = lc.OperationalStatus
    items = [
        item(S.IN_PROGRESS, risk=lc.RiskLevel.CRITICAL, scheduled=False),
        item(S.IN_PROGRESS, scheduled=False),
        item(S.BLOCKED, risk=lc.RiskLevel.CRITICAL, scheduled=False),
        item(S.BLOCKED),
        item(S.WAITING_PUBLIC_AGENCY, scheduled=False),
    ]
    assert render_summary(items, more_pages=False) == (
        "*Acompanhamento de licenças — resumo*\n"
        "Documentos na fila: 5\n"
        "Em andamento: 2\n"
        "Aguardando órgão: 1\n"
        "Bloqueado: 2\n"
        "Risco crítico: 2\n"
        "Sem cobrança agendada: 4\n"
        f"{PORTAL_LINE}"
    )


def test_summary_prints_every_status_line_in_portal_order() -> None:
    S = lc.OperationalStatus
    items = (
        [item(S.NEEDS_UPDATE)]
        + [item(S.IN_PROGRESS)] * 2
        + [item(S.WAITING_THIRD_PARTY)] * 3
    )
    items += [item(S.WAITING_PUBLIC_AGENCY)] * 4 + [item(S.BLOCKED)] * 5
    assert render_summary(items, more_pages=False) == (
        "*Acompanhamento de licenças — resumo*\n"
        "Documentos na fila: 15\n"
        "Precisa atualização: 1\n"
        "Em andamento: 2\n"
        "Aguardando terceiro: 3\n"
        "Aguardando órgão: 4\n"
        "Bloqueado: 5\n"
        f"{PORTAL_LINE}"
    )


def test_summary_without_risk_or_missing_schedule_has_only_the_header_counts() -> None:
    text = render_summary([item()], more_pages=False)
    assert text.splitlines() == [
        "*Acompanhamento de licenças — resumo*",
        "Documentos na fila: 1",
        "Em andamento: 1",
        PORTAL_LINE,
    ]


def test_summary_counts_critical_only_by_risk_level_and_unscheduled_only_by_missing_contact() -> (
    None
):
    items = [
        item(risk=lc.RiskLevel.HIGH),
        item(risk=lc.RiskLevel.MEDIUM, scheduled=False),
        item(risk=lc.RiskLevel.CRITICAL),
    ]
    lines = render_summary(items, more_pages=False).splitlines()
    assert "Risco crítico: 1" in lines
    assert "Sem cobrança agendada: 1" in lines


def test_m10_empty_summary_is_t21() -> None:
    assert render_summary([], more_pages=False) == T21
    assert render_summary((), more_pages=False) == T21


def test_m10_more_pages_adds_the_500_line_right_before_the_last_line() -> None:
    items = [item()] * 500
    lines = render_summary(items, more_pages=True).splitlines()
    assert lines[-2:] == [MORE_LINE, PORTAL_LINE]
    assert "Documentos na fila: 500" in lines


def test_summary_at_exactly_500_items_without_more_pages_has_no_more_line() -> None:
    text = render_summary([item()] * 500, more_pages=False)
    assert MORE_LINE not in text
    assert "Documentos na fila: 500" in text


def test_summary_rejects_more_than_500_items() -> None:
    assert (
        fail_field(lambda: render_summary([item()] * 501, more_pages=False)) == "items"
    )
    assert (
        fail_field(lambda: render_summary([item()] * 501, more_pages=True)) == "items"
    )


@pytest.mark.parametrize("count", [0, 1, 499])
def test_summary_more_pages_requires_exactly_500_items(count: int) -> None:
    assert (
        fail_field(lambda: render_summary([item()] * count, more_pages=True))
        == "more_pages"
    )


def test_summary_worst_case_fits_one_message() -> None:
    S = lc.OperationalStatus
    cycle = [
        S.NEEDS_UPDATE,
        S.IN_PROGRESS,
        S.WAITING_THIRD_PARTY,
        S.WAITING_PUBLIC_AGENCY,
        S.BLOCKED,
    ]
    items = [
        item(cycle[index % 5], risk=lc.RiskLevel.CRITICAL, scheduled=False)
        for index in range(500)
    ]
    text = render_summary(items, more_pages=True)
    assert "Risco crítico: 500" in text
    assert len(text) < 700


@pytest.mark.parametrize(
    "status", [lc.OperationalStatus.COMPLETED, lc.OperationalStatus.NO_ACTION_NEEDED]
)
def test_summary_refuses_statuses_the_queue_must_not_return(
    status: lc.OperationalStatus,
) -> None:
    assert (
        fail_field(lambda: render_summary([item(status)], more_pages=False)) == "items"
    )


def test_summary_rejects_wrong_types_without_leaking_them() -> None:
    assert fail_field(lambda: render_summary(SENTINEL, more_pages=False)) == "items"  # type: ignore[arg-type]  # sweep-ok: tipo errado de propósito
    assert fail_field(lambda: render_summary(None, more_pages=False)) == "items"  # type: ignore[arg-type]  # sweep-ok: tipo errado de propósito
    assert (
        fail_field(lambda: render_summary([item(), SENTINEL], more_pages=False))
        == "items"
    )  # type: ignore[list-item]  # sweep-ok: tipo errado de propósito
    assert fail_field(lambda: render_summary([item()], more_pages=1)) == "more_pages"  # type: ignore[arg-type]  # sweep-ok: tipo errado de propósito
    assert fail_field(lambda: render_summary([item()], more_pages=None)) == "more_pages"  # type: ignore[arg-type]  # sweep-ok: tipo errado de propósito


@pytest.mark.parametrize("empty_text", ["", b"", SENTINEL, SENTINEL.encode()])
def test_summary_never_treats_text_or_bytes_as_a_queue(empty_text: object) -> None:
    # "" tem len 0 e seria uma fila vazia (T-21) se str fosse aceita como sequência.
    assert fail_field(lambda: render_summary(empty_text, more_pages=False)) == "items"  # type: ignore[arg-type]  # sweep-ok: tipo errado de propósito


def test_summary_never_echoes_person_or_portal_free_text() -> None:
    items = [item(owner=SENTINEL, action=SENTINEL)]
    assert SENTINEL not in render_summary(items, more_pages=False)


def test_summary_accepts_any_sequence_in_order_independent_way() -> None:
    S = lc.OperationalStatus
    forward = [item(S.BLOCKED), item(S.IN_PROGRESS, scheduled=False)]
    assert render_summary(forward, more_pages=False) == render_summary(
        tuple(reversed(forward)), more_pages=False
    )


def test_t22_query_unavailable() -> None:
    assert render_query_unavailable() == T22


# ---------------------------------------------------------------- M12: janela D2


@pytest.mark.parametrize(
    ("moment", "expected"),
    [
        (brasilia(2026, 11, 30, 7, 29, 59), False),
        (brasilia(2026, 11, 30, 7, 30, 0), True),
        (brasilia(2026, 11, 30, 17, 59, 59), True),
        (brasilia(2026, 11, 30, 17, 59, 59, 999999), True),
        (brasilia(2026, 11, 30, 18, 0, 0), False),
        (brasilia(2026, 11, 30, 18, 0, 0, 1), False),
        (brasilia(2026, 11, 30, 0, 0, 0), False),
        (brasilia(2026, 11, 30, 23, 59, 59, 999999), False),
        (brasilia(2026, 12, 4, 17, 59, 59), True),  # sexta
        (brasilia(2026, 12, 4, 18, 0, 0), False),
        (brasilia(2026, 12, 5, 12, 0, 0), False),  # sábado
        (brasilia(2026, 12, 6, 12, 0, 0), False),  # domingo
        (
            brasilia(2026, 12, 25, 12, 0, 0),
            True,
        ),  # Natal em dia útil: sem calendário de feriados
    ],
)
def test_m12_window_edges(moment: datetime, expected: bool) -> None:
    assert delivery_window_open(moment) is expected


def test_m12_every_minute_of_a_full_week_matches_the_rule() -> None:
    monday = date(2026, 11, 30)
    mismatches = []
    for day in range(7):
        for minute_of_day in range(24 * 60):
            moment = datetime.combine(
                monday + timedelta(days=day),
                time(minute_of_day // 60, minute_of_day % 60),
                ZONE,
            )
            expected = day < 5 and 7 * 60 + 30 <= minute_of_day < 18 * 60
            if delivery_window_open(moment) is not expected:
                mismatches.append(moment.isoformat())
    assert mismatches == []


@pytest.mark.parametrize(
    ("moment", "expected"),
    [
        (datetime(2026, 11, 30, 10, 29, 59, tzinfo=UTC), False),
        (datetime(2026, 11, 30, 10, 30, tzinfo=UTC), True),
        (datetime(2026, 11, 30, 20, 59, 59, tzinfo=UTC), True),
        (datetime(2026, 11, 30, 21, 0, tzinfo=UTC), False),
        (datetime(2026, 11, 30, 19, 30, tzinfo=timezone(timedelta(hours=9))), True),
        (
            datetime(2026, 11, 30, 19, 29, 59, tzinfo=timezone(timedelta(hours=9))),
            False,
        ),
        (
            datetime(2026, 11, 30, 2, 0, tzinfo=UTC),
            False,
        ),  # domingo 23h em Brasília, segunda em UTC
        (datetime(2026, 12, 5, 10, 30, tzinfo=UTC), False),  # sábado em Brasília
        (datetime(2026, 12, 5, 1, 0, tzinfo=UTC), False),  # sexta 22h em Brasília
        (datetime(2026, 12, 7, 1, 0, tzinfo=UTC), False),  # domingo 22h em Brasília
        (
            datetime(2018, 12, 3, 9, 29, 59, tzinfo=UTC),
            False,
        ),  # horário de verão histórico: -02:00
        (datetime(2018, 12, 3, 9, 30, tzinfo=UTC), True),
    ],
)
def test_m12_window_converts_any_aware_reference_to_brasilia(
    moment: datetime, expected: bool
) -> None:
    assert delivery_window_open(moment) is expected


class _NoOffset(tzinfo):
    def utcoffset(self, dt: datetime | None) -> timedelta | None:
        return None

    def dst(self, dt: datetime | None) -> timedelta | None:
        return None

    def tzname(self, dt: datetime | None) -> str | None:
        return None


@pytest.mark.parametrize(
    "bad",
    [
        datetime(2026, 11, 30, 10, 30),  # naive
        datetime(
            2026, 11, 30, 10, 30, tzinfo=_NoOffset()
        ),  # tzinfo sem offset: também naive
        "2026-11-30T10:30:00Z",
        None,
        1_700_000_000,
        1_700_000_000.0,
        date(2026, 11, 30),
        time(10, 30),
        True,
        b"2026-11-30",
    ],
)
def test_m12_window_rejects_naive_and_non_datetime_references(bad: object) -> None:
    assert fail_field(lambda: delivery_window_open(bad)) == "at"  # type: ignore[arg-type]  # sweep-ok: tipo errado de propósito


@pytest.mark.parametrize(
    "extreme",
    [
        datetime.min.replace(tzinfo=UTC),
        datetime.max.replace(tzinfo=timezone(timedelta(hours=-3))),
    ],
)
def test_window_rejects_instants_that_cannot_be_converted(extreme: datetime) -> None:
    assert fail_field(lambda: delivery_window_open(extreme)) == "at"


def test_window_is_independent_of_the_process_timezone() -> None:
    script = (
        "import json, sys\n"
        f"sys.path.insert(0, {str(REPO)!r})\n"
        "from datetime import datetime, timezone, timedelta\n"
        "from gateway import licencas_messages as m, licencas_client as lc, licencas_reply_parser as rp\n"
        "u = timezone.utc\n"
        "closed = [datetime(2026,11,30,10,29,59,tzinfo=u), datetime(2026,11,30,21,0,tzinfo=u), datetime(2026,12,5,15,0,tzinfo=u)]\n"
        "opened = [datetime(2026,11,30,10,30,tzinfo=u), datetime(2026,11,30,20,59,59,tzinfo=u), datetime(2026,12,25,15,0,tzinfo=u)]\n"
        "receipt = lc.AppliedReceipt(lc.ApplyOutcome.APPLIED, 'd', 'f', ('e',), 1, lc.AgendaEffect.SCHEDULED,\n"
        "    lc.ScheduledContact('j', '2026-12-15T10:30:00.000000Z'), '2026-11-27T14:00:01.000000Z', 'x', lc.IdentityState.PENDING)\n"
        "reply = rp.ParsedReply(summary='a', due_at='2026-12-15T07:30:00-03:00', date_status=rp.DateStatus.OK, code=None)\n"
        "sys.stdout.write(json.dumps([[m.delivery_window_open(x) for x in closed], [m.delivery_window_open(x) for x in opened], m.render_applied(receipt, reply)]))\n"
    )
    outputs = []
    for zone in ("UTC", "Asia/Tokyo", "America/New_York", "Pacific/Kiritimati"):
        done = subprocess.run(  # sweep-ok: interpretador do próprio venv, script fixo
            [sys.executable, "-c", script],
            capture_output=True,
            text=True,
            timeout=60,
            env={
                "PATH": os.environ["PATH"],
                "TZ": zone,
                "HERMES_HOME": "/nonexistent-u6",
            },
            cwd="/",
            check=False,
        )
        assert done.returncode == 0, done.stderr
        outputs.append(json.loads(done.stdout))
    assert outputs[0] == [[False, False, False], [True, True, True], T01]
    assert all(output == outputs[0] for output in outputs)


# ---------------------------------------------------------------- M11: propriedades dos textos


def _every_text() -> list[str]:
    texts = [render_applied_plain(), render_not_recorded(), render_query_unavailable()]
    for status, summary, due in itertools.product(
        (OK, *NOT_OK), _SUMMARIES, (None, DUE_UTC, SATURDAY_UTC)
    ):
        if (status is OK and due is None) or (status is not OK and summary is None):
            continue  # combinação que o contrato recusa (cobrada em test_receipt_parser_combination_matrix)
        texts.append(render_applied(applied(due), parsed(summary, status)))
    for reason in Reason:
        if reason is Reason.UNRECOGNIZED_COMMAND:
            texts += [clarify(reason, detail=detail) for detail in NoCommand]
        elif reason is Reason.PATCH_REJECTED:
            texts += [
                clarify(reason, code="invalid_date", due=DUE_LOCAL),
                clarify(reason, code="x_code"),
            ]
        else:
            texts.append(clarify(reason))
    texts += [
        render_summary([], more_pages=False),
        render_summary([item()], more_pages=False),
    ]
    texts.append(
        render_summary(
            [item(risk=lc.RiskLevel.CRITICAL, scheduled=False)] * 500, more_pages=True
        )
    )
    return texts


UUID_SHAPE = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
JID_SHAPE = re.compile(r"[0-9A-Za-z._:+-]+@(?:s\.whatsapp\.net|lid|g\.us)")


def test_m11_every_text_is_one_short_clean_message() -> None:
    texts = _every_text()
    assert len(set(texts)) >= 25
    for text in texts:
        assert 0 < len(text) < 700
        assert len(text) <= MAX_OUTBOUND_CHARS
        assert "@" not in text
        assert not UUID_SHAPE.search(text)
        assert not JID_SHAPE.search(text)
        assert not re.search(r"[0-9a-f]{40}", text)
        assert text == unicodedata.normalize("NFC", text)
        assert text == text.strip()
        assert "\r" not in text and "\t" not in text and "  " not in text
        assert all(line == line.rstrip() and line for line in text.split("\n"))
        assert all(
            unicodedata.category(char) != "Cc" for char in text.replace("\n", "")
        )


def test_texts_count_characters_not_bytes() -> None:
    texts = _every_text()
    assert any(
        len(text.encode("utf-8")) > len(text) for text in texts
    )  # há acentos e travessão
    assert all(len(text.encode("utf-8")) < 1000 for text in texts)
    assert MAX_OUTBOUND_CHARS == 3500


def test_rendering_is_deterministic_and_does_not_mutate_inputs() -> None:
    receipt, reply = applied(), parsed()
    first = render_applied(receipt, reply)
    assert [render_applied(receipt, reply) for _ in range(5)] == [first] * 5
    assert receipt == applied()
    assert reply == parsed()
    items = [item(), item(lc.OperationalStatus.BLOCKED)]
    assert render_summary(items, more_pages=False) == render_summary(
        list(items), more_pages=False
    )


def test_errors_never_carry_the_payload() -> None:
    bad = parsed(SENTINEL, OK, due_at=None)
    with pytest.raises(MessageError) as raised:
        render_applied(applied(), bad)
    error = raised.value
    assert error.field == "parsed"
    assert SENTINEL not in str(error) + repr(error) + repr(error.args)
    assert error.__cause__ is None
    assert error.__suppress_context__ is True


# ---------------------------------------------------------------- contrato público e pureza


def test_public_surface_matches_the_contract_signatures() -> None:
    signatures = {
        "delivery_window_open": "(at: 'datetime') -> 'bool'",
        "render_applied": "(receipt: 'AppliedReceipt', parsed: 'ParsedReply') -> 'str'",
        "render_applied_plain": "() -> 'str'",
        "render_clarification": "(reason: 'ClarificationReason', *, detail: 'NoCommand | None', refusal_code: 'str | None', due_at: 'str | None') -> 'str'",
        "render_not_recorded": "() -> 'str'",
        "render_summary": "(items: 'Sequence[FollowupItem]', *, more_pages: 'bool') -> 'str'",
        "render_query_unavailable": "() -> 'str'",
    }
    for name, expected in signatures.items():
        assert str(inspect.signature(getattr(msg, name))) == expected, name
    assert MAX_OUTBOUND_CHARS == 3500
    assert issubclass(MessageError, Exception)


def test_module_defines_exactly_the_contract_plus_the_typed_error() -> None:
    tree = ast.parse(SOURCE.read_text(encoding="utf-8"))
    public = {
        node.name
        for node in tree.body
        if isinstance(node, ast.FunctionDef | ast.ClassDef)
        and not node.name.startswith("_")
    }
    assert public == {
        "MessageError",
        "delivery_window_open",
        "render_applied",
        "render_applied_plain",
        "render_clarification",
        "render_not_recorded",
        "render_summary",
        "render_query_unavailable",
    }


def test_module_reuses_client_and_parser_types_without_copying_them() -> None:
    tree = ast.parse(SOURCE.read_text(encoding="utf-8"))
    imported = {
        (node.module, alias.name)
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom)
        for alias in node.names
    }
    assert ("gateway", "licencas_client") in imported
    assert ("gateway", "licencas_reply_parser") in imported
    assert {"AppliedReceipt", "ClarificationReason", "FollowupItem"} <= {
        name for module, name in imported if module == "gateway.licencas_client"
    }
    assert {"DateStatus", "NoCommand", "ParsedReply"} <= {
        name for module, name in imported if module == "gateway.licencas_reply_parser"
    }
    defined = {
        node.name
        for node in tree.body
        if isinstance(node, ast.FunctionDef | ast.ClassDef)
    }
    client_names = {name for name in dir(lc) if not name.startswith("__")}
    parser_names = {name for name in dir(rp) if not name.startswith("__")}
    assert not (defined & (client_names | parser_names)), defined & (
        client_names | parser_names
    )
    literals = [
        node.value
        for node in ast.walk(tree)
        if isinstance(node, ast.Constant)
        and isinstance(node.value, str)
        and node is not tree.body[0].value  # docstring do módulo
    ]
    assert not any(
        "America/Sao_Paulo" in text for text in literals
    )  # fuso: rp.TIMEZONE
    assert not any("{2,63}" in text for text in literals)  # formato: lc._ERROR_CODE


def test_module_source_has_no_clock_environment_network_model_or_output_calls() -> None:
    tree = ast.parse(SOURCE.read_text(encoding="utf-8"))
    forbidden_modules = {
        "os",
        "sys",
        "time",
        "random",
        "socket",
        "httpx",
        "subprocess",
        "pathlib",
        "logging",
        "threading",
        "asyncio",
        "dotenv",
        "openai",
        "anthropic",
        "yaml",
        "json",
    }
    forbidden_calls = {
        "now",
        "utcnow",
        "today",
        "monotonic",
        "getenv",
        "print",
        "open",
        "tzset",
        "input",
        "exec",
        "eval",
    }
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            assert (
                not {alias.name.split(".")[0] for alias in node.names}
                & forbidden_modules
            )
        if isinstance(node, ast.ImportFrom):
            assert (node.module or "").split(".")[0] not in forbidden_modules
        if isinstance(node, ast.Call):
            func = node.func
            name = (
                func.attr
                if isinstance(func, ast.Attribute)
                else getattr(func, "id", "")
            )
            assert name not in forbidden_calls, name
        if isinstance(node, ast.Attribute):
            assert node.attr not in {"environ", "stdout", "stderr"}


def test_importing_the_module_does_no_io() -> None:
    script = (
        "import sys\n"
        f"sys.path.insert(0, {str(REPO)!r})\n"
        "import gateway.licencas_client, gateway.licencas_reply_parser\n"
        "events = []\n"
        "def hook(event, args):\n"
        "    if event in {'open', 'socket.connect', 'socket.getaddrinfo', 'os.listdir', 'subprocess.Popen', 'os.system', 'os.putenv', 'os.unsetenv', 'os.exec', 'os.fork'}:\n"
        "        target = str(args[0]) if args else ''\n"
        "        if 'licencas_messages' not in target:\n"
        "            events.append((event, target))\n"
        "sys.addaudithook(hook)\n"
        "import gateway.licencas_messages\n"
        "print(repr(events))\n"  # sweep-ok: o script filho devolve o resultado ao pai por stdout
    )
    done = subprocess.run(  # sweep-ok: interpretador do próprio venv, script fixo
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        timeout=60,
        env={"PATH": os.environ["PATH"], "HERMES_HOME": "/nonexistent-u6"},
        cwd="/",
        check=False,
    )
    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == "[]"


def test_rendering_emits_no_log_records(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(0):
        render_applied(applied(), parsed())
        render_summary([item()], more_pages=False)
        clarify(Reason.TEXT_TRUNCATED)
        delivery_window_open(brasilia(2026, 11, 30, 8))
        with pytest.raises(MessageError):
            render_applied(applied("ontem"), parsed())
    assert caplog.records == []


def test_texts_are_literals_without_dynamic_or_hardcoded_business_data() -> None:
    source = SOURCE.read_text(encoding="utf-8")
    assert not re.search(r"https?://", source)
    assert not UUID_SHAPE.search(source)
    assert not re.search(r"[0-9]{6,}@", source)
    assert not re.search(r"supabase|\.co/|functions/v1", source, re.IGNORECASE)
