"""Parser determinístico das respostas do grupo de Licenças (U5), contra calendário e ``zoneinfo`` reais.

Nenhum dublê substitui o parsing: as entradas são textos de WhatsApp reais e os resultados são
comparados com datas calculadas independentemente (``zoneinfo``/``calendar`` do próprio Python). O
único uso de ``monkeypatch`` é envenenar relógio, ambiente e ``TZ`` para provar que o parser não os
lê (cada uso leva o comentário ``sweep-ok`` com a razão). Requisito -> spec:
docs/plans/licencas-connector-reply-parser-bdd.md (A2-CONSUMER-COMPLEMENTO §3, §10 e §12.1).
Referência de tempo dos casos: ``2026-11-27T14:00:00Z`` (sexta, 11h00 em Brasília).
"""

from __future__ import annotations

import ast
import dataclasses
import json
import logging
import os
import random
import re
import subprocess
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

import gateway.licencas_client as lc
import gateway.licencas_reply_parser as rp
from gateway.licencas_reply_parser import (
    DateStatus,
    NoCommand,
    ParsedNothing,
    ParsedQuery,
    ParsedReply,
    QueryKind,
    ReplyParserError,
    extract_codes,
    fit_text,
    has_cued_date,
    parse_message,
)

REPO = Path(__file__).resolve().parents[2]
SOURCE = REPO / "gateway" / "licencas_reply_parser.py"
TS = "2026-11-27T14:00:00Z"
ZONE = ZoneInfo("America/Sao_Paulo")
CODE = "0123456789abcdef0123456789abcdef01234567"
OTHER_CODE = "fedcba9876543210fedcba9876543210fedcba98"
SENTINEL = "SEGREDO-SINTETICO-NAO-VAZAR"
ISO_SECONDS = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}[+-][0-9]{2}:[0-9]{2}"
)


def parse(text: str, *, quote: bool = True, ts: str = TS):
    return parse_message(text, has_quote=quote, message_timestamp=ts)


def reply(text: str, *, quote: bool = True, ts: str = TS) -> ParsedReply:
    result = parse(text, quote=quote, ts=ts)
    assert isinstance(result, ParsedReply), result
    return result


def local(year: int, month: int, day: int, hour: int = 7, minute: int = 30) -> str:
    """Resposta esperada, calculada pelo ``zoneinfo`` (não por constante digitada)."""
    return datetime(year, month, day, hour, minute, tzinfo=ZONE).isoformat()


# ------------------------------------------------------------------ contrato público (§10)


def test_constants_and_enums_match_the_frozen_contract() -> None:
    assert rp.TIMEZONE == "America/Sao_Paulo"
    assert rp.MAX_SUMMARY_CHARS == 2000
    assert rp.TEXT_JSON_BUDGET_BYTES == 12_000
    assert rp.ROLLOVER_MAX_DAYS == 183
    assert rp.DEFAULT_CONTACT_TIME == (7, 30)
    assert {member.name for member in DateStatus} == {
        "OK",
        "NONE",
        "DECLARED_NONE",
        "UNRECOGNIZED",
        "INVALID",
        "MULTIPLE",
    }
    assert {member.name for member in NoCommand} == {
        "EMPTY",
        "TEXT_TOO_LONG",
        "MULTIPLE_CODES",
    }
    assert {member.name for member in QueryKind} == {"SUMMARY"}


def test_results_are_frozen_slotted_dataclasses_with_the_contract_fields() -> None:
    expected = {
        ParsedReply: ("summary", "due_at", "date_status", "code"),
        ParsedQuery: ("kind",),
        ParsedNothing: ("detail", "has_code"),
    }
    for cls, names in expected.items():
        assert tuple(f.name for f in dataclasses.fields(cls)) == names
        assert cls.__dataclass_params__.frozen is True
        assert "__slots__" in vars(cls)
    result = ParsedReply(
        summary=None, due_at=None, date_status=DateStatus.NONE, code=None
    )
    with pytest.raises(dataclasses.FrozenInstanceError):
        result.summary = "x"  # type: ignore[misc]  # sweep-ok: prova a imutabilidade do contrato


def test_repr_of_results_never_prints_text_or_code() -> None:
    result = reply(f"Protocolado {SENTINEL}\nCódigo: {CODE}")
    assert result.code == CODE
    assert SENTINEL in (result.summary or "")
    text = repr(result) + str(result)
    assert SENTINEL not in text
    assert CODE not in text


# ------------------------------------------------------------------ exemplos contratuais P01-P43


def test_p01_summary_line_then_date_line() -> None:
    assert reply("Protocolado na prefeitura.\n15/12") == ParsedReply(
        summary="Protocolado na prefeitura.",
        due_at="2026-12-15T07:30:00-03:00",
        date_status=DateStatus.OK,
        code=None,
    )


def test_p02_trigger_at_end_of_line_is_cut_from_the_summary() -> None:
    result = reply("Aguardando vistoria, pode cobrar dia 15/12/2026")
    assert result.summary == "Aguardando vistoria"
    assert result.due_at == "2026-12-15T07:30:00-03:00"
    assert result.date_status is DateStatus.OK


def test_p03_only_a_date_has_no_summary() -> None:
    assert reply("15/12") == ParsedReply(
        summary=None,
        due_at="2026-12-15T07:30:00-03:00",
        date_status=DateStatus.OK,
        code=None,
    )


def test_p04_dates_inside_the_progress_text_are_not_interpreted() -> None:
    text = "Protocolado em 20/11, vistoria marcada para 05/12"
    assert reply(text) == ParsedReply(
        summary=text, due_at=None, date_status=DateStatus.NONE, code=None
    )


def test_p05_word_outside_the_vocabulary_between_trigger_and_date_is_no_date() -> None:
    text = "vou cobrar o contador dia 10/12"
    assert reply(text) == ParsedReply(
        summary=text, due_at=None, date_status=DateStatus.NONE, code=None
    )


def test_p06_prefix_of_six_vocabulary_words_is_a_date_line() -> None:
    assert reply("me cobra de novo no dia 15/12") == ParsedReply(
        summary=None,
        due_at="2026-12-15T07:30:00-03:00",
        date_status=DateStatus.OK,
        code=None,
    )


def test_prefix_of_more_than_six_vocabulary_words_is_not_a_line_prefix() -> None:
    # 8 palavras do vocabulário antes da data: a linha toda não é "PREF DATA" (máximo 6)
    result = reply("pode favor me cobrar de novo no dia 15/12")
    assert result.date_status is DateStatus.OK
    assert (
        result.summary == "pode favor"
    )  # F: texto antes = 2 palavras; PREF de 6 palavras sai com a data


def test_p07_label_with_colon_and_hour() -> None:
    assert reply("próxima cobrança: 15/12 às 14h").due_at == "2026-12-15T14:00:00-03:00"


@pytest.mark.parametrize(
    ("text", "hour", "minute"),
    [
        ("15/12 14:30", 14, 30),
        ("15/12, 9h", 9, 0),
        ("15/12 a partir das 9h30", 9, 30),
        ("15/12 às 9h", 9, 0),
        ("15/12 as 23:59", 23, 59),
        ("15/12 0h", 0, 0),
        ("15/12 00:00", 0, 0),
        ("15/12 7h05", 7, 5),
    ],
)
def test_p08_hour_forms(text: str, hour: int, minute: int) -> None:
    assert reply(text).due_at == local(2026, 12, 15, hour, minute)


@pytest.mark.parametrize(
    "text",
    [
        "15/12 14",
        "15/12 24h",
        "15/12 14:60",
        "15/12 9h60",
        "15/12 às 25h",
        "15/12 14:5",
    ],
)
def test_p08_bare_number_or_invalid_hour_is_not_a_time(text: str) -> None:
    assert reply(text).due_at is None


@pytest.mark.parametrize(
    "text",
    [
        "15-12-2026",
        "15.12.2026",
        "2026-12-15",
        "15/12/26",
        "15/12/2026",
        "15/12",
        "15.12",
        "15-12",
    ],
)
def test_p09_numeric_forms_resolve_to_the_same_date(text: str) -> None:
    assert reply(text).due_at == "2026-12-15T07:30:00-03:00"


@pytest.mark.parametrize(
    "text",
    ["15/12-2026", "15.12/2026", "15/12.26", "15/12/202", "15/12/20266", "015/12"],
)
def test_p09_mixed_separators_or_bad_year_are_no_date(text: str) -> None:
    assert reply(text).date_status is DateStatus.NONE


@pytest.mark.parametrize(
    "text",
    [
        "15 de dezembro",
        "15 dez",
        "15/dez/2026",
        "15 de dezembro de 2026",
        "15-dez",
        "15.dezembro",
        "15 DEZEMBRO",
    ],
)
def test_p10_written_month_forms(text: str) -> None:
    assert reply(text).due_at == "2026-12-15T07:30:00-03:00"


@pytest.mark.parametrize(
    ("text", "month"),
    [
        ("10 janeiro 2027", 1),
        ("10 fev 2027", 2),
        ("10 março 2027", 3),
        ("10 mar 2027", 3),
        ("10 abr 2027", 4),
        ("10 maio 2027", 5),
        ("10 mai 2027", 5),
        ("10 jun 2027", 6),
        ("10 julho 2027", 7),
        ("10 ago 2027", 8),
        ("10 setembro 2027", 9),
        ("10 out 2027", 10),
        ("10 novembro 2027", 11),
        ("10 dez 2027", 12),
    ],
)
def test_written_month_names_and_abbreviations(text: str, month: int) -> None:
    assert reply(text).due_at == local(2027, month, 10)


def test_written_month_text_with_explicit_year_other_than_2000s_is_no_date() -> None:
    assert reply("15 dez 1999").date_status is DateStatus.NONE
    assert reply("15 dez 2126").date_status is DateStatus.NONE


def test_p11_next_year_when_within_183_days() -> None:
    assert reply("05/01").due_at == "2027-01-05T07:30:00-03:00"


def test_p12_stays_in_the_message_year_when_next_year_is_too_far() -> None:
    result = reply("20/11")
    assert result.date_status is DateStatus.OK
    assert result.due_at == "2026-11-20T07:30:00-03:00"


def test_p13_today_before_the_message_instant_is_kept_for_the_database_to_refuse() -> (
    None
):
    assert reply("27/11").due_at == "2026-11-27T07:30:00-03:00"


def test_p14_today_after_the_message_instant() -> None:
    assert reply("27/11 às 16h").due_at == "2026-11-27T16:00:00-03:00"


def test_p15_relative_days() -> None:
    assert reply("amanhã").due_at == "2026-11-28T07:30:00-03:00"
    assert reply("depois de amanhã").due_at == "2026-11-29T07:30:00-03:00"
    assert reply("hoje").due_at == "2026-11-27T07:30:00-03:00"
    assert reply("amanhã às 14h").due_at == "2026-11-28T14:00:00-03:00"
    assert (
        reply("pode cobrar depois de amanhã 9h30").due_at == "2026-11-29T09:30:00-03:00"
    )


def test_p16_weekdays_are_the_next_strictly_later_occurrence() -> None:
    assert reply("segunda").due_at == "2026-11-30T07:30:00-03:00"
    assert reply("na sexta").due_at == "2026-12-04T07:30:00-03:00"
    assert reply("próxima terça-feira").due_at == "2026-12-01T07:30:00-03:00"
    assert reply("quarta").due_at == "2026-12-02T07:30:00-03:00"
    assert reply("quinta-feira").due_at == "2026-12-03T07:30:00-03:00"
    assert reply("sábado").due_at == "2026-11-28T07:30:00-03:00"
    assert reply("domingo").due_at == "2026-11-29T07:30:00-03:00"
    assert reply("sexta-feira às 10h").due_at == "2026-12-04T10:00:00-03:00"


def test_p17_day_of_month_looks_at_current_then_next_month() -> None:
    assert reply("dia 5").due_at == "2026-12-05T07:30:00-03:00"
    assert reply("dia 31").due_at == "2026-12-31T07:30:00-03:00"
    assert reply("dia 30").due_at == "2026-11-30T07:30:00-03:00"
    assert (
        reply("dia 28").due_at == "2026-11-28T07:30:00-03:00"
    )  # amanhã é 28/11: o dia 28 deste mês é depois
    assert (
        reply("dia 27").due_at == "2026-12-27T07:30:00-03:00"
    )  # o próprio dia não conta ("estritamente depois")


def test_p17_day_of_month_wraps_the_year() -> None:
    assert (
        reply("dia 5", ts="2026-12-31T15:00:00Z").due_at == "2027-01-05T07:30:00-03:00"
    )
    assert (
        reply("dia 31", ts="2026-12-15T15:00:00Z").due_at == "2026-12-31T07:30:00-03:00"
    )
    assert (
        reply("dia 31", ts="2026-12-31T15:00:00Z").due_at == "2027-01-31T07:30:00-03:00"
    )


def test_p18_day_missing_in_both_months_is_invalid() -> None:
    result = reply("dia 30", ts="2027-01-30T15:00:00Z")
    assert result == ParsedReply(
        summary="dia 30", due_at=None, date_status=DateStatus.INVALID, code=None
    )
    assert (
        reply("dia 30", ts="2027-01-29T15:00:00Z").due_at == "2027-01-30T07:30:00-03:00"
    )


def test_p19_nonexistent_calendar_date_is_invalid() -> None:
    assert reply("31/02") == ParsedReply(
        summary="31/02", due_at=None, date_status=DateStatus.INVALID, code=None
    )
    for text in (
        "31/04",
        "30/02/2026",
        "29/02/2027",
        "2026-02-30",
        "2026-13-01",
        "2026-00-10",
        "31 nov",
        "31/09/2026",
    ):
        assert reply(text).date_status is DateStatus.INVALID, text


def test_p20_two_different_dates_are_multiple_and_nothing_is_removed() -> None:
    assert reply("15/12\n20/12") == ParsedReply(
        summary="15/12\n20/12", due_at=None, date_status=DateStatus.MULTIPLE, code=None
    )


def test_p21_same_date_twice_is_ok_and_both_lines_leave_the_summary() -> None:
    assert reply("15/12\ncobrar em 15/12/2026") == ParsedReply(
        summary=None,
        due_at="2026-12-15T07:30:00-03:00",
        date_status=DateStatus.OK,
        code=None,
    )


def test_same_instant_written_with_different_hours_is_multiple() -> None:
    assert reply("15/12 9h\n15/12 10h").date_status is DateStatus.MULTIPLE


def test_p22_declared_no_date() -> None:
    assert reply("Em análise.\nsem data") == ParsedReply(
        summary="Em análise.\nsem data",
        due_at=None,
        date_status=DateStatus.DECLARED_NONE,
        code=None,
    )


@pytest.mark.parametrize(
    "line",
    [
        "sem data",
        "sem data definida",
        "sem data ainda",
        "sem previsão",
        "não sei a data",
        "ainda não sei a data",
        "Sem data.",
        "- sem data!",
        "pode cobrar: sem data",
    ],
)
def test_declared_none_phrases(line: str) -> None:
    result = reply(f"Em análise\n{line}")
    assert result.date_status is DateStatus.DECLARED_NONE
    assert result.summary == f"Em análise\n{line}"


@pytest.mark.parametrize(
    "line",
    [
        "sem data nenhuma",
        "estamos sem data",
        "sem previsão de nada",
        "não sei a data exata",
        "sem datas",
    ],
)
def test_declared_none_requires_the_whole_line(line: str) -> None:
    assert reply(f"Em análise\n{line}").date_status is DateStatus.NONE


@pytest.mark.parametrize(
    "line",
    [
        "me cobra depois da vistoria",
        "semana que vem",
        "próxima semana",
        "mês que vem",
        "próximo mês",
        "fim do mês",
        "final do mês",
        "início do mês",
        "começo do mês",
        "Semana que vem.",
        "pode cobrar em 15/12 se der",
        "cobrar 32/12",
        "cobrar 15/12 24h",
        "cobrar vistoria 15/12",
    ],
)
def test_p23_unrecognized_date_expression(line: str) -> None:
    result = reply(f"Em análise\n{line}")
    assert result.date_status is DateStatus.UNRECOGNIZED, line
    assert result.summary == f"Em análise\n{line}"
    assert result.due_at is None


@pytest.mark.parametrize(
    "line",
    [
        "semana que vem eu volto",
        "a semana que vem",
        "cobrar",
        "pode",
        "fim do mês que vem",
    ],
)
def test_unrecognized_needs_the_exact_expression_or_a_trigger_prefix_with_a_rest(
    line: str,
) -> None:
    assert reply(f"Em análise\n{line}").date_status is DateStatus.NONE


def test_state_precedence_multiple_over_invalid_over_declared_over_unrecognized() -> (
    None
):
    assert reply("15/12\n20/12\n31/02\nsem data").date_status is DateStatus.MULTIPLE
    assert reply("31/02\nsem data\nsemana que vem").date_status is DateStatus.INVALID
    assert reply("sem data\nsemana que vem").date_status is DateStatus.DECLARED_NONE
    assert reply("semana que vem").date_status is DateStatus.UNRECOGNIZED


def test_one_resolved_date_with_other_noise_is_ok_and_noise_stays_in_the_summary() -> (
    None
):
    result = reply("15/12\n31/02\nsemana que vem\nsem data\nObra parada")
    assert result.date_status is DateStatus.OK
    assert result.due_at == "2026-12-15T07:30:00-03:00"
    assert result.summary == "31/02\nsemana que vem\nsem data\nObra parada"


@pytest.mark.parametrize(
    "text",
    ["2) 15/12", "- 15/12.", "* 15/12!", "• 15/12", "1) 15/12 .", "3. cobrar 15/12!!"],
)
def test_p24_list_marker_and_final_punctuation_are_ignored(text: str) -> None:
    assert reply(text) == ParsedReply(
        summary=None,
        due_at="2026-12-15T07:30:00-03:00",
        date_status=DateStatus.OK,
        code=None,
    )


@pytest.mark.parametrize(
    "text", ["-15/12", "1)15/12", "10) 15/12", "a) 15/12", "15/12?", "15/12;"]
)
def test_list_marker_needs_one_digit_and_space_and_only_dot_bang_are_trimmed(
    text: str,
) -> None:
    assert reply(text).date_status is DateStatus.NONE


def test_p25_date_in_the_middle_of_the_text_is_not_anchored() -> None:
    assert reply("Protocolo 15/12/2026 anexado").date_status is DateStatus.NONE


def test_p26_decimal_amount_is_not_a_date() -> None:
    assert reply("R$ 15.12 pagos").date_status is DateStatus.NONE


@pytest.mark.parametrize(
    "text",
    [
        "PROXIMA COBRANCA: 15/12",
        "Próxima Cobrança: 15/12",
        "próxima   cobrança:15/12",
        "PRÓXIMA COBRANÇA : 15/12",
    ],
)
def test_p27_case_and_accent_insensitive(text: str) -> None:
    result = reply(text)
    if text.endswith(" : 15/12"):
        assert (
            result.date_status is DateStatus.UNRECOGNIZED
        )  # "cobrança :" (espaço antes do ":") não é PREF
    else:
        assert result.due_at == "2026-12-15T07:30:00-03:00"
        assert result.summary is None


def test_p28_code_line_leaves_the_summary() -> None:
    result = reply(f"Protocolado na prefeitura\nCódigo: {CODE}")
    assert result == ParsedReply(
        summary="Protocolado na prefeitura",
        due_at=None,
        date_status=DateStatus.NONE,
        code=CODE,
    )


@pytest.mark.parametrize("label", ["Código:", "codigo", "COD.", "cod.:", "código"])
def test_code_label_alone_is_removed_with_the_code(label: str) -> None:
    assert reply(f"Obra parada\n{label} {CODE}").summary == "Obra parada"


def test_code_label_without_a_code_stays() -> None:
    assert reply("Obra parada\nCódigo:").summary == "Obra parada\nCódigo:"
    assert (
        reply(f"Obra parada\nCódigo novo: {CODE}").summary
        == "Obra parada\nCódigo novo:"
    )


def test_p29_code_inside_a_sentence_leaves_the_rest_of_the_line() -> None:
    result = reply(f"Protocolado conforme {CODE} na prefeitura")
    assert result.summary == "Protocolado conforme na prefeitura"
    assert result.code == CODE


def test_p30_two_distinct_codes_are_no_command() -> None:
    assert parse(f"{CODE}\n{OTHER_CODE}\nok mesmo") == ParsedNothing(
        NoCommand.MULTIPLE_CODES, True
    )
    assert parse(f"{CODE} e {OTHER_CODE}", quote=False) == ParsedNothing(
        NoCommand.MULTIPLE_CODES, True
    )


def test_p31_same_code_twice_is_one_code() -> None:
    result = reply(f"Protocolado\n{CODE}\nCódigo: {CODE}")
    assert result.code == CODE
    assert result.summary == "Protocolado"
    assert extract_codes(f"{CODE} {CODE}") == (CODE,)


@pytest.mark.parametrize(
    "text",
    [
        CODE.upper(),
        CODE[:-1],
        CODE + "a",
        "0" * 39,
        "g" + CODE[1:],
        CODE[:20].upper() + CODE[20:],
        f"x{CODE}",
        f"{CODE}_",
        f"{CODE}-1",
    ],
)
def test_p32_only_exactly_40_lowercase_hex_runs_are_codes(text: str) -> None:
    assert extract_codes(text) == ()
    result = reply(text)
    assert result.code is None
    assert (
        result.summary == text
    )  # a sequência não é código: fica no andamento, intacta


def test_code_is_found_next_to_non_token_punctuation() -> None:
    assert extract_codes(f"({CODE}), «{CODE}» [{OTHER_CODE}].") == (CODE, OTHER_CODE)
    assert extract_codes(f"{CODE}\n{OTHER_CODE}\t{CODE}") == (CODE, OTHER_CODE)


@pytest.mark.parametrize("text", ["ok", "👍", "   ", "", "\n\n", "!!", "a1"])
def test_p33_nothing_to_record_is_empty(text: str) -> None:
    assert parse(text) == ParsedNothing(NoCommand.EMPTY, False)


def test_p34_only_the_code_is_empty_with_code() -> None:
    assert parse(CODE) == ParsedNothing(NoCommand.EMPTY, True)
    assert parse(f"Código: {CODE}", quote=False) == ParsedNothing(NoCommand.EMPTY, True)


def test_p35_summary_limit_is_2000_characters_after_cleanup() -> None:
    assert reply("a" * 2000).summary == "a" * 2000
    assert parse("a" * 2001) == ParsedNothing(NoCommand.TEXT_TOO_LONG, False)
    assert parse(f"{'a' * 2001}\n{CODE}") == ParsedNothing(
        NoCommand.TEXT_TOO_LONG, True
    )
    # o limite vale sobre o resumo limpo, não sobre o texto cru
    assert reply("a" + " " * 100 + "a" * 1998).summary == "a " + "a" * 1998
    assert reply(f"{'a' * 2000}\n15/12").summary == "a" * 2000
    assert reply(f"{'a' * 1999} {CODE}").summary == "a" * 1999
    # o limite conta pontos de código, não bytes
    assert reply("é" * 2000).summary == "é" * 2000
    assert parse("é" * 2001) == ParsedNothing(NoCommand.TEXT_TOO_LONG, False)
    assert parse("😀" * 2500) == ParsedNothing(
        NoCommand.EMPTY, False
    )  # sem letras nem dígitos não há andamento


def test_summary_limit_counts_lines_joined_by_a_single_newline() -> None:
    assert reply("a" * 1000 + "\n" + "b" * 999).summary == "a" * 1000 + "\n" + "b" * 999
    assert parse("a" * 1000 + "\n" + "b" * 1000) == ParsedNothing(
        NoCommand.TEXT_TOO_LONG, False
    )


@pytest.mark.parametrize(
    "text",
    [
        "resumo",
        "/resumo",
        "Resumo?",
        "resumo das licenças",
        "RESUMO LICENÇAS",
        "resumo alvarás",
        "resumo dos alvarás!",
        "/Resumo dos Alvarás?!.",
        "  resumo  ",
    ],
)
def test_p36_query_commands(text: str) -> None:
    assert parse(text, quote=False) == ParsedQuery(QueryKind.SUMMARY)


@pytest.mark.parametrize(
    "text",
    [
        "me manda o resumo",
        "resumo da reunião",
        "resumo geral",
        "//resumo",
        "/ resumo",
        "resumo ?",
        "resumos",
        "resumo licencas alvaras",
        "resumo\n15/12",
    ],
)
def test_p37_only_exact_commands_are_queries(text: str) -> None:
    assert parse(text, quote=False) is None


def test_p37_query_word_with_quote_or_code_is_an_ordinary_reply() -> None:
    assert reply("resumo") == ParsedReply(
        summary="resumo", due_at=None, date_status=DateStatus.NONE, code=None
    )
    with_code = reply(f"resumo\n{CODE}", quote=False)
    assert with_code.summary == "resumo"
    assert with_code.code == CODE


def test_p40_without_quote_code_or_query_there_is_no_command() -> None:
    for text in ("Protocolado na prefeitura", "15/12", "cobrar dia 15/12", "", "👍"):
        assert parse(text, quote=False) is None


def test_quote_alone_or_code_alone_is_enough_to_parse() -> None:
    assert isinstance(parse("Obra parada", quote=True), ParsedReply)
    assert isinstance(parse(f"Obra parada {CODE}", quote=False), ParsedReply)


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("Protocolado, pode cobrar dia 15/12", True),
        ("15/12", False),
        ("vistoria dia 15/12", False),
        ("cobrar 15/12", True),
        ("me lembra amanhã", True),
        ("data: 15/12", True),
        ("próxima cobrança: 15/12", True),
        ("Protocolado em 20/11, vistoria para 05/12", False),
        ("na sexta", False),
        ("Aguardando\nretorno 15/12", True),
        ("Protocolo 15/12 pode cobrar", False),
        ("cobrar 31/02", False),
        ("cobrar", False),
        ("", False),
    ],
)
def test_p41_cued_date(text: str, expected: bool) -> None:
    assert has_cued_date(text, message_timestamp=TS) is expected


@pytest.mark.parametrize(
    "text", ["a" * 8192, "texto comum em português. " * 300, "é" * 5000]
)
def test_p42_fit_text_below_budget_is_identity(text: str) -> None:
    assert fit_text(text[:8192]) == (text[:8192], False)


def test_p42_fit_text_cuts_at_a_code_point_inside_the_json_budget() -> None:
    cut, truncated = fit_text("😀" * 3001)
    assert truncated is True
    assert cut == "😀" * 2999
    assert fit_text("😀" * 3001) == (cut, True)  # estável
    assert fit_text("😀" * 2999) == ("😀" * 2999, False)
    assert fit_text("😀" * 3000) == ("😀" * 2999, True)


def test_fit_text_budget_is_the_utf8_size_of_the_json_encoded_string() -> None:
    def size(value: str) -> int:
        return len(json.dumps(value, ensure_ascii=False).encode("utf-8"))

    for text in (
        "a" * 11_998,
        "\n" * 6000,
        '"' * 6000,
        "\x01" * 3000,
        "é" * 6000,
        "€" * 4000,
        "a" * 20_000,
    ):
        cut, truncated = fit_text(text)
        assert size(cut) <= rp.TEXT_JSON_BUDGET_BYTES
        assert text.startswith(cut)
        assert truncated is (cut != text)
        if truncated:
            assert size(text[: len(cut) + 1]) > rp.TEXT_JSON_BUDGET_BYTES
    assert fit_text("a" * 11_998) == ("a" * 11_998, False)  # 11 998 + aspas = 12 000
    assert fit_text("a" * 11_999) == ("a" * 11_998, True)
    assert fit_text("\n" * 6000) == ("\n" * 5999, True)  # "\n" vira 2 bytes no JSON
    assert fit_text("") == ("", False)


def test_fit_text_never_splits_a_code_point_or_returns_a_lone_surrogate() -> None:
    cut, truncated = fit_text("a" * 11_996 + "😀")
    assert truncated is True
    assert cut == "a" * 11_996
    for char in cut:
        char.encode("utf-8")


def test_fit_text_refuses_text_that_cannot_be_utf8_encoded() -> None:
    with pytest.raises(ReplyParserError) as caught:
        fit_text("abc\ud800")
    assert caught.value.field == "text"
    assert "abc" not in str(caught.value)


def test_p43_new_year_boundaries() -> None:
    assert (
        reply("31/12", ts="2026-12-30T15:00:00Z").due_at == "2026-12-31T07:30:00-03:00"
    )
    assert (
        reply("01/01", ts="2026-12-31T15:00:00Z").due_at == "2027-01-01T07:30:00-03:00"
    )
    assert (
        reply("01/01", ts="2027-01-01T15:00:00Z").due_at == "2027-01-01T07:30:00-03:00"
    )
    assert (
        reply("31/12", ts="2026-12-31T15:00:00Z").due_at == "2026-12-31T07:30:00-03:00"
    )
    assert (
        reply("hoje", ts="2026-12-31T15:00:00Z").due_at == "2026-12-31T07:30:00-03:00"
    )
    assert (
        reply("amanhã", ts="2026-12-31T15:00:00Z").due_at == "2027-01-01T07:30:00-03:00"
    )
    assert (
        reply("depois de amanhã", ts="2026-12-31T15:00:00Z").due_at
        == "2027-01-02T07:30:00-03:00"
    )


def test_p43_historic_daylight_saving_offsets_come_from_zoneinfo() -> None:
    assert reply("15/12/2018").due_at == local(2018, 12, 15)
    assert local(2018, 12, 15).endswith("-02:00")
    assert reply("15/06/2018").due_at == local(2018, 6, 15)
    assert local(2018, 6, 15).endswith("-03:00")
    assert reply("20/12", ts="2018-12-10T15:00:00Z").due_at == local(2018, 12, 20)
    assert local(2018, 12, 20).endswith("-02:00")
    assert reply("15/12/2026").due_at.endswith("-03:00")


def test_wall_time_in_the_dst_gap_does_not_exist() -> None:
    # 04/11/2018 00:00 -> 01:00 não existiu em São Paulo (início do horário de verão)
    assert reply("04/11/2018 0h30").date_status is DateStatus.INVALID
    assert reply("04/11/2018 1h00").due_at == local(2018, 11, 4, 1, 0)
    assert reply("04/11/2018").due_at == local(2018, 11, 4)


def test_ambiguous_wall_time_takes_the_first_occurrence() -> None:
    # 16/02/2019 23:30 aconteceu duas vezes (fim do horário de verão); vale a primeira (-02:00)
    due = reply("16/02/2019 23h30").due_at
    assert due == datetime(2019, 2, 16, 23, 30, tzinfo=ZONE, fold=0).isoformat()
    assert due.endswith("-02:00")


# ------------------------------------------------------------------ datas relativas: limites reais


def test_message_instant_is_converted_to_the_local_calendar_day() -> None:
    late = "2026-11-28T02:30:00Z"  # 27/11 23:30 em Brasília
    assert reply("hoje", ts=late).due_at == "2026-11-27T07:30:00-03:00"
    assert reply("amanhã", ts=late).due_at == "2026-11-28T07:30:00-03:00"
    assert reply("27/11 às 23:45", ts=late).due_at == "2026-11-27T23:45:00-03:00"
    assert (
        reply("hoje", ts="2026-11-27T23:30:00-03:00").due_at
        == "2026-11-27T07:30:00-03:00"
    )
    assert (
        reply("hoje", ts="2026-11-28T02:30:00+00:00").due_at
        == "2026-11-27T07:30:00-03:00"
    )
    assert (
        reply("hoje", ts="2026-11-27T14:00:00.123456Z").due_at
        == "2026-11-27T07:30:00-03:00"
    )
    assert (
        reply("hoje", ts="2026-11-28T10:30:00+08:00").due_at
        == "2026-11-27T07:30:00-03:00"
    )
    early = "2026-11-27T02:59:59Z"  # 26/11 23:59:59 em Brasília
    assert reply("hoje", ts=early).due_at == "2026-11-26T07:30:00-03:00"
    assert (
        reply("hoje", ts="2026-11-27T03:00:00Z").due_at == "2026-11-27T07:30:00-03:00"
    )


def test_year_rollover_limit_is_exactly_183_days() -> None:
    ts = "2026-12-01T15:00:00Z"  # 12:00 local
    assert (
        reply("02/06 às 12h", ts=ts).due_at == "2027-06-02T12:00:00-03:00"
    )  # +183 d exatos
    assert (
        reply("02/06 às 12h01", ts=ts).due_at == "2026-06-02T12:01:00-03:00"
    )  # +183 d e 1 min
    assert reply("01/06 às 12h", ts=ts).due_at == "2027-06-01T12:00:00-03:00"  # +182 d
    assert (
        datetime(2027, 6, 2, 12, tzinfo=ZONE) - datetime(2026, 12, 1, 12, tzinfo=ZONE)
    ) == timedelta(days=183)


def test_same_instant_as_the_message_is_not_later() -> None:
    ts = "2026-12-01T15:00:00Z"
    assert reply("01/12 às 12h", ts=ts).due_at == "2026-12-01T12:00:00-03:00"
    assert reply("01/12 às 12h01", ts=ts).due_at == "2026-12-01T12:01:00-03:00"
    assert reply("01/12 às 11h59", ts=ts).due_at == "2026-12-01T11:59:00-03:00"


def test_leap_day_without_year() -> None:
    assert (
        reply("29/02", ts="2027-12-01T15:00:00Z").due_at == "2028-02-29T07:30:00-03:00"
    )
    assert reply("29/02", ts="2027-03-10T15:00:00Z").date_status is DateStatus.INVALID
    assert (
        reply("29/02", ts="2028-01-10T15:00:00Z").due_at == "2028-02-29T07:30:00-03:00"
    )
    assert reply("29/02/2028").due_at == "2028-02-29T07:30:00-03:00"
    assert reply("29/02/2099").date_status is DateStatus.INVALID  # 2099 não é bissexto
    assert (
        reply("29/02/2100").date_status is DateStatus.NONE
    )  # ano de 4 dígitos só vale como 20xx


def test_explicit_year_is_never_rolled_or_judged() -> None:
    assert reply("15/12/2020").due_at == "2020-12-15T07:30:00-03:00"
    assert reply("15/12/2099").due_at == "2099-12-15T07:30:00-03:00"
    assert reply("01/01/00").due_at == local(2000, 1, 1)
    assert reply("15/12/99").due_at == "2099-12-15T07:30:00-03:00"


def test_weekday_and_day_of_month_with_hour() -> None:
    assert reply("sexta às 9h30").due_at == "2026-12-04T09:30:00-03:00"
    assert reply("dia 5 às 14h").due_at == "2026-12-05T14:00:00-03:00"
    assert reply("pode cobrar dia 5, 14:30").due_at == "2026-12-05T14:30:00-03:00"


def test_dia_followed_by_number_and_separator_is_a_numeric_date_not_a_day() -> None:
    assert reply("dia 15/12").due_at == "2026-12-15T07:30:00-03:00"
    assert reply("dia 15 dez").due_at == "2026-12-15T07:30:00-03:00"
    assert reply("dia 15 de dezembro de 2026").due_at == "2026-12-15T07:30:00-03:00"
    assert reply("dia 5/12").due_at == "2026-12-05T07:30:00-03:00"


def test_day_number_outside_1_to_31_is_no_date() -> None:
    for text in ("dia 0", "dia 32", "dia 00", "dia 100"):
        assert reply(text).date_status is DateStatus.NONE, text


def test_timestamp_year_edges_do_not_crash_silently() -> None:
    with pytest.raises(ReplyParserError):
        parse("amanhã", ts="9999-12-31T12:00:00Z")
    with pytest.raises(ReplyParserError):
        parse("hoje", ts="0001-01-01T00:00:00Z")
    assert (
        reply("15/12", ts="9999-12-01T12:00:00Z").due_at == "9999-12-15T07:30:00-03:00"
    )
    assert (
        reply("05/01", ts="9999-12-31T12:00:00Z").date_status is DateStatus.OK
    )  # sem ano seguinte: fica no ano


# ------------------------------------------------------------------ texto do andamento (B1.8)


def test_summary_cleanup_collapses_spaces_and_tabs_and_drops_empty_lines() -> None:
    assert reply(
        "  Protocolado \t\t na   prefeitura  \n\n   \n  Aguardando\tvistoria "
    ).summary == ("Protocolado na prefeitura\nAguardando vistoria")
    assert reply("Linha um\r\nLinha dois\r\n").summary == "Linha um\nLinha dois"


def test_summary_keeps_original_case_accents_and_punctuation() -> None:
    assert reply("Âmbito: ÇÃO — Prefeitura!").summary == "Âmbito: ÇÃO — Prefeitura!"


def test_summary_needs_three_letters_or_digits() -> None:
    assert reply("ab\n15/12").summary is None
    assert reply("abc\n15/12").summary == "abc"
    assert reply("a1 !\n15/12").summary is None
    assert reply("a1 2\n15/12").summary == "a1 2"
    assert parse("ab") == ParsedNothing(NoCommand.EMPTY, False)
    assert parse("ab 😀 !!") == ParsedNothing(NoCommand.EMPTY, False)


def test_trigger_cut_removes_trailing_separators_but_not_inner_text() -> None:
    assert reply("Protocolado; pode cobrar 15/12").summary == "Protocolado"
    assert reply("Protocolado - pode cobrar 15/12").summary == "Protocolado"
    assert reply("Protocolado – cobrar 15/12").summary == "Protocolado"
    assert reply("Protocolado: cobrar 15/12.").summary == "Protocolado"
    assert reply("Protocolado, ok, pode cobrar 15/12").summary == "Protocolado, ok"
    assert (
        reply("Protocolado e aguardando, favor cobrar dia 15/12 às 14h").summary
        == "Protocolado e aguardando"
    )


def test_trigger_prefix_is_the_longest_run_of_vocabulary_words_before_the_date() -> (
    None
):
    result = reply("Pedido de retorno em 15/12")
    assert result.summary == "Pedido"
    assert result.due_at == "2026-12-15T07:30:00-03:00"


def test_trigger_cut_applies_only_to_the_matching_line_and_keeps_markers() -> None:
    result = reply("- Protocolado, pode cobrar dia 15/12\n- Vistoria marcada")
    assert result.summary == "- Protocolado\n- Vistoria marcada"
    assert result.due_at == "2026-12-15T07:30:00-03:00"


def test_trigger_cut_works_with_accents_that_change_length_when_decomposed() -> None:
    result = reply("Análise concluída em órgão público, favor cobrar dia 15/12")
    assert result.summary == "Análise concluída em órgão público"
    result = reply("İstanbul ÇÃO ação, próxima cobrança: 15/12/2026")
    assert result.summary == "İstanbul ÇÃO ação"


def test_non_ok_states_remove_nothing_but_codes() -> None:
    text = f"Protocolado, pode cobrar dia 15/12\ncobrar dia 20/12\n{CODE}"
    result = reply(text)
    assert result.date_status is DateStatus.MULTIPLE
    assert result.summary == "Protocolado, pode cobrar dia 15/12\ncobrar dia 20/12"
    assert result.code == CODE


def test_code_removal_happens_before_date_detection() -> None:
    result = reply(f"15/12 {CODE}")
    assert result.date_status is DateStatus.OK
    assert result.summary is None
    result = reply(f"Em análise\ncobrar 15/12 {CODE}")
    assert result.summary == "Em análise"
    assert has_cued_date(f"cobrar 15/12 {CODE}", message_timestamp=TS) is True


def test_date_only_lines_with_code_and_label() -> None:
    assert reply(f"15/12\nCódigo: {CODE}") == ParsedReply(
        summary=None,
        due_at="2026-12-15T07:30:00-03:00",
        date_status=DateStatus.OK,
        code=CODE,
    )


def test_unicode_whitespace_is_collapsed_for_matching_but_not_for_cleanup_of_non_ascii_spaces() -> (
    None
):
    assert reply("15/12 às 14h").due_at == "2026-12-15T14:00:00-03:00"
    assert reply("pode cobrar 15/12").due_at == "2026-12-15T07:30:00-03:00"


def test_fullwidth_and_other_unicode_digits_are_not_dates() -> None:
    assert reply("１５/１２").date_status is DateStatus.NONE
    assert reply("١٥/١٢").date_status is DateStatus.NONE


def test_long_hostile_lines_stay_linear() -> None:
    started = time.perf_counter()
    for text in (
        "pode " * 5000 + "cobrar 15/12",
        "cobrar " * 3000,
        "a" * 12_000,
        ("15/12 " * 2000).strip(),
        "dia " * 4000 + "5",
        "\n".join(["cobrar semana"] * 2000),
    ):
        result = parse(text)
        assert result is None or isinstance(result, (ParsedReply, ParsedNothing))
    assert time.perf_counter() - started < 5.0


# ------------------------------------------------------------------ ordem de decisão B1.10


def test_decision_table_rows() -> None:
    assert (
        parse("Obra parada", quote=False) is None
    )  # 3 (a consulta/ausência de correlação é do chamador)
    assert parse(f"{CODE}\n{OTHER_CODE}") == ParsedNothing(
        NoCommand.MULTIPLE_CODES, True
    )  # 4
    assert parse("x" * 2001) == ParsedNothing(NoCommand.TEXT_TOO_LONG, False)  # 5
    assert parse("ok") == ParsedNothing(NoCommand.EMPTY, False)  # 6
    assert isinstance(parse("Obra parada"), ParsedReply)  # 7


def test_multiple_codes_beat_text_too_long_and_empty() -> None:
    assert parse(f"{'x' * 2500}\n{CODE}\n{OTHER_CODE}") == ParsedNothing(
        NoCommand.MULTIPLE_CODES, True
    )
    assert parse(f"{CODE}\n{OTHER_CODE}\n15/12") == ParsedNothing(
        NoCommand.MULTIPLE_CODES, True
    )


def test_text_too_long_beats_empty_only_when_there_is_a_summary() -> None:
    assert parse(f"{'x' * 2500}\n15/12") == ParsedNothing(
        NoCommand.TEXT_TOO_LONG, False
    )
    assert parse("!" * 2500) == ParsedNothing(NoCommand.EMPTY, False)


def test_date_status_other_than_ok_without_summary_is_empty() -> None:
    for text in ("31/02", "sem data", "semana que vem", "15/12\n20/12"):
        result = parse(text)
        assert isinstance(result, ParsedReply), (
            text
        )  # a linha fica no resumo, então há andamento
    for text in ("!!\n!!", "..."):
        assert parse(text) == ParsedNothing(NoCommand.EMPTY, False)


# ------------------------------------------------------------------ erros tipados, sem payload


@pytest.mark.parametrize(
    ("kwargs", "field"),
    [
        ({"text": None, "has_quote": True, "message_timestamp": TS}, "text"),
        ({"text": b"abc", "has_quote": True, "message_timestamp": TS}, "text"),
        ({"text": 12, "has_quote": True, "message_timestamp": TS}, "text"),
        ({"text": "ok", "has_quote": 1, "message_timestamp": TS}, "has_quote"),
        ({"text": "ok", "has_quote": None, "message_timestamp": TS}, "has_quote"),
        ({"text": "ok", "has_quote": "true", "message_timestamp": TS}, "has_quote"),
        (
            {"text": "ok", "has_quote": True, "message_timestamp": None},
            "message_timestamp",
        ),
        (
            {"text": "ok", "has_quote": True, "message_timestamp": 1_700_000_000},
            "message_timestamp",
        ),
        (
            {"text": "ok", "has_quote": True, "message_timestamp": ""},
            "message_timestamp",
        ),
        (
            {
                "text": "ok",
                "has_quote": True,
                "message_timestamp": "2026-11-27T14:00:00",
            },
            "message_timestamp",
        ),
        (
            {
                "text": "ok",
                "has_quote": True,
                "message_timestamp": "2026-02-30T14:00:00Z",
            },
            "message_timestamp",
        ),
        (
            {
                "text": "ok",
                "has_quote": True,
                "message_timestamp": "2026-11-27 14:00:00Z",
            },
            "message_timestamp",
        ),
        (
            {
                "text": "ok",
                "has_quote": True,
                "message_timestamp": "2026-11-27T25:00:00Z",
            },
            "message_timestamp",
        ),
        (
            {
                "text": "ok",
                "has_quote": True,
                "message_timestamp": "2026-11-27T14:00:00Z ",
            },
            "message_timestamp",
        ),
        (
            {
                "text": "ok",
                "has_quote": True,
                "message_timestamp": "2026-11-27T14:00:60Z",
            },
            "message_timestamp",
        ),
    ],
)
def test_invalid_input_raises_a_typed_error_naming_only_the_field(
    kwargs: dict[str, object], field: str
) -> None:
    with pytest.raises(ReplyParserError) as caught:
        parse_message(**kwargs)  # type: ignore[arg-type]  # sweep-ok: entrada inválida é o objeto do teste
    assert caught.value.field == field
    assert field in str(caught.value)
    assert caught.value.__cause__ is None
    assert caught.value.__suppress_context__ is True


def test_errors_never_carry_the_payload() -> None:
    bad_ts = f"{SENTINEL}-2026-11-27T14:00:00Z"
    with pytest.raises(ReplyParserError) as caught:
        parse_message(
            f"Obra {SENTINEL} {CODE}", has_quote=True, message_timestamp=bad_ts
        )
    rendered = " ".join((
        str(caught.value),
        repr(caught.value),
        *map(str, caught.value.args),
    ))
    assert SENTINEL not in rendered
    assert CODE not in rendered


def test_has_cued_date_and_parse_validate_the_same_way() -> None:
    with pytest.raises(ReplyParserError) as caught:
        has_cued_date("cobrar 15/12", message_timestamp="2026-11-27")
    assert caught.value.field == "message_timestamp"
    with pytest.raises(ReplyParserError) as caught:
        has_cued_date(None, message_timestamp=TS)  # type: ignore[arg-type]  # sweep-ok: entrada inválida
    assert caught.value.field == "text"
    with pytest.raises(ReplyParserError) as caught:
        extract_codes(None)  # type: ignore[arg-type]  # sweep-ok: entrada inválida
    assert caught.value.field == "text"
    with pytest.raises(ReplyParserError) as caught:
        fit_text(None)  # type: ignore[arg-type]  # sweep-ok: entrada inválida
    assert caught.value.field == "text"


def test_parser_emits_no_log_records(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.DEBUG):
        reply(f"Protocolado {SENTINEL}, pode cobrar 15/12\n{CODE}")
        parse("resumo", quote=False)
        has_cued_date("cobrar 15/12", message_timestamp=TS)
        fit_text("😀" * 4000)
        with pytest.raises(ReplyParserError):
            parse("x", ts="lixo")
    assert caplog.records == []


# ------------------------------------------------------------------ pureza e determinismo (P39)


def test_p39_result_does_not_depend_on_clock_environment_or_process_timezone(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cases = [
        "Protocolado, pode cobrar amanhã às 9h",
        "15/12",
        "dia 5",
        "na sexta",
        "05/01",
        "hoje",
        f"obra\n{CODE}",
        "resumo",
        "semana que vem",
    ]
    baseline = [parse(case, quote=index != 7) for index, case in enumerate(cases)]

    def boom(*_args: object, **_kwargs: object) -> float:
        raise AssertionError("o parser não pode ler o relógio")

    # Envenena o relógio para provar que o parser não o lê.
    poison = monkeypatch.setattr  # sweep-ok: relógio envenenado
    for name in ("time", "monotonic", "time_ns"):
        poison(time, name, boom)
    for zone in ("UTC", "Asia/Tokyo", "America/New_York", "Pacific/Kiritimati"):
        monkeypatch.setenv(
            "TZ", zone
        )  # sweep-ok: o fuso do processo não pode governar o parser
        monkeypatch.setenv(
            "HERMES_HOME", "/nonexistent-u5"
        )  # sweep-ok: o ambiente não pode governar o parser
        time.tzset()
        again = [parse(case, quote=index != 7) for index, case in enumerate(cases)]
        assert again == baseline, zone
        assert has_cued_date("cobrar amanhã", message_timestamp=TS) is True
    monkeypatch.undo()
    time.tzset()


def test_parse_is_repeatable_and_has_no_hidden_state() -> None:
    first = parse("Protocolado, pode cobrar amanhã")
    for _ in range(50):
        assert parse("Protocolado, pode cobrar amanhã") == first
    assert parse("outro texto") != first
    assert parse("Protocolado, pode cobrar amanhã") == first


def test_importing_the_module_does_no_io_and_reads_no_environment() -> None:
    script = (
        "import sys\n"
        f"sys.path.insert(0, {str(REPO)!r})\n"
        "import calendar, collections.abc, dataclasses, datetime, enum, functools, json, re, typing, unicodedata, zoneinfo\n"
        "import gateway.licencas_client\n"
        "events = []\n"
        "def hook(event, args):\n"
        "    if event in {'open', 'socket.connect', 'socket.getaddrinfo', 'os.listdir', 'subprocess.Popen', 'os.system', 'os.putenv', 'os.unsetenv', 'os.exec', 'os.fork'}:\n"
        "        target = str(args[0]) if args else ''\n"
        "        if not target.endswith('licencas_reply_parser.py') and 'licencas_reply_parser' not in target:\n"
        "            events.append((event, target))\n"
        "sys.addaudithook(hook)\n"
        "import gateway.licencas_reply_parser\n"
        "print(repr(events))\n"  # sweep-ok: o script filho devolve o resultado ao pai por stdout
    )
    done = subprocess.run(  # sweep-ok: interpretador do próprio venv, script fixo
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        timeout=60,
        env={"PATH": os.environ["PATH"], "HERMES_HOME": "/nonexistent-u5"},
        cwd="/",
        check=False,
    )
    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == "[]"


def _module_tree() -> ast.Module:
    return ast.parse(SOURCE.read_text(encoding="utf-8"))


def test_module_source_has_no_clock_environment_network_model_or_output_calls() -> None:
    tree = _module_tree()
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
    }
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            assert (
                not {alias.name.split(".")[0] for alias in node.names}
                & forbidden_modules
            ), ast.dump(node)
        if isinstance(node, ast.ImportFrom):
            assert (node.module or "").split(".")[0] not in forbidden_modules, ast.dump(
                node
            )
        if isinstance(node, ast.Call):
            func = node.func
            name = (
                func.attr
                if isinstance(func, ast.Attribute)
                else getattr(func, "id", "")
            )
            assert name not in {
                "now",
                "utcnow",
                "today",
                "open",
                "print",
                "getenv",
                "system",
                "eval",
                "exec",
                "input",
                "breakpoint",
                "time",
                "monotonic",
            }, name
        if isinstance(node, ast.Attribute):
            assert node.attr not in {"environ", "HERMES_HOME"}, node.attr
        if isinstance(node, ast.Name):
            assert node.id not in {"environ", "HERMES_HOME", "logger"}, node.id


def test_module_reuses_client_validations_without_copying_them() -> None:
    parser_tree = _module_tree()
    client_tree = ast.parse(
        (REPO / "gateway" / "licencas_client.py").read_text(encoding="utf-8")
    )
    client_defs = {
        n.name
        for n in ast.walk(client_tree)
        if isinstance(n, (ast.FunctionDef, ast.ClassDef))
    }
    parser_defs = {
        n.name
        for n in ast.walk(parser_tree)
        if isinstance(n, (ast.FunctionDef, ast.ClassDef))
    }
    assert {
        name for name in client_defs & parser_defs if not name.startswith("__")
    } == set()
    used = {
        n.attr
        for n in ast.walk(parser_tree)
        if isinstance(n, ast.Attribute)
        and isinstance(n.value, ast.Name)
        and n.value.id == "lc"
    }
    assert {"_PROMPT_TOKEN", "_instant"} <= used
    assert "[0-9a-f]{40}" not in SOURCE.read_text(encoding="utf-8")


def test_module_defines_exactly_the_contract_surface_and_no_unused_constants() -> None:
    public = {
        name
        for name in vars(rp)
        if not name.startswith("_")
        and getattr(vars(rp)[name], "__module__", rp.__name__) == rp.__name__
    }
    assert {
        "DateStatus",
        "NoCommand",
        "QueryKind",
        "ParsedReply",
        "ParsedQuery",
        "ParsedNothing",
        "ReplyParserError",
        "extract_codes",
        "parse_message",
        "has_cued_date",
        "fit_text",
    } <= public
    tree = _module_tree()
    assigned = {
        t.id
        for n in tree.body
        if isinstance(n, ast.Assign)
        for t in n.targets
        if isinstance(t, ast.Name)
    }
    assigned |= {
        n.target.id
        for n in tree.body
        if isinstance(n, ast.AnnAssign) and isinstance(n.target, ast.Name)
    }
    names_used = {
        n.id
        for n in ast.walk(tree)
        if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Load)
    }
    attrs_used = {n.attr for n in ast.walk(tree) if isinstance(n, ast.Attribute)}
    exported = {
        "TIMEZONE",
        "MAX_SUMMARY_CHARS",
        "TEXT_JSON_BUDGET_BYTES",
        "ROLLOVER_MAX_DAYS",
        "DEFAULT_CONTACT_TIME",
    }
    assert (assigned - exported) - names_used - attrs_used == set()


# ------------------------------------------------------------------ integração com os tipos do cliente


def test_parsed_values_are_accepted_by_the_real_client_payload_validators() -> None:
    result = reply(f"Protocolado, pode cobrar amanhã às 14h\nCódigo: {CODE}")
    assert result.code is not None
    assert result.due_at is not None
    schedule = lc.NextContactSchedule(due_at=result.due_at, timezone=rp.TIMEZONE)
    payload = lc._patch_payload(
        lc.ReplyPatch(blocker_summary=result.summary, next_contact=schedule)
    )
    assert payload["next_contact"] == {
        "intent": "schedule",
        "due_at": "2026-11-28T14:00:00-03:00",
        "timezone": "America/Sao_Paulo",
        "provenance": "owner_agreed",
    }
    assert payload["blocker_summary"] == "Protocolado"
    assert lc._correlation_payload(
        lc.ReplyCorrelation(quote_message_id="ABCDEFGH", token=result.code)
    ) == {
        "quote_message_id": "ABCDEFGH",
        "token": CODE,
    }


def test_only_the_contract_patch_keys_can_be_built_from_a_parsed_reply() -> None:
    result = reply("Obra parada\n15/12")
    assert result.due_at is not None
    patch = lc.ReplyPatch(
        blocker_summary=result.summary,
        next_contact=lc.NextContactSchedule(due_at=result.due_at, timezone=rp.TIMEZONE),
    )
    assert set(lc._patch_payload(patch)) == {"blocker_summary", "next_contact"}


# ------------------------------------------------------------------ propriedades (P38)

_FRAGMENTS = (
    "15/12",
    "31/02",
    "dia 5",
    "dia 31",
    "amanhã",
    "hoje",
    "depois de amanhã",
    "sexta",
    "segunda-feira",
    "29/02",
    "01/01",
    "05/01/27",
    "2026-12-15",
    "15 de dezembro de 2026",
    "15 dez",
    "às 14h",
    "9h30",
    "14:30",
    "cobrar",
    "pode cobrar",
    "próxima cobrança:",
    "me cobra de novo no dia",
    "sem data",
    "semana que vem",
    "Protocolado",
    "vistoria",
    "órgão",
    "ÇÃO",
    "-",
    "*",
    "•",
    "1)",
    "2.",
    ".",
    "!",
    ",",
    ";",
    ":",
    "\n",
    "\n",
    "\r\n",
    " ",
    "  ",
    "\t",
    " ",
    "😀",
    "👍🏽",
    "ç",
    "İ",
    "ß",
    "１５",
    CODE,
    OTHER_CODE,
    CODE.upper(),
    "Código:",
    "cod.",
    "resumo",
    "/resumo",
    "a" * 30,
    "R$ 15.12",
    "04/11/2018 0h30",
    "16/02/2019 23h30",
    "31/12",
    "20/11",
)
_TIMESTAMPS = (
    TS,
    "2026-11-28T02:30:00Z",
    "2026-12-31T15:00:00Z",
    "2027-01-30T15:00:00Z",
    "2027-12-01T15:00:00Z",
    "2018-12-10T15:00:00Z",
    "2026-06-15T12:00:00-03:00",
    "2026-03-01T00:00:00Z",
    "2028-02-28T23:59:59Z",
    "2026-11-27T14:00:00.5Z",
)


def _generated_cases() -> list[tuple[str, bool, str]]:
    rng = random.Random(20261128)
    cases = []
    for _ in range(1500):
        text = "".join(rng.choice(_FRAGMENTS) for _ in range(rng.randint(0, 9)))
        cases.append((text, rng.random() < 0.7, rng.choice(_TIMESTAMPS)))
    return cases


def test_p38_property_every_emitted_value_has_the_database_shape() -> None:
    parsed_replies = 0
    for text, quote, ts in _generated_cases():
        result = parse(text, quote=quote, ts=ts)
        if isinstance(result, ParsedReply):
            parsed_replies += 1
            if result.code is not None:
                assert re.fullmatch(r"[0-9a-f]{40}", result.code)
                assert extract_codes(text) == (result.code,)
            assert (result.due_at is not None) is (result.date_status is DateStatus.OK)
            if result.due_at is not None:
                assert ISO_SECONDS.fullmatch(result.due_at), result.due_at
                lc._instant(result.due_at, "due_at", lc._refuse)
                moment = datetime.fromisoformat(result.due_at)
                wall = moment.replace(tzinfo=None)
                assert moment.utcoffset() == ZONE.utcoffset(wall.replace(fold=0)), (
                    text,
                    result.due_at,
                )
                assert (
                    moment.astimezone(UTC).astimezone(ZONE).replace(tzinfo=None) == wall
                )  # a hora local existe
            if result.summary is not None:
                assert len(result.summary) <= rp.MAX_SUMMARY_CHARS
                assert (
                    sum(1 for ch in result.summary if ch.isalpha() or ch.isdecimal())
                    >= 3
                )
                assert "\n\n" not in result.summary
                assert not result.summary.startswith("\n")
                assert not result.summary.endswith("\n")
                assert (
                    extract_codes(result.summary) == ()
                )  # nenhum código sobra no andamento
            assert (result.summary is not None) or result.date_status is DateStatus.OK
            assert quote or result.code is not None
        elif isinstance(result, ParsedNothing):
            assert result.detail in set(NoCommand)
            assert quote or result.has_code
        elif isinstance(result, ParsedQuery):
            assert not quote
            assert result.kind is QueryKind.SUMMARY
        else:
            assert result is None
            assert not quote
            assert extract_codes(text) == ()
    assert parsed_replies > 200


def test_p38_property_parse_is_deterministic_and_pure_over_generated_inputs() -> None:
    cases = _generated_cases()
    first = [parse(text, quote=quote, ts=ts) for text, quote, ts in cases]
    second = [parse(text, quote=quote, ts=ts) for text, quote, ts in reversed(cases)]
    assert first == list(reversed(second))
    for text, _quote, ts in cases[:300]:
        assert isinstance(has_cued_date(text, message_timestamp=ts), bool)


def test_p38_property_fit_text_is_a_stable_prefix_within_budget() -> None:
    rng = random.Random(7)
    pool = ("a", "é", "😀", "\n", '"', "\x01", "€", "\\", "ab")
    for _ in range(200):
        text = "".join(rng.choice(pool) for _ in range(rng.randint(0, 9000)))
        cut, truncated = fit_text(text)
        assert text.startswith(cut)
        assert (
            len(json.dumps(cut, ensure_ascii=False).encode("utf-8"))
            <= rp.TEXT_JSON_BUDGET_BYTES
        )
        assert fit_text(cut) == (cut, False)
        assert truncated is (len(cut) < len(text))


def test_p38_property_summary_never_contains_a_removed_date_line_in_ok_state() -> None:
    for day in range(1, 29):
        result = reply(f"Andamento do processo\n{day:02d}/12/2027")
        assert result.summary == "Andamento do processo"
        assert result.due_at == local(2027, 12, day)
