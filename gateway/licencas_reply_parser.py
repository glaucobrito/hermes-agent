"""Parser determinístico das respostas do grupo de Licenças (unidade U5 do isolamento).

Requisito -> spec (docs/plans/licencas-connector-reply-parser-bdd.md; DELTA-ISOLAMENTO-2026-11-28 U5,
A2-CONSUMER-COMPLEMENTO §3 B1.1-B1.12, §5 B3.1, §8 B6.1 e §10 ``licencas_reply_parser``):

* Função pura do texto, da presença de citação e do ``message_timestamp`` do envelope. Sem E/S, sem
  ambiente, sem relógio, sem modelo, sem rede, sem log. "Agora" é sempre o ``message_timestamp``.
* A data só é lida quando ancorada (linha só de data, ou fim de linha depois de gatilho). Qualquer
  outra data do texto é andamento e não é interpretada.
* Datas relativas e sem ano são resolvidas em ``America/Sao_Paulo`` (``zoneinfo``) contra o dia local da
  mensagem; o offset vem do ``zoneinfo`` e nunca do relógio ou do fuso do processo.
* O parser nunca emite chaves de patch além do andamento (``blocker_summary``) e do agendamento
  (``next_contact``): ``due_at`` sempre passa em ``licencas_client._instant`` e o código sempre é
  ``licencas_client._PROMPT_TOKEN``. As validações vêm do cliente; nada é copiado.
* Entrada inválida levanta ``ReplyParserError`` (só o nome do campo; nunca o texto, o código nem o
  instante recebidos). Resultados escondem ``summary`` e ``code`` do ``repr``.

Não há textos de resposta (U6), entrada (U7), cobrança (U8) nem ciclo (U9) aqui. Importar não faz E/S: o
``zoneinfo`` só lê o banco de fusos na primeira resolução de data.
"""

from __future__ import annotations

import calendar
import enum
import json
import re
import unicodedata
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from typing import Final, NoReturn
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from gateway import licencas_client as lc

TIMEZONE: Final = "America/Sao_Paulo"
MAX_SUMMARY_CHARS: Final = 2000
TEXT_JSON_BUDGET_BYTES: Final = 12_000
ROLLOVER_MAX_DAYS: Final = 183
DEFAULT_CONTACT_TIME: Final = (7, 30)

_MIN_SUMMARY_ALNUM: Final = 3
_MAX_YEAR: Final = 9999
_JSON_QUOTES_BYTES: Final = 2

_PREFIX_WORDS: Final = (
    "pode", "podem", "favor", "por", "me", "nos", "cobrar", "cobra", "cobre", "cobrem",
    "cobranca", "proxima", "proximo", "nova", "novo", "novamente", "de", "retornar",
    "retorno", "voltar", "volta", "a", "lembrar", "lembra", "data", "em", "no", "na",
    "dia", "o", "para", "pra", "partir", "so",
)  # fmt: skip
_TRIGGERS: Final = frozenset({
    "cobrar",
    "cobra",
    "cobre",
    "cobrem",
    "cobranca",
    "retornar",
    "retorno",
    "lembrar",
    "lembra",
    "data",
})
_MONTHS: Final = (
    ("janeiro", "jan"), ("fevereiro", "fev"), ("marco", "mar"), ("abril", "abr"),
    ("maio", "mai"), ("junho", "jun"), ("julho", "jul"), ("agosto", "ago"),
    ("setembro", "set"), ("outubro", "out"), ("novembro", "nov"), ("dezembro", "dez"),
)  # fmt: skip
_MONTH_NUMBER: Final = {
    name: number for number, names in enumerate(_MONTHS, start=1) for name in names
}
_WEEKDAYS: Final = {
    "segunda": 0, "terca": 1, "quarta": 2, "quinta": 3, "sexta": 4, "sabado": 5, "domingo": 6,
}  # fmt: skip
_RELATIVE_DAYS: Final = {"hoje": 0, "amanha": 1, "depois de amanha": 2}
_UNRECOGNIZED_LINES: Final = frozenset(
    {
        "semana que vem", "proxima semana", "mes que vem", "proximo mes",
        "fim do mes", "final do mes", "inicio do mes", "comeco do mes",
    }
)  # fmt: skip
_QUERY_COMMANDS: Final = frozenset({
    "resumo",
    "resumo licencas",
    "resumo das licencas",
    "resumo alvaras",
    "resumo dos alvaras",
})

# Gramática B1.4 (sobre o texto normalizado). ``(?P=ns)``: o mesmo separador nas duas posições.
_DAY = r"(?:0?[1-9]|[12][0-9]|3[01])"
_MONTH = r"(?:0?[1-9]|1[0-2])"
_MONTH_TEXT = "(?:" + "|".join(name for names in _MONTHS for name in names) + ")"
_PREFIX_WORD = "(?:" + "|".join(_PREFIX_WORDS) + ")"
_PREFIX = rf"{_PREFIX_WORD}(?: {_PREFIX_WORD}){{0,5}}"
_PREFIX_SEP = r"(?::[ ]?|[ ])"
_DATE = (
    rf"(?:(?P<nd>{_DAY})(?P<ns>[/.-])(?P<nm>{_MONTH})(?:(?P=ns)(?P<ny>20[0-9]{{2}}|[0-9]{{2}}))?"
    r"|(?P<iy>20[0-9]{2})-(?P<im>[0-9]{2})-(?P<id>[0-9]{2})"
    rf"|(?P<ed>{_DAY})(?: de |[ /.-])(?P<em>{_MONTH_TEXT})(?:(?: de |[ /.-])(?P<ey>20[0-9]{{2}}))?"
    r"|(?P<rd>hoje|amanha|depois de amanha)"
    r"|(?P<rw>(?:segunda|terca|quarta|quinta|sexta)(?:-feira)?|sabado|domingo)"
    rf"|dia (?P<rn>{_DAY}))"
)
_TIME = r"(?:(?: as | a partir das |, | )(?P<hh>[01]?[0-9]|2[0-3])(?::(?P<mm>[0-5][0-9])|h(?P<mh>[0-5][0-9])?))?"
_DATE_LINE = re.compile(rf"(?:(?P<pref>{_PREFIX}){_PREFIX_SEP})?{_DATE}{_TIME}")
_DATE_TAIL = re.compile(
    rf"(?P<text>.+?) (?P<pref>{_PREFIX}){_PREFIX_SEP}{_DATE}{_TIME}"
)
_TRIGGER_LEAD = re.compile(rf"(?P<pref>{_PREFIX}){_PREFIX_SEP}(?P<rest>.+)")
_DECLARED_NONE = re.compile(
    rf"(?:{_PREFIX}{_PREFIX_SEP})?(?:sem data(?: definida| ainda)?|sem previsao|nao sei a data|ainda nao sei a data)"
)
_LIST_MARKER = re.compile(r"(?:[-*•]|[0-9][).]) ")
_CODE_LABEL = re.compile(r"(?:codigo|cod\.):?")
_TOKEN_RUN = re.compile(r"[A-Za-z0-9_-]+")
_INNER_BLANKS = re.compile(r"[ \t]+")
_TRAILING_SEPARATORS = re.compile(r"[\s,;:\-–]+\Z")


class DateStatus(enum.Enum):
    OK = "ok"
    NONE = "none"
    DECLARED_NONE = "declared_none"
    UNRECOGNIZED = "unrecognized"
    INVALID = "invalid"
    MULTIPLE = "multiple"


class NoCommand(enum.Enum):
    EMPTY = "empty"
    TEXT_TOO_LONG = "text_too_long"
    MULTIPLE_CODES = "multiple_codes"


class QueryKind(enum.Enum):
    SUMMARY = "summary"


@dataclass(frozen=True, slots=True)
class ParsedReply:
    """Resposta aplicável. ``summary`` e ``code`` ficam fora do ``repr`` (texto de pessoa e token)."""

    summary: str | None = field(repr=False)
    due_at: str | None
    date_status: DateStatus
    code: str | None = field(repr=False)


@dataclass(frozen=True, slots=True)
class ParsedQuery:
    kind: QueryKind


@dataclass(frozen=True, slots=True)
class ParsedNothing:
    detail: NoCommand
    has_code: bool


class ReplyParserError(Exception):
    """Entrada fora do contrato. Nomeia só o campo; nunca o valor recebido."""

    def __init__(self, field_name: str) -> None:
        super().__init__(f"licencas reply parser: invalid field={field_name}")
        self.field = field_name


def _invalid(field_name: str) -> NoReturn:
    raise ReplyParserError(field_name) from None


@dataclass(frozen=True, slots=True)
class _Folded:
    """Texto normalizado (B1.1) e, para cada caractere, o índice de onde veio no texto de origem."""

    text: str
    origin: tuple[int, ...]


@dataclass(frozen=True, slots=True)
class _Anchor:
    due: str | None  # None: data de calendário (ou hora local) inexistente
    cut: (
        int | None
    )  # início, na linha crua, do trecho "PREF DATA HORA"; None: a linha inteira
    cued: bool  # o prefixo traz um gatilho


@dataclass(frozen=True, slots=True)
class _Scanned:
    raw: str
    anchor: _Anchor | None = None
    declared_none: bool = False
    unrecognized: bool = False


def _fold(source: str) -> _Folded:
    """NFD, sem marcas de acento, minúsculas, espaços colapsados e aparados; texto cru intacto."""
    chars: list[str] = []
    origin: list[int] = []
    for index, char in enumerate(source):
        if char.isspace():
            if chars and chars[-1] != " ":
                chars.append(" ")
                origin.append(index)
            continue
        for part in unicodedata.normalize("NFD", char):
            if unicodedata.category(part) == "Mn":
                continue
            for lowered in part.lower():
                chars.append(lowered)
                origin.append(index)
    if chars and chars[-1] == " ":
        chars.pop()
        origin.pop()
    return _Folded("".join(chars), tuple(origin))


def _check_text(value: object) -> str:
    if not isinstance(value, str):
        _invalid("text")
    return value


def _zone() -> ZoneInfo:
    try:
        return ZoneInfo(TIMEZONE)
    except ZoneInfoNotFoundError:  # sweep-ok: vira ReplyParserError
        _invalid("timezone")


def _reference(value: object) -> datetime:
    """Instante da mensagem no calendário de Brasília. Forma e calendário vêm do cliente."""
    raw = lc._instant(value, "message_timestamp", _invalid)
    try:
        return datetime.fromisoformat(raw).astimezone(_zone())
    except (ValueError, OverflowError):  # sweep-ok: vira ReplyParserError
        _invalid("message_timestamp")


def _utc(moment: datetime) -> datetime:
    return moment.astimezone(UTC)


def _date_or_none(year: int, month: int, day: int) -> date | None:
    if (
        1 <= year <= _MAX_YEAR
        and 1 <= month <= 12
        and 1 <= day <= calendar.monthrange(year, month)[1]
    ):
        return date(year, month, day)
    return None


def _moment(day: date | None, hour: int, minute: int) -> datetime | None:
    """Hora de parede em Brasília; ``None`` se o dia ou a hora local não existiram (lacuna de verão)."""
    if day is None:
        return None
    wall = datetime(day.year, day.month, day.day, hour, minute)
    moment = wall.replace(tzinfo=_zone(), fold=0)
    if _utc(moment).astimezone(_zone()).replace(tzinfo=None) != wall:
        return None
    return moment


def _next_day_of_month(today: date, number: int) -> date | None:
    following = (today.year + (today.month == 12), today.month % 12 + 1)
    for year, month in ((today.year, today.month), following):
        candidate = _date_or_none(year, month, number)
        if candidate is not None and candidate > today:
            return candidate
    return None


def _rolled(
    month: int, day: int, hour: int, minute: int, reference: datetime
) -> datetime | None:
    """Data sem ano (B1.5): ano da mensagem se posterior; senão o seguinte se a no máximo 183 dias."""
    current = _moment(_date_or_none(reference.year, month, day), hour, minute)
    if current is not None and _utc(current) > _utc(reference):
        return current
    following = _moment(_date_or_none(reference.year + 1, month, day), hour, minute)
    if following is not None and _utc(following) - _utc(reference) <= timedelta(
        days=ROLLOVER_MAX_DAYS
    ):
        return following
    return current


def _resolve(parts: dict[str, str | None], reference: datetime) -> str | None:
    hour, minute = DEFAULT_CONTACT_TIME
    if parts["hh"] is not None:
        hour = int(parts["hh"])
        minute = int(parts["mm"] or parts["mh"] or 0)
    moment: datetime | None
    if parts["nd"] is not None and parts["nm"] is not None:
        number_year = parts["ny"]
        if number_year is None:
            moment = _rolled(
                int(parts["nm"]), int(parts["nd"]), hour, minute, reference
            )
        else:
            year = (
                int(number_year) if len(number_year) == 4 else 2000 + int(number_year)
            )
            moment = _moment(
                _date_or_none(year, int(parts["nm"]), int(parts["nd"])), hour, minute
            )
    elif (
        parts["iy"] is not None and parts["im"] is not None and parts["id"] is not None
    ):
        moment = _moment(
            _date_or_none(int(parts["iy"]), int(parts["im"]), int(parts["id"])),
            hour,
            minute,
        )
    elif parts["ed"] is not None and parts["em"] is not None:
        month = _MONTH_NUMBER[parts["em"]]
        if parts["ey"] is None:
            moment = _rolled(month, int(parts["ed"]), hour, minute, reference)
        else:
            moment = _moment(
                _date_or_none(int(parts["ey"]), month, int(parts["ed"])), hour, minute
            )
    else:
        moment = _moment(_relative_day(parts, reference.date()), hour, minute)
    return None if moment is None else moment.isoformat()


def _relative_day(parts: dict[str, str | None], today: date) -> date | None:
    if parts["rd"] is not None:
        return today + timedelta(days=_RELATIVE_DAYS[parts["rd"]])
    if parts["rw"] is not None:
        target = _WEEKDAYS[parts["rw"].removesuffix("-feira")]
        return today + timedelta(days=(target - today.weekday()) % 7 or 7)
    if parts["rn"] is not None:
        return _next_day_of_month(today, int(parts["rn"]))
    return None


def _core(folded: _Folded) -> tuple[str, int]:
    """Linha normalizada sem marcador de lista inicial nem ``.``/``!`` finais (B1.3) e o deslocamento."""
    marker = _LIST_MARKER.match(folded.text)
    start = 0 if marker is None else marker.end()
    end = len(folded.text)
    while end > start and folded.text[end - 1] in ".! ":
        end -= 1
    return folded.text[start:end], start


def _words_have_trigger(prefix: str | None) -> bool:
    return prefix is not None and any(word in _TRIGGERS for word in prefix.split(" "))


def _scan_line(raw: str, reference: datetime) -> _Scanned:
    folded = _fold(raw)
    core, shift = _core(folded)
    whole = _DATE_LINE.fullmatch(core)
    if whole is not None:
        return _Scanned(
            raw,
            anchor=_Anchor(
                _resolve(whole.groupdict(), reference),
                None,
                _words_have_trigger(whole["pref"]),
            ),
        )
    tail = _DATE_TAIL.fullmatch(core)
    if tail is not None and _words_have_trigger(tail["pref"]):
        cut = folded.origin[shift + tail.start("pref")]
        return _Scanned(
            raw, anchor=_Anchor(_resolve(tail.groupdict(), reference), cut, True)
        )
    if _DECLARED_NONE.fullmatch(core) is not None:
        return _Scanned(raw, declared_none=True)
    lead = _TRIGGER_LEAD.fullmatch(core)
    if core in _UNRECOGNIZED_LINES or (
        lead is not None and _words_have_trigger(lead["pref"])
    ):
        return _Scanned(raw, unrecognized=True)
    return _Scanned(raw)


def _drop_code(found: re.Match[str]) -> str:
    return "" if lc._PROMPT_TOKEN.fullmatch(found[0]) else found[0]


def _lines_without_codes(text: str) -> list[str]:
    """Linhas do texto sem os códigos (B1.8 passo 1); linha que sobra só com o rótulo sai junto."""
    lines: list[str] = []
    for raw in text.split("\n"):
        cleaned = _TOKEN_RUN.sub(_drop_code, raw)
        if cleaned != raw and _CODE_LABEL.fullmatch(_fold(cleaned).text) is not None:
            continue
        lines.append(cleaned)
    return lines


def extract_codes(text: str) -> tuple[str, ...]:
    """Códigos distintos (40 hexadecimais minúsculos, sequência máxima de ``[A-Za-z0-9_-]``), em ordem."""
    found: list[str] = []
    for run in _TOKEN_RUN.finditer(_check_text(text)):
        if lc._PROMPT_TOKEN.fullmatch(run[0]) and run[0] not in found:
            found.append(run[0])
    return tuple(found)


def _date_status(scanned: list[_Scanned]) -> tuple[DateStatus, str | None]:
    anchors = [item.anchor for item in scanned if item.anchor is not None]
    resolved = {anchor.due for anchor in anchors if anchor.due is not None}
    if len(resolved) == 1:
        return DateStatus.OK, next(iter(resolved))
    if resolved:
        return DateStatus.MULTIPLE, None
    if anchors:
        return DateStatus.INVALID, None
    if any(item.declared_none for item in scanned):
        return DateStatus.DECLARED_NONE, None
    if any(item.unrecognized for item in scanned):
        return DateStatus.UNRECOGNIZED, None
    return DateStatus.NONE, None


def _summary(scanned: list[_Scanned], status: DateStatus) -> str | None:
    """Andamento limpo (B1.8 passos 2 a 4); a data só sai quando o estado é ``OK``."""
    kept: list[str] = []
    for item in scanned:
        text = item.raw
        if (
            status is DateStatus.OK
            and item.anchor is not None
            and item.anchor.due is not None
        ):
            if item.anchor.cut is None:
                continue
            text = _TRAILING_SEPARATORS.sub("", text[: item.anchor.cut])
        text = _INNER_BLANKS.sub(" ", text.strip())
        if text:
            kept.append(text)
    joined = "\n".join(kept)
    if (
        sum(1 for char in joined if char.isalpha() or char.isdecimal())
        < _MIN_SUMMARY_ALNUM
    ):
        return None
    return joined


def _is_query(text: str) -> bool:
    command = _fold(text).text.removeprefix("/").rstrip("?!.")
    return command in _QUERY_COMMANDS


def _scan(text: str, message_timestamp: object) -> list[_Scanned]:
    reference = _reference(message_timestamp)
    try:
        return [_scan_line(line, reference) for line in _lines_without_codes(text)]
    except OverflowError:  # sweep-ok: vira ReplyParserError
        _invalid("message_timestamp")


def parse_message(
    text: str, *, has_quote: bool, message_timestamp: str
) -> ParsedReply | ParsedQuery | ParsedNothing | None:
    """Interpreta uma captura não truncada (B1.10, linhas 2 e 4 a 7).

    ``None``: sem citação, sem código e sem consulta (linha 3; esclarecimento ``missing_correlation`` é do
    chamador). ``text_truncated`` (linha 1) também é do chamador: nunca chega aqui.
    """
    _check_text(text)
    if type(has_quote) is not bool:
        _invalid("has_quote")
    scanned = _scan(text, message_timestamp)
    codes = extract_codes(text)
    if not has_quote and not codes:
        return ParsedQuery(QueryKind.SUMMARY) if _is_query(text) else None
    if len(codes) > 1:
        return ParsedNothing(NoCommand.MULTIPLE_CODES, True)
    status, due_at = _date_status(scanned)
    summary = _summary(scanned, status)
    if summary is not None and len(summary) > MAX_SUMMARY_CHARS:
        return ParsedNothing(NoCommand.TEXT_TOO_LONG, bool(codes))
    if summary is None and status is not DateStatus.OK:
        return ParsedNothing(NoCommand.EMPTY, bool(codes))
    return ParsedReply(summary, due_at, status, codes[0] if codes else None)


def has_cued_date(text: str, *, message_timestamp: str) -> bool:
    """Há data ancorada com gatilho (``pode cobrar dia 15/12``) que existe no calendário."""
    _check_text(text)
    return any(
        item.anchor is not None and item.anchor.cued and item.anchor.due is not None
        for item in _scan(text, message_timestamp)
    )


def _json_bytes(text: str) -> int:
    try:
        return len(json.dumps(text, ensure_ascii=False).encode("utf-8"))
    except UnicodeEncodeError:  # sweep-ok: vira ReplyParserError
        _invalid("text")


def fit_text(text: str) -> tuple[str, bool]:
    """Maior prefixo, em pontos de código, cujo JSON UTF-8 cabe em 12.000 bytes (B6.1)."""
    if _json_bytes(_check_text(text)) <= TEXT_JSON_BUDGET_BYTES:
        return text, False
    size = _JSON_QUOTES_BYTES
    for index, char in enumerate(text):
        size += _json_bytes(char) - _JSON_QUOTES_BYTES
        if size > TEXT_JSON_BUDGET_BYTES:
            return text[:index], True
    return text, False
