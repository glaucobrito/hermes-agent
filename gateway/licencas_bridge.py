"""Porta tipada do transporte durável A1 para o conector de Licenças (unidade U3).

Requisito -> spec (docs/plans/licencas-connector-bridge-bdd.md; DELTA-ISOLAMENTO-2026-11-28 U3,
A2-CONSUMER-COMPLEMENTO §7-§9, scripts/whatsapp-bridge/DURABLE_TRANSPORT.md):

* Seis rotas do A1 e nenhuma outra: ``GET /health``, ``GET /chat/<grupo>``,
  ``POST /durable/inbox/claim``, ``POST /durable/inbox/ack``, ``POST /send`` (sempre com
  ``attempt_id``) e ``GET /durable/send/receipt/<attempt_id>``. Sem ``/messages``, sem envio legado.
* Conta e grupo são os da configuração injetada; nenhum método aceita grupo ou conta do chamador.
* ``bridge_url`` só loopback; sem proxy do ambiente, sem redirect, sem cookie, sem compressão.
* Um pedido por chamada, nenhum retry. Resultado incerto de envio vira ``SendOutcome``, nunca
  um segundo ``/send``; erro definitivo vira ``BridgeError`` tipado.
* Membership vazia, inconclusiva ou indisponível NUNCA vira "ator ausente": negativa conclusiva e
  indisponibilidade são tipos distintos e ambas negam o atestado. Sem inventar telefone nem @lid.
* Nenhum log, erro ou ``repr`` leva texto, JID, ID de mensagem, tentativa, token ou segredo.

Este módulo não lê ambiente, arquivo, perfil Hermes nem segredo, e não importa modelo, ferramenta ou
``dotenv``. Importar não faz E/S. Não há diário, parser, entrada, cobrança nem ciclo aqui (U4-U9).
"""

from __future__ import annotations

import asyncio
import enum
import hashlib
import json
import logging
import math
import re
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from http.cookiejar import CookieJar, DefaultCookiePolicy
from typing import Final, NoReturn, TypeVar

import httpx

from gateway import licencas_client as lc
from gateway import licencas_connector_config as cc

logger = logging.getLogger(__name__)

T = TypeVar("T")

# ---------------------------------------------------------------- constantes do contrato A1

ENVELOPE_SCHEMA: Final = "hermes.whatsapp.durable-inbound.v1"
ATTESTATION_TTL_S: Final = 10.0
CLAIM_LIMIT_MAX: Final = 50
MAX_OUTBOUND_UNITS: Final = 65_536  # ``message.length`` do JS: unidades UTF-16
MAX_REQUEST_BODY_BYTES: Final = 100 * 1024  # ``express.json()`` padrão
MAX_PARTICIPANTS: Final = 5_000
_USER_AGENT: Final = "hermes-licencas-bridge/1"

_ATTEMPT_ID = re.compile(r"[A-Za-z0-9._:-]{8,128}")
# ``JID_RE`` do A1 (durable-inbox.js): mais largo que o do banco; o filtro E4 é da unidade de entrada.
_A1_JID = re.compile(r"[A-Za-z0-9._:+-]{1,96}@[a-z0-9.-]{1,32}")
_INGEST_CODE = re.compile(r"[A-Za-z0-9_.:-]{1,64}")
_DEVICE_SUFFIX = re.compile(r":[0-9]{1,5}(?=@)")
_PORT_RANGE = range(1, 65536)
_CONTENT_TYPES = frozenset({"text", "image", "video", "document", "audio", "sticker"})
_ATTACHMENT_KINDS = frozenset({"image", "video", "document", "audio", "sticker"})
_RECEIPT_STATES = ("confirmed", "delivery_unknown", "in_progress")

#: Códigos de erro que o A1 devolve (DURABLE_TRANSPORT.md). Qualquer outro vira ``unexpected_error``:
#: texto livre do corpo de erro nunca chega a exceção, log ou ``repr``.
KNOWN_ERROR_CODES: Final = frozenset({
    "invalid_request", "lease_invalid", "lease_expired", "unknown_envelope", "durable_internal_error",
    "account_mismatch", "account_unknown", "account_bind_failed", "durable_quarantined",
    "durable_transport_disabled", "delivery_unknown", "attempt_in_progress", "attempt_conflict",
    "chat_not_configured", "reply_target_not_found", "reply_target_not_quotable", "not_connected",
    "ledger_persist_failed", "unknown_attempt", "legacy_route_disabled_for_durable_group",
})

_STATS_BOOLS: Final = (
    "enabled", "degraded", "quarantined", "account_bound", "account_mismatch", "closed",
)
_STATS_COUNTS: Final = (
    "groups", "inbox_pending", "inbox_leased", "inbox_acked", "inbox_unconfigured_group",
    "sends_confirmed", "sends_unknown", "sends_in_flight", "ingest_failures",
    "ingest_retry_buffered", "ingest_recovered", "ingest_dropped",
)
_STATS_KEYS: Final = frozenset((*_STATS_BOOLS, *_STATS_COUNTS, "last_ingest_failure"))


@dataclass(frozen=True, slots=True)
class Timeouts:
    """Prazos totais por pedido, em segundos (A2-CONSUMER-COMPLEMENTO B4.3)."""

    health: float
    request: float
    send: float
    connect: float


DEFAULT_TIMEOUTS: Final = Timeouts(health=2.0, request=10.0, send=75.0, connect=2.0)

#: Teto de bytes lidos por rota. Acima disso a resposta é recusada, nunca truncada.
_RESPONSE_CAPS: Final = {
    "health": 64 * 1024,
    "chat": 256 * 1024,
    "claim": 4 * 1024 * 1024,
    "ack": 16 * 1024,
    "send": 64 * 1024,
    "receipt": 256 * 1024,
}


# ---------------------------------------------------------------- erros e tipos de saída


class BridgeFailure(enum.Enum):
    UNREACHABLE = "unreachable"  # não conectou: nada saiu
    TRANSIENT = "transient"  # estado temporário da bridge ou prazo esgotado
    REFUSED = "refused"  # recusa definitiva (entrada inválida ou resposta 4xx contratada)
    MALFORMED = "malformed"  # resposta fora do contrato
    SCOPE = "scope"  # grupo, conta, binding ou URL diferentes da configuração


class BridgeError(Exception):
    """Falha tipada. ``code`` é fixo (nunca texto recebido); a mensagem só tem ``kind`` e ``code``."""

    def __init__(self, kind: BridgeFailure, code: str) -> None:
        super().__init__(f"licencas bridge kind={kind.value} code={code}")
        self.kind = kind
        self.code = code


@dataclass(frozen=True, slots=True)
class IngestFailure:
    at: str
    code: str


@dataclass(frozen=True, slots=True)
class DurableStats:
    """As 19 chaves de ``durable.stats()`` do A1."""

    enabled: bool
    groups: int
    inbox_pending: int
    inbox_leased: int
    inbox_acked: int
    inbox_unconfigured_group: int
    sends_confirmed: int
    sends_unknown: int
    sends_in_flight: int
    degraded: bool
    quarantined: bool
    account_bound: bool
    account_mismatch: bool
    closed: bool
    ingest_failures: int
    ingest_retry_buffered: int
    ingest_recovered: int
    ingest_dropped: int
    last_ingest_failure: IngestFailure | None


@dataclass(frozen=True, slots=True)
class DurableHealth:
    status: str
    queue_length: int
    uptime: float
    durable: DurableStats

    @property
    def blocking_reason(self) -> str | None:
        """Primeira conferência H1-H3 que falha (código de B5.2), ou ``None`` se íntegra."""
        stats = self.durable
        if self.status != "connected":
            return "not_connected"
        if stats.quarantined:
            return "quarantined"
        if stats.account_mismatch:
            return "account_mismatch"
        if not stats.account_bound:
            return "account_unbound"
        if stats.degraded or stats.closed:
            return "durable_degraded"
        if stats.groups != 1:
            return "scope_count"
        return None


@dataclass(frozen=True, slots=True)
class A1Attachment:
    kind: str
    mimetype: str | None = field(repr=False)
    file_name: str | None = field(repr=False)
    file_length: int | None
    seconds: int | None
    ptt: bool
    downloaded: bool


@dataclass(frozen=True, slots=True)
class A1Quote:
    stanza_id: str | None = field(repr=False)
    participant: str | None = field(repr=False)


@dataclass(frozen=True, slots=True)
class A1Envelope:
    """As 16 chaves do envelope público do A1. ``repr`` não mostra nenhum dado de conversa."""

    schema: str
    envelope_id: str = field(repr=False)
    instance_id: str = field(repr=False)
    group_jid: str = field(repr=False)
    message_id: str = field(repr=False)
    participant: str = field(repr=False)
    push_name: str | None = field(repr=False)
    received_at: str
    received_at_ms: int
    provider_timestamp: int | None
    content_type: str
    text: str = field(repr=False)
    text_truncated: bool
    text_original_chars: int
    attachment: A1Attachment | None
    quoted: A1Quote | None

    @property
    def integrity_ok(self) -> bool:
        """``envelope_id`` bate com o hash do A1 sobre (conta, grupo, mensagem) do próprio envelope."""
        return self.envelope_id == envelope_id_for(self.instance_id, self.group_jid, self.message_id)


@dataclass(frozen=True, slots=True)
class A1Lease:
    envelope_id: str = field(repr=False)
    lease_token: str = field(repr=False)
    lease_expires_at: str
    delivery_count: int
    envelope: A1Envelope | None  # None = fora do esquema (passo E0 do consumidor)


class MembershipKind(enum.Enum):
    MEMBER = "member"
    NOT_MEMBER = "not_member"  # lista conclusiva sem o ator: único "ausente" legítimo
    UNAVAILABLE = "unavailable"  # vazia, inconclusiva, erro, prazo ou atestado vencido


@dataclass(frozen=True, slots=True)
class MembershipVerdict:
    """Só ``MEMBER`` carrega atestado. ``NOT_MEMBER`` e ``UNAVAILABLE`` negam o atestado."""

    kind: MembershipKind
    attestation: lc.MembershipAttestation | None
    reason: str | None


@dataclass(frozen=True, slots=True)
class Participants:
    """Lista conclusiva de participantes (sem sufixo de dispositivo) e o instante da consulta."""

    jids: frozenset[str] = field(repr=False)
    checked_at: str
    checked_epoch: float

    def verdict(self, actor_jid: str, *, now: float) -> MembershipVerdict:
        if not isinstance(actor_jid, str) or lc._OWNER_JID.fullmatch(actor_jid) is None:
            return _unavailable("invalid_actor")
        age = now - self.checked_epoch
        if age < 0:
            return _unavailable("clock_backwards")
        if age > ATTESTATION_TTL_S:
            return _unavailable("attestation_expired")
        base = _strip_device(actor_jid)
        domain = base.rpartition("@")[2]
        if not any(jid.rpartition("@")[2] == domain for jid in self.jids):
            return _unavailable("domain_mismatch")
        if base not in self.jids:
            return MembershipVerdict(MembershipKind.NOT_MEMBER, None, None)
        attestation = lc.MembershipAttestation(is_current_member=True, checked_at=self.checked_at)
        return MembershipVerdict(MembershipKind.MEMBER, attestation, None)


class SendOutcome(enum.Enum):
    CONFIRMED = "confirmed"
    DELIVERY_UNKNOWN = "delivery_unknown"  # nunca reenviar
    IN_PROGRESS = "in_progress"  # 409 attempt_in_progress: consultar o recibo
    CONFLICT = "conflict"  # 409 attempt_conflict: mesmo attempt_id com outro pedido
    NO_RESPONSE = "no_response"  # prazo, rede ou resposta não provada: consultar o recibo


@dataclass(frozen=True, slots=True)
class SendResult:
    outcome: SendOutcome
    message_ids: tuple[str, ...] = field(repr=False)
    replayed: bool
    code: str | None


class ReceiptState(enum.Enum):
    CONFIRMED = "confirmed"
    DELIVERY_UNKNOWN = "delivery_unknown"
    IN_PROGRESS = "in_progress"


@dataclass(frozen=True, slots=True)
class SendReceipt:
    state: ReceiptState
    message_ids: tuple[str, ...] = field(repr=False)
    chunks_total: int
    updated_at: str


# ---------------------------------------------------------------- hashes do A1 (JSON.stringify do JS)


def _sha256_json(parts: list[str]) -> str:
    raw = json.dumps(parts, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def account_binding_hash(instance_id: str) -> str:
    """``sha256(JSON(["account.v1", instance_id]))``: o ``account_binding_hash`` do A1."""
    return _sha256_json(["account.v1", instance_id])


def envelope_id_for(instance_id: str, group_jid: str, message_id: str) -> str:
    """``sha256(JSON(["inbound.v1", instance, group, message]))``: o ``envelope_id`` do A1."""
    return _sha256_json(["inbound.v1", instance_id, group_jid, message_id])


# ---------------------------------------------------------------- internos


class _UrlLogFilter(logging.Filter):
    """Descarta só as linhas do ``httpx`` que citam a URL desta bridge (grupo e tentativa estão no caminho)."""

    def __init__(self, base: str) -> None:
        super().__init__()
        self._base = base

    def filter(self, record: logging.LogRecord) -> bool:
        return self._base not in record.getMessage()


class _Unreachable(Exception):
    """Interno: a conexão TCP não foi estabelecida (nada saiu)."""


class _Indeterminate(Exception):
    """Interno: o pedido pode ter chegado, mas não há resposta (prazo ou rede)."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


class _BadReply(Exception):
    """Interno: resposta fora do contrato. ``path`` é técnico, nunca valor."""

    def __init__(self, path: str) -> None:
        super().__init__(path)
        self.path = path


def _bad(path: str) -> NoReturn:
    raise _BadReply(path)


@dataclass(frozen=True, slots=True)
class _Reply:
    status: int
    data: object | None  # JSON estrito; ``None`` só em status de erro sem JSON


def _unavailable(reason: str) -> MembershipVerdict:
    return MembershipVerdict(MembershipKind.UNAVAILABLE, None, reason)


def _strip_device(jid: str) -> str:
    return _DEVICE_SUFFIX.sub("", jid, count=1)


def _instant_utc(epoch: float) -> str:
    return datetime.fromtimestamp(epoch, tz=UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _is_number(value: object) -> bool:
    return type(value) in (int, float) and math.isfinite(value) and value >= 0


def _error_code(reply: _Reply) -> str:
    data = reply.data
    if isinstance(data, dict):
        code = data.get("error")
        if isinstance(code, str) and code in KNOWN_ERROR_CODES:
            return code
    return "unexpected_error"


def _failure(route: str, status: int | None, kind: BridgeFailure, code: str) -> BridgeError:
    logger.warning(
        "licencas_bridge route=%s status=%s code=%s", route, "none" if status is None else status, code
    )
    return BridgeError(kind, code)


# ---------------------------------------------------------------- parsers (resposta -> DTO)


def _health(data: object) -> DurableHealth:
    top = lc._fields(data, "health", _bad, ("status", "queueLength", "uptime", "durable"))
    status = lc._text(top["status"], "health.status", _bad)
    queue = lc._integer(top["queueLength"], "health.queueLength", _bad, 0, lc.MAX_SAFE_INTEGER)
    if not _is_number(top["uptime"]):
        _bad("health.uptime")
    raw = top["durable"]
    if isinstance(raw, dict) and set(raw) == {"enabled"} and raw["enabled"] is False:
        raise BridgeError(BridgeFailure.REFUSED, "durable_disabled")
    if not isinstance(raw, dict) or set(raw) != _STATS_KEYS:
        _bad("health.durable")
    flags = {key: lc._flag(raw[key], f"health.durable.{key}", _bad) for key in _STATS_BOOLS}
    counts = {
        key: lc._integer(raw[key], f"health.durable.{key}", _bad, 0, lc.MAX_SAFE_INTEGER)
        for key in _STATS_COUNTS
    }
    if not flags["enabled"]:
        _bad("health.durable.enabled")
    stats = DurableStats(
        **flags, **counts, last_ingest_failure=_ingest_failure(raw["last_ingest_failure"])
    )
    return DurableHealth(status, queue, float(top["uptime"]), stats)


def _ingest_failure(value: object) -> IngestFailure | None:
    if value is None:
        return None
    body = lc._fields(value, "health.durable.last_ingest_failure", _bad, ("at", "code"))
    return IngestFailure(
        lc._instant(body["at"], "health.durable.last_ingest_failure.at", _bad),
        lc._text(body["code"], "health.durable.last_ingest_failure.code", _bad, _INGEST_CODE),
    )


def _optional_short(value: object, path: str, limit: int) -> str | None:
    if value is None:
        return None
    text = lc._text(value, path, _bad)
    if len(text) > limit:
        _bad(path)
    return text


def _attachment(value: object) -> A1Attachment | None:
    if value is None:
        return None
    body = lc._fields(
        value, "envelope.attachment", _bad,
        ("kind", "mimetype", "file_name", "file_length", "seconds", "ptt", "downloaded"),
    )
    kind = lc._text(body["kind"], "envelope.attachment.kind", _bad)
    if kind not in _ATTACHMENT_KINDS:
        _bad("envelope.attachment.kind")
    lengths: list[int | None] = []
    for key in ("file_length", "seconds"):
        item = body[key]
        lengths.append(None if item is None else lc._integer(item, f"envelope.attachment.{key}", _bad, 0, lc.MAX_SAFE_INTEGER))
    if lc._flag(body["downloaded"], "envelope.attachment.downloaded", _bad):
        _bad("envelope.attachment.downloaded")
    return A1Attachment(
        kind,
        _optional_short(body["mimetype"], "envelope.attachment.mimetype", 128),
        _optional_short(body["file_name"], "envelope.attachment.file_name", 255),
        lengths[0], lengths[1],
        lc._flag(body["ptt"], "envelope.attachment.ptt", _bad),
        False,
    )


def _quote(value: object) -> A1Quote | None:
    if value is None:
        return None
    body = lc._fields(value, "envelope.quoted", _bad, ("stanza_id", "participant"))
    stanza, participant = body["stanza_id"], body["participant"]
    return A1Quote(
        None if stanza is None else lc._text(stanza, "envelope.quoted.stanza_id", _bad, lc._MESSAGE_ID),
        None if participant is None else lc._text(participant, "envelope.quoted.participant", _bad, _A1_JID),
    )


def _envelope(value: object) -> A1Envelope:
    body = lc._fields(
        value, "envelope", _bad,
        ("schema", "envelope_id", "instance_id", "group_jid", "message_id", "participant", "push_name",
         "received_at", "received_at_ms", "provider_timestamp", "content_type", "text", "text_truncated",
         "text_original_chars", "attachment", "quoted"),
    )
    if body["schema"] != ENVELOPE_SCHEMA:
        _bad("envelope.schema")
    content_type = lc._text(body["content_type"], "envelope.content_type", _bad)
    if content_type not in _CONTENT_TYPES:
        _bad("envelope.content_type")
    text = lc._text(body["text"], "envelope.text", _bad)
    if len(text) > MAX_OUTBOUND_UNITS:
        _bad("envelope.text")
    provider = body["provider_timestamp"]
    return A1Envelope(
        schema=ENVELOPE_SCHEMA,
        envelope_id=lc._text(body["envelope_id"], "envelope.envelope_id", _bad, lc._HEX64),
        instance_id=lc._text(body["instance_id"], "envelope.instance_id", _bad, lc._ACCOUNT_JID),
        group_jid=lc._text(body["group_jid"], "envelope.group_jid", _bad, lc._GROUP_JID),
        message_id=lc._text(body["message_id"], "envelope.message_id", _bad, lc._MESSAGE_ID),
        participant=lc._text(body["participant"], "envelope.participant", _bad, _A1_JID),
        push_name=_optional_short(body["push_name"], "envelope.push_name", 128),
        received_at=lc._instant(body["received_at"], "envelope.received_at", _bad),
        received_at_ms=lc._integer(body["received_at_ms"], "envelope.received_at_ms", _bad, 0, lc.MAX_SAFE_INTEGER),
        provider_timestamp=None if provider is None else lc._integer(provider, "envelope.provider_timestamp", _bad, 0, lc.MAX_SAFE_INTEGER),
        content_type=content_type,
        text=text,
        text_truncated=lc._flag(body["text_truncated"], "envelope.text_truncated", _bad),
        text_original_chars=lc._integer(body["text_original_chars"], "envelope.text_original_chars", _bad, 0, lc.MAX_SAFE_INTEGER),
        attachment=_attachment(body["attachment"]),
        quoted=_quote(body["quoted"]),
    )


def _lease(value: object) -> A1Lease:
    body = lc._fields(
        value, "lease", _bad,
        ("envelope_id", "lease_token", "lease_expires_at", "delivery_count", "envelope"),
    )
    envelope_id = lc._text(body["envelope_id"], "lease.envelope_id", _bad, lc._HEX64)
    try:
        envelope: A1Envelope | None = _envelope(body["envelope"])
    except _BadReply:
        envelope = None
    if envelope is not None and envelope.envelope_id != envelope_id:
        envelope = None
    return A1Lease(
        envelope_id=envelope_id,
        lease_token=lc._text(body["lease_token"], "lease.lease_token", _bad, lc._HEX64),
        lease_expires_at=lc._instant(body["lease_expires_at"], "lease.lease_expires_at", _bad),
        delivery_count=lc._integer(body["delivery_count"], "lease.delivery_count", _bad, 1, lc.MAX_SAFE_INTEGER),
        envelope=envelope,
    )


def _leases(data: object, limit: int) -> tuple[A1Lease, ...]:
    body = lc._fields(data, "claim", _bad, ("leases",))
    items = body["leases"]
    if not isinstance(items, list) or len(items) > limit:
        _bad("claim.leases")
    leases = tuple(_lease(item) for item in items)
    if len({lease.envelope_id for lease in leases}) != len(leases):
        _bad("claim.leases")
    return leases


def _message_ids(value: object, path: str) -> tuple[str, ...]:
    if not isinstance(value, list):
        _bad(path)
    return tuple(lc._text(item, path, _bad, lc._RECEIPT_MESSAGE_ID) for item in value)


def _chunk(value: object) -> None:
    body = lc._fields(value, "receipt.chunks", _bad, ("index", "state", "message_id"))
    lc._integer(body["index"], "receipt.chunks.index", _bad, 0, lc.MAX_SAFE_INTEGER)
    if body["state"] not in ("pending", "accepted"):
        _bad("receipt.chunks.state")
    _optional_short(body["message_id"], "receipt.chunks.message_id", 128)


def _receipt(data: object, attempt_id: str, group_jid: str) -> SendReceipt:
    body = lc._fields(
        data, "receipt", _bad,
        ("attempt_id", "chat_jid", "state", "ledger_state", "message_ids", "chunks_total", "chunks",
         "reply_to_message_id", "reply_to_envelope_id", "error", "created_at", "updated_at"),
    )
    if body["attempt_id"] != attempt_id:
        _bad("receipt.attempt_id")
    chat = lc._text(body["chat_jid"], "receipt.chat_jid", _bad, lc._GROUP_JID)
    if chat != group_jid:
        raise BridgeError(BridgeFailure.SCOPE, "scope_drift")
    state = lc._text(body["state"], "receipt.state", _bad)
    if state not in _RECEIPT_STATES:
        _bad("receipt.state")
    lc._text(body["ledger_state"], "receipt.ledger_state", _bad)
    ids = _message_ids(body["message_ids"], "receipt.message_ids")
    total = lc._integer(body["chunks_total"], "receipt.chunks_total", _bad, 1, lc.MAX_SAFE_INTEGER)
    if len(ids) > total or (state == "confirmed" and len(ids) != total):
        _bad("receipt.message_ids")
    chunks = body["chunks"]
    if not isinstance(chunks, list) or len(chunks) > total:
        _bad("receipt.chunks")
    for chunk in chunks:
        _chunk(chunk)
    _optional_short(body["reply_to_message_id"], "receipt.reply_to_message_id", 128)
    if body["reply_to_envelope_id"] is not None:
        lc._text(body["reply_to_envelope_id"], "receipt.reply_to_envelope_id", _bad, lc._HEX64)
    _optional_short(body["error"], "receipt.error", 1_000)  # validado e descartado: nunca é retido
    lc._instant(body["created_at"], "receipt.created_at", _bad)
    return SendReceipt(
        ReceiptState(state), ids, total, lc._instant(body["updated_at"], "receipt.updated_at", _bad)
    )


def _confirmed_send(data: object, attempt_id: str) -> SendResult:
    body = lc._fields(
        data, "send", _bad, ("success", "attempt_id", "state", "messageId", "messageIds", "replayed")
    )
    if body["success"] is not True or body["state"] != "confirmed" or body["attempt_id"] != attempt_id:
        _bad("send")
    ids = _message_ids(body["messageIds"], "send.messageIds")
    if not ids or body["messageId"] != ids[-1]:
        _bad("send.messageIds")
    return SendResult(SendOutcome.CONFIRMED, ids, lc._flag(body["replayed"], "send.replayed", _bad), None)


def _unknown_send(data: object, attempt_id: str) -> SendResult:
    body = lc._fields(data, "send", _bad, ("success", "error", "state", "attempt_id", "messageIds"))
    if (body["success"] is not False or body["error"] != "delivery_unknown"
            or body["state"] != "delivery_unknown" or body["attempt_id"] != attempt_id):
        _bad("send")
    return SendResult(
        SendOutcome.DELIVERY_UNKNOWN, _message_ids(body["messageIds"], "send.messageIds"), False, "delivery_unknown"
    )


def _attempt_error(data: object, attempt_id: str, outcome: SendOutcome, code: str) -> SendResult:
    body = lc._fields(data, "send", _bad, ("error", "attempt_id"))
    if body["error"] != code or body["attempt_id"] != attempt_id:
        _bad("send")
    return SendResult(outcome, (), False, code)


# ---------------------------------------------------------------- a porta


class DurableBridge:
    """Cliente das rotas locais do A1 para o grupo e a conta da configuração injetada."""

    def __init__(
        self,
        config: cc.ConnectorConfig,
        *,
        clock: Callable[[], float] = time.time,
        timeouts: Timeouts = DEFAULT_TIMEOUTS,
    ) -> None:
        """``clock`` e ``timeouts`` são injetáveis só para provar o TTL de 10 s e os prazos sem
        dormir nos testes; os padrões são os do contrato e não há configuração que os altere."""
        if not isinstance(config, cc.ConnectorConfig):
            raise BridgeError(BridgeFailure.REFUSED, "config")
        url = cc._BRIDGE_URL.fullmatch(config.bridge_url)
        if url is None or int(url[1]) not in _PORT_RANGE:
            raise BridgeError(BridgeFailure.SCOPE, "bridge_url")
        if account_binding_hash(config.client.instance_id) != config.client.account_binding_hash:
            raise BridgeError(BridgeFailure.SCOPE, "account_binding_config")
        self._base = config.bridge_url
        self._group = config.client.group_jid
        self._instance = config.client.instance_id
        self._clock = clock
        self._timeouts = timeouts
        self._closed = False
        # O ``httpx`` registra "HTTP Request: GET <url>" em INFO; o caminho tem grupo e tentativa.
        self._url_filter = _UrlLogFilter(config.bridge_url)
        logging.getLogger("httpx").addFilter(self._url_filter)
        self._http = httpx.AsyncClient(
            follow_redirects=False,
            trust_env=False,
            cookies=CookieJar(policy=DefaultCookiePolicy(allowed_domains=())),
            # Uma conexão por pedido: nunca reutilizar socket que o A1 pode ter fechado no meio de um /send.
            limits=httpx.Limits(max_keepalive_connections=0),
            headers={"Accept": "application/json", "Accept-Encoding": "identity", "User-Agent": _USER_AGENT},
        )

    async def aclose(self) -> None:
        self._closed = True
        logging.getLogger("httpx").removeFilter(self._url_filter)
        await self._http.aclose()

    # ------------------------------------------------------------ transporte

    async def _exchange(self, route: str, method: str, path: str, total: float, body: bytes | None = None) -> _Reply:
        if self._closed:
            raise BridgeError(BridgeFailure.REFUSED, "closed")
        cap = _RESPONSE_CAPS[route]
        timeout = httpx.Timeout(connect=self._timeouts.connect, read=total, write=total, pool=self._timeouts.connect)
        headers = {"Content-Type": "application/json"} if body is not None else None
        received = bytearray()
        try:
            async with asyncio.timeout(total):
                async with self._http.stream(
                    method, self._base + path, content=body, headers=headers, timeout=timeout
                ) as response:
                    status = response.status_code
                    content_type = response.headers.get("content-type")
                    encoding = response.headers.get("content-encoding")
                    if encoding is not None and encoding.strip().lower() != "identity":
                        _bad(f"{route}:content_encoding")
                    async for chunk in response.aiter_bytes():
                        received += chunk
                        if len(received) > cap:
                            _bad(f"{route}:response_too_large")
        except (httpx.ConnectError, httpx.ConnectTimeout):
            raise _Unreachable from None
        except (TimeoutError, httpx.TimeoutException):
            raise _Indeterminate("timeout") from None
        except httpx.HTTPError:
            raise _Indeterminate("network_error") from None
        if not 200 <= status < 300:
            if 300 <= status < 400 or status < 200 or status >= 600:
                _bad(f"{route}:status")
            return _Reply(status, _json_or_none(bytes(received), content_type))
        if _media_type(content_type) != "application/json":
            _bad(f"{route}:content_type")
        return _Reply(status, lc._strict_loads(bytes(received)))

    async def _call(self, route: str, method: str, path: str, total: float, body: bytes | None = None) -> _Reply:
        """``_exchange`` com falhas de transporte convertidas em ``BridgeError`` (rotas sem efeito)."""
        try:
            return await self._exchange(route, method, path, total, body)
        except _Unreachable:
            raise _failure(route, None, BridgeFailure.UNREACHABLE, "connect_failed") from None
        except _Indeterminate as exc:
            raise _failure(route, None, BridgeFailure.TRANSIENT, exc.code) from None
        except (_BadReply, lc._Malformed):
            raise _failure(route, None, BridgeFailure.MALFORMED, route) from None

    @staticmethod
    def _parse(route: str, parser: Callable[[], T]) -> T:
        try:
            return parser()
        except (_BadReply, lc._Malformed):
            raise _failure(route, None, BridgeFailure.MALFORMED, route) from None

    @staticmethod
    def _raise_status(route: str, reply: _Reply) -> NoReturn:
        status = reply.status
        code = "payload_too_large" if status == 413 else _error_code(reply)
        if status in (400, 403, 404, 409, 413):
            kind = BridgeFailure.REFUSED
        elif status in (500, 503):
            kind = BridgeFailure.TRANSIENT
        else:
            kind, code = BridgeFailure.MALFORMED, "unexpected_status"
        raise _failure(route, status, kind, code)

    # ------------------------------------------------------------ saúde

    async def health(self) -> DurableHealth:
        reply = await self._call("health", "GET", "/health", self._timeouts.health)
        if reply.status != 200:
            self._raise_status("health", reply)
        return self._parse("health", lambda: _health(reply.data))

    # ------------------------------------------------------------ inbox

    async def claim(self, *, limit: int) -> tuple[A1Lease, ...]:
        if type(limit) is not int or not 1 <= limit <= CLAIM_LIMIT_MAX:
            raise BridgeError(BridgeFailure.REFUSED, "invalid_argument")
        body = json.dumps({"limit": limit}).encode("utf-8")
        reply = await self._call("claim", "POST", "/durable/inbox/claim", self._timeouts.request, body)
        if reply.status != 200:
            self._raise_status("claim", reply)
        leases = self._parse("claim", lambda: _leases(reply.data, limit))
        for lease in leases:
            envelope = lease.envelope
            if envelope is not None and (
                envelope.group_jid != self._group or envelope.instance_id != self._instance
            ):
                raise _failure("claim", None, BridgeFailure.SCOPE, "scope_drift")
        return leases

    async def ack(self, envelope_id: str, lease_token: str) -> bool:
        """``True`` = ``acked``/``already_acked``. ``False`` = lease inválido/vencido, envelope
        desconhecido ou falha interna do A1 (o envelope volta; tudo é idempotente)."""
        if (not isinstance(envelope_id, str) or lc._HEX64.fullmatch(envelope_id) is None
                or not isinstance(lease_token, str) or lc._HEX64.fullmatch(lease_token) is None):
            raise BridgeError(BridgeFailure.REFUSED, "invalid_argument")
        body = json.dumps({"envelope_id": envelope_id, "lease_token": lease_token}).encode("utf-8")
        reply = await self._call("ack", "POST", "/durable/inbox/ack", self._timeouts.request, body)
        if reply.status == 200:
            self._parse("ack", lambda: _ack_ok(reply.data, envelope_id))
            return True
        code = _error_code(reply)
        if (reply.status, code) in {(409, "lease_invalid"), (409, "lease_expired"),
                                    (404, "unknown_envelope"), (500, "durable_internal_error")}:
            return False
        self._raise_status("ack", reply)

    # ------------------------------------------------------------ membership

    async def _fetch_participants(self) -> Participants | str:
        """Lista conclusiva ou o código do motivo pelo qual a consulta é inconclusiva."""
        checked_epoch = self._clock()
        try:
            reply = await self._exchange("chat", "GET", f"/chat/{self._group}", self._timeouts.request)
        except _Unreachable:
            return "unreachable"
        except _Indeterminate as exc:
            return exc.code
        except (_BadReply, lc._Malformed):
            return "chat_malformed"
        if reply.status != 200:
            return "http_status"
        try:
            body = lc._fields(reply.data, "chat", _bad, ("name", "isGroup", "participants"))
            lc._text(body["name"], "chat.name", _bad)
            is_group = lc._flag(body["isGroup"], "chat.isGroup", _bad)
            items = body["participants"]
            if not isinstance(items, list) or len(items) > MAX_PARTICIPANTS:
                _bad("chat.participants")
            if not is_group:
                return "not_group"
            if not items:
                return "participants_empty"
            jids = frozenset(
                _strip_device(lc._text(item, "chat.participants", _bad, lc._OWNER_JID)) for item in items
            )
        except _BadReply:
            return "participants_malformed"
        return Participants(jids, _instant_utc(checked_epoch), checked_epoch)

    async def participants(self) -> Participants | None:
        """Participantes ATUAIS do grupo configurado; ``None`` quando a consulta é inconclusiva."""
        result = await self._fetch_participants()
        return result if isinstance(result, Participants) else None

    async def membership(self, actor_jid: str) -> MembershipVerdict:
        """Consulta uma vez e decide. Nunca levanta por falha da consulta: indisponível nega."""
        if not isinstance(actor_jid, str) or lc._OWNER_JID.fullmatch(actor_jid) is None:
            return _unavailable("invalid_actor")
        result = await self._fetch_participants()
        if isinstance(result, str):
            return _unavailable(result)
        return result.verdict(actor_jid, now=self._clock())

    # ------------------------------------------------------------ envio e recibo

    async def send(self, *, text: str, attempt_id: str, reply_to: str | None) -> SendResult:
        """Um ``POST /send`` com o ``attempt_id`` original para o grupo configurado, sem retry."""
        body = self._send_body(text, attempt_id, reply_to)
        try:
            reply = await self._exchange("send", "POST", "/send", self._timeouts.send, body)
        except _Unreachable:
            raise _failure("send", None, BridgeFailure.UNREACHABLE, "connect_failed") from None
        except _Indeterminate as exc:
            return self._no_response(None, exc.code)
        except (_BadReply, lc._Malformed):
            return self._no_response(None, "malformed_response")
        return self._send_result(reply, attempt_id)

    def _send_body(self, text: str, attempt_id: str, reply_to: str | None) -> bytes:
        refuse = BridgeFailure.REFUSED
        if not isinstance(text, str) or not text or not isinstance(attempt_id, str):
            raise BridgeError(refuse, "invalid_argument")
        if _ATTEMPT_ID.fullmatch(attempt_id) is None:
            raise BridgeError(refuse, "invalid_argument")
        if reply_to is not None and (not isinstance(reply_to, str) or lc._MESSAGE_ID.fullmatch(reply_to) is None):
            raise BridgeError(refuse, "invalid_argument")
        try:
            units = len(text.encode("utf-16-le")) // 2
        except UnicodeEncodeError:
            raise BridgeError(refuse, "invalid_argument") from None
        if units > MAX_OUTBOUND_UNITS:
            raise BridgeError(refuse, "payload_too_large")
        payload: dict[str, str] = {"chatId": self._group, "message": text, "attempt_id": attempt_id}
        if reply_to is not None:
            payload["replyTo"] = reply_to
        raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        if len(raw) > MAX_REQUEST_BODY_BYTES:
            raise BridgeError(refuse, "payload_too_large")
        return raw

    @staticmethod
    def _no_response(status: int | None, code: str) -> SendResult:
        logger.warning(
            "licencas_bridge route=send status=%s code=%s", "none" if status is None else status, code
        )
        return SendResult(SendOutcome.NO_RESPONSE, (), False, code)

    def _send_result(self, reply: _Reply, attempt_id: str) -> SendResult:
        status, code = reply.status, _error_code(reply)
        try:
            if status == 200:
                return _confirmed_send(reply.data, attempt_id)
            if (status, code) in {(502, "delivery_unknown"), (409, "delivery_unknown")}:
                return _unknown_send(reply.data, attempt_id)
            if (status, code) == (409, "attempt_in_progress"):
                return _attempt_error(reply.data, attempt_id, SendOutcome.IN_PROGRESS, code)
            if (status, code) == (409, "attempt_conflict"):
                return _attempt_error(reply.data, attempt_id, SendOutcome.CONFLICT, code)
        except (_BadReply, lc._Malformed):
            return self._no_response(status, "malformed_response")
        refused = {(403, "chat_not_configured"), (422, "reply_target_not_found"),
                   (422, "reply_target_not_quotable"), (400, "invalid_request"), (409, "account_mismatch")}
        transient = {(503, "not_connected"), (503, "account_unknown"), (503, "account_bind_failed"),
                     (503, "durable_quarantined"), (500, "ledger_persist_failed")}
        if status == 413:
            raise _failure("send", status, BridgeFailure.REFUSED, "payload_too_large")
        if (status, code) in refused:
            raise _failure("send", status, BridgeFailure.REFUSED, code)
        if (status, code) in transient:
            raise _failure("send", status, BridgeFailure.TRANSIENT, code)
        return self._no_response(status, "unexpected_status")

    async def receipt(self, attempt_id: str) -> SendReceipt | None:
        """``GET`` do recibo (somente leitura, nunca envia). ``None`` = ``404 unknown_attempt``."""
        if not isinstance(attempt_id, str) or _ATTEMPT_ID.fullmatch(attempt_id) is None:
            raise BridgeError(BridgeFailure.REFUSED, "invalid_argument")
        reply = await self._call(
            "receipt", "GET", f"/durable/send/receipt/{attempt_id}", self._timeouts.request
        )
        if reply.status == 404 and _error_code(reply) == "unknown_attempt":
            return None
        if reply.status != 200:
            self._raise_status("receipt", reply)
        return self._parse("receipt", lambda: _receipt(reply.data, attempt_id, self._group))


def _ack_ok(data: object, envelope_id: str) -> None:
    body = lc._fields(data, "ack", _bad, ("status", "envelope_id"))
    if body["status"] not in ("acked", "already_acked") or body["envelope_id"] != envelope_id:
        _bad("ack")


def _media_type(header: str | None) -> str | None:
    return None if header is None else header.split(";", 1)[0].strip().lower()


def _json_or_none(raw: bytes, content_type: str | None) -> object | None:
    if _media_type(content_type) != "application/json":
        return None
    try:
        return lc._strict_loads(raw)
    except lc._Malformed:
        return None
