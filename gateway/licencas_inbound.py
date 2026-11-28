"""Entrada do grupo de Licenças (unidade U7 do isolamento).

Requisito -> spec (docs/plans/licencas-connector-inbound-bdd.md; DELTA-ISOLAMENTO-2026-11-28 U7,
A2-CONSUMER-COMPLEMENTO §3-§6, §8-§10 e casos E01-E54, B-EXECUTION-CONTRACTS §3/§5):

* Entradas só da bridge (``A1Lease`` de ``claim``) e da fachada (``CapturedItem`` de ``list_captured``).
  Nada de HTTP, CLI, listener, modelo, sessão, memória ou ferramenta. Contexto de autoridade vem da
  configuração e do transporte confiável, nunca do texto da pessoa.
* Por lease: tombstone existente -> envelope válido -> escopo (divergência fecha a integração, sem ack
  nem tombstone) -> integridade -> forma exigida pelo banco -> participação atestada agora (<=10 s por
  RPC de ator) -> ``ingest_envelope`` -> decisão determinística (parser) -> ``record_reply`` -> recibo da
  resposta -> envio ``lic-r1-<envelope>`` -> ``ack`` por último e só com captura terminal e resposta
  encerrada. Tombstone durável antes do ack; falha transitória nunca dá ack.
* Resultado desconhecido nunca avança às cegas: ``delivery_unknown`` do A1 não é reenviado; defeito
  de forma deixa o envelope sem ack e nunca repete a chamada no mesmo processo.
* Sem cobrança, ``morning_prompt``, saúde, recuo, ciclo ou tarefa (U8/U9). Relógio injetado; nenhum
  segredo, arquivo, ambiente ou rede próprios. Logs só com evento, código fixo e ``envelope_id`` (hash).

Reutiliza sem copiar: validadores e DTOs do cliente, ``DurableBridge.membership``/``send``/``receipt``/
``ack``, ``LicencasJournal``, ``licencas_reply_parser`` e ``licencas_messages``.
"""

from __future__ import annotations

import asyncio
import enum
import logging
import re
import unicodedata
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Final, TypeVar

from gateway import licencas_bridge as lb
from gateway import licencas_client as lc
from gateway import licencas_journal as lj
from gateway import licencas_messages as msg
from gateway import licencas_reply_parser as rp

logger = logging.getLogger(__name__)

T = TypeVar("T")

#: B1.12: o parser prova o lado dele (P38) e este módulo só repassa citação ``{8,128}``; com os dois
#: lados provados, ``invalid_correlation`` fecha a captura como ``correlation_invalid``.
CORRELATION_INVALID_CLOSES: Final = True

REPLY_ATTEMPT_PREFIX: Final = "lic-r1-"
ATTESTATION_MAX_AGE: Final = timedelta(seconds=10)
REPLY_MAX_AGE: Final = timedelta(hours=24)
BUSY_BACKOFF_S: Final = (0.5, 1.0, 2.0)
QUERY_PAGE_SIZE: Final = 50
QUERY_MAX_PAGES: Final = 10
QUERY_GIVE_UP_DELIVERY: Final = 3
CAPTURED_PAGE_SIZE: Final = 20
PHONE_SOURCE: Final = "transport_participant_mapping"

_PHONE_JID = re.compile(r"[1-9][0-9]{7,14}(?::[0-9]{1,5})?@s\.whatsapp\.net")
_AUTH_STATUSES: Final = (401, 403, 404)
_INGEST_CONFLICTS: Final = frozenset({"envelope_reused", "message_reused", "conflict"})
_CONFLICTS: Final = frozenset({
    "conflict",
    "message_reused",
    "envelope_reused",
    "command_key_reused",
})
_STALE: Final = frozenset({"correlation_stale", "cycle_conflict"})
_PATCH_REFUSALS: Final = frozenset({
    "invalid_date",
    "invalid_next_contact",
    "invalid_operational_status",
    "invalid_timezone",
    "invalid_provenance",
    "missing_due_date",
    "text_too_long",
})


class Settlement(enum.Enum):
    """O que o chamador deve fazer com o envelope depois de ``process_lease``."""

    SETTLED = "settled"  # resolvido e com ack
    TRANSIENT = "transient"  # sem ack; o A1 devolve o envelope (ou a retomada o pega)
    # Escopo divergente: fechar a integração; nada foi consumido.
    CLOSE_INTEGRATION = "close_integration"


class _Stop(Exception):
    """Interno: encerra o envelope com o resultado dado."""

    def __init__(self, settlement: Settlement) -> None:
        super().__init__(settlement.value)
        self.settlement = settlement


class _Reject(Exception):
    """Interno: rejeição permanente; o chamador grava o tombstone durável e só então dá o ack."""

    def __init__(self, reason: lj.TombstoneReason) -> None:
        super().__init__(reason.value)
        self.reason = reason


class _QueryFailed(Exception):
    """Interno: a consulta ao Portal falhou por qualquer motivo (B3.3)."""


@dataclass(frozen=True, slots=True)
class _Apply:
    """Resposta aplicável (B1.10 linha 7)."""

    reply: rp.ParsedReply = field(repr=False)
    has_code: bool


@dataclass(frozen=True, slots=True)
class _Query:
    """Consulta ``resumo`` (B3.1)."""

    has_code: bool


@dataclass(frozen=True, slots=True)
class _Clarify:
    """Esclarecimento local (B1.10 linhas 1 a 6) e a regra de fala de B2.1."""

    reason: lc.ClarificationReason
    speaks: bool
    has_code: bool
    detail: rp.NoCommand | None = None


_Verdict = _Apply | _Query | _Clarify


@dataclass(frozen=True, slots=True)
class _Message:
    """Visão única de uma mensagem do grupo, venha do A1 (com ingest) ou da retomada (já capturada)."""

    envelope_id: str = field(repr=False)
    actor_jid: str = field(repr=False)
    display_name: str | None = field(repr=False)
    wa_message_id: str = field(repr=False)
    message_timestamp: str
    text: str = field(repr=False)
    text_truncated: bool
    quote_id: str | None = field(repr=False)
    quote_actor: str | None = field(repr=False)
    quotable: bool
    received_at: str | None  # None = retomada: não há ingest
    attachment: lc.AttachmentMetadata | None


@dataclass(slots=True)
class _Flow:
    message: _Message
    delivery_count: int
    membership: lc.MembershipAttestation | None = None
    phone: lc.PhoneAttestation | None = None
    fetched_at: datetime | None = None
    rereads: int = 0


def _note(event: str, **fields: str) -> None:
    """Único ponto de log: evento, códigos fixos e ``envelope_id`` (hash). Nunca conteúdo de conversa."""
    detail = " ".join(f"{key}={value}" for key, value in fields.items())
    logger.warning("licencas_inbound event=%s %s", event, detail)


def _clean_name(value: str | None) -> str | None:
    if value is None:
        return None
    cleaned = "".join(
        " " if unicodedata.category(char) == "Cc" else char for char in value
    ).strip()
    return cleaned or None


def _quote_id(value: str | None) -> str | None:
    return (
        value if value is not None and lc._RECEIPT_MESSAGE_ID.fullmatch(value) else None
    )


def _quote_actor(value: str | None) -> str | None:
    return value if value is not None and lc._OWNER_JID.fullmatch(value) else None


def _attachment_meta(source: lb.A1Attachment | None) -> lc.AttachmentMetadata | None:
    if source is None:
        return None
    declared = (source.mimetype or "").split(";", 1)[0].strip().lower()
    media = (
        declared if lc._MEDIA_TYPE.fullmatch(declared) else "application/octet-stream"
    )
    return lc.AttachmentMetadata(media_type=media, size_bytes=source.file_length or 0)


def _refusal_kind(error: lc.LicencasRejectedError) -> str:
    if error.status in _AUTH_STATUSES:
        return "transient"
    if (error.status == 400 and error.code == "invalid_input") or (
        error.status == 409 and error.code in _CONFLICTS
    ):
        return "conflict"
    return "defect"


class LicencasInbound:
    """Entrada: um lease do A1 por vez (``process_lease``) e a retomada das capturas (``resume_captured``)."""

    def __init__(
        self,
        *,
        client: lc.LicencasClient,
        config: lc.LicencasClientConfig,
        bridge: lb.DurableBridge,
        journal: lj.LicencasJournal,
        clock: Callable[[], datetime],
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self._client = client
        self._bridge = bridge
        self._journal = journal
        self._clock = clock
        self._sleep = sleep
        self._group = config.group_jid
        self._instance = config.instance_id
        self._binding = config.account_binding_hash
        self._defects: set[str] = set()

    # ------------------------------------------------------------ tempo

    def _now(self) -> datetime:
        now = self._clock()
        if now.tzinfo is None:
            raise ValueError("clock must return an aware datetime")
        return now

    @staticmethod
    def _stamp(moment: datetime) -> str:
        return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")

    # ------------------------------------------------------------ lease do A1

    async def process_lease(self, lease: lb.A1Lease) -> Settlement:
        try:
            return await self._contain(lease.envelope_id, self._lease(lease))
        except _Reject as rejected:
            return await self._contain(
                lease.envelope_id, self._tombstone(lease, rejected.reason)
            )

    async def _contain(self, envelope_id: str, work: Awaitable[None]) -> Settlement:
        """``SETTLED`` só se ``work`` terminou; senão o resultado do que o interrompeu. Nunca sucesso falso."""
        try:
            await work
        except _Stop as stop:
            return stop.settlement
        except (lc.LicencasRejectedError, lc.LicencasRequestError) as error:
            return self._defect(envelope_id, error.code)
        except lc.LicencasError as error:
            _note("facade_failure", code=error.code)
            return Settlement.TRANSIENT
        except lb.BridgeError as error:
            if error.kind is lb.BridgeFailure.SCOPE:
                _note("scope_drift", code=error.code)
                return Settlement.CLOSE_INTEGRATION
            _note("bridge_failure", code=error.code)
            return Settlement.TRANSIENT
        except lj.JournalError as error:
            _note("journal_failure", code=error.reason)
            return Settlement.TRANSIENT
        except (msg.MessageError, rp.ReplyParserError) as error:
            return self._defect(envelope_id, type(error).__name__)
        return Settlement.SETTLED

    def _defect(self, envelope_id: str, code: str) -> Settlement:
        """Defeito de forma: sem ack e sem nova chamada à fachada para este envelope até reiniciar."""
        self._defects.add(envelope_id)
        _note("defect", code=code, envelope=envelope_id)
        return Settlement.TRANSIENT

    async def _lease(self, lease: lb.A1Lease) -> None:
        if self._journal.has_tombstone(lease.envelope_id):
            await self._ack(lease)
            return
        envelope = lease.envelope
        if envelope is None:
            raise _Reject(lj.TombstoneReason.ENVELOPE_MALFORMED)
        if (
            envelope.group_jid != self._group
            or envelope.instance_id != self._instance
            or lb.account_binding_hash(envelope.instance_id) != self._binding
        ):
            raise _Stop(Settlement.CLOSE_INTEGRATION)
        if not envelope.integrity_ok or envelope.envelope_id != lease.envelope_id:
            raise _Reject(lj.TombstoneReason.ENVELOPE_INTEGRITY)
        if lc._OWNER_JID.fullmatch(envelope.participant) is None:
            raise _Reject(lj.TombstoneReason.INVALID_ACTOR_JID)
        if lc._RECEIPT_MESSAGE_ID.fullmatch(envelope.message_id) is None:
            raise _Reject(lj.TombstoneReason.INVALID_MESSAGE_ID)
        message = self._from_envelope(envelope)
        if lease.envelope_id in self._defects:
            raise _Stop(Settlement.TRANSIENT)
        flow = _Flow(message, lease.delivery_count)
        receipt = await self._ingest(flow)
        await self._by_state(flow, receipt.processing_state, self._interpret(message))
        await self._ack(lease)

    async def _ack(self, lease: lb.A1Lease) -> None:
        if not await self._bridge.ack(lease.envelope_id, lease.lease_token):
            # Lease vencido: o envelope volta e se repete sem efeito novo.
            raise _Stop(Settlement.TRANSIENT)

    async def _tombstone(self, lease: lb.A1Lease, reason: lj.TombstoneReason) -> None:
        self._journal.write_tombstone(
            lease.envelope_id,
            reason,
            delivery_count=lease.delivery_count,
            recorded_at=self._stamp(self._now()),
        )
        _note("tombstone", reason=reason.value, envelope=lease.envelope_id)
        await self._ack(lease)

    # ------------------------------------------------------------ mapeamento B4.6

    def _from_envelope(self, envelope: lb.A1Envelope) -> _Message:
        text, cut = rp.fit_text(envelope.text)
        if envelope.provider_timestamp is None:
            stamp = envelope.received_at
        else:
            try:
                stamp = datetime.fromtimestamp(
                    envelope.provider_timestamp, UTC
                ).strftime("%Y-%m-%dT%H:%M:%SZ")
            except (OverflowError, OSError, ValueError):
                raise _Reject(lj.TombstoneReason.ENVELOPE_MALFORMED) from None
        quoted = envelope.quoted
        return _Message(
            envelope_id=envelope.envelope_id,
            actor_jid=envelope.participant,
            display_name=_clean_name(envelope.push_name),
            wa_message_id=envelope.message_id,
            message_timestamp=stamp,
            text=text,
            text_truncated=envelope.text_truncated or cut,
            quote_id=_quote_id(None if quoted is None else quoted.stanza_id),
            quote_actor=_quote_actor(None if quoted is None else quoted.participant),
            quotable=envelope.content_type == "text",
            received_at=envelope.received_at,
            attachment=_attachment_meta(envelope.attachment),
        )

    @staticmethod
    def _from_captured(item: lc.CapturedItem) -> _Message:
        return _Message(
            envelope_id=item.envelope_id,
            actor_jid=item.actor_jid,
            display_name=None,
            wa_message_id=item.wa_message_id,
            message_timestamp=item.message_timestamp,
            text=item.text,
            text_truncated=item.text_truncated,
            quote_id=_quote_id(item.quote_message_id),
            quote_actor=_quote_actor(item.quote_actor_jid),
            quotable=True,
            received_at=None,
            attachment=None,
        )

    # ------------------------------------------------------------ participação e chamadas à fachada

    async def _actor(self, flow: _Flow) -> lc.ActorContext:
        """Contexto de ator com atestado de participação de no máximo 10 s (relógio injetado)."""
        message = flow.message
        now = self._now()
        stale = (
            flow.fetched_at is None
            or now < flow.fetched_at
            or now - flow.fetched_at > ATTESTATION_MAX_AGE
        )
        if stale or flow.membership is None:
            verdict = await self._bridge.membership(message.actor_jid)
            if verdict.kind is lb.MembershipKind.NOT_MEMBER:
                raise _Reject(lj.TombstoneReason.ACTOR_NOT_MEMBER)
            if (
                verdict.kind is not lb.MembershipKind.MEMBER
                or verdict.attestation is None
            ):
                if verdict.reason == "domain_mismatch":
                    _note("membership_domain_mismatch")
                raise _Stop(Settlement.TRANSIENT)
            flow.membership = verdict.attestation
            flow.phone = self._phone(message.actor_jid, verdict.attestation.checked_at)
            flow.fetched_at = now
        return lc.ActorContext(
            actor_jid=message.actor_jid,
            actor_display_name=message.display_name,
            wa_message_id=message.wa_message_id,
            envelope_id=message.envelope_id,
            message_timestamp=message.message_timestamp,
            observed_at=self._stamp(self._now()),
            membership=flow.membership,
            phone=flow.phone,
        )

    @staticmethod
    def _phone(actor_jid: str, checked_at: str) -> lc.PhoneAttestation | None:
        """Telefone só de JID de número presente na lista; nunca de ``@lid`` (B4.5, I10)."""
        if _PHONE_JID.fullmatch(actor_jid) is None:
            return None
        digits = actor_jid.partition("@")[0].partition(":")[0]
        return lc.PhoneAttestation(
            e164=f"+{digits}", source=PHONE_SOURCE, attested_at=checked_at
        )

    async def _repeat(self, call: Callable[[], Awaitable[T]]) -> T:
        """B4.7: ``busy`` repete até 3x (0,5/1/2 s); ``replay_unconfirmed`` repete 1x. O resto sobe."""
        busy = 0
        replayed = False
        while True:
            try:
                return await call()
            except lc.LicencasBusyError:
                if busy == len(BUSY_BACKOFF_S):
                    raise
                await self._sleep(BUSY_BACKOFF_S[busy])
                busy += 1
            except lc.LicencasReplayUnconfirmedError:
                if replayed:
                    raise
                replayed = True

    async def _rpc(
        self, flow: _Flow, call: Callable[[lc.ActorContext], Awaitable[T]]
    ) -> T:
        """RPC de ator com atestado fresco a cada tentativa. Recusa e defeito de forma sobem; o resto é transitório."""

        async def attempt() -> T:
            return await call(await self._actor(flow))

        try:
            return await self._repeat(attempt)
        except (lc.LicencasRejectedError, lc.LicencasRequestError):
            raise
        except lc.LicencasError as error:
            _note("facade_unavailable", code=error.code)
            raise _Stop(Settlement.TRANSIENT) from None

    async def _ingest(self, flow: _Flow) -> lc.IngestReceipt:
        message = flow.message
        if message.received_at is None:
            raise _Stop(Settlement.TRANSIENT)
        envelope = lc.InboundEnvelope(
            received_at=message.received_at,
            text=message.text,
            text_truncated=message.text_truncated,
            quote_message_id=message.quote_id,
            quote_actor_jid=message.quote_actor,
            attachment_metadata=message.attachment,
        )
        try:
            return await self._rpc(
                flow, lambda actor: self._client.ingest_envelope(actor, envelope)
            )
        except lc.LicencasRequestError as error:
            if error.code == "payload_too_large":
                raise _Reject(lj.TombstoneReason.PAYLOAD_TOO_LARGE) from None
            raise
        except lc.LicencasRejectedError as error:
            if error.status in _AUTH_STATUSES:
                raise _Stop(Settlement.TRANSIENT) from None
            if error.status == 409 and error.code in _INGEST_CONFLICTS:
                raise _Reject(lj.TombstoneReason.INGEST_CONFLICT) from None
            if error.status == 413:
                raise _Reject(lj.TombstoneReason.PAYLOAD_TOO_LARGE) from None
            raise

    # ------------------------------------------------------------ decisão (B1.10 + B2.1)

    @staticmethod
    def _interpret(message: _Message) -> _Verdict:
        codes = rp.extract_codes(message.text)
        has_code = bool(codes)
        has_quote = message.quote_id is not None
        clarify = lc.ClarificationReason
        if message.text_truncated:
            return _Clarify(
                clarify.TEXT_TRUNCATED, speaks=has_quote or has_code, has_code=has_code
            )
        parsed = rp.parse_message(
            message.text,
            has_quote=has_quote,
            message_timestamp=message.message_timestamp,
        )
        if parsed is None:
            cued = rp.has_cued_date(
                message.text, message_timestamp=message.message_timestamp
            )
            return _Clarify(clarify.MISSING_CORRELATION, speaks=cued, has_code=has_code)
        if isinstance(parsed, rp.ParsedQuery):
            return _Query(has_code=has_code)
        if isinstance(parsed, rp.ParsedNothing):
            if parsed.detail is rp.NoCommand.MULTIPLE_CODES:
                speaks = True
            elif parsed.detail is rp.NoCommand.TEXT_TOO_LONG:
                speaks = has_quote or parsed.has_code
            else:
                speaks = parsed.has_code
            return _Clarify(
                clarify.UNRECOGNIZED_COMMAND,
                speaks=speaks,
                has_code=has_code,
                detail=parsed.detail,
            )
        return _Apply(parsed, has_code=has_code)

    async def _by_state(
        self,
        flow: _Flow,
        state: lc.ProcessingState,
        verdict: _Verdict,
        *,
        conflict: bool = False,
    ) -> None:
        if state is lc.ProcessingState.CAPTURED:
            if conflict:
                raise _Stop(
                    self._defect(
                        flow.message.envelope_id, "state_captured_after_conflict"
                    )
                )
            await self._first(flow, verdict)
        elif state is lc.ProcessingState.APPLIED:
            await self._after_applied(flow, verdict)
        else:
            await self._after_clarified(flow, verdict)

    async def _first(self, flow: _Flow, verdict: _Verdict) -> None:
        if isinstance(verdict, _Query):
            await self._query(flow, verdict)
        elif isinstance(verdict, _Clarify):
            await self._close(
                flow,
                verdict,
                verdict.reason,
                speaks=verdict.speaks,
                detail=verdict.detail,
            )
        else:
            await self._apply(flow, verdict, repeat=False)

    async def _after_applied(self, flow: _Flow, verdict: _Verdict) -> None:
        """B2.8: captura já aplicada. Recibo da resposta primeiro; só então repete o ``apply`` (idempotente)."""
        if not await self._open(flow):
            return
        if not isinstance(verdict, _Apply):
            await self._send(flow, msg.render_applied_plain())
            return
        await self._apply(flow, verdict, repeat=True)

    async def _after_clarified(self, flow: _Flow, verdict: _Verdict) -> None:
        """B2.8: captura já fechada como esclarecimento. Nunca chama ``apply`` nem muda o motivo gravado."""
        if isinstance(verdict, _Clarify):
            await self._close(
                flow,
                verdict,
                verdict.reason,
                speaks=verdict.speaks,
                detail=verdict.detail,
                known=True,
            )
        elif isinstance(verdict, _Query):
            await self._query(flow, verdict)
        else:
            await self._say(flow, msg.render_not_recorded if verdict.has_code else None)

    # ------------------------------------------------------------ apply e esclarecimento

    async def _apply(self, flow: _Flow, verdict: _Apply, *, repeat: bool) -> None:
        reply = verdict.reply
        disposition = lc.ApplyReply(
            correlation=lc.ReplyCorrelation(
                quote_message_id=flow.message.quote_id, token=reply.code
            ),
            patch=lc.ReplyPatch(
                blocker_summary=lc.UNSET if reply.summary is None else reply.summary,
                next_contact=lc.NextContactSchedule(
                    due_at=reply.due_at, timezone=rp.TIMEZONE
                )
                if reply.due_at is not None  # só o estado ``OK`` traz instante (B1.7)
                else lc.UNSET,
            ),
        )
        try:
            receipt = await self._rpc(
                flow, lambda actor: self._client.record_reply(actor, disposition)
            )
        except lc.LicencasRejectedError as error:
            await self._refused(flow, verdict, error, repeat=repeat)
            return
        if not isinstance(receipt, lc.AppliedReceipt):
            raise _Stop(self._defect(flow.message.envelope_id, "unexpected_receipt"))
        await self._say(flow, lambda: self._applied_text(receipt, reply), opened=repeat)

    @staticmethod
    def _applied_text(receipt: lc.AppliedReceipt, reply: rp.ParsedReply) -> str:
        try:
            return msg.render_applied(receipt, reply)
        except msg.MessageError:
            _note("render_fallback")  # o banco aplicou; só não há agenda a citar (I5)
            return msg.render_applied_plain()

    async def _refused(
        self,
        flow: _Flow,
        verdict: _Apply,
        error: lc.LicencasRejectedError,
        *,
        repeat: bool,
    ) -> None:
        """B4.8: o que cada recusa do ``apply`` fecha, o que fala e o que fica para a próxima entrega."""
        status, code = error.status, error.code
        clarify = lc.ClarificationReason
        if repeat:
            if status == 409:
                await self._send(flow, msg.render_applied_plain())
                return
            await self._generic_refusal(flow, verdict, error)
            return
        if status == 400 and code == "invalid_correlation":
            if not CORRELATION_INVALID_CLOSES:
                raise _Stop(self._defect(flow.message.envelope_id, code))
            await self._close(
                flow, verdict, clarify.CORRELATION_INVALID, speaks=verdict.has_code
            )
        elif status == 409 and code in _STALE:
            await self._close(flow, verdict, clarify.CORRELATION_STALE, speaks=True)
        elif status == 400 and code in _PATCH_REFUSALS:
            await self._close(
                flow,
                verdict,
                clarify.PATCH_REJECTED,
                speaks=True,
                refusal_code=code,
                due_at=verdict.reply.due_at if code == "invalid_date" else None,
            )
        else:
            await self._generic_refusal(flow, verdict, error)

    async def _generic_refusal(
        self, flow: _Flow, verdict: _Verdict, error: lc.LicencasRejectedError
    ) -> None:
        kind = _refusal_kind(error)
        if kind == "transient":
            raise _Stop(Settlement.TRANSIENT)
        if kind == "conflict":
            await self._on_conflict(flow, verdict)
            return
        raise _Stop(self._defect(flow.message.envelope_id, error.code))

    async def _on_conflict(self, flow: _Flow, verdict: _Verdict) -> None:
        """409 de repetição ou ``invalid_input``: relê o estado pelo ingest (uma vez) e age por ele."""
        if flow.message.received_at is None:
            # Retomada: o item sai da lista quando deixar de ser ``captured``.
            raise _Stop(Settlement.TRANSIENT)
        if flow.rereads:
            raise _Stop(self._defect(flow.message.envelope_id, "conflict_after_reread"))
        flow.rereads += 1
        receipt = await self._ingest(flow)
        await self._by_state(flow, receipt.processing_state, verdict, conflict=True)

    async def _close(
        self,
        flow: _Flow,
        verdict: _Verdict,
        reason: lc.ClarificationReason,
        *,
        speaks: bool,
        detail: rp.NoCommand | None = None,
        known: bool = False,
        refusal_code: str | None = None,
        due_at: str | None = None,
    ) -> None:
        """Fecha a captura como esclarecimento e fala só se a regra B2.1 mandar."""
        try:
            await self._rpc(
                flow,
                lambda actor: self._client.record_reply(
                    actor, lc.NeedsClarification(reason)
                ),
            )
        except lc.LicencasRejectedError as error:
            if known and _refusal_kind(error) == "conflict":
                # O fechamento anterior tem outro motivo e o motivo é desconhecido (B2.8): só T-19, e só com código.
                await self._say(
                    flow, msg.render_not_recorded if verdict.has_code else None
                )
                return
            await self._generic_refusal(flow, verdict, error)
            return
        if speaks:
            await self._say(
                flow,
                lambda: msg.render_clarification(
                    reason,
                    detail=detail,
                    refusal_code=refusal_code,
                    due_at=due_at,
                ),
            )

    # ------------------------------------------------------------ consulta (B3)

    async def _query(self, flow: _Flow, verdict: _Query) -> None:
        if await self._open(flow):
            try:
                text = await self._summary(flow)
            except _QueryFailed:
                if flow.delivery_count < QUERY_GIVE_UP_DELIVERY:
                    raise _Stop(Settlement.TRANSIENT) from None
                _note("query_gave_up", envelope=flow.message.envelope_id)
                text = msg.render_query_unavailable()
            await self._send(flow, text)
        await self._close(
            flow, verdict, lc.ClarificationReason.UNRECOGNIZED_COMMAND, speaks=False
        )

    async def _summary(self, flow: _Flow) -> str:
        try:
            items, more_pages = await self._collect(flow)
            return msg.render_summary(items, more_pages=more_pages)
        except (_Stop, lc.LicencasError, msg.MessageError):
            raise _QueryFailed from None

    async def _collect(self, flow: _Flow) -> tuple[list[lc.FollowupItem], bool]:
        items: list[lc.FollowupItem] = []
        cursor: str | None = None
        pages = 0
        restarted = False
        while True:
            try:
                page = await self._rpc(
                    flow,
                    lambda actor, after=cursor: self._client.query_followups(
                        actor, lc.FollowupFilter(), limit=QUERY_PAGE_SIZE, cursor=after
                    ),
                )
            except lc.LicencasRejectedError as error:
                if (
                    error.code == "invalid_cursor"
                    and cursor is not None
                    and not restarted
                ):
                    restarted = True
                    items, cursor, pages = [], None, 0
                    continue
                raise
            items.extend(page.items)
            pages += 1
            if page.next_cursor is None:
                return items, False
            if pages >= QUERY_MAX_PAGES:
                return items, True
            cursor = page.next_cursor

    # ------------------------------------------------------------ resposta ao grupo (B2.5-B2.8, B4.9)

    @staticmethod
    def _moment(stamp: str) -> datetime:
        return datetime.fromisoformat(stamp)

    async def _open(self, flow: _Flow) -> bool:
        """``True`` se ainda cabe enviar: mensagem com até 24 h e nenhuma tentativa anterior (recibo 404)."""
        message = flow.message
        if self._now() - self._moment(message.message_timestamp) > REPLY_MAX_AGE:
            return False
        receipt = await self._bridge.receipt(REPLY_ATTEMPT_PREFIX + message.envelope_id)
        if receipt is None:
            return True
        if receipt.state is lb.ReceiptState.IN_PROGRESS:
            raise _Stop(Settlement.TRANSIENT)
        return False  # ``confirmed`` ou ``delivery_unknown``: nunca reenviar

    async def _say(
        self, flow: _Flow, render: Callable[[], str] | None, *, opened: bool = False
    ) -> None:
        if render is None:
            return
        if not opened and not await self._open(flow):
            return
        await self._send(flow, render())

    async def _send(self, flow: _Flow, text: str) -> None:
        message = flow.message
        attempt = REPLY_ATTEMPT_PREFIX + message.envelope_id
        reply_to = message.wa_message_id if message.quotable else None
        while True:
            try:
                result = await self._bridge.send(
                    text=text, attempt_id=attempt, reply_to=reply_to
                )
            except lb.BridgeError as error:
                if (
                    reply_to is not None
                    and error.kind is lb.BridgeFailure.REFUSED
                    and error.code.startswith("reply_target_")
                ):
                    # O 422 sai antes do ledger: mesma tentativa, sem citação.
                    reply_to = None
                    continue
                self._send_refused(error)
                return
            break
        if result.outcome in (lb.SendOutcome.IN_PROGRESS, lb.SendOutcome.NO_RESPONSE):
            # A próxima entrega consulta o recibo; nunca um segundo envio cego.
            raise _Stop(Settlement.TRANSIENT)

    @staticmethod
    def _send_refused(error: lb.BridgeError) -> None:
        if error.code == "chat_not_configured" or error.kind is lb.BridgeFailure.SCOPE:
            raise _Stop(Settlement.CLOSE_INTEGRATION)
        if (
            error.kind in (lb.BridgeFailure.UNREACHABLE, lb.BridgeFailure.TRANSIENT)
            or error.code == "account_mismatch"
        ):
            raise _Stop(Settlement.TRANSIENT)
        # A captura já está fechada; só a resposta não sai.
        _note("reply_refused", code=error.code)

    # ------------------------------------------------------------ retomada (RCC 1.5, B4.2 etapa 4)

    async def resume_captured(
        self, *, skip: frozenset[str], stop: asyncio.Event
    ) -> int:
        """Uma passada: cursor ``None``, nunca guardado; um item que falha não interrompe. Sem ack."""
        done = 0
        handled: set[str] = set()
        cursor: str | None = None
        restarted = False
        while not stop.is_set():
            try:
                page = await self._repeat(
                    lambda after=cursor: self._client.list_captured(
                        lc.WorkerContext(observed_at=self._stamp(self._now())),
                        limit=CAPTURED_PAGE_SIZE,
                        cursor=after,
                    )
                )
            except lc.LicencasRejectedError as error:
                if (
                    error.code == "invalid_cursor"
                    and cursor is not None
                    and not restarted
                ):
                    restarted = True
                    cursor = None
                    continue
                _note("resume_listing_failed", code=error.code)
                return done
            except lc.LicencasError as error:
                _note("resume_listing_failed", code=error.code)
                return done
            for item in page.items:
                if stop.is_set():
                    return done
                if (
                    item.envelope_id in skip
                    or item.envelope_id in handled
                    or item.envelope_id in self._defects
                ):
                    continue
                if await self._resume_one(item):
                    done += 1
                    handled.add(item.envelope_id)
            if page.next_cursor is None:
                return done
            cursor = page.next_cursor
        return done

    async def _resume_one(self, item: lc.CapturedItem) -> bool:
        flow = _Flow(self._from_captured(item), 0)
        try:
            settlement = await self._contain(item.envelope_id, self._resume(flow))
        except _Reject as rejected:
            _note(
                "resume_skipped",
                reason=rejected.reason.value,
                envelope=item.envelope_id,
            )
            # Ator fora do grupo: a captura continua pendente, sem RPC (R1).
            return False
        return settlement is Settlement.SETTLED

    async def _resume(self, flow: _Flow) -> None:
        await self._by_state(
            flow, lc.ProcessingState.CAPTURED, self._interpret(flow.message)
        )
