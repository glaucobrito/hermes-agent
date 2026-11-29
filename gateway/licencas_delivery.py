"""Cobrança do grupo de Licenças (unidade U8 do isolamento).

Requisito -> spec (docs/plans/licencas-connector-delivery-bdd.md; DELTA-ISOLAMENTO-2026-11-28 U8,
A2-CONSUMER-COMPLEMENTO B4.3/B4.7/B4.9-B4.13/§10/§12.5 D01-D28, B-EXECUTION-CONTRACTS §4/§5):

* ``deliver_one``: no máximo UMA cobrança por chamada. Gate local (janela seg-sex 07:30 <= hora < 18:00,
  America/Sao_Paulo) -> evidência explícita do ciclo (conta provada, saúde <= 5 s e íntegra) -> ``claim_due``
  (limit 1, lease 60) -> participação do responsável (``True``/``False``/``None``) -> ``prepare_intent`` com a
  MESMA tentativa do claim -> conferências locais -> diário durável (fsync) -> conferências de novo -> UM
  ``/send`` do texto do intent byte a byte -> recibo do A1 -> ``confirm_receipt`` -> apagar a entrada.
* ``reconcile``: leva ao banco o recibo que o A1 já tem para entradas do diário, sem enviar nada e sem gate
  de janela. Entrada ``needs_reconcile`` nunca é tentada sozinha.
* A tentativa só nasce do banco (``Claim``); este módulo não gera, não troca e não reenvia tentativa. Resultado
  incerto vira consulta de recibo ou ``DeliveryUnknownReceipt``, nunca segundo ``/send``.
* Contrato com o ciclo (U9): conta provada (H5) e saúde local chegam como ``DeliveryEvidence`` explícita e
  obrigatória (sem valor padrão); este módulo não infere H5 de ``account_bound`` nem lê arquivo, ambiente ou
  segredo. ``DeliveryResult``/``ReconcileResult`` dizem ao ciclo o que fazer; nenhum ``bool`` de sucesso.
* Logs só com evento, operação, status, código e contagem; nunca texto, token, JID, telefone, ``job_id``,
  ``attempt_id`` nem ``repr`` de DTO. Nenhuma mensagem de erro, saúde ou progresso no grupo.

Sem rede própria: usa ``LicencasClient`` (fachada) e ``DurableBridge`` (A1) recebidos; relógio e ``sleep``
injetados. Sem sondas, laço, serviço, modelo, ferramenta, perfil Hermes nem produção (U9/U10).
"""

from __future__ import annotations

import asyncio
import enum
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Final, TypeVar

from gateway import licencas_bridge as lb
from gateway import licencas_client as lc
from gateway import licencas_journal as lj
from gateway import licencas_messages as msg

logger = logging.getLogger(__name__)

T = TypeVar("T")

CLAIM_LIMIT: Final = 1
LEASE_SECONDS: Final = 60
BUSY_BACKOFF_S: Final = (0.5, 1.0, 2.0)
PREPARE_LEASE_MARGIN: Final = timedelta(seconds=2)
SEND_MARGIN: Final = timedelta(milliseconds=500)
HEALTH_MAX_AGE: Final = timedelta(seconds=5)
RECEIPT_POLL_S: Final = 2.0
RECEIPT_WAIT: Final = timedelta(seconds=30)
_UTC_MICROS_FORMAT: Final = "%Y-%m-%dT%H:%M:%S.%fZ"

#: ``prepareIntent`` 409: tentativa/job/ciclo superados. Não envia; incerteza em melhor esforço (B4.7).
_PREPARE_STALE: Final = frozenset({
    "fence_stale",
    "epoch_stale",
    "job_closed",
    "cycle_conflict",
    "revision_conflict",
    "lease_expired",
})
#: ``confirmReceipt`` 409 definitivo: a entrada não serve mais; apaga e alerta (B4.7).
_CONFIRM_DROPS: Final = frozenset({"receipt_conflict", "fence_stale", "intent_missing"})


class DeliveryStep(enum.Enum):
    HANDLED = "handled"  # um Claim foi tratado até onde o contrato permite
    IDLE = "idle"  # nada a cobrar
    WINDOW_CLOSED = "window_closed"  # gate local ou banco: não cobrar agora
    BLOCKED = "blocked"  # pré-condição ou fachada impedem; o ciclo deve recuar (``reason`` diz por quê)


@dataclass(frozen=True, slots=True)
class DeliveryResult:
    """``next_window_at`` só com ``WINDOW_CLOSED`` vindo do banco; ``reason`` só com ``BLOCKED``."""

    step: DeliveryStep
    next_window_at: str | None = None
    reason: str | None = None


@dataclass(frozen=True, slots=True)
class DeliveryEvidence:
    """Entrada confiável do ciclo (U9) para ``deliver_one``; sem valor padrão (ausência = bloqueio).

    ``account_proven`` só pode ser ``True`` quando o ciclo provou H5 por fonte validada (vínculo de conta
    conferido ou envelope que passou no escopo); ``DurableHealth.account_bound`` sozinho NÃO prova H5.
    ``health``/``health_read_at`` são a leitura local de ``/health`` e o instante em que foi lida.
    """

    account_proven: bool
    health: lb.DurableHealth
    health_read_at: datetime


class ReconcileStatus(enum.Enum):
    COMPLETE = "complete"  # nada pendente; o ciclo pode cobrar
    PENDING = "pending"  # restam entradas esperando (ex.: ``in_progress``); o ciclo pode cobrar
    BRIDGE_UNAVAILABLE = (
        "bridge_unavailable"  # a bridge falhou: NÃO cobrar nova nesta passada
    )


@dataclass(frozen=True, slots=True)
class ReconcileResult:
    status: ReconcileStatus
    settled: int  # entradas encerradas nesta passada (confirmadas ou apagadas)
    remaining: int  # entradas ``pending`` ainda no diário
    needs_reconcile: (
        int  # entradas ``needs_reconcile`` (manuais; nunca tentadas sozinhas)
    )


class _Settled(enum.Enum):
    CLEARED = "cleared"
    KEPT = "kept"
    NEEDS_RECONCILE = "needs_reconcile"


def _note(
    event: str,
    *,
    code: str,
    operation: str = "none",
    status: int | None = None,
    count: int = 0,
    level: int = logging.WARNING,
) -> None:
    """Único ponto de log: evento, operação, status, código fixo e contagem. Nada de conteúdo."""
    logger.log(
        level,
        "licencas_delivery event=%s operation=%s status=%s code=%s count=%d",
        event,
        operation,
        "none" if status is None else status,
        code,
        count,
    )


def _utc(value: str) -> datetime:
    """Instante UTC de largura fixa já validado pelo cliente ou pelo diário."""
    return datetime.strptime(value, _UTC_MICROS_FORMAT).replace(tzinfo=UTC)


class LicencasDelivery:
    """Cobrança e reconciliação de tentativas do grupo configurado."""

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
        # O escopo (grupo e conta) é o do ``config``; ``client`` e ``bridge`` têm de ter sido construídos
        # sobre ele. Nem ``LicencasClient`` nem ``DurableBridge`` expõem o escopo publicamente (U2/U3 não
        # se alteram aqui), então a conferência lê os campos tipados que guardam; se um deles for renomeado
        # a construção falha com ``AttributeError`` (nunca passa em silêncio). Fail-closed antes de qualquer
        # entrega ou reconciliação. A mensagem não leva grupo nem conta.
        if not isinstance(config, lc.LicencasClientConfig):
            raise ValueError("config must be the validated client config")
        client_scope = client._config
        if (
            client_scope.group_jid != config.group_jid
            or client_scope.instance_id != config.instance_id
            or client_scope.account_binding_hash != config.account_binding_hash
            or bridge._group != config.group_jid
            or bridge._instance != config.instance_id
        ):
            raise ValueError(
                "client and bridge must share the config group and account"
            )
        self._client = client
        self._bridge = bridge
        self._journal = journal
        self._clock = clock
        self._sleep = sleep

    # ------------------------------------------------------------ tempo

    def _now(self) -> datetime:
        now = self._clock()
        if now.tzinfo is None:
            raise ValueError("clock must return an aware datetime")
        return now

    def _worker(self) -> lc.WorkerContext:
        return lc.WorkerContext(
            observed_at=self._now().astimezone(UTC).strftime(_UTC_MICROS_FORMAT)
        )

    # ------------------------------------------------------------ fachada com os retries tipados (B4.7)

    async def _repeat(self, call: Callable[[], Awaitable[T]]) -> T:
        """``busy`` repete até 3x (0,5/1/2 s); ``replay_unconfirmed`` repete 1x. O resto sobe."""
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

    @staticmethod
    def _blocked(reason: str) -> DeliveryResult:
        _note("blocked", code=reason)
        return DeliveryResult(DeliveryStep.BLOCKED, None, reason)

    @staticmethod
    def _facade_block(
        event: str, operation: str, error: lc.LicencasError
    ) -> DeliveryResult:
        _note(event, code=error.code, operation=operation, status=error.status)
        return DeliveryResult(
            DeliveryStep.BLOCKED, None, f"facade_{error.action.value}"
        )

    # ------------------------------------------------------------ gates locais

    def _evidence_reason(self, evidence: object, now: datetime) -> str | None:
        if not (
            isinstance(evidence, DeliveryEvidence)
            and type(evidence.account_proven) is bool
            and isinstance(evidence.health, lb.DurableHealth)
            and isinstance(evidence.health_read_at, datetime)
            and evidence.health_read_at.tzinfo is not None
        ):
            return "evidence_invalid"
        if not evidence.account_proven:
            return "account_unproven"
        if evidence.health.blocking_reason is not None:
            return "health_blocked"
        age = now - evidence.health_read_at
        if age < timedelta(0) or age > HEALTH_MAX_AGE:
            return "health_stale"
        return None

    def _send_gate(
        self, intent: lc.PreparedIntent, evidence: DeliveryEvidence
    ) -> tuple[str, str] | None:
        """Conferências B4.10 passo 5, com o relógio de AGORA. ``(evento, código)`` da primeira que falha."""
        now = self._now()
        if not now < _utc(intent.send_before) - SEND_MARGIN:
            return ("deadline", "send_before")
        if not msg.delivery_window_open(now):
            return ("deadline", "window_closed")
        if now - evidence.health_read_at > HEALTH_MAX_AGE:
            return ("deadline", "health_stale")
        if len(intent.text) > msg.MAX_OUTBOUND_CHARS:
            return ("text_invalid", "too_long")
        if intent.correlation_token not in intent.text:
            return ("text_invalid", "missing_token")
        return None

    # ------------------------------------------------------------ cobrança

    async def deliver_one(self, *, evidence: DeliveryEvidence) -> DeliveryResult:
        now = self._now()
        if not msg.delivery_window_open(now):
            return DeliveryResult(DeliveryStep.WINDOW_CLOSED)
        reason = self._evidence_reason(evidence, now)
        if reason is not None:
            return self._blocked(reason)
        try:
            claimed = await self._repeat(
                lambda: self._client.claim_due(
                    self._worker(), limit=CLAIM_LIMIT, lease_seconds=LEASE_SECONDS
                )
            )
        except lc.LicencasError as error:
            return self._facade_block("claim_failed", "claimDue", error)
        if not claimed.claims:
            if claimed.next_window_at is not None:
                return DeliveryResult(
                    DeliveryStep.WINDOW_CLOSED, claimed.next_window_at
                )
            return DeliveryResult(DeliveryStep.IDLE)
        return await self._charge(claimed.claims[0], evidence)

    async def _charge(
        self, claim: lc.Claim, evidence: DeliveryEvidence
    ) -> DeliveryResult:
        attempt = lc.AttemptRef(claim.job_id, claim.attempt_id, claim.fence)
        membership = await self._owner_membership(claim.owner_jid)
        prepared = await self._prepare(attempt, membership, _utc(claim.lease_until))
        if isinstance(prepared, DeliveryResult):
            return prepared
        refused = self._send_gate(prepared, evidence)
        if refused is not None:
            _note(refused[0], code=refused[1])
            await self._confirm_unknown(
                attempt, lc.DeliveryUnknownReason.SEND_DEADLINE_EXCEEDED
            )
            return DeliveryResult(DeliveryStep.HANDLED)
        entry = lj.DeliveryAttempt(
            job_id=claim.job_id,
            attempt_id=claim.attempt_id,
            fence=claim.fence,
            intent_hash=prepared.intent_hash,
            send_before=prepared.send_before,
            prepared_at=self._worker().observed_at,
            state="pending",
        )
        try:
            self._journal.record_attempt(entry)
        except lj.JournalError as error:
            _note("journal_failed", code=error.reason, operation="record")
            await self._confirm_unknown(
                attempt, lc.DeliveryUnknownReason.SEND_DEADLINE_EXCEEDED
            )
            return self._blocked("journal_unavailable")
        # A persistência consumiu tempo: a checagem de antes não vale para enviar.
        refused = self._send_gate(prepared, evidence)
        if refused is not None:
            _note(refused[0], code=refused[1])
            await self._settle_unknown(
                attempt, lc.DeliveryUnknownReason.SEND_DEADLINE_EXCEEDED
            )
            return DeliveryResult(DeliveryStep.HANDLED)
        await self._send_and_settle(attempt, prepared)
        return DeliveryResult(DeliveryStep.HANDLED)

    async def _owner_membership(
        self, owner_jid: str | None
    ) -> lc.OwnerMembership | None:
        if owner_jid is None:
            return None
        participants = await self._bridge.participants()
        if participants is None:
            return None
        verdict = participants.verdict(owner_jid, now=self._now().timestamp())
        if verdict.kind is lb.MembershipKind.MEMBER:
            return lc.OwnerMembership(owner_jid, True, participants.checked_at)
        if verdict.kind is lb.MembershipKind.NOT_MEMBER:
            return lc.OwnerMembership(owner_jid, False, participants.checked_at)
        return None

    async def _prepare(
        self,
        attempt: lc.AttemptRef,
        membership: lc.OwnerMembership | None,
        lease_until: datetime,
    ) -> lc.PreparedIntent | DeliveryResult:
        busy = 0
        replayed = False
        retried = False
        while True:
            try:
                return await self._client.prepare_intent(
                    self._worker(), attempt, membership
                )
            except lc.LicencasBusyError as error:
                if self._now() >= lease_until - PREPARE_LEASE_MARGIN:
                    return self._facade_block("prepare_failed", "prepareIntent", error)
                await self._sleep(BUSY_BACKOFF_S[min(busy, len(BUSY_BACKOFF_S) - 1)])
                busy += 1
            except lc.LicencasReplayUnconfirmedError as error:
                if replayed:
                    return self._facade_block("prepare_failed", "prepareIntent", error)
                replayed = True
            except (
                lc.LicencasUnavailableError,
                lc.LicencasOutcomeUnknownError,
            ) as error:
                if not retried:
                    retried = True  # idempotente: repete uma vez com a mesma tentativa
                    continue
                result = self._facade_block("prepare_failed", "prepareIntent", error)
                await self._confirm_unknown(
                    attempt, lc.DeliveryUnknownReason.SEND_DEADLINE_EXCEEDED
                )
                return result
            except lc.LicencasRejectedError as error:
                return await self._prepare_refused(attempt, error)
            except lc.LicencasError as error:
                return self._facade_block("prepare_failed", "prepareIntent", error)

    async def _prepare_refused(
        self, attempt: lc.AttemptRef, error: lc.LicencasRejectedError
    ) -> DeliveryResult:
        if error.status == 409 and error.code == "window_closed":
            return DeliveryResult(DeliveryStep.WINDOW_CLOSED)
        if error.status == 409 and error.code in _PREPARE_STALE:
            _note(
                "prepare_refused",
                code=error.code,
                operation="prepareIntent",
                status=error.status,
            )
            await self._confirm_unknown(
                attempt, lc.DeliveryUnknownReason.SEND_DEADLINE_EXCEEDED
            )
            return DeliveryResult(DeliveryStep.HANDLED)
        if (
            error.status == 409 and error.code == "delivery_unknown"
        ) or error.status == 404:
            _note(
                "prepare_refused",
                code=error.code,
                operation="prepareIntent",
                status=error.status,
            )
            return DeliveryResult(DeliveryStep.HANDLED)
        return self._facade_block("prepare_failed", "prepareIntent", error)

    # ------------------------------------------------------------ envio e recibo

    async def _send_and_settle(
        self, attempt: lc.AttemptRef, intent: lc.PreparedIntent
    ) -> None:
        try:
            sent = await self._bridge.send(
                text=intent.text, attempt_id=attempt.attempt_id, reply_to=None
            )
        except lb.BridgeError as error:
            _note("send_failed", code=error.code, operation="send")
            await self._settle_unknown(
                attempt, lc.DeliveryUnknownReason.TRANSPORT_ERROR
            )
            return
        if sent.outcome is lb.SendOutcome.CONFIRMED:
            await self._confirm_sent(attempt, intent, sent.message_ids)
        elif sent.outcome is lb.SendOutcome.DELIVERY_UNKNOWN:
            await self._settle_unknown(attempt, self._unknown_reason(sent.message_ids))
        elif sent.outcome is lb.SendOutcome.CONFLICT:
            _note("send_defect", code="attempt_conflict", operation="send")
            await self._settle_unknown(
                attempt, lc.DeliveryUnknownReason.TRANSPORT_ERROR
            )
        else:  # IN_PROGRESS ou NO_RESPONSE: só consulta de recibo, nunca novo /send
            await self._poll_receipt(attempt, intent.intent_hash)

    @staticmethod
    def _unknown_reason(message_ids: tuple[str, ...]) -> lc.DeliveryUnknownReason:
        if message_ids:
            return lc.DeliveryUnknownReason.PARTIAL_SEND
        return lc.DeliveryUnknownReason.TRANSPORT_ERROR

    async def _confirm_sent(
        self,
        attempt: lc.AttemptRef,
        intent: lc.PreparedIntent,
        sent_ids: tuple[str, ...],
    ) -> None:
        """O ``/send`` confirmou: o recibo do A1 (IDs e ``updated_at``) é a prova que vai ao banco."""
        try:
            receipt = await self._bridge.receipt(attempt.attempt_id)
        except lb.BridgeError as error:
            _note("send_unresolved", code=error.code, operation="receipt")
            return
        if receipt is None or receipt.state is not lb.ReceiptState.CONFIRMED:
            _note("send_unresolved", code="no_receipt", operation="receipt")
            return
        if receipt.message_ids != sent_ids:
            _note("receipt_mismatch", code="ids", operation="receipt")
            return
        await self._settle(
            attempt,
            lc.ConfirmedReceipt(
                receipt.message_ids, receipt.updated_at, intent.intent_hash
            ),
        )

    async def _poll_receipt(self, attempt: lc.AttemptRef, intent_hash: str) -> None:
        """Timeout ou ``in_progress``: consulta a cada 2 s por até 30 s; irresolvido, o diário fica."""
        started = self._now()
        code = "no_receipt"
        while True:
            try:
                receipt = await self._bridge.receipt(attempt.attempt_id)
            except lb.BridgeError as error:
                _note("send_unresolved", code=error.code, operation="receipt")
                return
            if receipt is not None and receipt.state is lb.ReceiptState.CONFIRMED:
                await self._settle(
                    attempt,
                    lc.ConfirmedReceipt(
                        receipt.message_ids, receipt.updated_at, intent_hash
                    ),
                )
                return
            if (
                receipt is not None
                and receipt.state is lb.ReceiptState.DELIVERY_UNKNOWN
            ):
                await self._settle_unknown(
                    attempt, self._unknown_reason(receipt.message_ids)
                )
                return
            if receipt is not None:
                code = "in_progress"
            if self._now() - started >= RECEIPT_WAIT:
                _note("send_unresolved", code=code, operation="receipt")
                return
            await self._sleep(RECEIPT_POLL_S)

    # ------------------------------------------------------------ confirmReceipt e diário

    async def _settle_unknown(
        self, attempt: lc.AttemptRef, reason: lc.DeliveryUnknownReason
    ) -> None:
        await self._settle(attempt, lc.DeliveryUnknownReceipt(reason))

    async def _confirm_unknown(
        self, attempt: lc.AttemptRef, reason: lc.DeliveryUnknownReason
    ) -> None:
        """Incerteza em melhor esforço (sem entrada no diário para apagar): a falha é registrada, não escondida."""
        try:
            await self._repeat(
                lambda: self._client.confirm_receipt(
                    self._worker(), attempt, lc.DeliveryUnknownReceipt(reason)
                )
            )
        except lc.LicencasError as error:
            _note(
                "confirm_failed",
                code=error.code,
                operation="confirmReceipt",
                status=error.status,
            )

    async def _settle(
        self,
        attempt: lc.AttemptRef,
        receipt: lc.ConfirmedReceipt | lc.DeliveryUnknownReceipt,
    ) -> _Settled:
        """``confirm_receipt`` e a tabela B4.7 sobre a entrada do diário."""
        try:
            await self._repeat(
                lambda: self._client.confirm_receipt(self._worker(), attempt, receipt)
            )
        except lc.LicencasRejectedError as error:
            if error.status == 404:
                return self._drop(attempt, "not_found")
            if error.status == 409 and error.code in _CONFIRM_DROPS:
                return self._drop(attempt, error.code)
            if error.status == 409 and error.code == "epoch_stale":
                return self._mark(attempt)
            _note(
                "confirm_failed",
                code=error.code,
                operation="confirmReceipt",
                status=error.status,
            )
            return _Settled.KEPT
        except lc.LicencasError as error:
            _note(
                "confirm_failed",
                code=error.code,
                operation="confirmReceipt",
                status=error.status,
            )
            return _Settled.KEPT
        return self._clear(attempt)

    def _drop(self, attempt: lc.AttemptRef, code: str) -> _Settled:
        _note("entry_cleared_alert", code=code, operation="confirmReceipt")
        return self._clear(attempt)

    def _clear(self, attempt: lc.AttemptRef) -> _Settled:
        try:
            self._journal.clear_attempt(attempt.attempt_id)
        except lj.JournalError as error:
            _note("journal_failed", code=error.reason, operation="clear")
            return _Settled.KEPT
        return _Settled.CLEARED

    def _mark(self, attempt: lc.AttemptRef) -> _Settled:
        _note("needs_reconcile", code="epoch_stale", operation="confirmReceipt")
        try:
            self._journal.mark_needs_reconcile(attempt.attempt_id)
        except lj.JournalError as error:
            _note("journal_failed", code=error.reason, operation="mark")
            return _Settled.KEPT
        return _Settled.NEEDS_RECONCILE

    # ------------------------------------------------------------ reconciliação

    async def reconcile(self) -> ReconcileResult:
        """Entradas ``pending`` do diário contra o recibo do A1. Nunca envia; não depende da janela."""
        settled = 0
        status: ReconcileStatus | None = None
        for entry in (
            self._journal.pending_attempts()
        ):  # diário ilegível levanta; nunca vira "vazio"
            try:
                found = await self._bridge.receipt(entry.attempt_id)
            except lb.BridgeError as error:
                _note("reconcile_bridge", code=error.code, operation="receipt")
                status = ReconcileStatus.BRIDGE_UNAVAILABLE
                break
            outcome = self._reconciled(entry, found)
            if outcome is None:  # in_progress: espera a próxima passada
                continue
            attempt = lc.AttemptRef(entry.job_id, entry.attempt_id, entry.fence)
            if await self._settle(attempt, outcome) is _Settled.CLEARED:
                settled += 1
        remaining = len(self._journal.pending_attempts())
        manual = len(self._journal.reconcile_attempts())
        if status is None:
            status = ReconcileStatus.PENDING if remaining else ReconcileStatus.COMPLETE
        if settled or remaining or manual:
            _note(
                "reconcile_done", code=status.value, count=settled, level=logging.INFO
            )
        return ReconcileResult(status, settled, remaining, manual)

    def _reconciled(
        self, entry: lj.DeliveryAttempt, found: lb.SendReceipt | None
    ) -> lc.ConfirmedReceipt | lc.DeliveryUnknownReceipt | None:
        if found is None:
            return lc.DeliveryUnknownReceipt(lc.DeliveryUnknownReason.GATEWAY_RESTART)
        if found.state is lb.ReceiptState.CONFIRMED:
            return lc.ConfirmedReceipt(
                found.message_ids, found.updated_at, entry.intent_hash
            )
        if found.state is lb.ReceiptState.DELIVERY_UNKNOWN:
            if found.message_ids:
                return lc.DeliveryUnknownReceipt(lc.DeliveryUnknownReason.PARTIAL_SEND)
            return lc.DeliveryUnknownReceipt(lc.DeliveryUnknownReason.GATEWAY_RESTART)
        return None
