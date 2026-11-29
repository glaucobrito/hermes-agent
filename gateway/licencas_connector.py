"""Ciclo do conector de Licenças (unidade U9 do isolamento).

Requisito -> spec (docs/plans/licencas-connector-cycle-bdd.md; DELTA-ISOLAMENTO-2026-11-28 U9,
A2-CONSUMER-COMPLEMENTO §6 B4.2/B4.3/B4.13/B4.14, §7 B5.1/B5.2, §9 B7.2, §12.6 L01-L11/H01-H07):

* Uma passada, nesta ordem: saúde (H1-H3 sempre; H4/H6/H7 na partida, a cada 300 s e depois de qualquer
  falha) -> reconciliação -> entrada (``claim(limit=5)`` até vir vazio ou 10 chamadas) -> retomada (partida e
  a cada 60 s) -> cobrança (a cada 30 s, até 10 por passada). Parada conferida entre leases e entre cobranças.
* Saúde fecha o ciclo (``closed``) com um código por transição e uma linha de log só quando o estado ou o
  código muda. Fechado: nenhum claim, nenhuma chamada à fachada, nenhum envio e nada no grupo.
* Contrato com a U8: ``ReconcileStatus.BRIDGE_UNAVAILABLE`` impede cobrança nova nesta passada; a prova da
  conta (H5) e as sondas H4/H7 vêm de ``ScopeEvidence``, evidência explícita do dono do processo, sem valor
  padrão e sem inferência de ``account_bound``. Sem prova de conta a cobrança fica suspensa; a entrada segue.
* Recuo da fachada 5 s dobrando até 300 s com 0-20% de variação (``BLOCKED facade_*`` da U8); recuo da bridge
  2 s dobrando até 60 s. Exceção inesperada numa passada: só o nome do tipo vai ao log e a corrotina continua;
  ``CancelledError`` sempre sai e o diário é preservado pelas peças.
* Nenhum segredo, arquivo, ambiente, rede, modelo, listener ou tarefa próprios: o dono executa ``run`` e fecha
  cliente e bridge. O módulo nunca escreve no grupo. Logs só com evento, código fixo e contagem.

Reutiliza sem copiar: ``DurableBridge`` (U3), ``LicencasInbound`` (U7), ``LicencasDelivery`` e
``DeliveryEvidence`` (U8), ``LicencasJournal`` (U4).
"""

from __future__ import annotations

import asyncio
import enum
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Final, Protocol

from gateway import licencas_bridge as lb
from gateway import licencas_client as lc
from gateway import licencas_delivery as ld
from gateway import licencas_inbound as li
from gateway import licencas_journal as lj

logger = logging.getLogger(__name__)

BASE_INTERVAL_S: Final = 2.0
RESUME_INTERVAL: Final = timedelta(seconds=60)
CHARGE_INTERVAL: Final = timedelta(seconds=30)
WINDOW_SLEEP_CAP: Final = timedelta(seconds=300)
PROBE_INTERVAL: Final = timedelta(seconds=300)
PURGE_INTERVAL: Final = timedelta(hours=24)
FACADE_BACKOFF_S: Final = (5.0, 300.0)
BRIDGE_BACKOFF_S: Final = (2.0, 60.0)
JITTER_MAX: Final = 0.2
CLAIM_LIMIT: Final = 5
CLAIM_MAX_CALLS: Final = 10
CHARGES_PER_PASS: Final = 10
ONCE_WAIT_S: Final = 120.0
ONCE_ENVELOPE_S: Final = 60.0
ONCE_POLL_S: Final = 2.0
PROBE_ATTEMPT_ID: Final = "lic-probe-00000000"
_BACKOFF_MAX_EXPONENT: Final = 16
_UTC_MICROS_FORMAT: Final = "%Y-%m-%dT%H:%M:%S.%fZ"


def _loop_time() -> float:
    """Relógio monotônico do laço de eventos: prazos nunca dependem do relógio de parede."""
    return asyncio.get_running_loop().time()


class ConnectorState(enum.Enum):
    OPEN = "open"
    CLOSED = "closed"


class ScopeEvidence(Protocol):
    """Evidência trusted do dono do processo. Sem valor padrão: ausência = ciclo fechado ou cobrança suspensa."""

    async def legacy_route_disabled(self) -> bool:
        """H4: o grupo durável é o do piloto (rota legada recusada para ele)."""
        ...

    async def account_proven(self) -> bool:
        """H5: a conta é a provisionada, por fonte validada. ``account_bound`` do ``/health`` NÃO prova."""
        ...

    async def prefix_free(self) -> bool:
        """H7: o texto sai sem prefixo."""
        ...


@dataclass(frozen=True, slots=True)
class PassReport:
    """O que a passada fez, sem conteúdo. ``*_backoff_s`` é o recuo corrente (``None`` = sem falha em curso)."""

    state: ConnectorState
    close_code: str | None
    entered: int
    resumed: int
    charged: int
    reconcile: ld.ReconcileResult | None
    facade_backoff_s: float | None
    bridge_backoff_s: float | None


class OnceCode(enum.Enum):
    """Resultado técnico fechado de ``run_once`` (U10-ONE-SHOT-SPEC-v1 §4)."""

    REPLY_CONFIRMED = "reply_confirmed"
    NO_MESSAGE = "no_message"
    SETTLED_NO_CONFIRMED_REPLY = "settled_no_confirmed_reply"
    INCOMPLETE = "incomplete"
    INCOMPLETE_CONFIRMED_UNACKED = "incomplete_confirmed_unacked"
    INCOMPLETE_TIMEOUT = "incomplete_timeout"
    INTERRUPTED = "interrupted"
    FAILED = "failed"


@dataclass(frozen=True, slots=True)
class OnceReport:
    """Sem texto, token, caminho, telefone nem JID: só o código e o que foi selecionado/observado."""

    code: OnceCode
    selected: int
    settlement: li.Settlement | None
    receipt_state: lb.ReceiptState | None


@dataclass(slots=True)
class _Backoff:
    base: float
    cap: float
    jitter: Callable[[], float] | None
    failures: int = 0
    delay: float | None = None
    until: datetime | None = None

    def fail(self, now: datetime) -> None:
        self.failures += 1
        delay = min(
            self.base * 2 ** min(self.failures - 1, _BACKOFF_MAX_EXPONENT), self.cap
        )
        if self.jitter is not None:
            delay *= 1 + JITTER_MAX * self.jitter()
        self.delay = delay
        self.until = now + timedelta(seconds=delay)

    def reset(self) -> None:
        self.failures = 0
        self.delay = None
        self.until = None

    def active(self, now: datetime) -> bool:
        return self.until is not None and now < self.until


@dataclass(slots=True)
class _Entry:
    entered: int
    handled: frozenset[str]
    closed: bool


def _note(
    event: str, *, code: str, count: int = 0, level: int = logging.WARNING
) -> None:
    """Único ponto de log: evento, código fixo e contagem. Nada de conteúdo."""
    logger.log(
        level, "licencas_connector event=%s code=%s count=%d", event, code, count
    )


def _bridge_code(error: lb.BridgeError) -> str:
    if error.kind is lb.BridgeFailure.SCOPE:
        return "scope_drift"
    if error.kind in (lb.BridgeFailure.UNREACHABLE, lb.BridgeFailure.TRANSIENT):
        return "bridge_unreachable"
    if error.code == "durable_disabled":
        return "durable_degraded"
    return "contract_mismatch"


class LicencasConnector:
    """Ciclo único do conector para o grupo e a conta do ``config``."""

    def __init__(
        self,
        *,
        client: lc.LicencasClient,
        config: lc.LicencasClientConfig,
        bridge: lb.DurableBridge,
        journal: lj.LicencasJournal,
        evidence: ScopeEvidence,
        clock: Callable[[], datetime],
        jitter: Callable[[], float],
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        monotonic: Callable[[], float] = _loop_time,
    ) -> None:
        self._inbound = li.LicencasInbound(
            client=client,
            config=config,
            bridge=bridge,
            journal=journal,
            clock=clock,
            sleep=sleep,
        )
        # ``LicencasDelivery`` recusa cliente/bridge de outro grupo ou conta antes de qualquer entrega.
        self._delivery = ld.LicencasDelivery(
            client=client,
            config=config,
            bridge=bridge,
            journal=journal,
            clock=clock,
            sleep=sleep,
        )
        self._bridge = bridge
        self._journal = journal
        self._evidence = evidence
        self._clock = clock
        self._sleep = sleep
        self._monotonic = monotonic
        self._facade_backoff = _Backoff(*FACADE_BACKOFF_S, jitter)
        self._bridge_backoff = _Backoff(*BRIDGE_BACKOFF_S, None)
        self._state = ConnectorState.OPEN
        self._close_code: str | None = None
        self._probed_at: datetime | None = None
        self._next_resume_at: datetime | None = None
        self._next_charge_at: datetime | None = None
        self._next_purge_at: datetime | None = None
        self._last_blocked: str | None = None

    # ------------------------------------------------------------ tempo e estado

    def _now(self) -> datetime:
        now = self._clock()
        if now.tzinfo is None:
            raise ValueError("clock must return an aware datetime")
        return now

    def _close(self, code: str) -> None:
        if self._state is ConnectorState.OPEN or self._close_code != code:
            _note("closed", code=code)
        self._state = ConnectorState.CLOSED
        self._close_code = code
        self._probed_at = None
        self._bridge_backoff.fail(self._now())

    def _open(self) -> None:
        if self._state is ConnectorState.CLOSED:
            _note("opened", code=self._close_code or "none", level=logging.INFO)
        self._state = ConnectorState.OPEN
        self._close_code = None
        self._bridge_backoff.reset()

    def _report(
        self,
        *,
        entered: int = 0,
        resumed: int = 0,
        charged: int = 0,
        reconcile: ld.ReconcileResult | None = None,
    ) -> PassReport:
        return PassReport(
            self._state,
            self._close_code,
            entered,
            resumed,
            charged,
            reconcile,
            self._facade_backoff.delay,
            self._bridge_backoff.delay,
        )

    # ------------------------------------------------------------ saúde e sondas (B5.1)

    async def _read_health(self) -> lb.DurableHealth | None:
        """H1-H3. ``None`` = ciclo fechado com o código da primeira falha."""
        try:
            health = await self._bridge.health()
        except lb.BridgeError as error:
            self._close(_bridge_code(error))
            return None
        reason = health.blocking_reason
        if reason is not None:
            self._close(reason)
            return None
        return health

    async def _probe(self, name: str, answer: Awaitable[bool]) -> bool:
        """Evidência do dono: falso ou exceção = não provado. Só o nome do tipo vai ao log."""
        try:
            return await answer
        except Exception as error:
            _note("evidence_failed", code=f"{name}_{type(error).__name__}")
            return False

    async def _probes_pass(self, now: datetime) -> bool:
        """H4, H6, H7 na partida, a cada 300 s e depois de qualquer falha. ``False`` = fechou."""
        if self._probed_at is not None and now - self._probed_at < PROBE_INTERVAL:
            return True
        if not await self._probe("h4", self._evidence.legacy_route_disabled()):
            self._close("scope_group")
            return False
        try:
            found = await self._bridge.receipt(PROBE_ATTEMPT_ID)
        except lb.BridgeError as error:
            self._close(_bridge_code(error))
            return False
        if found is not None:
            self._close("contract_mismatch")
            return False
        if not await self._probe("h7", self._evidence.prefix_free()):
            self._close("prefix_mode")
            return False
        self._probed_at = now
        return True

    # ------------------------------------------------------------ passada

    async def run_pass(self, stop: asyncio.Event) -> PassReport:
        now = self._now()
        if self._bridge_backoff.active(now):
            return self._report()
        if await self._read_health() is None or not await self._probes_pass(now):
            return self._report()
        self._open()
        if self._facade_backoff.active(now):
            return self._report()
        await self._purge(now)
        reconcile = await self._delivery.reconcile()
        if stop.is_set():
            return self._report(reconcile=reconcile)
        entry = await self._entry(stop)
        if entry.closed or stop.is_set():
            return self._report(entered=entry.entered, reconcile=reconcile)
        resumed = await self._resume(stop, entry.handled)
        if stop.is_set():
            return self._report(
                entered=entry.entered, resumed=resumed, reconcile=reconcile
            )
        charged = await self._charge(stop, reconcile)
        return self._report(
            entered=entry.entered, resumed=resumed, charged=charged, reconcile=reconcile
        )

    async def _purge(self, now: datetime) -> None:
        if self._next_purge_at is not None and now < self._next_purge_at:
            return
        removed = self._journal.purge(now=now)
        self._next_purge_at = now + PURGE_INTERVAL
        if removed:
            _note("purged", code="tombstones", count=removed, level=logging.INFO)

    async def _entry(self, stop: asyncio.Event) -> _Entry:
        entered = 0
        handled: set[str] = set()
        for _ in range(CLAIM_MAX_CALLS):
            if stop.is_set():
                break
            try:
                leases = await self._bridge.claim(limit=CLAIM_LIMIT)
            except lb.BridgeError as error:
                self._close(_bridge_code(error))
                return _Entry(entered, frozenset(handled), True)
            if not leases:
                break
            transient = False
            for lease in leases:
                if stop.is_set():
                    return _Entry(entered, frozenset(handled), False)
                settlement = await self._inbound.process_lease(lease)
                entered += 1
                handled.add(lease.envelope_id)
                if settlement is li.Settlement.CLOSE_INTEGRATION:
                    self._close("scope_drift")
                    return _Entry(entered, frozenset(handled), True)
                transient = transient or settlement is li.Settlement.TRANSIENT
            if transient:
                break
        return _Entry(entered, frozenset(handled), False)

    async def _resume(self, stop: asyncio.Event, handled: frozenset[str]) -> int:
        now = self._now()
        if self._next_resume_at is not None and now < self._next_resume_at:
            return 0
        self._next_resume_at = now + RESUME_INTERVAL
        return await self._inbound.resume_captured(skip=handled, stop=stop)

    async def _charge(self, stop: asyncio.Event, reconcile: ld.ReconcileResult) -> int:
        if reconcile.status is ld.ReconcileStatus.BRIDGE_UNAVAILABLE:
            return 0
        if self._next_charge_at is not None and self._now() < self._next_charge_at:
            return 0
        charged = 0
        for _ in range(CHARGES_PER_PASS):
            if stop.is_set():
                break
            health = await self._read_health()
            if health is None:
                break
            read_at = self._now()
            proven = await self._probe("h5", self._evidence.account_proven())
            result = await self._delivery.deliver_one(
                evidence=ld.DeliveryEvidence(proven, health, read_at)
            )
            if result.step is ld.DeliveryStep.HANDLED:
                charged += 1
                self._facade_backoff.reset()
                self._last_blocked = None
                continue
            self._settle_charge(result)
            break
        return charged

    def _settle_charge(self, result: ld.DeliveryResult) -> None:
        now = self._now()
        self._next_charge_at = now + CHARGE_INTERVAL
        if result.step is ld.DeliveryStep.BLOCKED:
            reason = result.reason or "unspecified"
            if reason.startswith("facade_"):
                self._facade_backoff.fail(now)
            if reason != self._last_blocked:
                _note("charge_blocked", code=reason)
            self._last_blocked = reason
            return
        self._last_blocked = None
        self._facade_backoff.reset()
        if (
            result.step is ld.DeliveryStep.WINDOW_CLOSED
            and result.next_window_at is not None
        ):
            opens = datetime.strptime(
                result.next_window_at, _UTC_MICROS_FORMAT
            ).replace(tzinfo=UTC)
            self._next_charge_at = min(opens, now + WINDOW_SLEEP_CAP)

    # ------------------------------------------------------------ uma interação (--once)

    async def run_once(self, stop: asyncio.Event) -> OnceReport:
        """No máximo UM lease: saúde -> ``claim(limit=1)`` -> ``process_lease`` -> recibo da SUA resposta.

        Nada de passada de rotina, purge, reconciliação, retomada nem cobrança; nunca um segundo claim depois da seleção.
        """
        deadline = self._monotonic() + ONCE_WAIT_S
        while True:
            if stop.is_set():
                return OnceReport(OnceCode.INTERRUPTED, 0, None, None)
            remaining = deadline - self._monotonic()
            if remaining <= 0:
                return OnceReport(OnceCode.NO_MESSAGE, 0, None, None)
            try:
                async with asyncio.timeout(remaining):
                    if await self._read_health() is None or not await self._probes_pass(
                        self._now()
                    ):
                        return OnceReport(OnceCode.FAILED, 0, None, None)
            except TimeoutError:
                return OnceReport(OnceCode.NO_MESSAGE, 0, None, None)
            try:
                async with asyncio.timeout(max(deadline - self._monotonic(), 0.001)):
                    leases = await self._bridge.claim(limit=1)
            except (lb.BridgeError, TimeoutError) as error:
                if isinstance(error, lb.BridgeError):
                    self._close(_bridge_code(error))
                return OnceReport(OnceCode.FAILED, 0, None, None)
            if len(leases) > 1:
                return OnceReport(OnceCode.FAILED, 0, None, None)
            if leases:
                return await self._once_envelope(leases[0], stop)
            await self._pause(
                stop, min(ONCE_POLL_S, max(deadline - self._monotonic(), 0.0))
            )

    async def _once_envelope(self, lease: lb.A1Lease, stop: asyncio.Event) -> OnceReport:
        settlement: li.Settlement | None = None
        try:
            async with asyncio.timeout(ONCE_ENVELOPE_S):
                settlement = await self._inbound.process_lease(lease)
                if settlement is li.Settlement.CLOSE_INTEGRATION:
                    self._close("scope_drift")
                    return OnceReport(OnceCode.FAILED, 1, settlement, None)
                return await self._once_receipt(lease, settlement, stop)
        except TimeoutError:
            return OnceReport(OnceCode.INCOMPLETE_TIMEOUT, 1, settlement, None)

    async def _once_receipt(
        self, lease: lb.A1Lease, settlement: li.Settlement, stop: asyncio.Event
    ) -> OnceReport:
        """Só leitura do recibo da tentativa desta mensagem; ``IN_PROGRESS`` é a única espera."""
        attempt = li.REPLY_ATTEMPT_PREFIX + lease.envelope_id
        settled = settlement is li.Settlement.SETTLED
        while True:
            try:
                receipt = await self._bridge.receipt(attempt)
            except lb.BridgeError:
                return OnceReport(OnceCode.INCOMPLETE, 1, settlement, None)
            state = None if receipt is None else receipt.state
            if state is lb.ReceiptState.IN_PROGRESS:
                if stop.is_set():
                    return OnceReport(OnceCode.INCOMPLETE, 1, settlement, state)
                await self._pause(stop, ONCE_POLL_S)
                continue
            if state is lb.ReceiptState.CONFIRMED:
                code = (
                    OnceCode.REPLY_CONFIRMED
                    if settled
                    else OnceCode.INCOMPLETE_CONFIRMED_UNACKED
                )
            elif state is None and settled:
                code = OnceCode.SETTLED_NO_CONFIRMED_REPLY
            else:
                code = OnceCode.INCOMPLETE
            return OnceReport(code, 1, settlement, state)

    # ------------------------------------------------------------ laço

    async def run(self, stop: asyncio.Event) -> None:
        """Passadas até ``stop``. Erro de passada recua e segue; só ``CancelledError`` interrompe."""
        while not stop.is_set():
            try:
                await self.run_pass(stop)
            except Exception as error:
                _note("pass_failed", code=type(error).__name__)
                self._bridge_backoff.fail(self._now())
            if stop.is_set():
                break
            await self._pause(stop, BASE_INTERVAL_S)

    async def _pause(self, stop: asyncio.Event, seconds: float) -> None:
        sleeper = asyncio.ensure_future(self._sleep(seconds))
        stopper = asyncio.ensure_future(stop.wait())
        try:
            await asyncio.wait({sleeper, stopper}, return_when=asyncio.FIRST_COMPLETED)
            if sleeper.done():
                sleeper.result()
        finally:
            sleeper.cancel()
            stopper.cancel()
            await asyncio.gather(sleeper, stopper, return_exceptions=True)
