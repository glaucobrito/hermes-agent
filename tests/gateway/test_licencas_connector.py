"""Ciclo do conector de Licenças (U9): pipeline completo com peças reais.

``LicencasClient`` real sobre ``httpx.MockTransport`` (fronteira HTTP da fachada), ``DurableBridge`` real contra o servidor
HTTP loopback sintético da U3 (``FakeA1``), ``LicencasJournal`` real em ``tmp_path`` (fsync real), ``LicencasInbound`` e
``LicencasDelivery`` reais. Os únicos dublês são o relógio/``sleep`` injetados, a fachada/A1 sintéticos e a ``ScopeEvidence``
(a evidência trusted que o dono do processo injeta: H4/H5/H7 não têm rota na ``DurableBridge``). Tudo sintético: sem rede de
negócio, sem segredo, sem perfil Hermes, sem modelo, sem mensagem real.

Requisito -> teste: docs/plans/licencas-connector-cycle-bdd.md (A2-CONSUMER-COMPLEMENTO B4.2/B4.3/B4.13/B5/§12.6 L01-L11/H01-H07).
"""

from __future__ import annotations

import ast
import asyncio
import dataclasses
import inspect
import json
import logging
import re
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TypeVar

import httpx
import pytest

import gateway.licencas_bridge as lb
import gateway.licencas_client as lc
import gateway.licencas_connector as lcn
import gateway.licencas_delivery as ld
import gateway.licencas_inbound as li
import gateway.licencas_journal as lj
from tests.gateway.test_licencas_bridge import (
    GOOD_STATS,
    GROUP,
    INSTANCE,
    FakeA1,
    Req,
    Resp,
    make_config,
    make_lease,
)
from tests.gateway.test_licencas_delivery import (
    ATT,
    FENCE,
    INTENT_HASH,
    JOB,
    TEXT,
    TOKEN,
    make_claim,
    stamp,
)
from tests.gateway.test_licencas_delivery import Facade as ChargeFacade
from tests.gateway.test_licencas_inbound import OTHER_GROUP, Clock, env_dict, fail
from tests.gateway.test_licencas_inbound import Facade as EntryFacade

REPO = Path(__file__).resolve().parents[2]
MODULE = REPO / "gateway" / "licencas_connector.py"
LOGGER = "gateway.licencas_connector"
T = TypeVar("T")

CHARGE_OPS = {"claimDue", "prepareIntent", "confirmReceipt"}
SENTINEL = "SENTINELA-SEGREDO"
PROBE_ATTEMPT = "lic-probe-00000000"
SATURDAY = datetime(2026, 11, 28, 14, 0, 0, tzinfo=UTC)


class Evidence:
    """``ScopeEvidence`` trusted injetada pelo dono: respostas fixas e contagem de pedidos."""

    def __init__(self) -> None:
        self.legacy_disabled = True
        self.proven = True
        self.prefix_ok = True
        self.raises: dict[str, Exception] = {}
        self.calls = {"legacy_route_disabled": 0, "account_proven": 0, "prefix_free": 0}

    async def _answer(self, name: str, value: bool) -> bool:
        self.calls[name] += 1
        if name in self.raises:
            raise self.raises[name]
        return value

    async def legacy_route_disabled(self) -> bool:
        return await self._answer("legacy_route_disabled", self.legacy_disabled)

    async def account_proven(self) -> bool:
        return await self._answer("account_proven", self.proven)

    async def prefix_free(self) -> bool:
        return await self._answer("prefix_free", self.prefix_ok)


class Router:
    """Fachada única para o cliente: entrada (U7) e cobrança (U8) em dois roteiros sintéticos."""

    def __init__(self, entry: EntryFacade, charge: ChargeFacade) -> None:
        self.entry = entry
        self.charge = charge

    async def handler(self, request: httpx.Request) -> httpx.Response:
        operation = json.loads(request.content)["operation"]
        target = self.charge if operation in CHARGE_OPS else self.entry
        return await target.handler(request)

    def calls(self) -> list[str]:
        return [c["operation"] for c in (*self.entry.calls, *self.charge.calls)]


class World:
    """Tudo real, ligado por dois dublês de HTTP e um relógio. Um laço de eventos por mundo."""

    def __init__(self, tmp_path: Path, *, jitter: float = 0.0) -> None:
        self.log: list[str] = []
        self.sleeps: list[float] = []
        self.acks: list[dict] = []
        self.ack_hook: Callable[[dict], None] | None = None
        self.scripts: dict[str, list] = {}
        self.clock = Clock()
        self.entry = EntryFacade(self.log, self.clock)
        self.charge = ChargeFacade(self.log, self.clock, 5.0)
        self.charge.queue.clear()
        self.router = Router(self.entry, self.charge)
        self.a1 = FakeA1()
        self.evidence = Evidence()
        self.jitter = jitter
        self.runner = asyncio.Runner()
        self.root = tmp_path / "state"
        self.root.mkdir()
        self.root.chmod(0o700)
        for label in ("health", "chat", "claim", "ack", "send", "receipt"):
            self.a1.overrides[label] = self._route(label)
        self.cfg = make_config(self.a1.port)
        self.journal = lj.LicencasJournal(self.root)
        self.runner.run(self._build())

    async def _build(self) -> None:
        self.client = lc.LicencasClient(
            self.cfg.client,
            transport=httpx.MockTransport(self.router.handler),
            clock=self.clock.epoch,
        )
        self.bridge = lb.DurableBridge(
            self.cfg,
            clock=self.clock.epoch,
            timeouts=lb.Timeouts(health=0.5, request=0.5, send=0.4, connect=0.5),
        )
        self.connector = self.make_connector()

    def make_connector(self, **changes: object) -> lcn.LicencasConnector:
        fields: dict[str, object] = {
            "client": self.client,
            "config": self.cfg.client,
            "bridge": self.bridge,
            "journal": self.journal,
            "evidence": self.evidence,
            "clock": self.clock,
            "jitter": lambda: self.jitter,
            "sleep": self._sleep,
        }
        fields.update(changes)
        return lcn.LicencasConnector(**fields)

    async def _sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.clock.advance(seconds)

    def _route(self, label: str) -> Callable[[Req], Resp]:
        original = getattr(self.a1, label)

        def handler(req: Req) -> Resp:
            self.log.append(f"bridge:{label}")
            queue = self.scripts.get(label)
            if queue:
                item = queue.pop(0)
                result = item(req) if callable(item) else item
                if result is not None:
                    return result
            if label == "ack":
                data = json.loads(req.body)
                self.acks.append(data)
                if self.ack_hook is not None:
                    self.ack_hook(data)
                return Resp(
                    200, {"status": "acked", "envelope_id": data["envelope_id"]}
                )
            return original(req)

        return handler

    def bridge_on(
        self, label: str, *items: Resp | Callable[[Req], Resp | None] | None
    ) -> None:
        self.scripts.setdefault(label, []).extend(items)

    def run(self, coro: Awaitable[T]) -> T:
        async def main() -> T:
            return await coro

        return self.runner.run(main())

    def cycle(self, stop: asyncio.Event | None = None) -> lcn.PassReport:
        return self.run(self.connector.run_pass(stop or asyncio.Event()))

    def reset(self) -> None:
        self.log.clear()
        self.a1.requests.clear()
        self.entry.calls.clear()
        self.charge.calls.clear()
        self.acks.clear()
        self.sleeps.clear()

    def lease(self, index: int = 0, **changes: object) -> dict[str, object]:
        return make_lease(env_dict(message_id=f"3EB0CYCLE{index:08d}", **changes))

    def a1_labels(self) -> list[str]:
        return [FakeA1.label(r) for r in self.a1.requests]

    def count(self, operation: str) -> int:
        return self.router.calls().count(operation)

    def seed(self) -> None:
        """Entrada que um processo anterior deixou no diário, com recibo confirmado no A1."""
        now = self.clock.now
        self.journal.record_attempt(
            lj.DeliveryAttempt(
                job_id=JOB,
                attempt_id=ATT,
                fence=FENCE,
                intent_hash=INTENT_HASH,
                send_before=stamp(now + timedelta(seconds=5)),
                prepared_at=stamp(now),
                state="pending",
            )
        )
        self.a1.ledger[ATT] = {
            "request_sha256": "x",
            "state": "confirmed",
            "ids": ["3EB0SEEDED0001"],
        }

    def close(self) -> None:
        self.runner.run(self._aclose())
        self.runner.close()
        self.a1.close()

    async def _aclose(self) -> None:
        await self.bridge.aclose()
        await self.client.aclose()


@pytest.fixture
def world(tmp_path: Path):
    created = World(tmp_path)
    yield created
    created.close()


def closed_lines(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        r.getMessage()
        for r in caplog.records
        if r.name == LOGGER and "event=closed" in r.getMessage()
    ]


# ---------------------------------------------------------------- L09 ordem


def test_l09_pass_order_is_health_reconcile_entry_resume_charge(world: World) -> None:
    world.seed()
    world.a1.leases.append(world.lease())
    world.charge.queue.append(make_claim(world.clock))
    world.reset()
    report = world.cycle()
    first: dict[str, int] = {}
    for index, tag in enumerate(world.log):
        first.setdefault(tag, index)
    order = [
        "bridge:health",
        "bridge:receipt",
        "bridge:claim",
        "facade:listCaptured",
        "facade:claimDue",
    ]
    assert all(tag in first for tag in order), world.log
    assert [first[tag] for tag in order] == sorted(first[tag] for tag in order)
    assert first["facade:confirmReceipt"] > first["bridge:receipt"]
    assert (
        report.state is lcn.ConnectorState.OPEN
        and report.entered == 1
        and report.charged == 1
    )
    assert world.journal.pending_attempts() == ()


def test_end_to_end_one_charge_through_the_cycle_with_real_pieces(world: World) -> None:
    world.charge.queue.append(make_claim(world.clock))
    world.reset()
    report = world.cycle()
    tail = world.log[
        world.log.index("facade:claimDue") :
    ]  # antes dele só saúde, sonda H6 e retomada
    order = [
        t
        for t in tail
        if t
        in {
            "facade:claimDue",
            "facade:prepareIntent",
            "bridge:send",
            "bridge:receipt",
            "facade:confirmReceipt",
        }
    ]
    assert order == [
        "facade:claimDue",
        "facade:prepareIntent",
        "bridge:send",
        "bridge:receipt",
        "facade:confirmReceipt",
        "facade:claimDue",  # a passada segue até a fila vazia
    ]
    (sent,) = world.a1.sent
    assert (
        sent["attempt_id"] == ATT
        and sent["message"] == TEXT
        and sent["replyTo"] is None
    )
    assert report.charged == 1 and world.journal.pending_attempts() == ()


# ---------------------------------------------------------------- H1-H3, H6: saúde fecha


def other_status(_req: Req) -> Resp:
    return Resp(
        200,
        {
            "status": "disconnected",
            "queueLength": 0,
            "uptime": 1.0,
            "durable": dict(GOOD_STATS),
        },
    )


HEALTH_FAILURES = [
    ("quarantined", {"quarantined": True}, "quarantined"),
    ("degraded", {"degraded": True}, "durable_degraded"),
    ("closed_flag", {"closed": True}, "durable_degraded"),
    ("mismatch", {"account_mismatch": True}, "account_mismatch"),
    ("unbound", {"account_bound": False}, "account_unbound"),
    ("two_groups", {"groups": 2}, "scope_count"),
]


@pytest.mark.parametrize(
    ("name", "stats", "code"), HEALTH_FAILURES, ids=[c[0] for c in HEALTH_FAILURES]
)
def test_h01_health_failures_close_with_their_code_and_touch_nothing(
    world: World, caplog: pytest.LogCaptureFixture, name: str, stats: dict, code: str
) -> None:
    caplog.set_level(logging.INFO, logger=LOGGER)
    world.a1.stats.update(stats)
    world.a1.leases.append(world.lease())
    world.charge.queue.append(make_claim(world.clock))
    world.reset()
    report = world.cycle()
    assert (report.state, report.close_code) == (lcn.ConnectorState.CLOSED, code)
    assert world.a1_labels() == ["health"] and world.router.calls() == []
    assert world.a1.sent == [] and world.acks == []
    world.clock.advance(
        2
    )  # o recuo da bridge (2 s) passou: a falha é a mesma, não há nova linha de log
    assert world.cycle().close_code == code
    assert len(closed_lines(caplog)) == 1


def test_h01_not_connected_unreachable_and_malformed_health_get_their_codes(
    world: World,
) -> None:
    world.bridge_on("health", other_status)
    assert world.cycle().close_code == "not_connected"
    world.clock.advance(2)
    world.bridge_on("health", Resp(503, {"error": "starting"}))
    assert world.cycle().close_code == "bridge_unreachable"
    world.clock.advance(60)
    world.bridge_on("health", Resp(200, {"status": "connected"}))
    assert world.cycle().close_code == "contract_mismatch"
    assert world.router.calls() == [] and set(world.a1_labels()) == {"health"}


def test_h01_durable_disabled_closes_as_durable_degraded(world: World) -> None:
    world.bridge_on(
        "health",
        Resp(
            200,
            {
                "status": "connected",
                "queueLength": 0,
                "uptime": 1.0,
                "durable": {"enabled": False},
            },
        ),
    )
    assert world.cycle().close_code == "durable_degraded"
    assert world.router.calls() == []


def test_h6_contract_probe_receipt_found_closes_as_contract_mismatch(
    world: World,
) -> None:
    world.a1.ledger[PROBE_ATTEMPT] = {
        "request_sha256": "x",
        "state": "confirmed",
        "ids": ["3EB0PROBE0001"],
    }
    report = world.cycle()
    assert report.close_code == "contract_mismatch"
    assert world.router.calls() == [] and "claim" not in world.a1_labels()


# ---------------------------------------------------------------- H4/H7/H5


def test_h02_h07_scope_and_prefix_probes_close_and_exceptions_fail_closed(
    world: World,
) -> None:
    world.evidence.legacy_disabled = False
    assert world.cycle().close_code == "scope_group"
    world.evidence.legacy_disabled = True
    world.clock.advance(2)
    world.evidence.prefix_ok = False
    assert world.cycle().close_code == "prefix_mode"
    world.evidence.prefix_ok = True
    world.clock.advance(4)
    world.evidence.raises["legacy_route_disabled"] = RuntimeError(SENTINEL)
    assert world.cycle().close_code == "scope_group"
    assert world.router.calls() == [] and "claim" not in world.a1_labels()


def test_h03_unproven_account_keeps_entry_and_blocks_charge_with_zero_claim(
    world: World,
) -> None:
    world.evidence.proven = False
    world.a1.leases.append(world.lease())
    world.charge.queue.append(make_claim(world.clock))
    world.reset()
    report = world.cycle()
    assert (
        report.state is lcn.ConnectorState.OPEN
        and report.entered == 1
        and report.charged == 0
    )
    assert len(world.acks) == 1  # a entrada funcionou
    assert (
        world.count("claimDue") == 0 and world.a1.sent
    )  # só a resposta à pessoa, nunca cobrança
    assert all(s["attempt_id"].startswith("lic-r1-") for s in world.a1.sent)


def test_h04_proven_account_charges_and_account_bound_alone_never_proves(
    world: World,
) -> None:
    assert world.a1.stats["account_bound"] is True
    world.evidence.proven = False
    world.charge.queue.append(make_claim(world.clock))
    world.reset()
    world.cycle()
    assert world.count("claimDue") == 0 and world.a1.sent == []
    world.evidence.proven = True
    world.clock.advance(30)
    report = world.cycle()
    assert (
        report.charged == 1 and world.count("claimDue") == 2
    )  # a cobrança e a consulta que achou a fila vazia
    assert [s["attempt_id"] for s in world.a1.sent] == [ATT]


def test_h05_probes_rerun_after_closed_and_every_300s(world: World) -> None:
    world.cycle()
    assert (
        world.evidence.calls["legacy_route_disabled"] == 1
        and world.a1_labels().count("receipt") == 1
    )
    world.clock.advance(2)
    world.cycle()
    assert world.evidence.calls["legacy_route_disabled"] == 1  # ainda dentro dos 300 s
    world.clock.advance(300)
    world.cycle()
    assert world.evidence.calls["legacy_route_disabled"] == 2
    world.a1.stats["quarantined"] = True
    world.clock.advance(2)
    assert world.cycle().close_code == "quarantined"
    world.a1.stats["quarantined"] = False
    world.clock.advance(2)
    world.cycle()
    assert (
        world.evidence.calls["legacy_route_disabled"] == 3
        and world.evidence.calls["prefix_free"] == 3
    )


def test_h06_closed_makes_no_claim_facade_or_send(world: World) -> None:
    world.a1.stats["quarantined"] = True
    world.a1.leases.append(world.lease())
    world.charge.queue.append(make_claim(world.clock))
    world.reset()
    for _ in range(3):
        world.cycle()
        world.clock.advance(70)
    assert (
        set(world.a1_labels()) == {"health"}
        and world.router.calls() == []
        and world.a1.sent == []
    )
    assert world.journal.pending_attempts() == ()


# ---------------------------------------------------------------- reconciliação (contrato U8 -> U9)


def test_reconcile_settles_before_entry_and_charge(world: World) -> None:
    world.seed()
    world.reset()
    report = world.cycle()
    assert report.reconcile is not None and report.reconcile.settled == 1
    assert world.journal.pending_attempts() == ()
    assert world.log.index("facade:confirmReceipt") < world.log.index("bridge:claim")


def test_reconcile_bridge_unavailable_blocks_new_charge_this_pass(world: World) -> None:
    world.seed()
    world.charge.queue.append(make_claim(world.clock))
    world.bridge_on("receipt", None, Resp(500, {"error": "boom"}))
    world.reset()
    report = world.cycle()
    assert (
        report.reconcile is not None
        and report.reconcile.status is ld.ReconcileStatus.BRIDGE_UNAVAILABLE
    )
    assert world.count("claimDue") == 0 and world.a1.sent == []
    assert len(world.journal.pending_attempts()) == 1  # a entrada permanece
    assert "claim" in world.a1_labels()  # a entrada de mensagens não depende do recibo


# ---------------------------------------------------------------- entrada, retomada, cobrança


def test_entry_claims_five_until_empty_or_ten_calls_in_returned_order(
    world: World,
) -> None:
    leases = [world.lease(index) for index in range(7)]
    world.a1.leases.extend(leases)
    world.reset()
    report = world.cycle()
    claims = [
        json.loads(r.body)["limit"]
        for r in world.a1.requests
        if FakeA1.label(r) == "claim"
    ]
    assert claims == [5, 5, 5]  # 5 + 2, e só a terceira chamada vazia encerra
    assert report.entered == 7
    assert [a["envelope_id"] for a in world.acks] == [
        lease["envelope_id"] for lease in leases
    ]
    world.reset()
    world.clock.advance(70)
    world.bridge_on(
        "claim",
        *[
            (lambda _req, n=n: Resp(200, {"leases": [world.lease(n)]}))
            for n in range(100, 112)
        ],
    )
    report = world.cycle()
    assert world.a1_labels().count("claim") == 10 and report.entered == 10


def test_entry_scope_drift_closes_without_ack(
    world: World, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger=LOGGER)
    world.a1.leases.append(world.lease(0, group=OTHER_GROUP))
    world.charge.queue.append(make_claim(world.clock))
    world.reset()
    report = world.cycle()
    assert (report.state, report.close_code) == (
        lcn.ConnectorState.CLOSED,
        "scope_drift",
    )
    assert (
        world.acks == [] and world.count("claimDue") == 0 and world.router.calls() == []
    )
    assert len(closed_lines(caplog)) == 1


class DriftBridge(lb.DurableBridge):
    """``DurableBridge`` real que, DEPOIS do ``claim`` real, devolve o envelope com o grupo trocado.

    A bridge real já recusa envelope de outro grupo dentro de ``claim``; este caminho prova que, se um lease
    divergente chegasse à U7, o ciclo ainda fecharia por ``Settlement.CLOSE_INTEGRATION``."""

    async def claim(self, *, limit: int) -> tuple[lb.A1Lease, ...]:
        leases = await super().claim(limit=limit)
        return tuple(
            dataclasses.replace(
                lease,
                envelope=dataclasses.replace(lease.envelope, group_jid=OTHER_GROUP),
            )
            for lease in leases
        )


def test_entry_inbound_close_integration_closes_the_cycle_without_ack(
    world: World,
) -> None:
    async def build() -> lb.DurableBridge:
        return DriftBridge(
            world.cfg,
            clock=world.clock.epoch,
            timeouts=lb.Timeouts(health=0.5, request=0.5, send=0.4, connect=0.5),
        )

    drift = world.run(build())
    try:
        connector = world.make_connector(bridge=drift)
        world.a1.leases.append(world.lease(0))
        world.charge.queue.append(make_claim(world.clock))
        world.reset()
        report = world.run(connector.run_pass(asyncio.Event()))
        assert (report.state, report.close_code) == (
            lcn.ConnectorState.CLOSED,
            "scope_drift",
        )
        assert report.entered == 1 and world.acks == []
        assert world.count("claimDue") == 0 and world.count("ingestEnvelope") == 0
    finally:
        world.run(drift.aclose())


def test_closed_cycle_inside_the_bridge_backoff_does_not_touch_the_bridge(
    world: World,
) -> None:
    world.a1.stats["quarantined"] = True
    world.cycle()
    world.reset()
    world.clock.advance(1)  # o recuo é de 2 s
    report = world.cycle()
    assert report.state is lcn.ConnectorState.CLOSED and world.a1.requests == []
    world.clock.advance(1)
    world.cycle()
    assert world.a1_labels() == ["health"]


def test_l11_stop_between_leases_and_between_charges(world: World) -> None:
    stop = asyncio.Event()
    for index in range(3):
        world.a1.leases.append(world.lease(index))
    world.ack_hook = lambda _data: stop.set()
    world.reset()
    report = world.cycle(stop)
    assert report.entered == 1 and len(world.acks) == 1
    # entre cobranças: o primeiro confirm pede a parada; a segunda cobrança não começa
    world2_stop = asyncio.Event()
    world.ack_hook = None
    for _ in range(3):
        world.charge.queue.append(make_claim(world.clock, attempt_id=ATT))
    world.charge.on(
        "confirmReceipt",
        lambda body: (world2_stop.set(), world.charge.default_confirm(body))[1],
    )
    world.clock.advance(70)
    world.reset()
    world.cycle(world2_stop)
    assert world.count("claimDue") == 1


def test_resume_runs_at_start_then_every_60s_skipping_handled(world: World) -> None:
    world.cycle()
    assert world.count("listCaptured") == 1
    world.clock.advance(2)
    world.cycle()
    assert world.count("listCaptured") == 1
    world.clock.advance(60)
    world.cycle()
    assert world.count("listCaptured") == 2


def test_charge_every_30s_and_window_closed_makes_zero_claim(world: World) -> None:
    world.cycle()
    assert world.count("claimDue") == 1
    world.clock.advance(2)
    world.cycle()
    assert world.count("claimDue") == 1
    world.clock.advance(30)
    world.cycle()
    assert world.count("claimDue") == 2
    world.clock.now = SATURDAY
    world.clock.advance(100)
    before = world.count("claimDue")
    world.cycle()
    assert world.count("claimDue") == before and world.a1.sent == []


@pytest.mark.parametrize(("window_in", "wait"), [(1000, 300), (100, 100)])
def test_bank_window_closed_sleeps_until_min_next_window_or_300(
    world: World, window_in: int, wait: int
) -> None:
    world.charge.next_window_at = stamp(world.clock.now + timedelta(seconds=window_in))
    world.cycle()
    assert world.count("claimDue") == 1
    world.clock.advance(wait - 2)
    world.cycle()
    assert world.count("claimDue") == 1
    world.clock.advance(3)
    world.cycle()
    assert world.count("claimDue") == 2


# ---------------------------------------------------------------- recuos


def test_l10_facade_backoff_doubles_to_300_blocks_claims_and_resets(
    world: World,
) -> None:
    world.charge.on("claimDue", *[fail(503, "unavailable")] * 8)
    delays = []
    for _ in range(8):
        report = world.cycle()
        assert report.facade_backoff_s is not None
        delays.append(report.facade_backoff_s)
        world.reset()
        world.clock.advance(1)  # dentro do recuo: nem claim no A1 nem fachada
        quiet = world.cycle()
        assert quiet.facade_backoff_s == report.facade_backoff_s
        assert "claim" not in world.a1_labels() and world.router.calls() == []
        world.clock.advance(report.facade_backoff_s + 30)
    assert delays == [5, 10, 20, 40, 80, 160, 300, 300]
    assert world.cycle().facade_backoff_s is None  # sucesso zera
    world.charge.on("claimDue", fail(503, "unavailable"))
    world.clock.advance(31)
    assert world.cycle().facade_backoff_s == 5


def test_l10_jitter_adds_up_to_twenty_percent(tmp_path: Path) -> None:
    created = World(tmp_path, jitter=0.5)
    try:
        created.charge.on("claimDue", fail(503, "unavailable"))
        assert created.cycle().facade_backoff_s == pytest.approx(5 * 1.1)
    finally:
        created.close()


def test_bridge_backoff_doubles_to_60(world: World) -> None:
    world.a1.stats["quarantined"] = True
    seen = []
    for _ in range(7):
        report = world.cycle()
        seen.append(report.bridge_backoff_s)
        world.clock.advance(report.bridge_backoff_s)
    assert seen == [2, 4, 8, 16, 32, 60, 60]
    world.a1.stats["quarantined"] = False
    assert world.cycle().bridge_backoff_s is None


def test_l08_unexpected_error_keeps_running_with_backoff_and_code_only_log(
    world: World, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger=LOGGER)
    stop = asyncio.Event()
    passes: list[int] = []

    async def sleep(seconds: float) -> None:
        passes.append(len(world.a1.requests))
        world.clock.advance(seconds)
        if len(passes) == 6:
            stop.set()

    connector = world.make_connector(sleep=sleep)
    bad = world.root / "attempts" / f"{ATT}.json"
    bad.write_text("{" + SENTINEL, encoding="utf-8")
    bad.chmod(0o600)
    world.run(connector.run(stop))
    assert len(passes) == 6  # a corrotina continuou depois do erro
    lines = [r.getMessage() for r in caplog.records if r.name == LOGGER]
    assert any(
        "event=pass_failed" in line and "code=JournalError" in line for line in lines
    )
    assert all(SENTINEL not in line for line in lines)
    bad.unlink()
    world.clock.advance(120)
    assert world.cycle().state is lcn.ConnectorState.OPEN


# ---------------------------------------------------------------- parada e cancelamento


def test_l05_stop_ends_idle_run_quickly(world: World) -> None:
    stop = asyncio.Event()
    stop.set()
    world.run(world.connector.run(stop))
    assert world.a1.requests == [] and world.sleeps == []
    running = asyncio.Event()
    waited: list[float] = []

    async def sleep(seconds: float) -> None:
        waited.append(seconds)
        running.set()
        await asyncio.Event().wait()

    connector = world.make_connector(sleep=sleep)

    async def main() -> None:
        task = asyncio.ensure_future(connector.run(stop2))
        await running.wait()
        stop2.set()
        await asyncio.wait_for(task, 1)

    stop2 = asyncio.Event()
    world.run(main())
    assert waited == [lcn.BASE_INTERVAL_S]


def test_cancel_propagates_and_preserves_the_journal(world: World) -> None:
    world.charge.queue.append(make_claim(world.clock))
    world.bridge_on("send", Resp(200, {}, delay=1.5))

    async def main() -> int:
        task = asyncio.ensure_future(world.connector.run_pass(asyncio.Event()))
        for _ in range(400):
            await asyncio.sleep(0.01)
            if "send" in world.a1_labels():
                break
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        return len(world.journal.pending_attempts())

    assert world.run(main()) == 1


def test_purge_at_start_and_daily(world: World) -> None:
    def tomb(char: str, age_days: int) -> str:
        envelope = char * 64
        world.journal.write_tombstone(
            envelope,
            lj.TombstoneReason.ACTOR_NOT_MEMBER,
            delivery_count=1,
            recorded_at=stamp(world.clock.now - timedelta(days=age_days)),
        )
        return envelope

    old = tomb("a", 50)
    fresh = tomb("b", 1)
    world.cycle()
    assert not world.journal.has_tombstone(old) and world.journal.has_tombstone(fresh)
    later = tomb("c", 50)
    world.clock.advance(3600)
    world.cycle()
    assert world.journal.has_tombstone(later)
    world.clock.advance(24 * 3600)
    world.cycle()
    assert not world.journal.has_tombstone(later)


# ---------------------------------------------------------------- construtor


def test_s_constructor_requires_explicit_evidence_clock_and_jitter() -> None:
    signature = inspect.signature(lcn.LicencasConnector.__init__)
    for name in (
        "client",
        "config",
        "bridge",
        "journal",
        "evidence",
        "clock",
        "jitter",
    ):
        parameter = signature.parameters[name]
        assert (
            parameter.kind is inspect.Parameter.KEYWORD_ONLY
            and parameter.default is inspect.Parameter.empty
        )
    assert signature.parameters["sleep"].default is asyncio.sleep


def test_s_constructor_refuses_a_scope_that_differs_from_the_config(
    world: World,
) -> None:
    other = dataclasses.replace(world.cfg.client, group_jid=OTHER_GROUP)
    with pytest.raises(ValueError):
        world.make_connector(config=other)
    assert world.a1.requests == [] and world.router.calls() == []


def test_s_naive_clock_is_refused(world: World) -> None:
    naive = world.make_connector(clock=lambda: datetime(2026, 11, 27, 14, 0, 0))
    with pytest.raises(ValueError):
        world.run(naive.run_pass(asyncio.Event()))
    assert world.a1.requests == [] and world.router.calls() == []


# ---------------------------------------------------------------- logs (D28) e estático


def test_d28_logs_carry_only_event_code_and_counts(
    world: World, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    world.evidence.raises["legacy_route_disabled"] = RuntimeError(SENTINEL)
    world.a1.leases.append(world.lease())
    world.cycle()
    world.evidence.raises.clear()
    world.a1.stats["quarantined"] = True
    world.clock.advance(5)
    world.cycle()
    world.a1.stats["quarantined"] = False
    world.clock.advance(70)
    world.charge.queue.append(make_claim(world.clock))
    world.cycle()
    lines = [r.getMessage() for r in caplog.records if r.name == LOGGER]
    assert lines
    for line in lines:
        assert re.fullmatch(
            r"licencas_connector event=\w+ code=[\w.]+ count=\d+", line
        ), line
    haystack = "\n".join(r.getMessage() for r in caplog.records)
    for secret in (SENTINEL, TOKEN, JOB, ATT, GROUP, INSTANCE, "5527990000", "3EB0"):
        assert secret not in haystack


def module_tree() -> ast.Module:
    return ast.parse(MODULE.read_text(encoding="utf-8"))


def test_s_module_has_no_ambient_io_environment_network_or_forbidden_routes() -> None:
    source = MODULE.read_text(encoding="utf-8")
    tree = module_tree()
    banned_calls = {
        "open",
        "print",
        "getattr",
        "setattr",
        "eval",
        "exec",
        "input",
        "__import__",
    }
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
            assert node.func.id not in banned_calls, node.func.id
        if isinstance(node, ast.Import):
            assert {a.name for a in node.names} <= {"asyncio", "enum", "logging"}
        if isinstance(node, ast.ImportFrom) and node.module != "__future__":
            assert node.module in {
                "collections.abc",
                "dataclasses",
                "datetime",
                "typing",
                "gateway",
            }, node.module
    for forbidden in (
        "/messages",
        "/send-media",
        "os.environ",
        "subprocess",
        "socket",
        "httpx",
        "requests",
        "TODO",
        "FIXME",
        "noqa",
        "type: ignore",
    ):
        assert forbidden not in source, forbidden
    assert ".send(" not in source  # o ciclo nunca fala no grupo


def test_s_nothing_from_the_pieces_is_redefined() -> None:
    names = {
        n.name
        for n in module_tree().body
        if isinstance(n, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef))
    }
    for forbidden in (
        "LicencasInbound",
        "LicencasDelivery",
        "DeliveryEvidence",
        "Settlement",
        "ReconcileResult",
        "DurableBridge",
    ):
        assert forbidden not in names
    assert {
        "LicencasConnector",
        "ScopeEvidence",
        "ConnectorState",
        "PassReport",
    } <= names


# ---------------------------------------------------------------- U10 --once (U10-ONE-SHOT-SPEC-v1)

FORBIDDEN_IN_ONCE = (
    (lcn.LicencasConnector, "run_pass"),
    (lcn.LicencasConnector, "_purge"),
    (lcn.LicencasConnector, "_resume"),
    (lcn.LicencasConnector, "_charge"),
    (lcn.LicencasConnector, "_entry"),
    (ld.LicencasDelivery, "reconcile"),
    (ld.LicencasDelivery, "deliver_one"),
    (li.LicencasInbound, "resume_captured"),
)
FORBIDDEN_OPS = {"listCaptured", "claimDue", "prepareIntent", "confirmReceipt"}


def forbid_routine(monkeypatch: pytest.MonkeyPatch) -> None:
    for owner, name in FORBIDDEN_IN_ONCE:

        async def refuse(*_args: object, _name: str = name, **_kw: object) -> None:
            raise AssertionError(f"{_name} must not run in once mode")

        monkeypatch.setattr(owner, name, refuse)


def mono_of(world: World) -> Callable[[], float]:
    return world.clock.epoch


def once(world: World, stop: asyncio.Event | None = None) -> lcn.OnceReport:
    connector = world.make_connector(monotonic=mono_of(world))
    return world.run(connector.run_once(stop or asyncio.Event()))


def claim_limits(world: World) -> list[object]:
    return [
        json.loads(r.body)["limit"]
        for r in world.a1.requests
        if FakeA1.label(r) == "claim"
    ]


def test_once_two_leases_selects_only_the_first_with_limit_one_and_confirms_reply(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    forbid_routine(monkeypatch)
    world.a1.leases.extend([world.lease(1), world.lease(2)])
    world.reset()
    report = once(world)
    assert report == lcn.OnceReport(
        lcn.OnceCode.REPLY_CONFIRMED,
        1,
        li.Settlement.SETTLED,
        lb.ReceiptState.CONFIRMED,
    )
    assert claim_limits(world) == [1]
    assert len(world.a1.leases) == 1  # B segue pendente, nunca reservada
    assert len(world.acks) == 1 and len(world.a1.sent) == 1
    (sent,) = world.a1.sent
    assert sent["attempt_id"].startswith("lic-r1-")
    assert not FORBIDDEN_OPS & set(world.router.calls())
    first: dict[str, int] = {}
    for index, tag in enumerate(world.log):
        first.setdefault(tag, index)
    assert (
        first["facade:ingestEnvelope"] < first["bridge:send"] < first["bridge:ack"]
    ), world.log


def test_once_empty_claims_wait_with_limit_one_and_health_before_each_claim(
    world: World,
) -> None:
    empty = Resp(200, {"leases": []})
    world.bridge_on("claim", empty, empty)
    world.a1.leases.append(world.lease())
    world.reset()
    report = once(world)
    assert report.code is lcn.OnceCode.REPLY_CONFIRMED and report.selected == 1
    assert claim_limits(world) == [1, 1, 1]
    assert world.sleeps == [lcn.ONCE_POLL_S, lcn.ONCE_POLL_S]
    assert world.a1_labels().count("health") == 3
    assert len(world.acks) == 1


def test_once_empty_inbox_ends_no_message_at_the_monotonic_deadline_touching_nothing(
    world: World,
) -> None:
    report = once(world)
    assert report == lcn.OnceReport(lcn.OnceCode.NO_MESSAGE, 0, None, None)
    assert sum(world.sleeps) == pytest.approx(lcn.ONCE_WAIT_S, abs=lcn.ONCE_POLL_S)
    assert world.router.calls() == [] and world.a1.sent == [] and world.acks == []


def test_once_deadline_ignores_the_utc_clock_going_backwards(world: World) -> None:
    ticks = {"mono": 0.0}

    async def sleep(seconds: float) -> None:
        ticks["mono"] += seconds
        world.clock.advance(-10_000)

    connector = world.make_connector(sleep=sleep, monotonic=lambda: ticks["mono"])
    report = world.run(connector.run_once(asyncio.Event()))
    assert report.code is lcn.OnceCode.NO_MESSAGE
    assert ticks["mono"] <= lcn.ONCE_WAIT_S + lcn.ONCE_POLL_S


def test_once_claim_failure_never_claims_again(world: World) -> None:
    world.bridge_on("claim", Resp(500, {"error": "boom"}))
    world.a1.leases.append(world.lease())
    world.reset()
    report = once(world)
    assert report.code is lcn.OnceCode.FAILED and report.selected == 0
    assert claim_limits(world) == [1] and len(world.a1.leases) == 1
    assert world.router.calls() == [] and world.acks == []


def test_once_two_leases_in_one_claim_response_fail_closed_without_processing(
    world: World,
) -> None:
    world.bridge_on("claim", Resp(200, {"leases": [world.lease(1), world.lease(2)]}))
    world.reset()
    report = once(world)
    assert report.code is lcn.OnceCode.FAILED and report.selected == 0
    assert world.router.calls() == [] and world.acks == [] and world.a1.sent == []


def test_once_unhealthy_bridge_or_probe_refusal_never_claims(world: World) -> None:
    world.a1.stats["quarantined"] = True
    world.a1.leases.append(world.lease())
    world.reset()
    assert once(world).code is lcn.OnceCode.FAILED
    assert set(world.a1_labels()) == {"health"} and world.router.calls() == []
    world.evidence.legacy_disabled = False
    world.a1.stats["quarantined"] = False
    world.clock.advance(120)
    world.reset()
    assert once(world).code is lcn.OnceCode.FAILED
    assert "claim" not in world.a1_labels() and world.router.calls() == []


def test_once_signal_before_selection_never_claims(world: World) -> None:
    stop = asyncio.Event()
    stop.set()
    world.a1.leases.append(world.lease())
    world.reset()
    report = once(world, stop)
    assert report == lcn.OnceReport(lcn.OnceCode.INTERRUPTED, 0, None, None)
    assert world.a1_labels() == [] and world.router.calls() == []


def test_once_silent_message_ends_at_once_without_any_extra_send_or_wait(
    world: World,
) -> None:
    world.a1.leases.append(
        make_lease(env_dict("zzz", quote=None, message_id="3EB0CYCLE00000099"))
    )
    world.a1.leases.append(world.lease(2))
    world.reset()
    report = once(world)
    assert report.selected == 1 and report.settlement is li.Settlement.SETTLED
    assert report.receipt_state is None
    assert report.code is lcn.OnceCode.SETTLED_NO_CONFIRMED_REPLY
    assert world.a1.sent == [] and len(world.a1.leases) == 1
    assert claim_limits(world) == [1]


class _Inbound:
    """Dublê estrito do inbound: devolve o settlement dado ou espera para sempre (timeout)."""

    def __init__(self, settlement: li.Settlement | None) -> None:
        self.settlement = settlement
        self.calls: list[str] = []
        self.cancelled = False

    async def process_lease(self, lease: lb.A1Lease) -> li.Settlement:
        self.calls.append(lease.envelope_id)
        if self.settlement is None:
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                self.cancelled = True
                raise
        return self.settlement


class _Bridge:
    """Bridge estrita: saúde e sondas reais; recibo da tentativa de resposta roteirizado."""

    def __init__(self, real: lb.DurableBridge, receipts: list[object]) -> None:
        self.real = real
        self.receipts = receipts
        self.asked: list[str] = []

    async def health(self) -> lb.DurableHealth:
        return await self.real.health()

    async def claim(self, *, limit: int) -> tuple[lb.A1Lease, ...]:
        return await self.real.claim(limit=limit)

    async def receipt(self, attempt_id: str):  # noqa: ANN201
        if not attempt_id.startswith("lic-r1-"):
            return await self.real.receipt(attempt_id)
        self.asked.append(attempt_id)
        item = self.receipts.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def receipt_in(world: World, state: lb.ReceiptState | None) -> object:
    if state is None:
        return None
    return lb.SendReceipt(
        state=state,
        message_ids=("3EB0X",),
        chunks_total=1,
        updated_at="2026-11-28T12:00:01.000Z",
    )


ONCE_TABLE = [
    ("confirmed_settled", li.Settlement.SETTLED, [lb.ReceiptState.CONFIRMED], "REPLY_CONFIRMED"),
    ("none_settled", li.Settlement.SETTLED, [None], "SETTLED_NO_CONFIRMED_REPLY"),
    ("none_transient", li.Settlement.TRANSIENT, [None], "INCOMPLETE"),
    ("unknown_settled", li.Settlement.SETTLED, [lb.ReceiptState.DELIVERY_UNKNOWN], "INCOMPLETE"),
    ("confirmed_transient", li.Settlement.TRANSIENT, [lb.ReceiptState.CONFIRMED], "INCOMPLETE_CONFIRMED_UNACKED"),
    ("in_progress_then_confirmed", li.Settlement.SETTLED, [lb.ReceiptState.IN_PROGRESS, lb.ReceiptState.IN_PROGRESS, lb.ReceiptState.CONFIRMED], "REPLY_CONFIRMED"),
    ("in_progress_then_unknown", li.Settlement.SETTLED, [lb.ReceiptState.IN_PROGRESS, lb.ReceiptState.DELIVERY_UNKNOWN], "INCOMPLETE"),
]


@pytest.mark.parametrize(
    ("settlement", "states", "code"),
    [c[1:] for c in ONCE_TABLE],
    ids=[c[0] for c in ONCE_TABLE],
)
def test_once_receipt_decision_table_never_reprocesses_resends_or_claims_again(
    world: World, settlement: li.Settlement, states: list, code: str
) -> None:
    world.a1.leases.extend([world.lease(1), world.lease(2)])
    inbound = _Inbound(settlement)
    bridge = _Bridge(world.bridge, [receipt_in(world, s) for s in states])
    connector = world.make_connector(monotonic=mono_of(world))
    connector._inbound = inbound  # noqa: SLF001 - dublê estrito do inbound
    connector._bridge = bridge  # noqa: SLF001
    world.reset()
    report = world.run(connector.run_once(asyncio.Event()))
    assert report.code is lcn.OnceCode[code] and report.selected == 1
    assert len(inbound.calls) == 1 and claim_limits(world) == [1]
    assert len(set(bridge.asked)) == 1 and not bridge.receipts
    assert world.a1.sent == [] and world.acks == [] and len(world.a1.leases) == 1


def test_once_receipt_exception_ends_incomplete_without_reprocessing(
    world: World,
) -> None:
    world.a1.leases.append(world.lease())
    inbound = _Inbound(li.Settlement.SETTLED)
    bridge = _Bridge(
        world.bridge, [lb.BridgeError(lb.BridgeFailure.TRANSIENT, "bridge_down")]
    )
    connector = world.make_connector(monotonic=mono_of(world))
    connector._inbound = inbound  # noqa: SLF001
    connector._bridge = bridge  # noqa: SLF001
    report = world.run(connector.run_once(asyncio.Event()))
    assert report.code is lcn.OnceCode.INCOMPLETE and len(inbound.calls) == 1


def test_once_close_integration_fails_without_receipt_or_second_claim(
    world: World,
) -> None:
    world.a1.leases.extend([world.lease(1), world.lease(2)])
    inbound = _Inbound(li.Settlement.CLOSE_INTEGRATION)
    bridge = _Bridge(world.bridge, [])
    connector = world.make_connector(monotonic=mono_of(world))
    connector._inbound = inbound  # noqa: SLF001
    connector._bridge = bridge  # noqa: SLF001
    report = world.run(connector.run_once(asyncio.Event()))
    assert report.code is lcn.OnceCode.FAILED and report.selected == 1
    assert bridge.asked == [] and claim_limits(world) == [1]


def test_once_envelope_timeout_cancels_and_awaits_without_retry(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(lcn, "ONCE_ENVELOPE_S", 0.05)
    world.a1.leases.extend([world.lease(1), world.lease(2)])
    inbound = _Inbound(None)
    bridge = _Bridge(world.bridge, [])
    connector = world.make_connector(monotonic=mono_of(world))
    connector._inbound = inbound  # noqa: SLF001
    connector._bridge = bridge  # noqa: SLF001
    report = world.run(connector.run_once(asyncio.Event()))
    assert report.code is lcn.OnceCode.INCOMPLETE_TIMEOUT and report.selected == 1
    assert inbound.cancelled and len(inbound.calls) == 1
    assert claim_limits(world) == [1] and len(world.a1.leases) == 1
    assert world.acks == [] and world.a1.sent == []


def test_once_in_progress_polling_stops_at_the_envelope_deadline(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(lcn, "ONCE_ENVELOPE_S", 0.2)
    world.a1.leases.append(world.lease())
    inbound = _Inbound(li.Settlement.SETTLED)
    bridge = _Bridge(
        world.bridge, [receipt_in(world, lb.ReceiptState.IN_PROGRESS)] * 10_000
    )

    async def real_sleep(_seconds: float) -> None:
        await asyncio.sleep(0.01)

    connector = world.make_connector(sleep=real_sleep, monotonic=mono_of(world))
    connector._inbound = inbound  # noqa: SLF001
    connector._bridge = bridge  # noqa: SLF001
    report = world.run(connector.run_once(asyncio.Event()))
    assert report.code is lcn.OnceCode.INCOMPLETE_TIMEOUT
    assert len(inbound.calls) == 1 and claim_limits(world) == [1]


def test_once_source_has_no_forbidden_calls_or_debug() -> None:
    source = MODULE.read_text(encoding="utf-8")
    start = source.index("async def run_once")
    block = source[start : source.index("# ----", start)]
    for forbidden in ("print(", "TODO", "FIXME", "breakpoint(", "datetime.now", "_ack("):
        assert forbidden not in block, forbidden
    for forbidden in ("run_pass", "resume_captured", "deliver_one", "reconcile", "claim_due", "limit=CLAIM_LIMIT"):
        assert forbidden not in block, forbidden
