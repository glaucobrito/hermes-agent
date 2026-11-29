"""Cobrança do grupo de Licenças (U8): pipeline completo com peças reais.

``LicencasClient`` real sobre ``httpx.MockTransport`` (fronteira HTTP da fachada), ``DurableBridge`` real
contra o servidor HTTP loopback sintético da U3 (``FakeA1``; a ``DurableBridge`` não aceita transporte
injetado, então a fronteira HTTP do A1 é o servidor), ``LicencasJournal`` real em ``tmp_path`` (fsync real;
só as falhas de FS pedidas usam o ponto ``_SYSCALLS`` do próprio diário). O único dublê de relógio é o
``Clock`` injetado e o ``sleep`` injetado, que só registra e avança o relógio. Tudo sintético: sem rede de
negócio, sem segredo real, sem perfil Hermes, sem modelo.

Requisito -> teste (docs/plans/licencas-connector-delivery-bdd.md; A2-CONSUMER-COMPLEMENTO B4.3/B4.7/B4.9-B4.13/§12.5):

  D01 ordem e corpos ........ test_d01_*          D15 prepare 409 stale ..... test_d15_*
  D02-D04 membership ........ test_d02_*..d04_*    D16 busy .................. test_d16_*
  D05 sem menção ............ test_d05_*          D17 prepare timeout ....... test_d17_*
  D06 janela local .......... test_d06_*          D18 confirm apaga+alerta .. test_d18_*
  D07 fila vazia ............ test_d07_*          D19 epoch_stale ........... test_d19_*
  D08 prazo ................. test_d08_*          D20 confirm timeout ....... test_d20_*
  D09 texto/token ........... test_d09_*          D21 propriedade ........... test_d21_*
  D10 unknown parcial ....... test_d10_*          D22-D26 reconcile/restart . test_d22_*..d26_*
  D11 erros de transporte ... test_d11_*          D27 conta não provada ..... test_d27_*
  D12 timeout + recibo ...... test_d12_*          D28 logs .................. test_d28_*
  D13 in_progress 30 s ...... test_d13_*          G*  gates (saúde/evidência/revalidação) ... test_g*_*
  B*  matriz B4.7 ........... test_b*_*           C*  cancelamento/crash ... test_c*_*
  S*  estático/contrato ..... test_s*_*           J*  falha de diário ....... test_j*_*
"""

from __future__ import annotations

import ast
import asyncio
import dataclasses
import inspect
import json
import logging
import random
import re
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TypeVar

import httpx
import pytest

import gateway.licencas_bridge as lb
import gateway.licencas_client as lc
import gateway.licencas_delivery as ld
import gateway.licencas_journal as lj
from tests.gateway.test_licencas_bridge import (
    ACTOR,
    GROUP,
    INSTANCE,
    LID_ACTOR,
    FakeA1,
    Req,
    Resp,
    make_config,
    receipt_body,
)
from tests.gateway.test_licencas_inbound import Clock, fail, ok

REPO = Path(__file__).resolve().parents[2]
MODULE = REPO / "gateway" / "licencas_delivery.py"
T = TypeVar("T")

T0 = datetime(2026, 11, 27, 14, 0, 0, tzinfo=UTC)  # sexta-feira, 11h00 em Brasília
JOB = "44444444-4444-4444-8444-444444444444"
ATT = "55555555-5555-4555-8555-555555555555"
FOLLOWUP = "22222222-2222-4222-8222-222222222222"
EVENT = "33333333-3333-4333-8333-333333333333"
FENCE = 7
TOKEN = "ab12" * 10
INTENT_HASH = "e" * 64
OWNER = "5527990000052@s.whatsapp.net"  # participante do FakeA1
OWNER_GONE = "5527990000099@s.whatsapp.net"  # fora da lista conclusiva
TEXT = f"Acompanhamento de licença — Alvará SENTINELA-TEXTO ✓  \nCódigo: {TOKEN}\n\n"
UNKNOWN_ID = "3EB0PARTIAL0001"
ACCEPTED_AT = "2026-11-28T12:00:01.000Z"  # ``updated_at`` do recibo sintético do A1
SENTINELS = (
    "SENTINELA",
    TOKEN,
    JOB,
    ATT,
    FOLLOWUP,
    ACTOR,
    OWNER,
    OWNER_GONE,
    LID_ACTOR,
    GROUP,
    INSTANCE,
    "5527990000052",
    INTENT_HASH,
    "3EB0SYNTH",
    UNKNOWN_ID,
    "lic-",
)
FACADE_OPS = {"claimDue", "prepareIntent", "confirmReceipt"}
A1_LABELS = {"chat", "send", "receipt"}


def stamp(moment: datetime) -> str:
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def make_claim(clock: Clock, **changes: object) -> dict[str, object]:
    claim: dict[str, object] = {
        "job_id": JOB,
        "attempt_id": ATT,
        "fence": FENCE,
        "lease_until": stamp(clock.now + timedelta(seconds=60)),
        "followup_id": FOLLOWUP,
        "revision": 4,
        "epoch": 3,
        "owner_jid": None,
    }
    claim.update(changes)
    return claim


class SlowJournal(lj.LicencasJournal):
    """Diário real (persistência e fsync reais) que, depois de gravar, deixa o relógio injetado andar."""

    def __init__(self, root: Path, clock: Clock, jump: float) -> None:
        super().__init__(root)
        self._clock = clock
        self._jump = jump

    def record_attempt(self, attempt: lj.DeliveryAttempt) -> None:
        super().record_attempt(attempt)
        self._clock.advance(self._jump)


class Facade:
    """Fachada sintética sobre ``httpx.MockTransport``: roteiro por operação, registro e padrões."""

    def __init__(self, log: list[str], clock: Clock, send_before_s: float) -> None:
        self.log = log
        self.clock = clock
        self.send_before_s = send_before_s
        self.calls: list[dict] = []
        self.scripts: dict[str, list] = {}
        self.queue: list[dict[str, object]] = [make_claim(clock)]
        self.next_window_at: str | None = None
        self.text = TEXT
        self.mention: str | None = None
        self.defaults: dict[str, Callable[[dict], httpx.Response]] = {
            "claimDue": self.default_claim,
            "prepareIntent": self.default_prepare,
            "confirmReceipt": self.default_confirm,
        }

    def on(self, operation: str, *replies: object) -> None:
        self.scripts.setdefault(operation, []).extend(replies)

    def ops(self, operation: str) -> list[dict]:
        return [call for call in self.calls if call["operation"] == operation]

    def receipts(self) -> list[dict]:
        return [call["payload"]["receipt"] for call in self.ops("confirmReceipt")]

    async def handler(self, request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        operation = body["operation"]
        self.calls.append(body)
        self.log.append(f"facade:{operation}")
        queue = self.scripts.get(operation)
        if queue:
            item = queue.pop(0)
            if isinstance(item, Exception):
                raise item
            if item != "default":
                result = item(body) if callable(item) else item
                if inspect.isawaitable(result):
                    result = await result
                return result
        return self.defaults[operation](body)

    def default_claim(self, _body: dict) -> httpx.Response:
        if self.queue:
            return ok({"claims": [self.queue.pop(0)]})
        if self.next_window_at is not None:
            return ok({"claims": [], "next_window_at": self.next_window_at})
        return ok({"claims": []})

    def default_prepare(self, body: dict) -> httpx.Response:
        payload = body["payload"]
        return ok({
            "attempt_id": payload["attempt_id"],
            "fence": payload["fence"],
            "lease_until": stamp(self.clock.now + timedelta(seconds=60)),
            "send_before": stamp(
                self.clock.now + timedelta(seconds=self.send_before_s)
            ),
            "intent_hash": INTENT_HASH,
            "group_jid": GROUP,
            "mention_jid": self.mention,
            "text": self.text,
            "correlation_token": TOKEN,
        })

    def default_confirm(self, body: dict) -> httpx.Response:
        receipt = body["payload"]["receipt"]
        if receipt["state"] == "confirmed":
            return ok({
                "outcome": "confirmed",
                "state": "confirmed",
                "event_id": EVENT,
                "message_ids": receipt["message_ids"],
            })
        return ok({
            "outcome": "recorded_unknown",
            "state": "delivery_unknown",
            "event_id": EVENT,
            "message_ids": [],
        })


def confirm_reply(
    outcome: str = "already_confirmed",
) -> Callable[[dict], httpx.Response]:
    def reply(body: dict) -> httpx.Response:
        receipt = body["payload"]["receipt"]
        return ok({
            "outcome": outcome,
            "state": "confirmed",
            "event_id": EVENT,
            "message_ids": receipt["message_ids"],
        })

    return reply


class World:
    """Tudo real, ligado por dois dublês de HTTP e um relógio. Um laço de eventos por mundo."""

    def __init__(
        self, tmp_path: Path, *, persist_jump: float = 0.0, send_before_s: float = 5.0
    ) -> None:
        self.log: list[str] = []
        self.sleeps: list[float] = []
        self.pending_at_send: list[int] = []
        self.clock = Clock()
        self.persist_jump = persist_jump
        self.facade = Facade(self.log, self.clock, send_before_s)
        self.a1 = FakeA1()
        self.scripts: dict[str, list] = {}
        self.sticky: dict[str, Callable[[Req], Resp]] = {}
        self.runner = asyncio.Runner()
        self.root = tmp_path / "state"
        self.root.mkdir()
        self.root.chmod(0o700)
        for label in ("health", "chat", "claim", "ack", "send", "receipt"):
            self.a1.overrides[label] = self._route(label)
        self.connector = make_config(self.a1.port)
        self.runner.run(self._build())
        self.health = self.run(self.bridge.health())
        self.reset()

    async def _build(self) -> None:
        cfg = self.connector
        self.client = lc.LicencasClient(
            cfg.client,
            transport=httpx.MockTransport(self.facade.handler),
            clock=self.clock.epoch,
        )
        self.bridge = lb.DurableBridge(
            cfg,
            clock=self.clock.epoch,
            timeouts=lb.Timeouts(health=0.5, request=0.5, send=0.4, connect=0.5),
        )
        self.journal = SlowJournal(self.root, self.clock, self.persist_jump)
        self.delivery = ld.LicencasDelivery(
            client=self.client,
            config=cfg.client,
            bridge=self.bridge,
            journal=self.journal,
            clock=self.clock,
            sleep=self._sleep,
        )

    async def _sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.clock.advance(seconds)

    def _route(self, label: str) -> Callable[[Req], Resp]:
        original = getattr(self.a1, label)

        def handler(req: Req) -> Resp:
            self.log.append(f"bridge:{label}")
            if label == "send":
                self.pending_at_send.append(len(self.journal.pending_attempts()))
            queue = self.scripts.get(label)
            if queue:
                item = queue.pop(0)
                result = item(req) if callable(item) else item
                if result is not None:
                    return result
            elif label in self.sticky:
                return self.sticky[label](req)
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

    def reset(self) -> None:
        self.log.clear()
        self.a1.requests.clear()
        self.facade.calls.clear()
        self.sleeps.clear()
        self.pending_at_send.clear()

    def evidence(self, **changes: object) -> ld.DeliveryEvidence:
        fields: dict[str, object] = {
            "account_proven": True,
            "health": self.health,
            "health_read_at": self.clock.now,
        }
        fields.update(changes)
        return ld.DeliveryEvidence(**fields)

    def deliver(self, evidence: object | None = None) -> ld.DeliveryResult:
        return self.run(self.delivery.deliver_one(evidence=evidence or self.evidence()))

    def reconcile(self) -> ld.ReconcileResult:
        return self.run(self.delivery.reconcile())

    def restart(self) -> None:
        """Processo novo: diário, cliente, bridge e entrega novos sobre o MESMO diretório e a MESMA fachada."""
        self.runner.run(self._aclose())
        self.runner.run(self._build())
        self.reset()

    def seed(
        self, *, attempt_id: str = ATT, job_id: str = JOB, state: str = "pending"
    ) -> None:
        """Entrada que um processo anterior deixou no diário (gravação real e durável)."""
        now = self.clock.now
        self.journal.record_attempt(
            lj.DeliveryAttempt(
                job_id=job_id,
                attempt_id=attempt_id,
                fence=FENCE,
                intent_hash=INTENT_HASH,
                send_before=stamp(now + timedelta(seconds=5)),
                prepared_at=stamp(now),
                state="pending",
            )
        )
        if state == "needs_reconcile":
            self.journal.mark_needs_reconcile(attempt_id)

    def a1_ledger(self, state: str, ids: list[str]) -> None:
        self.a1.ledger[ATT] = {"request_sha256": "x", "state": state, "ids": ids}

    def sends(self) -> list[Req]:
        return [r for r in self.a1.requests if FakeA1.label(r) == "send"]

    def receipt_gets(self) -> int:
        return sum(1 for r in self.a1.requests if FakeA1.label(r) == "receipt")

    def pending(self) -> tuple[lj.DeliveryAttempt, ...]:
        return self.journal.pending_attempts()

    def close(self) -> None:
        self.runner.run(self._aclose())
        self.runner.close()
        self.a1.close()

    async def _aclose(self) -> None:
        await self.bridge.aclose()
        await self.client.aclose()

    def assert_only_allowed_traffic(self) -> None:
        """B4.13: só as três operações de cobrança e as rotas chat/send/receipt; envio sempre com tentativa,
        no máximo uma vez por tentativa, sem menção nem citação."""
        for call in self.facade.calls:
            assert call["operation"] in FACADE_OPS
        attempts = []
        for request in self.a1.requests:
            label = FakeA1.label(request)
            assert label in A1_LABELS, request.path
            if label == "send":
                body = json.loads(request.body)
                assert set(body) == {"chatId", "message", "attempt_id"}
                attempts.append(body["attempt_id"])
        assert len(attempts) == len(set(attempts))


@pytest.fixture
def world(tmp_path: Path):
    created = World(tmp_path)
    yield created
    created.close()


def operations(world: World) -> list[str]:
    return [call["operation"] for call in world.facade.calls]


def codes(caplog: pytest.LogCaptureFixture) -> list[tuple[str, str]]:
    found = []
    for record in caplog.records:
        message = record.getMessage()
        if message.startswith("licencas_delivery "):
            event = re.search(r"event=(\S+)", message)
            code = re.search(r"code=(\S+)", message)
            assert event is not None and code is not None
            found.append((event[1], code[1]))
    return found


def at(world: World, moment: datetime) -> None:
    world.clock.now = moment


# ------------------------------------------------------------------ D01-D05: caminho feliz


def test_d01_happy_path_orders_claim_prepare_journal_send_receipt_confirm_delete(
    world: World,
) -> None:
    result = world.deliver()

    assert result == ld.DeliveryResult(ld.DeliveryStep.HANDLED, None, None)
    assert world.log == [
        "facade:claimDue",
        "facade:prepareIntent",
        "bridge:send",
        "bridge:receipt",
        "facade:confirmReceipt",
    ]
    assert world.pending_at_send == [
        1
    ]  # a entrada já estava gravada em disco quando o /send chegou
    assert world.pending() == ()
    claim_call, prepare_call, confirm_call = world.facade.calls
    assert claim_call["payload"] == {"limit": 1, "lease_seconds": 60}
    assert prepare_call["payload"] == {
        "job_id": JOB,
        "attempt_id": ATT,
        "fence": FENCE,
        "owner_membership": None,
    }
    assert confirm_call["payload"] == {
        "job_id": JOB,
        "attempt_id": ATT,
        "fence": FENCE,
        "receipt": {
            "state": "confirmed",
            "message_ids": ["3EB0SYNTH000001"],
            "accepted_at": ACCEPTED_AT,
            "account_binding_hash": world.connector.client.account_binding_hash,
            "group_jid": GROUP,
            "intent_hash": INTENT_HASH,
        },
    }
    (send,) = world.sends()
    assert json.loads(send.body) == {
        "chatId": GROUP,
        "message": TEXT,
        "attempt_id": ATT,
    }
    # texto byte a byte (espaços finais, quebras, acento, símbolo) e UTF-8 cru no corpo
    assert json.loads(send.body)["message"].encode("utf-8") == TEXT.encode("utf-8")
    world.assert_only_allowed_traffic()


def test_d01_the_a1_never_receives_an_attempt_the_gateway_made_up(world: World) -> None:
    other = "66666666-6666-4666-8666-666666666666"
    world.facade.queue = [make_claim(world.clock, attempt_id=other)]
    world.deliver()
    (send,) = world.sends()
    assert json.loads(send.body)["attempt_id"] == other
    assert world.facade.calls[1]["payload"]["attempt_id"] == other


def test_d02_owner_present_in_the_list_is_attested_true_with_the_bridge_instant(
    world: World,
) -> None:
    world.facade.queue = [make_claim(world.clock, owner_jid=OWNER)]
    world.deliver()
    membership = world.facade.calls[1]["payload"]["owner_membership"]
    assert membership == {
        "owner_jid": OWNER,
        "is_current_member": True,
        "checked_at": stamp(world.clock.now),
    }
    assert world.log[:3] == ["facade:claimDue", "bridge:chat", "facade:prepareIntent"]


def test_d02_owner_with_device_suffix_in_the_claim_matches_the_list_without_it(
    world: World,
) -> None:
    world.facade.queue = [
        make_claim(world.clock, owner_jid="5527990000053:9@s.whatsapp.net")
    ]
    world.deliver()
    membership = world.facade.calls[1]["payload"]["owner_membership"]
    assert membership["is_current_member"] is True


def test_d03_owner_outside_a_conclusive_list_is_attested_false(world: World) -> None:
    world.facade.queue = [make_claim(world.clock, owner_jid=OWNER_GONE)]
    world.deliver()
    membership = world.facade.calls[1]["payload"]["owner_membership"]
    assert membership == {
        "owner_jid": OWNER_GONE,
        "is_current_member": False,
        "checked_at": stamp(world.clock.now),
    }


@pytest.mark.parametrize(
    "override",
    [
        Resp(503, {"error": "x"}),
        Resp(200, {"name": "g", "isGroup": True, "participants": []}),
        Resp(200, {"name": "g", "isGroup": False, "participants": [ACTOR]}),
        Resp(200, {"name": "g", "isGroup": True, "participants": "nope"}),
    ],
)
def test_d04_inconclusive_participants_send_owner_membership_none(
    world: World, override: Resp
) -> None:
    world.facade.queue = [make_claim(world.clock, owner_jid=OWNER)]
    world.bridge_on("chat", override)
    result = world.deliver()
    assert world.facade.calls[1]["payload"]["owner_membership"] is None
    assert result.step is ld.DeliveryStep.HANDLED
    assert len(world.sends()) == 1  # a cobrança sai sem nome (D4), não é bloqueada


def test_d04_bridge_down_during_membership_is_none_not_false(world: World) -> None:
    world.facade.queue = [make_claim(world.clock, owner_jid=OWNER)]
    world.bridge_on(
        "chat",
        lambda _r: Resp(200, {"name": "g", "isGroup": True, "participants": "bad"}),
    )
    world.deliver()
    assert world.facade.calls[1]["payload"]["owner_membership"] is None


def test_d04_lid_owner_with_only_phone_list_is_none_and_never_gets_a_phone(
    world: World,
) -> None:
    world.facade.queue = [make_claim(world.clock, owner_jid=LID_ACTOR)]
    world.deliver()
    assert world.facade.calls[1]["payload"]["owner_membership"] is None


def test_d04_lid_owner_in_a_lid_list_is_member_without_inventing_a_phone(
    world: World,
) -> None:
    world.a1.participants = [LID_ACTOR]
    world.facade.queue = [make_claim(world.clock, owner_jid=LID_ACTOR)]
    world.deliver()
    membership = world.facade.calls[1]["payload"]["owner_membership"]
    assert membership["is_current_member"] is True
    assert set(membership) == {"owner_jid", "is_current_member", "checked_at"}
    context = world.facade.calls[1]["context"]
    assert context["phone_e164"] is None and context["phone_attestation_source"] is None
    assert "+" not in json.dumps(world.facade.calls[1]["payload"])


def test_d05_mention_jid_never_reaches_the_a1_and_the_body_has_three_keys(
    world: World,
) -> None:
    world.facade.mention = OWNER
    world.deliver()
    (send,) = world.sends()
    assert set(json.loads(send.body)) == {"chatId", "message", "attempt_id"}
    assert OWNER.encode() not in send.body


# ------------------------------------------------------------------ D06-D07: janela e fila vazia


@pytest.mark.parametrize(
    "moment",
    [
        datetime(2026, 11, 28, 14, 0, tzinfo=UTC),  # sábado 11h
        datetime(2026, 11, 29, 14, 0, tzinfo=UTC),  # domingo 11h
        datetime(2026, 11, 27, 21, 0, 0, tzinfo=UTC),  # sexta 18:00:00
        datetime(2026, 11, 27, 10, 29, 59, tzinfo=UTC),  # sexta 07:29:59
        datetime(2026, 11, 27, 2, 0, 0, tzinfo=UTC),  # quinta 23h
    ],
)
def test_d06_closed_local_gate_makes_no_call_to_the_facade_or_the_bridge(
    world: World, moment: datetime
) -> None:
    at(world, moment)
    result = world.deliver()
    assert result == ld.DeliveryResult(ld.DeliveryStep.WINDOW_CLOSED, None, None)
    assert world.facade.calls == []
    assert world.a1.requests == []
    assert world.pending() == ()


@pytest.mark.parametrize(
    "moment",
    [
        datetime(2026, 11, 27, 10, 30, 0, tzinfo=UTC),  # 07:30:00
        datetime(2026, 11, 27, 20, 59, 59, tzinfo=UTC),  # 17:59:59
        datetime(2026, 11, 23, 10, 30, 0, tzinfo=UTC),  # segunda 07:30
    ],
)
def test_d06_open_boundaries_do_deliver(world: World, moment: datetime) -> None:
    at(world, moment)
    world.facade.queue = [make_claim(world.clock)]
    assert world.deliver().step is ld.DeliveryStep.HANDLED
    assert len(world.sends()) == 1


def test_d06_utc_midnight_is_not_the_business_day(world: World) -> None:
    at(
        world, datetime(2026, 11, 28, 2, 0, tzinfo=UTC)
    )  # sexta 23h em Brasília, sábado em UTC
    assert world.deliver().step is ld.DeliveryStep.WINDOW_CLOSED
    at(world, datetime(2026, 11, 30, 5, 0, tzinfo=UTC))  # segunda 02h em Brasília
    assert world.deliver().step is ld.DeliveryStep.WINDOW_CLOSED
    assert world.facade.calls == []


def test_d07_empty_claim_with_next_window_returns_the_instant_and_prepares_nothing(
    world: World,
) -> None:
    world.facade.queue = []
    world.facade.next_window_at = "2026-11-30T10:30:00.000000Z"
    result = world.deliver()
    assert result == ld.DeliveryResult(
        ld.DeliveryStep.WINDOW_CLOSED, "2026-11-30T10:30:00.000000Z", None
    )
    assert operations(world) == ["claimDue"]
    assert world.a1.requests == []


def test_d07_empty_claim_without_window_is_idle(world: World) -> None:
    world.facade.queue = []
    assert world.deliver() == ld.DeliveryResult(ld.DeliveryStep.IDLE, None, None)
    assert operations(world) == ["claimDue"]


# ------------------------------------------------------------------ D08-D09: conferências antes do envio


def test_d08_deadline_inside_half_second_sends_nothing_and_records_deadline_unknown(
    tmp_path: Path,
) -> None:
    world = World(
        tmp_path, send_before_s=0.5
    )  # agora == send_before - 0,5 s: não é "menor que"
    try:
        result = world.deliver()
        assert result.step is ld.DeliveryStep.HANDLED
        assert world.sends() == []
        assert world.facade.receipts() == [
            {"state": "delivery_unknown", "reason": "send_deadline_exceeded"}
        ]
        assert world.pending() == ()
    finally:
        world.close()


def test_d08_one_millisecond_before_the_margin_still_sends(tmp_path: Path) -> None:
    world = World(tmp_path, send_before_s=0.501)
    try:
        world.deliver()
        assert len(world.sends()) == 1
    finally:
        world.close()


def test_d08_already_expired_send_before_sends_nothing(tmp_path: Path) -> None:
    world = World(tmp_path, send_before_s=-1.0)
    try:
        world.deliver()
        assert world.sends() == []
        assert world.facade.receipts() == [
            {"state": "delivery_unknown", "reason": "send_deadline_exceeded"}
        ]
    finally:
        world.close()


def test_d09_text_without_the_correlation_token_is_never_sent(
    world: World, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    world.facade.text = "Acompanhamento sem código"
    world.deliver()
    assert world.sends() == []
    assert world.facade.receipts() == [
        {"state": "delivery_unknown", "reason": "send_deadline_exceeded"}
    ]
    assert ("text_invalid", "missing_token") in codes(caplog)


def test_d09_text_with_3501_characters_is_never_sent_and_3500_is(
    world: World, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    world.facade.text = TOKEN + "x" * (3501 - len(TOKEN))
    world.deliver()
    assert world.sends() == []
    assert ("text_invalid", "too_long") in codes(caplog)
    world.reset()
    world.facade.queue = [make_claim(world.clock)]
    world.facade.text = TOKEN + "x" * (3500 - len(TOKEN))
    world.deliver()
    assert len(world.sends()) == 1


# ------------------------------------------------------------------ D10-D13: respostas do /send


def unknown_send(ids: list[str], status: int = 502) -> Resp:
    return Resp(
        status,
        {
            "success": False,
            "error": "delivery_unknown",
            "state": "delivery_unknown",
            "attempt_id": ATT,
            "messageIds": ids,
        },
    )


@pytest.mark.parametrize(
    ("response", "reason"),
    [
        (unknown_send([UNKNOWN_ID]), "partial_send"),
        (unknown_send([UNKNOWN_ID], 409), "partial_send"),
        (unknown_send([]), "transport_error"),
        (unknown_send([], 409), "transport_error"),
    ],
)
def test_d10_a1_delivery_unknown_confirms_partial_or_transport_error_once(
    world: World, response: Resp, reason: str
) -> None:
    world.bridge_on("send", response)
    world.deliver()
    assert world.facade.receipts() == [{"state": "delivery_unknown", "reason": reason}]
    assert len(world.sends()) == 1
    assert world.pending() == ()


@pytest.mark.parametrize(
    "response",
    [
        Resp(503, {"error": "not_connected"}),
        Resp(503, {"error": "durable_quarantined"}),
        Resp(409, {"error": "account_mismatch"}),
        Resp(500, {"error": "ledger_persist_failed"}),
        Resp(403, {"error": "chat_not_configured"}),
        Resp(400, {"error": "invalid_request"}),
    ],
)
def test_d11_bridge_refusals_confirm_transport_error_and_send_exactly_once(
    world: World, response: Resp
) -> None:
    world.bridge_on("send", response)
    world.deliver()
    assert world.facade.receipts() == [
        {"state": "delivery_unknown", "reason": "transport_error"}
    ]
    assert len(world.sends()) == 1
    assert world.pending() == ()
    assert world.receipt_gets() == 0


def test_d11_attempt_conflict_is_a_defect_with_transport_error_and_alert(
    world: World, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    world.bridge_on("send", Resp(409, {"error": "attempt_conflict", "attempt_id": ATT}))
    world.deliver()
    assert world.facade.receipts() == [
        {"state": "delivery_unknown", "reason": "transport_error"}
    ]
    assert ("send_defect", "attempt_conflict") in codes(caplog)
    assert len(world.sends()) == 1


def test_d11_bridge_unreachable_on_send_is_transport_error_without_a_second_send(
    tmp_path: Path,
) -> None:
    world = World(tmp_path)
    try:
        world.a1.close()
        world.deliver()
        assert world.facade.receipts() == [
            {"state": "delivery_unknown", "reason": "transport_error"}
        ]
        assert world.pending() == ()
    finally:
        world.close()


def lost_response(world: World) -> Callable[[Req], Resp]:
    """O A1 grava e confirma, mas a resposta chega depois do prazo do cliente."""

    def route(req: Req) -> Resp:
        real = world.a1.send(req)
        return dataclasses.replace(real, delay=0.9)

    return route


def test_d12_timeout_then_confirmed_receipt_confirms_with_the_a1_ids(
    world: World,
) -> None:
    world.bridge_on("send", lost_response(world))
    world.deliver()
    assert len(world.sends()) == 1
    assert world.receipt_gets() == 1
    assert world.facade.receipts() == [
        {
            "state": "confirmed",
            "message_ids": ["3EB0SYNTH000001"],
            "accepted_at": ACCEPTED_AT,
            "account_binding_hash": world.connector.client.account_binding_hash,
            "group_jid": GROUP,
            "intent_hash": INTENT_HASH,
        }
    ]
    assert world.pending() == ()
    assert world.sleeps == []


def test_d12_attempt_in_progress_polls_the_receipt_and_never_posts_again(
    world: World,
) -> None:
    world.bridge_on(
        "send", Resp(409, {"error": "attempt_in_progress", "attempt_id": ATT})
    )
    world.bridge_on("receipt", Resp(200, receipt_body(ATT, "in_progress", [])))
    world.a1_ledger("confirmed", ["3EB0LATE000001"])
    world.deliver()
    assert len(world.sends()) == 1
    assert world.sleeps == [2.0]
    assert world.facade.receipts()[0]["message_ids"] == ["3EB0LATE000001"]
    assert world.pending() == ()


def test_d13_in_progress_for_thirty_seconds_keeps_the_journal_and_never_resends(
    world: World, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    world.bridge_on("send", lost_response(world))
    world.sticky["receipt"] = lambda _r: Resp(200, receipt_body(ATT, "in_progress", []))
    result = world.deliver()
    assert result.step is ld.DeliveryStep.HANDLED
    assert world.sleeps == [2.0] * 15
    assert world.receipt_gets() == 16  # t = 0, 2, ..., 30 s
    assert len(world.sends()) == 1
    assert operations(world) == ["claimDue", "prepareIntent"]  # nenhum confirm
    assert [a.attempt_id for a in world.pending()] == [ATT]
    assert ("send_unresolved", "in_progress") in codes(caplog)


def test_d13_receipt_404_after_a_timeout_is_not_resolved_by_inventing_an_outcome(
    world: World,
) -> None:
    world.bridge_on("send", lambda _r: Resp(200, {}, delay=0.9))  # nem chegou a gravar
    world.sticky["receipt"] = lambda _r: Resp(404, {"error": "unknown_attempt"})
    world.deliver()
    assert operations(world) == ["claimDue", "prepareIntent"]
    assert [a.attempt_id for a in world.pending()] == [ATT]
    assert len(world.sends()) == 1


def test_d13_confirmed_send_whose_receipt_is_missing_keeps_the_journal(
    world: World,
) -> None:
    world.bridge_on("receipt", Resp(404, {"error": "unknown_attempt"}))
    world.deliver()
    assert operations(world) == ["claimDue", "prepareIntent"]
    assert [a.attempt_id for a in world.pending()] == [ATT]


def test_d13_receipt_ids_that_disagree_with_the_send_are_not_confirmed(
    world: World, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    world.bridge_on(
        "receipt", Resp(200, receipt_body(ATT, "confirmed", ["3EB0OTHER0001"]))
    )
    world.deliver()
    assert operations(world) == ["claimDue", "prepareIntent"]
    assert [a.attempt_id for a in world.pending()] == [ATT]
    assert ("receipt_mismatch", "ids") in codes(caplog)


# ------------------------------------------------------------------ D14-D17: prepareIntent


def test_d14_prepare_window_closed_sends_nothing_and_confirms_nothing(
    world: World,
) -> None:
    world.facade.on("prepareIntent", fail(409, "window_closed"))
    result = world.deliver()
    assert result == ld.DeliveryResult(ld.DeliveryStep.WINDOW_CLOSED, None, None)
    assert operations(world) == ["claimDue", "prepareIntent"]
    assert world.a1.requests == []
    assert world.pending() == ()


@pytest.mark.parametrize(
    "code",
    [
        "fence_stale",
        "epoch_stale",
        "job_closed",
        "cycle_conflict",
        "revision_conflict",
        "lease_expired",
    ],
)
def test_d15_prepare_stale_conflicts_confirm_deadline_unknown_best_effort(
    world: World, code: str
) -> None:
    world.facade.on("prepareIntent", fail(409, code), "default")
    world.facade.on(
        "confirmReceipt", fail(409, "intent_missing")
    )  # "não havia intent": está certo
    result = world.deliver()
    assert result.step is ld.DeliveryStep.HANDLED
    assert world.facade.receipts() == [
        {"state": "delivery_unknown", "reason": "send_deadline_exceeded"}
    ]
    assert world.sends() == []
    assert world.pending() == ()


@pytest.mark.parametrize("code", ["delivery_unknown"])
def test_d15_prepare_409_delivery_unknown_does_nothing(world: World, code: str) -> None:
    world.facade.on("prepareIntent", fail(409, code))
    world.deliver()
    assert operations(world) == ["claimDue", "prepareIntent"]
    assert world.sends() == []


def test_d15_prepare_404_job_not_found_does_nothing(world: World) -> None:
    world.facade.on("prepareIntent", fail(404, "job_not_found"))
    world.deliver()
    assert operations(world) == ["claimDue", "prepareIntent"]
    assert world.sends() == []


def test_d16_prepare_busy_then_success_repeats_the_same_attempt(world: World) -> None:
    world.facade.on("prepareIntent", fail(503, "busy"), "default")
    world.deliver()
    prepares = world.facade.ops("prepareIntent")
    assert len(prepares) == 2
    assert prepares[0]["payload"] == prepares[1]["payload"]
    assert world.sleeps == [0.5]
    assert len(world.sends()) == 1


def test_d16_prepare_busy_stops_two_seconds_before_the_lease_ends(world: World) -> None:
    world.facade.queue = [make_claim(world.clock)]
    world.facade.on("prepareIntent", *[fail(503, "busy")] * 40)
    result = world.deliver()
    assert result.step is ld.DeliveryStep.BLOCKED
    assert result.reason == "facade_retry_same_attempt"
    assert world.sends() == []
    assert world.sleeps[:3] == [0.5, 1.0, 2.0]
    assert world.clock.now < T0 + timedelta(seconds=60 - 2) + timedelta(
        seconds=2.0
    )  # não passou da lease
    assert len(world.facade.ops("prepareIntent")) < 40


def test_d16_prepare_replay_unconfirmed_repeats_once(world: World) -> None:
    world.facade.on("prepareIntent", fail(409, "replay_unconfirmed"), "default")
    world.deliver()
    assert len(world.facade.ops("prepareIntent")) == 2
    assert len(world.sends()) == 1


def test_d17_prepare_timeout_twice_sends_nothing_and_confirms_deadline_best_effort(
    world: World,
) -> None:
    world.facade.on("prepareIntent", httpx.ReadTimeout("t"), httpx.ReadTimeout("t"))
    result = world.deliver()
    assert result.step is ld.DeliveryStep.BLOCKED
    assert result.reason == "facade_outcome_unknown"
    assert len(world.facade.ops("prepareIntent")) == 2
    assert world.facade.receipts() == [
        {"state": "delivery_unknown", "reason": "send_deadline_exceeded"}
    ]
    assert world.sends() == []


def test_d17_prepare_unavailable_then_success_continues_with_the_same_attempt(
    world: World,
) -> None:
    world.facade.on("prepareIntent", fail(503, "unavailable"), "default")
    world.deliver()
    assert len(world.sends()) == 1


def test_d17_best_effort_confirm_failure_is_typed_and_does_not_hide_the_block(
    world: World, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    world.facade.on("prepareIntent", httpx.ReadTimeout("t"), httpx.ReadTimeout("t"))
    world.facade.on("confirmReceipt", fail(401, "unauthorized"))
    result = world.deliver()
    assert result.step is ld.DeliveryStep.BLOCKED
    assert ("confirm_failed", "unauthorized") in codes(caplog)


def test_b47_prepare_rate_limited_abandons_without_creating_anything(
    world: World,
) -> None:
    world.facade.on("prepareIntent", fail(429, "rate_limited"))
    result = world.deliver()
    assert (result.step, result.reason) == (ld.DeliveryStep.BLOCKED, "facade_back_off")
    assert operations(world) == ["claimDue", "prepareIntent"]
    assert world.a1.requests == []


def test_b47_prepare_not_sent_abandons_without_confirm(world: World) -> None:
    world.facade.on("prepareIntent", httpx.ConnectError("c"))
    result = world.deliver()
    assert (result.step, result.reason) == (ld.DeliveryStep.BLOCKED, "facade_back_off")
    assert operations(world) == ["claimDue", "prepareIntent"]


@pytest.mark.parametrize("status", [401, 403])
def test_b47_prepare_auth_ends_the_stage_with_backoff(
    world: World, status: int
) -> None:
    world.facade.on("prepareIntent", fail(status, "forbidden"))
    result = world.deliver()
    assert (result.step, result.reason) == (
        ld.DeliveryStep.BLOCKED,
        "facade_do_not_retry",
    )
    assert operations(world) == ["claimDue", "prepareIntent"]
    assert world.sends() == []


def test_b47_prepare_400_is_a_defect_with_alert(
    world: World, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    world.facade.on("prepareIntent", fail(400, "invalid_request"))
    result = world.deliver()
    assert (result.step, result.reason) == (
        ld.DeliveryStep.BLOCKED,
        "facade_do_not_retry",
    )
    assert ("prepare_failed", "invalid_request") in codes(caplog)
    assert world.sends() == []


def test_b47_prepare_malformed_answer_is_never_a_success(world: World) -> None:
    world.facade.on(
        "prepareIntent", ok({"attempt_id": ATT, "text": "x"}), ok({"nope": 1})
    )
    result = world.deliver()
    assert result.step is ld.DeliveryStep.BLOCKED
    assert world.sends() == []
    assert world.facade.receipts() == [
        {"state": "delivery_unknown", "reason": "send_deadline_exceeded"}
    ]


def test_b47_prepare_answer_for_another_fence_is_never_a_success(world: World) -> None:
    def wrong_fence(_body: dict) -> httpx.Response:
        return ok({
            "attempt_id": ATT,
            "fence": FENCE + 1,
            "lease_until": stamp(T0 + timedelta(seconds=60)),
            "send_before": stamp(T0 + timedelta(seconds=5)),
            "intent_hash": INTENT_HASH,
            "group_jid": GROUP,
            "mention_jid": None,
            "text": TEXT,
            "correlation_token": TOKEN,
        })

    world.facade.on("prepareIntent", wrong_fence, wrong_fence)
    result = world.deliver()
    assert (result.step, result.reason) == (
        ld.DeliveryStep.BLOCKED,
        "facade_outcome_unknown",
    )
    assert world.sends() == []
    assert world.pending() == ()


# ------------------------------------------------------------------ B4.7: claimDue


def test_b47_claim_busy_repeats_three_times_then_blocks(world: World) -> None:
    world.facade.on("claimDue", *[fail(503, "busy")] * 6)
    result = world.deliver()
    assert (result.step, result.reason) == (
        ld.DeliveryStep.BLOCKED,
        "facade_retry_same_attempt",
    )
    assert len(world.facade.ops("claimDue")) == 4
    assert world.sleeps == [0.5, 1.0, 2.0]
    assert world.a1.requests == []


def test_b47_claim_replay_unconfirmed_repeats_once(world: World) -> None:
    world.facade.on("claimDue", fail(409, "replay_unconfirmed"), "default")
    assert world.deliver().step is ld.DeliveryStep.HANDLED
    assert len(world.facade.ops("claimDue")) == 2


@pytest.mark.parametrize(
    ("reply", "reason"),
    [
        (fail(429, "rate_limited"), "facade_back_off"),
        (httpx.ConnectError("c"), "facade_back_off"),
        (fail(401, "unauthorized"), "facade_do_not_retry"),
        (fail(403, "forbidden"), "facade_do_not_retry"),
        (fail(400, "invalid_request"), "facade_do_not_retry"),
        (fail(503, "unavailable"), "facade_unavailable"),
        (httpx.ReadTimeout("t"), "facade_outcome_unknown"),
        (ok({"claims": "nope"}), "facade_outcome_unknown"),
    ],
)
def test_b47_claim_errors_end_the_stage_with_a_typed_reason_and_no_effect(
    world: World, reply: object, reason: str
) -> None:
    world.facade.on("claimDue", reply)
    result = world.deliver()
    assert (result.step, result.reason) == (ld.DeliveryStep.BLOCKED, reason)
    assert operations(world) == ["claimDue"]
    assert world.a1.requests == []
    assert world.pending() == ()


def test_b47_claim_invalid_cursor_style_defects_do_not_become_idle(
    world: World,
) -> None:
    world.facade.on("claimDue", ok({"claims": [], "next_window_at": "not-a-date"}))
    assert world.deliver().step is ld.DeliveryStep.BLOCKED


# ------------------------------------------------------------------ D18-D20: confirmReceipt


@pytest.mark.parametrize(
    ("reply", "code"),
    [
        (fail(409, "receipt_conflict"), "receipt_conflict"),
        (fail(409, "fence_stale"), "fence_stale"),
        (fail(409, "intent_missing"), "intent_missing"),
        (fail(404, "job_not_found"), "not_found"),
    ],
)
def test_d18_definitive_confirm_refusals_delete_the_entry_and_alert(
    world: World, caplog: pytest.LogCaptureFixture, reply: httpx.Response, code: str
) -> None:
    caplog.set_level(logging.DEBUG)
    world.facade.on("confirmReceipt", reply)
    world.deliver()
    assert world.pending() == ()
    assert world.journal.reconcile_attempts() == ()
    assert ("entry_cleared_alert", code) in codes(caplog)
    assert len(world.facade.ops("confirmReceipt")) == 1


def test_d19_epoch_stale_marks_needs_reconcile_and_is_never_retried_automatically(
    world: World,
) -> None:
    world.facade.on("confirmReceipt", fail(409, "epoch_stale"))
    world.deliver()
    assert world.pending() == ()
    assert [a.attempt_id for a in world.journal.reconcile_attempts()] == [ATT]
    assert len(world.facade.ops("confirmReceipt")) == 1
    world.reset()
    result = world.reconcile()
    assert world.facade.calls == []
    assert world.a1.requests == []
    assert result == ld.ReconcileResult(
        ld.ReconcileStatus.COMPLETE, settled=0, remaining=0, needs_reconcile=1
    )
    assert [a.attempt_id for a in world.journal.reconcile_attempts()] == [ATT]


@pytest.mark.parametrize(
    "reply",
    [
        fail(401, "unauthorized"),
        fail(403, "forbidden"),
        fail(400, "invalid_request"),
        fail(429, "x"),
        fail(503, "unavailable"),
        httpx.ReadTimeout("t"),
        ok({"outcome": "confirmed"}),
    ],
)
def test_b47_confirm_transient_auth_and_defects_preserve_the_entry_with_a_typed_log(
    world: World, caplog: pytest.LogCaptureFixture, reply: object
) -> None:
    caplog.set_level(logging.DEBUG)
    world.facade.on("confirmReceipt", reply)
    result = world.deliver()
    assert result.step is ld.DeliveryStep.HANDLED
    assert [a.attempt_id for a in world.pending()] == [ATT]
    assert any(event == "confirm_failed" for event, _code in codes(caplog))
    assert len(world.sends()) == 1


def test_b47_confirm_busy_repeats_three_times_then_keeps_the_entry(
    world: World,
) -> None:
    world.facade.on("confirmReceipt", *[fail(503, "busy")] * 6)
    world.deliver()
    assert len(world.facade.ops("confirmReceipt")) == 4
    assert world.sleeps == [0.5, 1.0, 2.0]
    assert [a.attempt_id for a in world.pending()] == [ATT]


def test_b47_confirm_replay_unconfirmed_repeats_once(world: World) -> None:
    world.facade.on("confirmReceipt", fail(409, "replay_unconfirmed"), "default")
    world.deliver()
    assert len(world.facade.ops("confirmReceipt")) == 2
    assert world.pending() == ()


@pytest.mark.parametrize("outcome", ["confirmed", "already_confirmed"])
def test_confirm_success_outcomes_delete_the_entry(world: World, outcome: str) -> None:
    world.facade.on("confirmReceipt", confirm_reply(outcome))
    world.deliver()
    assert world.pending() == ()


def test_recorded_unknown_is_a_success_that_deletes_the_entry(world: World) -> None:
    world.bridge_on("send", unknown_send([]))
    world.deliver()
    assert world.pending() == ()


def test_d20_confirm_timeout_keeps_the_journal_and_the_next_reconcile_gets_already_confirmed(
    world: World,
) -> None:
    world.facade.on("confirmReceipt", httpx.ReadTimeout("t"))
    world.deliver()
    assert [a.attempt_id for a in world.pending()] == [ATT]
    world.reset()
    world.facade.on("confirmReceipt", confirm_reply("already_confirmed"))
    result = world.reconcile()
    assert world.pending() == ()
    assert result == ld.ReconcileResult(
        ld.ReconcileStatus.COMPLETE, settled=1, remaining=0, needs_reconcile=0
    )
    assert world.sends() == []


# ------------------------------------------------------------------ D22-D26: reconcile


def test_d22_reconcile_with_receipt_404_confirms_gateway_restart_and_deletes(
    world: World,
) -> None:
    world.seed()
    result = world.reconcile()
    assert world.facade.receipts() == [
        {"state": "delivery_unknown", "reason": "gateway_restart"}
    ]
    assert world.pending() == ()
    assert result == ld.ReconcileResult(
        ld.ReconcileStatus.COMPLETE, settled=1, remaining=0, needs_reconcile=0
    )
    assert world.sends() == []
    assert [r.method + " " + r.path for r in world.a1.requests] == [
        f"GET /durable/send/receipt/{ATT}"
    ]


def test_d23_reconcile_confirmed_receipt_with_two_ids_keeps_order_and_updated_at(
    world: World,
) -> None:
    world.seed()
    ids = ["3EB0IDTWO00002", "3EB0IDONE00001"]
    world.bridge_on("receipt", Resp(200, receipt_body(ATT, "confirmed", ids)))
    world.reconcile()
    (receipt,) = world.facade.receipts()
    assert receipt["state"] == "confirmed"
    assert receipt["message_ids"] == ids
    assert receipt["accepted_at"] == ACCEPTED_AT
    assert receipt["intent_hash"] == INTENT_HASH
    assert world.pending() == ()


@pytest.mark.parametrize(
    ("ids", "reason"),
    [([UNKNOWN_ID], "partial_send"), ([], "gateway_restart")],
)
def test_d22_reconcile_unknown_receipt_uses_partial_or_gateway_restart(
    world: World, ids: list[str], reason: str
) -> None:
    world.seed()
    world.bridge_on(
        "receipt", Resp(200, receipt_body(ATT, "delivery_unknown", ids, chunks=2))
    )
    world.reconcile()
    assert world.facade.receipts() == [{"state": "delivery_unknown", "reason": reason}]
    assert world.pending() == ()


def test_d24_reconcile_in_progress_changes_nothing(world: World) -> None:
    world.seed()
    world.bridge_on("receipt", Resp(200, receipt_body(ATT, "in_progress", [])))
    result = world.reconcile()
    assert world.facade.calls == []
    assert [a.attempt_id for a in world.pending()] == [ATT]
    assert result == ld.ReconcileResult(
        ld.ReconcileStatus.PENDING, settled=0, remaining=1, needs_reconcile=0
    )


@pytest.mark.parametrize(
    "override",
    [
        Resp(503, {"error": "not_connected"}),
        Resp(500, {"error": "durable_internal_error"}),
        Resp(200, {"nope": 1}),
        Resp(400, {"error": "invalid_request"}),
    ],
)
def test_d25_bridge_failures_keep_the_entry_and_tell_the_cycle_not_to_charge(
    world: World, override: Resp
) -> None:
    world.seed()
    world.bridge_on("receipt", override)
    result = world.reconcile()
    assert result.status is ld.ReconcileStatus.BRIDGE_UNAVAILABLE
    assert (result.settled, result.remaining) == (0, 1)
    assert [a.attempt_id for a in world.pending()] == [ATT]
    assert world.facade.calls == []


def test_d25_bridge_unreachable_keeps_the_entry_and_blocks_new_charges(
    tmp_path: Path,
) -> None:
    world = World(tmp_path)
    try:
        world.seed()
        world.a1.close()
        result = world.reconcile()
        assert result.status is ld.ReconcileStatus.BRIDGE_UNAVAILABLE
        assert [a.attempt_id for a in world.pending()] == [ATT]
        assert world.facade.calls == []
    finally:
        world.close()


def test_d25_the_first_bridge_failure_stops_the_pass_without_touching_later_entries(
    world: World,
) -> None:
    other = "77777777-7777-4777-8777-777777777777"
    world.seed()
    world.seed(attempt_id=other, job_id="88888888-8888-4888-8888-888888888888")
    world.sticky["receipt"] = lambda _r: Resp(503, {"error": "not_connected"})
    result = world.reconcile()
    assert result.status is ld.ReconcileStatus.BRIDGE_UNAVAILABLE
    assert result.remaining == 2
    assert world.receipt_gets() == 1


def test_reconcile_confirm_errors_follow_the_same_table_as_delivery(
    world: World,
) -> None:
    world.seed()
    world.facade.on("confirmReceipt", fail(409, "epoch_stale"))
    result = world.reconcile()
    assert [a.attempt_id for a in world.journal.reconcile_attempts()] == [ATT]
    assert result == ld.ReconcileResult(
        ld.ReconcileStatus.COMPLETE, settled=0, remaining=0, needs_reconcile=1
    )


def test_reconcile_confirm_transient_error_keeps_the_entry_as_pending(
    world: World,
) -> None:
    world.seed()
    world.facade.on("confirmReceipt", fail(503, "unavailable"))
    result = world.reconcile()
    assert result == ld.ReconcileResult(
        ld.ReconcileStatus.PENDING, settled=0, remaining=1, needs_reconcile=0
    )
    assert [a.attempt_id for a in world.pending()] == [ATT]


def test_reconcile_works_outside_the_window_because_it_never_sends(
    world: World,
) -> None:
    at(world, datetime(2026, 11, 28, 14, 0, tzinfo=UTC))  # sábado
    world.seed()
    result = world.reconcile()
    assert result.settled == 1
    assert world.sends() == []
    assert operations(world) == ["confirmReceipt"]


def test_reconcile_with_empty_journal_touches_nothing(world: World) -> None:
    result = world.reconcile()
    assert result == ld.ReconcileResult(
        ld.ReconcileStatus.COMPLETE, settled=0, remaining=0, needs_reconcile=0
    )
    assert world.facade.calls == [] and world.a1.requests == []


def test_reconcile_unreadable_journal_entry_is_not_an_empty_journal(
    world: World,
) -> None:
    (world.root / "attempts" / f"{ATT}.json").write_bytes(b"{ not json")
    with pytest.raises(lj.JournalError):
        world.reconcile()


def test_d26_crash_between_journal_and_send_then_a_new_process_reconciles_gateway_restart(
    world: World,
) -> None:
    async def crash() -> None:
        entered = asyncio.Event()
        loop = asyncio.get_running_loop()

        def hang(_req: Req) -> Resp:
            loop.call_soon_threadsafe(entered.set)
            return Resp(200, {}, delay=3.0)

        world.bridge_on("send", hang)
        task = asyncio.ensure_future(
            world.delivery.deliver_one(evidence=world.evidence())
        )
        await asyncio.wait_for(entered.wait(), 5)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    world.run(crash())
    assert [a.attempt_id for a in world.pending()] == [ATT]
    world.a1.ledger.clear()
    world.restart()
    result = world.reconcile()
    assert world.facade.receipts() == [
        {"state": "delivery_unknown", "reason": "gateway_restart"}
    ]
    assert result.settled == 1
    assert world.pending() == ()
    assert world.sends() == []


# ------------------------------------------------------------------ D27 e gates de evidência


def test_d27_unproven_account_never_calls_the_facade_even_with_a_bound_healthy_bridge(
    world: World,
) -> None:
    assert world.health.durable.account_bound is True
    result = world.deliver(world.evidence(account_proven=False))
    assert result == ld.DeliveryResult(
        ld.DeliveryStep.BLOCKED, None, "account_unproven"
    )
    assert world.facade.calls == [] and world.a1.requests == []


@pytest.mark.parametrize(
    "evidence",
    [None, {"account_proven": True}, "ok", 1],
)
def test_g_non_evidence_object_is_fail_closed_with_zero_calls(
    world: World, evidence: object
) -> None:
    result = world.run(world.delivery.deliver_one(evidence=evidence))
    assert (result.step, result.reason) == (ld.DeliveryStep.BLOCKED, "evidence_invalid")
    assert world.facade.calls == [] and world.a1.requests == []


@pytest.mark.parametrize(
    "changes",
    [
        {"account_proven": "yes"},
        {"account_proven": 1},
        {"health": None},
        {"health": {"status": "connected"}},
        {"health_read_at": T0.replace(tzinfo=None)},
        {"health_read_at": "2026-11-27T14:00:00Z"},
    ],
)
def test_g_evidence_with_wrong_types_is_fail_closed_with_zero_calls(
    world: World, changes: dict
) -> None:
    result = world.deliver(world.evidence(**changes))
    assert (result.step, result.reason) == (ld.DeliveryStep.BLOCKED, "evidence_invalid")
    assert world.facade.calls == [] and world.a1.requests == []


def test_g_deliver_one_requires_the_evidence_argument(world: World) -> None:
    with pytest.raises(TypeError):
        world.run(world.delivery.deliver_one())


@pytest.mark.parametrize(
    ("durable_change", "status"),
    [
        ({"degraded": True}, "connected"),
        ({"quarantined": True}, "connected"),
        ({"account_mismatch": True}, "connected"),
        ({"account_bound": False}, "connected"),
        ({"closed": True}, "connected"),
        ({"groups": 2}, "connected"),
        ({}, "disconnected"),
    ],
)
def test_g_unhealthy_snapshot_blocks_with_zero_calls(
    world: World, durable_change: dict, status: str
) -> None:
    health = dataclasses.replace(
        world.health,
        status=status,
        durable=dataclasses.replace(world.health.durable, **durable_change),
    )
    result = world.deliver(world.evidence(health=health))
    assert (result.step, result.reason) == (ld.DeliveryStep.BLOCKED, "health_blocked")
    assert world.facade.calls == [] and world.a1.requests == []


@pytest.mark.parametrize(
    ("age", "blocked"),
    [(0.0, False), (5.0, False), (5.001, True), (60.0, True), (-1.0, True)],
)
def test_g_health_older_than_five_seconds_or_from_the_future_blocks(
    world: World, age: float, blocked: bool
) -> None:
    result = world.deliver(
        world.evidence(health_read_at=world.clock.now - timedelta(seconds=age))
    )
    if blocked:
        assert (result.step, result.reason) == (ld.DeliveryStep.BLOCKED, "health_stale")
        assert world.facade.calls == [] and world.a1.requests == []
    else:
        assert result.step is ld.DeliveryStep.HANDLED


def test_g_window_check_wins_over_a_blocked_snapshot_without_calls(
    world: World,
) -> None:
    at(world, datetime(2026, 11, 28, 14, 0, tzinfo=UTC))
    result = world.deliver(world.evidence(account_proven=False))
    assert result.step is ld.DeliveryStep.WINDOW_CLOSED
    assert world.facade.calls == [] and world.a1.requests == []


def test_g_health_goes_stale_while_the_facade_works_so_the_send_is_withheld(
    tmp_path: Path,
) -> None:
    world = World(tmp_path, persist_jump=5.5, send_before_s=60.0)
    try:
        world.deliver()
        assert world.sends() == []
        assert world.facade.receipts() == [
            {"state": "delivery_unknown", "reason": "send_deadline_exceeded"}
        ]
        assert world.pending() == ()
    finally:
        world.close()


def test_g_deadline_expires_while_persisting_so_the_pre_persist_check_is_not_reused(
    tmp_path: Path,
) -> None:
    world = World(
        tmp_path, persist_jump=4.6
    )  # send_before = agora + 5 s; depois do diário: margem < 0,5 s
    try:
        world.deliver()
        assert world.sends() == []
        assert world.facade.receipts() == [
            {"state": "delivery_unknown", "reason": "send_deadline_exceeded"}
        ]
        assert world.pending() == ()  # incerteza registrada: a entrada é apagada
    finally:
        world.close()


def test_g_window_closes_while_persisting_so_the_pre_persist_check_is_not_reused(
    tmp_path: Path,
) -> None:
    world = World(tmp_path, persist_jump=2.0, send_before_s=60.0)
    try:
        at(world, datetime(2026, 11, 27, 20, 59, 59, tzinfo=UTC))  # 17:59:59
        world.facade.queue = [make_claim(world.clock)]
        world.deliver(world.evidence())
        assert world.sends() == []
        assert world.facade.receipts() == [
            {"state": "delivery_unknown", "reason": "send_deadline_exceeded"}
        ]
    finally:
        world.close()


# ------------------------------------------------------------------ J: falha de diário


def test_j_fsync_failure_on_record_means_zero_send_and_a_best_effort_unknown(
    world: World, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)

    def die(_fd: int) -> None:
        raise OSError(5, "EIO")

    patched = dataclasses.replace(lj._SYSCALLS, fsync=die)
    monkeypatch.setattr(
        lj, "_SYSCALLS", patched
    )  # sweep-ok: o kernel não permite falhar fsync sob demanda
    result = world.deliver()
    monkeypatch.undo()
    assert world.sends() == []
    assert (result.step, result.reason) == (
        ld.DeliveryStep.BLOCKED,
        "journal_unavailable",
    )
    assert world.facade.receipts() == [
        {"state": "delivery_unknown", "reason": "send_deadline_exceeded"}
    ]
    assert ("journal_failed", "write_failed") in codes(caplog)


def test_j_conflicting_entry_for_the_same_attempt_means_zero_send(world: World) -> None:
    world.journal.record_attempt(
        lj.DeliveryAttempt(
            job_id=JOB,
            attempt_id=ATT,
            fence=FENCE + 1,
            intent_hash="f" * 64,
            send_before=stamp(T0),
            prepared_at=stamp(T0),
            state="pending",
        )
    )
    result = world.deliver()
    assert (result.step, result.reason) == (
        ld.DeliveryStep.BLOCKED,
        "journal_unavailable",
    )
    assert world.sends() == []


def test_j_clear_failure_after_a_successful_confirm_keeps_the_entry_for_reconcile(
    world: World, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)

    def die(*_args: object, **_kw: object) -> None:
        raise OSError(5, "EIO")

    monkeypatch.setattr(
        lj, "_SYSCALLS", dataclasses.replace(lj._SYSCALLS, unlink=die)
    )  # sweep-ok: idem
    result = world.deliver()
    monkeypatch.undo()
    assert result.step is ld.DeliveryStep.HANDLED
    assert [a.attempt_id for a in world.pending()] == [ATT]
    assert any(event == "journal_failed" for event, _code in codes(caplog))
    world.reset()
    world.facade.on("confirmReceipt", confirm_reply("already_confirmed"))
    assert world.reconcile().settled == 1
    assert world.pending() == ()
    assert world.sends() == []


# ------------------------------------------------------------------ C: cancelamento e queda em cada etapa


CANCEL_POINTS = [
    # (rótulo, onde pendura, entradas no diário, /send que chegaram ao A1)
    ("claim", "facade:claimDue", 0, 0),
    ("membership", "bridge:chat", 0, 0),
    ("prepare", "facade:prepareIntent", 0, 0),
    ("send", "bridge:send", 1, 0),
    ("receipt", "bridge:receipt", 1, 1),
    ("confirm", "facade:confirmReceipt", 1, 1),
]


def hang_at(
    world: World, point: str, entered: asyncio.Event, loop: asyncio.AbstractEventLoop
) -> None:
    kind, _, name = point.partition(":")
    if kind == "facade":

        async def hang(_body: dict) -> httpx.Response:
            entered.set()
            await asyncio.Event().wait()
            raise AssertionError("unreachable")

        world.facade.on(name, hang)
    else:

        def route(_req: Req) -> Resp:
            loop.call_soon_threadsafe(entered.set)
            return Resp(200, {}, delay=3.0)

        world.bridge_on(name, route)


@pytest.mark.parametrize(("label", "point", "journal_entries", "sends"), CANCEL_POINTS)
def test_c_cancellation_propagates_from_every_await_and_preserves_the_journal(
    world: World, label: str, point: str, journal_entries: int, sends: int
) -> None:
    world.facade.queue = [make_claim(world.clock, owner_jid=OWNER)]

    async def crash() -> None:
        entered = asyncio.Event()
        loop = asyncio.get_running_loop()
        hang_at(world, point, entered, loop)
        task = asyncio.ensure_future(
            world.delivery.deliver_one(evidence=world.evidence())
        )
        await asyncio.wait_for(entered.wait(), 5)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    world.run(crash())
    assert len(world.pending()) == journal_entries
    assert len(world.a1.sent) == sends
    assert len(world.sends()) <= 1
    # nada além do esperado depois do cancelamento
    assert operations(world).count("confirmReceipt") == (1 if label == "confirm" else 0)


@pytest.mark.parametrize(
    ("label", "point", "journal_entries", "sends"), CANCEL_POINTS[3:]
)
def test_c_new_process_after_the_crash_reconciles_without_a_second_send(
    world: World, label: str, point: str, journal_entries: int, sends: int
) -> None:
    async def crash() -> None:
        entered = asyncio.Event()
        loop = asyncio.get_running_loop()
        hang_at(world, point, entered, loop)
        task = asyncio.ensure_future(
            world.delivery.deliver_one(evidence=world.evidence())
        )
        await asyncio.wait_for(entered.wait(), 5)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    world.run(crash())
    sent_before = len(world.a1.sent)
    world.restart()
    world.facade.scripts.clear()
    result = world.reconcile()
    assert result.status is ld.ReconcileStatus.COMPLETE and result.settled == 1
    assert world.pending() == ()
    assert len(world.a1.sent) == sent_before
    assert world.sends() == []
    (receipt,) = world.facade.receipts()
    if label == "send":
        assert receipt == {"state": "delivery_unknown", "reason": "gateway_restart"}
    else:
        assert receipt["state"] == "confirmed" and receipt["message_ids"] == [
            "3EB0SYNTH000001"
        ]


def test_c_cancellation_in_the_polling_sleep_preserves_the_journal(
    world: World,
) -> None:
    async def hang_sleep(_seconds: float) -> None:
        await asyncio.Event().wait()

    world.delivery = ld.LicencasDelivery(
        client=world.client,
        config=world.connector.client,
        bridge=world.bridge,
        journal=world.journal,
        clock=world.clock,
        sleep=hang_sleep,
    )
    world.bridge_on(
        "send", Resp(409, {"error": "attempt_in_progress", "attempt_id": ATT})
    )
    world.sticky["receipt"] = lambda _r: Resp(200, receipt_body(ATT, "in_progress", []))

    async def go() -> None:
        task = asyncio.ensure_future(
            world.delivery.deliver_one(evidence=world.evidence())
        )
        for _ in range(500):
            await asyncio.sleep(0.01)
            if world.receipt_gets():
                break
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    world.run(go())
    assert [a.attempt_id for a in world.pending()] == [ATT]
    assert len(world.sends()) == 1


def test_c_cancellation_during_reconcile_keeps_every_entry(world: World) -> None:
    world.seed()

    async def go() -> None:
        entered = asyncio.Event()
        loop = asyncio.get_running_loop()
        world.bridge_on(
            "receipt",
            lambda _r: (
                loop.call_soon_threadsafe(entered.set),
                Resp(200, {}, delay=3.0),
            )[1],
        )
        task = asyncio.ensure_future(world.delivery.reconcile())
        await asyncio.wait_for(entered.wait(), 5)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    world.run(go())
    assert [a.attempt_id for a in world.pending()] == [ATT]
    assert world.facade.calls == []


# ------------------------------------------------------------------ D21: propriedade


class ModelDb:
    """Modelo mínimo do banco: nova tentativa só para job que nunca chegou a ter intent; senão fica pendente."""

    def __init__(self, world: World) -> None:
        self.world = world
        self.issued: dict[str, set[str]] = {}
        self.intent: set[str] = set()
        self.job = ""
        self.counter = 0

    def new_job(self, index: int) -> None:
        self.job = f"{index:08d}-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
        self.issued[self.job] = set()

    def claim(self, _body: dict) -> httpx.Response:
        if self.job in self.intent:
            return ok({"claims": []})  # unknown/intent: nunca reivindica de novo
        self.counter += 1
        attempt = f"{self.counter:08d}-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
        self.issued[self.job].add(attempt)
        return ok({
            "claims": [
                make_claim(self.world.clock, job_id=self.job, attempt_id=attempt)
            ]
        })

    def prepare(self, body: dict) -> httpx.Response:
        response = self.world.facade.default_prepare(body)
        self.intent.add(body["payload"]["job_id"])
        return response


def test_d21_property_no_two_sends_per_job_and_every_attempt_came_from_a_claim(
    world: World,
) -> None:
    rng = random.Random(20261128)
    db = ModelDb(world)
    world.facade.defaults["claimDue"] = db.claim
    world.facade.defaults["prepareIntent"] = db.prepare
    sent_attempts: set[str] = set()
    for index in range(1, 61):
        db.new_job(index)
        world.clock.now = T0
        world.reset()
        world.a1.ledger.clear()
        world.facade.scripts.clear()
        world.scripts.clear()
        world.sticky.clear()
        facade_noise: list[object] = [
            fail(503, "busy"),
            fail(409, "lease_expired"),
            httpx.ReadTimeout("t"),
            fail(429, "r"),
            ok({"junk": True}),
            "default",
            "default",
            "default",
        ]
        for operation in ("claimDue", "prepareIntent", "confirmReceipt"):
            world.facade.on(operation, *rng.choices(facade_noise, k=rng.randint(0, 3)))
        bridge_noise: list[object] = [
            Resp(503, {"error": "not_connected"}),
            unknown_send([]),
            unknown_send([UNKNOWN_ID], 409),
            lost_response(world),
            Resp(409, {"error": "attempt_in_progress", "attempt_id": "x"}),
            None,
            None,
            None,
        ]
        world.bridge_on(
            "send",
            *[
                (lambda r, n=n: n(r) if callable(n) else n) if n is not None else None
                for n in rng.choices(bridge_noise, k=rng.randint(0, 2))
            ],
        )
        world.bridge_on(
            "receipt",
            *rng.choices(
                [
                    Resp(404, {"error": "unknown_attempt"}),
                    Resp(503, {"error": "x"}),
                    None,
                    None,
                ],
                k=rng.randint(0, 2),
            ),
        )
        for _ in range(2):
            world.deliver()
            world.reconcile()
        per_job = {json.loads(r.body)["attempt_id"] for r in world.sends()}
        counts: dict[str, int] = {}
        for request in world.sends():
            attempt = json.loads(request.body)["attempt_id"]
            counts[attempt] = counts.get(attempt, 0) + 1
        assert all(count == 1 for count in counts.values())
        assert per_job <= db.issued[db.job]
        assert len(per_job) <= 1
        sent_attempts |= per_job
        world.assert_only_allowed_traffic()
    assert sent_attempts  # a propriedade não é vazia: houve envios de verdade
    assert sent_attempts <= {a for issued in db.issued.values() for a in issued}


# ------------------------------------------------------------------ D28: logs


def test_d28_logs_carry_only_event_operation_status_code_and_counts(
    world: World, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    scenarios: list[Callable[[], None]] = [
        lambda: world.bridge_on("send", unknown_send([UNKNOWN_ID])),
        lambda: world.facade.on("confirmReceipt", fail(409, "receipt_conflict")),
        lambda: world.facade.on(
            "prepareIntent", httpx.ReadTimeout("t"), httpx.ReadTimeout("t")
        ),
        lambda: setattr(world.facade, "text", "sem código"),
        lambda: world.bridge_on("send", lost_response(world)),
        lambda: world.facade.on("confirmReceipt", fail(409, "epoch_stale")),
    ]
    for scenario in scenarios:
        world.reset()
        world.a1.ledger.clear()
        world.facade.text = TEXT
        world.facade.queue = [make_claim(world.clock, owner_jid=OWNER)]
        scenario()
        world.deliver()
        world.sticky.clear()
    world.seed(attempt_id="99999999-9999-4999-8999-999999999999")
    world.reconcile()
    assert caplog.records
    for record in caplog.records:
        rendered = (
            record.getMessage() + " " + str(record.args) + " " + str(record.exc_info)
        )
        for sentinel in SENTINELS:
            assert sentinel not in rendered, (sentinel, rendered)
        if record.name == "gateway.licencas_delivery":
            assert re.fullmatch(
                r"licencas_delivery event=[a-z_]+ operation=[A-Za-z_]+ status=\S+ code=[a-z_0-9]+ count=\d+",
                record.getMessage(),
            ), record.getMessage()


def test_d28_no_message_to_the_group_other_than_the_prepared_charge(
    world: World,
) -> None:
    for script in (
        lambda: world.bridge_on("send", Resp(503, {"error": "not_connected"})),
        lambda: world.facade.on("prepareIntent", fail(409, "lease_expired")),
        lambda: world.facade.on("claimDue", fail(503, "unavailable")),
    ):
        world.reset()
        world.facade.queue = [make_claim(world.clock)]
        script()
        world.deliver()
        for request in world.sends():
            assert json.loads(request.body)["message"] == TEXT
    world.assert_only_allowed_traffic()


# ------------------------------------------------------------------ S: contrato estático


def module_tree() -> ast.Module:
    return ast.parse(MODULE.read_text(encoding="utf-8"))


def test_s_module_has_no_io_secret_network_or_attempt_generation() -> None:
    tree = module_tree()
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported |= {a.name.split(".")[0] for a in node.names}
        if isinstance(node, ast.ImportFrom):
            imported.add((node.module or "").split(".")[0])
    forbidden = {
        "os",
        "sys",
        "subprocess",
        "socket",
        "ssl",
        "httpx",
        "requests",
        "urllib",
        "uuid",
        "secrets",
        "random",
        "pathlib",
        "dotenv",
        "yaml",
        "tempfile",
        "shutil",
        "ctypes",
        "pickle",
        "hmac",
        "hashlib",
    }
    assert imported.isdisjoint(forbidden), imported & forbidden
    names = {n.id for n in ast.walk(tree) if isinstance(n, ast.Name)}
    attrs = {n.attr for n in ast.walk(tree) if isinstance(n, ast.Attribute)}
    assert not names & {
        "open",
        "eval",
        "exec",
        "compile",
        "__import__",
        "print",
        "input",
    }
    assert not attrs & {
        "environ",
        "getenv",
        "stat",
        "lstat",
        "open",
        "read_text",
        "read_bytes",
        "uuid4",
    }


def test_s_single_send_call_site_without_reply_to_or_mention() -> None:
    tree = module_tree()
    sends = [
        n
        for n in ast.walk(tree)
        if isinstance(n, ast.Call)
        and isinstance(n.func, ast.Attribute)
        and n.func.attr == "send"
    ]
    assert len(sends) == 1
    keywords = {k.arg: k.value for k in sends[0].keywords}
    assert set(keywords) == {"text", "attempt_id", "reply_to"}
    assert (
        isinstance(keywords["reply_to"], ast.Constant)
        and keywords["reply_to"].value is None
    )
    attr_names = {n.attr for n in ast.walk(tree) if isinstance(n, ast.Attribute)}
    assert not attr_names & {"mention_jid"}
    strings = {
        n.value
        for n in ast.walk(tree)
        if isinstance(n, ast.Constant) and isinstance(n.value, str)
    }
    assert not any(
        s in strings for s in ("/messages", "/send", "/send-media", "/edit", "replyTo")
    )


def test_s_module_never_redefines_existing_validators_or_ports() -> None:
    tree = module_tree()
    defined = {
        n.name
        for n in ast.walk(tree)
        if isinstance(n, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef)
    }
    assert not defined & {
        "delivery_window_open",
        "account_binding_hash",
        "envelope_id_for",
        "sign_request",
        "LicencasClient",
        "DurableBridge",
        "LicencasJournal",
        "DeliveryAttempt",
        "ConfirmedReceipt",
        "OwnerMembership",
    }
    source = MODULE.read_text(encoding="utf-8")
    for marker in ("TODO", "FIXME", "XXX", "type: ignore", "noqa", "pragma: no cover"):
        assert marker not in source


def test_s_public_surface_matches_the_contract() -> None:
    assert {m.name for m in ld.DeliveryStep} == {
        "HANDLED",
        "IDLE",
        "WINDOW_CLOSED",
        "BLOCKED",
    }
    assert {m.name for m in ld.ReconcileStatus} == {
        "COMPLETE",
        "PENDING",
        "BRIDGE_UNAVAILABLE",
    }
    fields = [f.name for f in dataclasses.fields(ld.DeliveryResult)]
    assert fields == ["step", "next_window_at", "reason"]
    assert [f.name for f in dataclasses.fields(ld.DeliveryEvidence)] == [
        "account_proven",
        "health",
        "health_read_at",
    ]
    assert [f.name for f in dataclasses.fields(ld.ReconcileResult)] == [
        "status",
        "settled",
        "remaining",
        "needs_reconcile",
    ]
    signature = inspect.signature(ld.LicencasDelivery.__init__)
    assert list(signature.parameters) == [
        "self",
        "client",
        "config",
        "bridge",
        "journal",
        "clock",
        "sleep",
    ]
    deliver = inspect.signature(ld.LicencasDelivery.deliver_one).parameters["evidence"]
    assert (
        deliver.kind is inspect.Parameter.KEYWORD_ONLY
        and deliver.default is inspect.Parameter.empty
    )


def test_s_constructor_refuses_a_config_of_another_type(world: World) -> None:
    with pytest.raises(ValueError):
        ld.LicencasDelivery(
            client=world.client,
            config=world.connector,
            bridge=world.bridge,
            journal=world.journal,
            clock=world.clock,
        )


OTHER_GROUP = "120363000000000002@g.us"
OTHER_INSTANCE = "5527990000077@s.whatsapp.net"


def _foreign(world: World, **changes: str) -> lc.LicencasClientConfig:
    return dataclasses.replace(world.connector.client, **changes)


def _other_scope(world: World, *, group: str, instance: str) -> object:
    return make_config(
        world.a1.port,
        group=group,
        instance=instance,
        binding=lb.account_binding_hash(instance),
    )


@pytest.mark.parametrize(
    ("group", "instance"),
    [(OTHER_GROUP, INSTANCE), (GROUP, OTHER_INSTANCE)],
    ids=["other_group", "other_account"],
)
def test_s_bridge_scope_differing_from_client_is_refused_before_any_delivery(
    world: World, group: str, instance: str
) -> None:
    async def build_and_close() -> None:
        foreign = lb.DurableBridge(
            _other_scope(world, group=group, instance=instance),
            clock=world.clock.epoch,
        )
        try:
            with pytest.raises(ValueError):
                ld.LicencasDelivery(
                    client=world.client,
                    config=world.connector.client,
                    bridge=foreign,
                    journal=world.journal,
                    clock=world.clock,
                    sleep=world._sleep,
                )
        finally:
            await foreign.aclose()

    world.runner.run(build_and_close())
    assert world.facade.calls == [] and world.a1.requests == []


@pytest.mark.parametrize(
    "changes",
    [
        {"group_jid": OTHER_GROUP},
        {
            "instance_id": OTHER_INSTANCE,
            "account_binding_hash": lb.account_binding_hash(OTHER_INSTANCE),
        },
    ],
    ids=["other_group", "other_account"],
)
def test_s_client_scope_differing_from_config_is_refused_before_any_delivery(
    world: World, changes: dict[str, str]
) -> None:
    async def build_and_close() -> None:
        foreign = lc.LicencasClient(
            _foreign(world, **changes),
            transport=httpx.MockTransport(world.facade.handler),
            clock=world.clock.epoch,
        )
        try:
            with pytest.raises(ValueError):
                ld.LicencasDelivery(
                    client=foreign,
                    config=world.connector.client,
                    bridge=world.bridge,
                    journal=world.journal,
                    clock=world.clock,
                    sleep=world._sleep,
                )
        finally:
            await foreign.aclose()

    world.runner.run(build_and_close())
    assert world.facade.calls == [] and world.a1.requests == []


def test_s_matching_scope_still_constructs(world: World) -> None:
    assert isinstance(world.delivery, ld.LicencasDelivery)


def test_s_naive_clock_is_refused_not_silently_accepted(world: World) -> None:
    naive = ld.LicencasDelivery(
        client=world.client,
        config=world.connector.client,
        bridge=world.bridge,
        journal=world.journal,
        clock=lambda: datetime(2026, 11, 27, 14, 0, 0),
        sleep=world._sleep,
    )
    with pytest.raises(ValueError):
        world.run(naive.deliver_one(evidence=world.evidence()))
    assert world.facade.calls == [] and world.a1.requests == []


def test_s_scope_comes_from_the_injected_config_never_the_caller(world: World) -> None:
    world.deliver()
    for call in world.facade.calls:
        assert call["context"]["group_jid"] == GROUP
        assert call["context"]["instance_id"] == INSTANCE
        assert call["context"]["policy_epoch"] == 3
        assert call["context"]["actor_jid"] is None
        assert call["context"]["observed_at"] == stamp(world.clock.now)
