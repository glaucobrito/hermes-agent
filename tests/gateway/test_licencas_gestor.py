"""Hermes como gestor do grupo de Licenças: registro de resposta, consulta e ciclo de cobrança."""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime, timedelta

import pytest

import gateway.licencas_bridge as lb
import gateway.licencas_client as lc
import gateway.licencas_connector_config as cc
import gateway.licencas_gestor as lg

GROUP = "120363433458879409@g.us"
OTHER_GROUP = "120363000000000001@g.us"
INSTANCE = "5527990000041@s.whatsapp.net"
ANA = "5527990000052@s.whatsapp.net"
STRANGER = "5527990000099@s.whatsapp.net"
TOKEN = "a1" * 20
OTHER_TOKEN = "b2" * 20
CHARGE_ID = "3EB0CHARGE0000000001"
JOB = "11111111-1111-4111-8111-111111111111"
ATTEMPT = "22222222-2222-4222-8222-222222222222"
DOC = "33333333-3333-4333-8333-333333333333"
FOLLOWUP = "44444444-4444-4444-8444-444444444444"
EVENT = "55555555-5555-4555-8555-555555555555"
# Segunda-feira 30/11/2026, 10:00 em Brasília: janela aberta.
OPEN = datetime(2026, 11, 30, 13, 0, 0, tzinfo=UTC)
# Domingo à noite: janela fechada.
CLOSED = datetime(2026, 11, 30, 2, 0, 0, tzinfo=UTC)


def make_config(*, enabled: bool = True) -> cc.ConnectorConfig:
    client = lc.LicencasClientConfig(
        endpoint="https://licencas.invalid/functions/v1/licencas-api",
        signed_pathname="/licencas-api",
        capability="synthetic-capability-" + "0" * 32,
        hmac_key=bytes(range(32)),
        key_id="k1",
        principal_id="hermes-licencas-pilot",
        instance_id=INSTANCE,
        policy_id="0a0a0a0a-1111-4222-8333-444444444444",
        group_jid=GROUP,
        policy_epoch=5,
        account_binding_hash=lb.account_binding_hash(INSTANCE),
    )
    return cc.ConnectorConfig(client=client, enabled=enabled, bridge_url="http://127.0.0.1:3000", state_dir="/var/lib/x")


def rejected(status: int, code: str) -> lc.LicencasRejectedError:
    return lc.LicencasRejectedError(operation="op", request_id=None, status=status, code=code)


def unavailable() -> lc.LicencasUnavailableError:
    return lc.LicencasUnavailableError(operation="op", request_id=None, status=503, code="unavailable")


class Clock:
    def __init__(self, now: datetime = OPEN) -> None:
        self.now = now

    def __call__(self) -> datetime:
        return self.now


class FakeBridge:
    def __init__(self, clock: Clock, members: tuple[str, ...] = (ANA, INSTANCE)) -> None:
        self.clock = clock
        self.members = members
        self.available = True
        self.closed = False
        self.checks = 0

    def _participants(self) -> lb.Participants:
        now = self.clock()
        return lb.Participants(
            jids=frozenset(self.members), checked_at=now.strftime("%Y-%m-%dT%H:%M:%S.%fZ"), checked_epoch=now.timestamp()
        )

    async def membership(self, actor_jid: str) -> lb.MembershipVerdict:
        self.checks += 1
        if not self.available:
            return lb.MembershipVerdict(lb.MembershipKind.UNAVAILABLE, None, "unreachable")
        return self._participants().verdict(actor_jid, now=self.clock().timestamp())

    async def participants(self) -> lb.Participants | None:
        return self._participants() if self.available else None

    async def aclose(self) -> None:
        self.closed = True


class FakePortal:
    """Registra cada chamada e devolve os DTOs do cliente real. ``fail[op]`` é uma fila de exceções."""

    def __init__(self, clock: Clock) -> None:
        self.clock = clock
        self.calls: list[tuple] = []
        self.fail: dict[str, list[Exception]] = {}
        self.state = lc.ProcessingState.CAPTURED
        self.claims: list[lc.Claim] = []
        self.next_window_at: str | None = None
        self.pages: list[lc.FollowupPage] = [lc.FollowupPage(items=(), next_cursor=None)]
        self.intent_text = f"Cobrança do alvará X.\nCódigo: {TOKEN}"
        self.send_before_seconds = 5.0
        self.next_contact: lc.ScheduledContact | None = None
        self.closed = False

    def _maybe_fail(self, op: str) -> None:
        queue = self.fail.get(op)
        if queue:
            raise queue.pop(0)

    def ops(self) -> list[str]:
        return [call[0] for call in self.calls]

    async def aclose(self) -> None:
        self.closed = True

    async def ingest_envelope(self, actor, envelope):
        self.calls.append(("ingest", actor, envelope))
        self._maybe_fail("ingest")
        return lc.IngestReceipt(
            outcome=lc.IngestOutcome.CAPTURED,
            event_id=EVENT,
            envelope_id=actor.envelope_id,
            processing_state=self.state,
            identity_state=lc.IdentityState.TRANSPORT_ATTESTED,
        )

    async def record_reply(self, actor, disposition):
        self.calls.append(("record", actor, disposition))
        self._maybe_fail("record")
        if isinstance(disposition, lc.NeedsClarification):
            return lc.ClarificationReceipt(
                outcome=lc.ClarificationOutcome.NEEDS_CLARIFICATION,
                envelope_id=actor.envelope_id,
                event_id=EVENT,
                processing_state=lc.ProcessingState.NEEDS_CLARIFICATION,
                reason=disposition.reason,
                recorded_at="2026-11-30T13:00:00.000000Z",
            )
        schedule = disposition.patch.next_contact
        contact = self.next_contact
        if contact is None and isinstance(schedule, lc.NextContactSchedule):
            contact = lc.ScheduledContact(job_id=JOB, due_at=schedule.due_at)
        return lc.AppliedReceipt(
            outcome=lc.ApplyOutcome.APPLIED,
            document_id=DOC,
            followup_id=FOLLOWUP,
            event_ids=(EVENT,),
            revision=2,
            agenda_effect=lc.AgendaEffect.SCHEDULED if contact else lc.AgendaEffect.UNCHANGED,
            current_next_contact=contact,
            recorded_at="2026-11-30T13:00:00.000000Z",
            envelope_id=actor.envelope_id,
            identity_state=lc.IdentityState.TRANSPORT_ATTESTED,
        )

    async def query_followups(self, actor, followup_filter, *, limit, cursor):
        self.calls.append(("query", actor, cursor))
        self._maybe_fail("query")
        return self.pages[0 if cursor is None else int(cursor)]

    async def claim_due(self, worker, *, limit, lease_seconds):
        self.calls.append(("claim", limit, lease_seconds))
        self._maybe_fail("claim")
        if self.claims:
            return lc.ClaimResult(claims=(self.claims.pop(0),), next_window_at=None)
        return lc.ClaimResult(claims=(), next_window_at=self.next_window_at)

    async def prepare_intent(self, worker, attempt, membership):
        self.calls.append(("prepare", attempt, membership))
        self._maybe_fail("prepare")
        now = self.clock()
        return lc.PreparedIntent(
            attempt_id=attempt.attempt_id,
            fence=attempt.fence,
            lease_until=(now + timedelta(seconds=60)).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
            send_before=(now + timedelta(seconds=self.send_before_seconds)).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
            intent_hash="c3" * 32,
            group_jid=GROUP,
            mention_jid=None,
            text=self.intent_text,
            correlation_token=TOKEN,
        )

    async def confirm_receipt(self, worker, attempt, receipt):
        self.calls.append(("confirm", attempt, receipt))
        self._maybe_fail("confirm")
        confirmed = isinstance(receipt, lc.ConfirmedReceipt)
        return lc.ReceiptConfirmation(
            outcome=lc.ReceiptOutcome.CONFIRMED if confirmed else lc.ReceiptOutcome.RECORDED_UNKNOWN,
            state=lc.ReceiptState.CONFIRMED if confirmed else lc.ReceiptState.DELIVERY_UNKNOWN,
            event_id=EVENT,
            message_ids=receipt.message_ids if confirmed else (),
        )


class World:
    def __init__(self, tmp_path, now: datetime = OPEN) -> None:
        self.clock = Clock(now)
        self.portal = FakePortal(self.clock)
        self.bridge = FakeBridge(self.clock)
        self.journal = lg.Journal(tmp_path / "licencas-gestor")
        self.sent: list[tuple[str, str]] = []
        self.send_result: tuple[str, ...] | None = (CHARGE_ID,)
        self.health: dict | None = {
            "status": "connected", "mode": "bot", "allowedGroupChats": [GROUP], "messagesPollAgeMs": 900,
            "durable": {"enabled": False},
        }
        self.slept: list[float] = []
        self.gateway_block: str | None = None

    async def _send(self, bridge_url, chat_id, text):
        self.sent.append((chat_id, text))
        return self.send_result

    async def _health(self, bridge_url):
        return self.health

    async def _sleep(self, seconds):
        self.slept.append(seconds)

    def gestor(self) -> lg.Gestor:
        return lg.Gestor(
            make_config(),
            journal=self.journal,
            portal=lambda: self.portal,
            bridge=lambda: self.bridge,
            send=self._send,
            health=self._health,
            gateway_ready=lambda group: self.gateway_block,
            now=self.clock,
            sleep=self._sleep,
        )

    def charge_sent(self, token: str = TOKEN, message_id: str = CHARGE_ID, days_ago: int = 0) -> None:
        sent_at = (self.clock() - timedelta(days=days_ago, minutes=1)).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        self.journal.settle(
            f"seed-{message_id}",
            {"token": token, "message_ids": [message_id], "text": f"Cobrança {token[:4]}", "sent_at": sent_at,
             "answered_at": None},
        )

    def claim(self, n: int = 1) -> None:
        for index in range(n):
            self.portal.claims.append(
                lc.Claim(
                    job_id=JOB, attempt_id=ATTEMPT[:-1] + str(index), fence=index + 1,
                    lease_until="2026-11-30T13:01:00.000000Z", followup_id=FOLLOWUP, revision=1, epoch=5,
                    owner_jid=None,
                )
            )


@pytest.fixture
def world(tmp_path) -> World:
    return World(tmp_path)


def message(text: str = "estou vendo com a prefeitura", *, quote: str | None = CHARGE_ID, sender: str = ANA,
            chat: str = GROUP, message_id: str = "3EB0REPLY00000000001") -> lg.GroupMessage:
    return lg.GroupMessage(
        chat_id=chat, message_id=message_id, sender_jid=sender, sender_name="Ana", text=text,
        sent_at=OPEN - timedelta(seconds=3), received_at=OPEN - timedelta(seconds=2),
        quote_id=quote, quote_actor=INSTANCE if quote else None,
    )


def run(coro):
    return asyncio.run(coro)


# ---------------------------------------------------------------- registrar


def test_reply_quoting_the_charge_is_recorded_once_with_summary_and_return_date(world):
    world.charge_sent()

    result = run(world.gestor().registrar(message(), resumo="Aguardando a prefeitura.", retorno_em_dias=15))

    assert world.portal.ops() == ["ingest", "record"]
    _, actor, envelope = world.portal.calls[0]
    assert actor.actor_jid == ANA and actor.wa_message_id == "3EB0REPLY00000000001"
    assert actor.membership.is_current_member is True
    assert actor.phone is not None and actor.phone.e164 == "+5527990000052"
    assert envelope.text == "estou vendo com a prefeitura" and envelope.quote_message_id == CHARGE_ID
    _, record_actor, disposition = world.portal.calls[1]
    assert record_actor.envelope_id == actor.envelope_id
    assert disposition.correlation == lc.ReplyCorrelation(quote_message_id=CHARGE_ID, token=TOKEN)
    assert disposition.patch.blocker_summary == "Aguardando a prefeitura."
    assert disposition.patch.operational_status is lc.UNSET
    assert disposition.patch.next_contact == lc.NextContactSchedule(
        due_at="2026-12-15T07:30:00-03:00", timezone="America/Sao_Paulo"
    )
    assert result == {"registrado": True, "ja_estava_registrado": False, "proxima_cobranca": "15/12/2026"}
    assert world.journal.snapshot()["charges"][0]["answered_at"] is not None
    assert world.portal.closed and world.bridge.closed


def test_envelope_id_is_stable_per_message_and_differs_between_messages(world):
    world.charge_sent()
    world.portal.fail["record"] = [unavailable()]
    gestor = world.gestor()

    with pytest.raises(lg.GestorError):
        run(gestor.registrar(message(), resumo="Primeira."))
    run(gestor.registrar(message(), resumo="Primeira."))
    run(gestor.registrar(message(message_id="3EB0REPLY00000000002", quote=None, text=f"{TOKEN} ok"), resumo="Outra."))

    ids = [call[1].envelope_id for call in world.portal.calls if call[0] == "ingest"]
    assert ids[0] == ids[1] != ids[2]
    assert all(len(i) == 64 for i in ids)


def test_summary_without_date_keeps_the_agenda_untouched(world):
    world.charge_sent()

    result = run(world.gestor().registrar(message(), resumo="Protocolo feito.", situacao="aguardando_orgao_publico"))

    patch = world.portal.calls[1][2].patch
    assert patch.next_contact is lc.UNSET
    assert patch.operational_status is lc.OperationalStatus.WAITING_PUBLIC_AGENCY
    assert result["proxima_cobranca"] is None


def test_return_date_is_scheduled_at_window_opening_of_that_day(world):
    world.charge_sent()

    result = run(world.gestor().registrar(message(), resumo="Protocolo sai dia 15.", data_retorno="2026-12-15"))

    assert world.portal.calls[1][2].patch.next_contact == lc.NextContactSchedule(
        due_at="2026-12-15T07:30:00-03:00", timezone="America/Sao_Paulo"
    )
    assert result["proxima_cobranca"] == "15/12/2026"


def test_days_are_counted_from_when_the_person_wrote(tmp_path):
    """Written at 23:50 in Brasília, handled after midnight: "15 dias" still counts from the day it was said."""
    world = World(tmp_path, now=datetime(2026, 12, 1, 3, 20, tzinfo=UTC))  # 00:20 de 01/12 em Brasília
    world.charge_sent(days_ago=1)
    late_night = lg.GroupMessage(
        chat_id=GROUP, message_id="3EB0REPLY00000000008", sender_jid=ANA, sender_name="Ana", text="15 dias",
        sent_at=datetime(2026, 12, 1, 2, 50, tzinfo=UTC), received_at=datetime(2026, 12, 1, 2, 51, tzinfo=UTC),
        quote_id=CHARGE_ID, quote_actor=INSTANCE,
    )

    run(world.gestor().registrar(late_night, resumo="15 dias.", retorno_em_dias=15))

    assert world.portal.calls[1][2].patch.next_contact.due_at == "2026-12-15T07:30:00-03:00"


def test_a_return_day_that_has_already_arrived_is_refused(tmp_path):
    world = World(tmp_path, now=datetime(2026, 12, 3, 13, 0, tzinfo=UTC))
    world.charge_sent(days_ago=3)
    stale = lg.GroupMessage(
        chat_id=GROUP, message_id="3EB0REPLY00000000009", sender_jid=ANA, sender_name="Ana", text="amanhã",
        sent_at=datetime(2026, 12, 1, 13, 0, tzinfo=UTC), received_at=datetime(2026, 12, 1, 13, 0, tzinfo=UTC),
        quote_id=CHARGE_ID, quote_actor=INSTANCE,
    )

    with pytest.raises(lg.GestorError) as error:
        run(world.gestor().registrar(stale, resumo="Amanhã.", retorno_em_dias=1))

    assert error.value.code == "retorno_invalido"
    assert world.portal.calls == []


def test_tomorrow_is_counted_in_brasilia_not_utc(tmp_path):
    # 01/12 01:30 UTC ainda é 30/11 22:30 em Brasília: "amanhã" é 01/12.
    world = World(tmp_path, now=datetime(2026, 12, 1, 1, 30, tzinfo=UTC))
    world.charge_sent()

    run(world.gestor().registrar(message(), resumo="Amanhã.", retorno_em_dias=1))

    assert world.portal.calls[1][2].patch.next_contact.due_at == "2026-12-01T07:30:00-03:00"


def test_reply_that_points_to_nothing_is_never_guessed(world):
    """One charge open or several: without a quote, a code or a conversation, the tool does not pick."""
    world.charge_sent()
    gestor = world.gestor()

    with pytest.raises(lg.GestorError) as error:
        run(gestor.registrar(message("15 dias", quote=None), resumo="Retornar em 15 dias.", retorno_em_dias=15))

    assert error.value.code == "sem_referencia"
    assert "licencas_cobrancas_abertas" in error.value.detail
    assert world.portal.calls == []


def test_the_model_can_name_the_charge_when_nothing_else_points_to_one(world):
    world.charge_sent()
    world.charge_sent(OTHER_TOKEN, "3EB0CHARGE0000000002")

    run(world.gestor().registrar(message(quote=None), resumo="Em andamento.", codigo=OTHER_TOKEN))

    assert world.portal.calls[1][2].correlation == lc.ReplyCorrelation(quote_message_id=None, token=OTHER_TOKEN)
    assert [c["codigo"] for c in world.gestor().cobrancas_abertas()] == [TOKEN]


def test_code_typed_in_the_message_identifies_the_charge(world):
    world.charge_sent()
    world.charge_sent(OTHER_TOKEN, "3EB0CHARGE0000000002")

    run(world.gestor().registrar(message(f"sobre {OTHER_TOKEN}: ok", quote=None), resumo="Ok."))

    assert world.portal.calls[1][2].correlation.token == OTHER_TOKEN


def _seen(text, *, quote=None, sender=ANA, message_id, minutes_ago=1, chat=GROUP):
    """A group message the adapter saw earlier in this conversation."""
    lg.remember_group_message({
        "messageId": message_id, "chatId": chat, "senderId": sender, "senderName": "x", "isGroup": True,
        "body": text, "quotedMessageId": quote, "quotedParticipant": INSTANCE if quote else None,
        "timestamp": int((OPEN - timedelta(minutes=minutes_ago)).timestamp()),
    })
    stored = lg.recent_message(chat, message_id)
    object.__setattr__(stored, "received_at", OPEN - timedelta(minutes=minutes_ago))
    return stored


@pytest.fixture(autouse=True)
def _fresh_conversation():
    for memory in (lg._recent, lg._bot_messages, lg._registered):
        memory.clear()
    yield
    for memory in (lg._recent, lg._bot_messages, lg._registered):
        memory.clear()


BOT_QUESTION = "3EB0BOTQUESTION00001"


def test_follow_up_goes_to_the_charge_this_person_was_answering(world):
    """Three charges open; Ana quoted one, the bot asked for the days, Ana answers without quoting."""
    world.charge_sent()
    world.charge_sent(OTHER_TOKEN, "3EB0CHARGE0000000002")
    world.charge_sent("c3" * 20, "3EB0CHARGE0000000003")
    _seen("estou vendo com a prefeitura", quote="3EB0CHARGE0000000002", message_id="3EB0REPLY00000000001", minutes_ago=5)
    _seen("outro assunto", quote=CHARGE_ID, sender=STRANGER, message_id="3EB0OTHERPERSON00001", minutes_ago=2)

    run(world.gestor().registrar(
        message("15 dias", quote=None, message_id="3EB0REPLY00000000002"), resumo="Vendo com a prefeitura.",
        retorno_em_dias=15,
    ))

    assert world.portal.calls[1][2].correlation == lc.ReplyCorrelation(quote_message_id=None, token=OTHER_TOKEN)


def test_reply_quoting_the_bots_question_continues_the_persons_conversation(world):
    """People answer "15 dias" by replying to the question the bot asked."""
    world.charge_sent()
    world.charge_sent(OTHER_TOKEN, "3EB0CHARGE0000000002")
    _seen("estou vendo", quote="3EB0CHARGE0000000002", message_id="3EB0REPLY00000000001", minutes_ago=5)
    lg.remember_bot_message(GROUP, BOT_QUESTION)

    run(world.gestor().registrar(
        message("15 dias", quote=BOT_QUESTION, message_id="3EB0REPLY00000000002"), resumo="Vendo.", retorno_em_dias=15,
    ))

    tried = [c[2].correlation for c in world.portal.calls if c[0] == "record"]
    assert tried == [lc.ReplyCorrelation(quote_message_id=None, token=OTHER_TOKEN)]


def test_reply_quoting_the_bots_question_with_no_conversation_is_not_guessed(world):
    world.charge_sent()
    lg.remember_bot_message(GROUP, BOT_QUESTION)

    with pytest.raises(lg.GestorError) as error:
        run(world.gestor().registrar(message("15 dias", quote=BOT_QUESTION), resumo="Vendo.", retorno_em_dias=15))

    assert error.value.code == "sem_referencia"


def test_quote_the_journal_does_not_know_is_left_for_the_portal_to_decide(world):
    """A charge sent before the cutover: the Portal knows its id, the local journal does not."""
    world.charge_sent(OTHER_TOKEN, "3EB0CHARGE0000000002")
    old_charge = "3EB0OLDCONNECTOR0001"

    run(world.gestor().registrar(message(quote=old_charge), resumo="Em andamento."))

    tried = [c[2].correlation for c in world.portal.calls if c[0] == "record"]
    assert tried == [lc.ReplyCorrelation(quote_message_id=old_charge, token=None)]
    assert world.journal.snapshot()["charges"][0]["answered_at"] is None, "the newer charge was not touched"


def test_quote_the_portal_rejects_never_lands_on_another_charge(world):
    """Quoting a colleague's message is not an answer to the only open charge."""
    world.charge_sent()
    _seen("estou vendo", quote=CHARGE_ID, message_id="3EB0REPLY00000000001", minutes_ago=45)
    world.portal.fail["record"] = [rejected(400, "invalid_correlation")]

    with pytest.raises(lg.GestorError) as error:
        run(world.gestor().registrar(
            message(quote="3EB0SOMEONEELSE00001", message_id="3EB0REPLY00000000002"), resumo="Em andamento."
        ))

    assert error.value.code == "cobranca_nao_identificada"
    tried = [c[2] for c in world.portal.calls if c[0] == "record"]
    assert tried == [
        lc.ApplyReply(
            correlation=lc.ReplyCorrelation(quote_message_id="3EB0SOMEONEELSE00001", token=None),
            patch=tried[0].patch,
        ),
        lc.NeedsClarification(lc.ClarificationReason.CORRELATION_INVALID),
    ]
    assert world.journal.snapshot()["charges"][0]["answered_at"] is None


def test_follow_up_to_an_unknown_quote_offers_that_quote_and_nothing_else(world):
    """Ana quoted a charge older than the journal, the bot asked for the days, Ana answers plainly."""
    world.charge_sent(OTHER_TOKEN, "3EB0CHARGE0000000002")
    old_charge = "3EB0OLDCONNECTOR0001"
    _seen("estou vendo", quote=old_charge, message_id="3EB0REPLY00000000001", minutes_ago=5)

    run(world.gestor().registrar(
        message("15 dias", quote=None, message_id="3EB0REPLY00000000002"), resumo="Vendo.", retorno_em_dias=15,
    ))

    tried = [c[2].correlation for c in world.portal.calls if c[0] == "record"]
    assert tried == [lc.ReplyCorrelation(quote_message_id=old_charge, token=None)]


def test_an_old_unrelated_quote_is_not_a_conversation(world):
    """Ana replied to a colleague in the morning; her plain message in the afternoon points to nothing."""
    world.charge_sent()
    _seen("valeu João", quote="3EB0SOMEONEELSE00001", message_id="3EB0REPLY00000000001", minutes_ago=4 * 60)
    plain = message("já protocolei, cobra em 10 dias", quote=None, message_id="3EB0REPLY00000000002")

    with pytest.raises(lg.GestorError) as error:
        run(world.gestor().registrar(plain, resumo="Protocolado.", retorno_em_dias=10))
    assert error.value.code == "sem_referencia"

    run(world.gestor().registrar(plain, resumo="Protocolado.", retorno_em_dias=10, codigo=TOKEN))
    assert world.portal.calls[1][2].correlation == lc.ReplyCorrelation(quote_message_id=None, token=TOKEN)


def test_explicit_quote_goes_to_the_portal_together_with_the_code_in_the_text(world):
    """Like the connector: the transport quote is never dropped in favour of a pasted code."""
    world.charge_sent(OTHER_TOKEN, "3EB0CHARGE0000000002")
    old_charge = "3EB0OLDCONNECTOR0001"

    run(world.gestor().registrar(message(f"segue: {OTHER_TOKEN}", quote=old_charge), resumo="Em andamento."))

    assert world.portal.calls[1][2].correlation == lc.ReplyCorrelation(quote_message_id=old_charge, token=OTHER_TOKEN)


def test_quote_of_one_charge_with_the_code_of_another_is_refused(world):
    world.charge_sent()
    world.charge_sent(OTHER_TOKEN, "3EB0CHARGE0000000002")

    with pytest.raises(lg.GestorError) as error:
        run(world.gestor().registrar(message(f"código {OTHER_TOKEN}", quote=CHARGE_ID), resumo="Em andamento."))

    assert error.value.code == "mensagem_ambigua"
    assert world.portal.calls == []


def test_several_codes_in_one_message_are_refused(world):
    world.charge_sent()
    world.charge_sent(OTHER_TOKEN, "3EB0CHARGE0000000002")

    with pytest.raises(lg.GestorError) as error:
        run(world.gestor().registrar(message(f"{TOKEN} e {OTHER_TOKEN}", quote=None), resumo="Em andamento."))

    assert error.value.code == "mensagem_ambigua"
    assert world.portal.calls == []


def test_code_in_a_reply_to_the_bots_question_is_used(world):
    world.charge_sent()
    world.charge_sent(OTHER_TOKEN, "3EB0CHARGE0000000002")
    lg.remember_bot_message(GROUP, BOT_QUESTION)

    run(world.gestor().registrar(message(f"é a {OTHER_TOKEN}, 15 dias", quote=BOT_QUESTION), resumo="Ok."))

    assert world.portal.calls[1][2].correlation == lc.ReplyCorrelation(quote_message_id=None, token=OTHER_TOKEN)


def test_charge_the_portal_calls_stale_leaves_the_open_list(world):
    """Answered or changed outside this process: it must stop attracting replies here."""
    world.charge_sent()
    world.charge_sent(OTHER_TOKEN, "3EB0CHARGE0000000002")
    world.portal.fail["record"] = [rejected(409, "correlation_stale")]

    with pytest.raises(lg.GestorError):
        run(world.gestor().registrar(message(quote=CHARGE_ID), resumo="Em andamento."))

    assert [c["codigo"] for c in world.gestor().cobrancas_abertas()] == [OTHER_TOKEN]


def test_bridge_readiness_is_read_without_touching_the_health_contract(monkeypatch):
    """The durable connector validates the exact shape of /health; the new facts live elsewhere."""
    import httpx

    seen = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.url.path)
        if request.url.path == "/health":
            return httpx.Response(200, json={"status": "connected", "queueLength": 0, "uptime": 1.0,
                                             "durable": {"enabled": False}})
        if request.url.path == "/inbound-policy":
            return httpx.Response(200, json={"mode": "bot", "allowedGroupChats": [GROUP]})
        return httpx.Response(404)

    real_client = httpx.AsyncClient
    monkeypatch.setattr(
        lg.httpx, "AsyncClient", lambda **kwargs: real_client(transport=httpx.MockTransport(handler), **kwargs)
    )

    health = run(lg.bridge_health("http://127.0.0.1:3000"))

    assert seen == ["/health", "/inbound-policy"]
    assert health == {"status": "connected", "queueLength": 0, "uptime": 1.0, "durable": {"enabled": False},
                      "mode": "bot", "allowedGroupChats": [GROUP]}


def test_bridge_without_the_policy_route_reports_no_mode(monkeypatch):
    import httpx

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/health":
            return httpx.Response(200, json={"status": "connected", "durable": {"enabled": False}})
        return httpx.Response(404)

    real_client = httpx.AsyncClient
    monkeypatch.setattr(
        lg.httpx, "AsyncClient", lambda **kwargs: real_client(transport=httpx.MockTransport(handler), **kwargs)
    )

    health = run(lg.bridge_health("http://127.0.0.1:3000"))

    assert health == {"status": "connected", "durable": {"enabled": False}}


def test_code_from_the_model_cannot_override_what_the_message_points_to(world):
    """Ana quoted charge A; a code for charge B must not move her answer to B."""
    world.charge_sent()
    world.charge_sent(OTHER_TOKEN, "3EB0CHARGE0000000002")
    gestor = world.gestor()

    with pytest.raises(lg.GestorError) as error:
        run(gestor.registrar(message(quote=CHARGE_ID), resumo="Em andamento.", codigo=OTHER_TOKEN))
    assert error.value.code == "codigo_conflitante"
    assert world.portal.calls == []

    with pytest.raises(lg.GestorError) as error:
        run(gestor.registrar(message(quote="3EB0SOMEONEELSE00001"), resumo="Em andamento.", codigo=OTHER_TOKEN))
    assert error.value.code == "codigo_conflitante"

    run(gestor.registrar(message(quote=CHARGE_ID), resumo="Em andamento.", codigo=TOKEN))
    assert world.portal.calls[1][2].correlation == lc.ReplyCorrelation(quote_message_id=CHARGE_ID, token=TOKEN)


def test_code_from_the_model_cannot_override_the_charge_of_the_conversation(world):
    """Ana quoted charge A an hour ago; now she answers the bot's question. A code for B is refused."""
    world.charge_sent()
    world.charge_sent(OTHER_TOKEN, "3EB0CHARGE0000000002")
    _seen("estou vendo", quote=CHARGE_ID, message_id="3EB0REPLY00000000001", minutes_ago=60)
    lg.remember_bot_message(GROUP, BOT_QUESTION)
    follow_up = message("15 dias", quote=BOT_QUESTION, message_id="3EB0REPLY00000000002")

    with pytest.raises(lg.GestorError) as error:
        run(world.gestor().registrar(follow_up, resumo="Vendo.", retorno_em_dias=15, codigo=OTHER_TOKEN))
    assert error.value.code == "codigo_conflitante"
    assert world.portal.calls == []

    run(world.gestor().registrar(follow_up, resumo="Vendo.", retorno_em_dias=15, codigo=TOKEN))
    assert world.portal.calls[1][2].correlation.token == TOKEN


def test_a_message_records_one_charge_only(world):
    """A second registrar call in the same turn would reuse the same message for another reply."""
    world.charge_sent()
    gestor = world.gestor()
    run(gestor.registrar(message(), resumo="Em andamento.", retorno_em_dias=10))
    calls = len(world.portal.calls)

    with pytest.raises(lg.GestorError) as error:
        run(world.gestor().registrar(message(), resumo="Outra resposta.", retorno_em_dias=20))

    assert error.value.code == "mensagem_ja_registrada"
    assert len(world.portal.calls) == calls


def test_a_failed_registration_can_be_tried_again_with_the_same_message(world):
    world.charge_sent()
    world.portal.fail["ingest"] = [unavailable()]
    with pytest.raises(lg.GestorError):
        run(world.gestor().registrar(message(), resumo="Em andamento."))

    assert run(world.gestor().registrar(message(), resumo="Em andamento."))["registrado"] is True


def test_retry_after_a_burst_is_accepted(world):
    """After being asked to answer one charge at a time, the fresh quoted reply must go through."""
    world.charge_sent()
    world.charge_sent(OTHER_TOKEN, "3EB0CHARGE0000000002")
    _seen("a primeira ok", quote=CHARGE_ID, message_id="3EB0REPLY00000000001", minutes_ago=3)
    _seen("a segunda na prefeitura", quote="3EB0CHARGE0000000002", message_id="3EB0REPLY00000000002", minutes_ago=3)

    run(world.gestor().registrar(
        message("a primeira está ok, 10 dias", quote=CHARGE_ID, message_id="3EB0REPLY00000000003"),
        resumo="Ok.", retorno_em_dias=10,
    ))

    assert world.portal.calls[1][2].correlation.token == TOKEN


def test_replies_to_different_charges_in_a_burst_are_not_recorded_blindly(world):
    """Messages sent in quick succession can reach the model as one turn: the tool cannot tell which
    one the model is recording, so it records none until they come one at a time."""
    world.charge_sent()
    world.charge_sent(OTHER_TOKEN, "3EB0CHARGE0000000002")
    first = _seen("o primeiro está ok", quote=CHARGE_ID, message_id="3EB0REPLY00000000001", minutes_ago=1)
    _seen("o segundo está na prefeitura, 20 dias", quote="3EB0CHARGE0000000002",
          message_id="3EB0REPLY00000000002", minutes_ago=0)

    with pytest.raises(lg.GestorError) as error:
        run(world.gestor().registrar(first, resumo="Na prefeitura.", retorno_em_dias=20))

    assert error.value.code == "respostas_em_sequencia"
    assert world.portal.calls == []


def test_burst_is_detected_across_the_two_ids_of_the_same_person(world, monkeypatch):
    """The gateway puts a phone JID and its LID in one session; the burst check must see one person."""
    world.charge_sent()
    world.charge_sent(OTHER_TOKEN, "3EB0CHARGE0000000002")
    lid = "267383306489914@lid"
    monkeypatch.setattr(
        lg, "canonical_whatsapp_identifier", lambda jid: "5527990000052" if jid in (ANA, lid) else jid.split("@")[0]
    )
    first = _seen("o primeiro está ok", quote=CHARGE_ID, message_id="3EB0REPLY00000000001", minutes_ago=1)
    _seen("o segundo na prefeitura", quote="3EB0CHARGE0000000002", sender=lid,
          message_id="3EB0REPLY00000000002", minutes_ago=0)

    with pytest.raises(lg.GestorError) as error:
        run(world.gestor().registrar(first, resumo="Ok.", retorno_em_dias=10))

    assert error.value.code == "respostas_em_sequencia"
    assert world.portal.calls == []


def test_a_later_message_that_is_itself_ambiguous_blocks_the_burst(world):
    """It quotes charge B and carries the code of another: it is not a plain continuation of A."""
    world.charge_sent()
    world.charge_sent(OTHER_TOKEN, "3EB0CHARGE0000000002")
    third = "c3" * 20
    world.charge_sent(third, "3EB0CHARGE0000000003")
    first = _seen("o primeiro está ok", quote=CHARGE_ID, message_id="3EB0REPLY00000000001", minutes_ago=1)
    _seen(f"e esta {third} em 20 dias", quote="3EB0CHARGE0000000002", message_id="3EB0REPLY00000000002",
          minutes_ago=0)

    with pytest.raises(lg.GestorError) as error:
        run(world.gestor().registrar(first, resumo="Ok.", retorno_em_dias=10))

    assert error.value.code == "respostas_em_sequencia"
    assert world.portal.calls == []


def test_burst_about_the_same_charge_is_fine(world):
    world.charge_sent()
    world.charge_sent(OTHER_TOKEN, "3EB0CHARGE0000000002")
    current = _seen("estou vendo", quote=CHARGE_ID, message_id="3EB0REPLY00000000001", minutes_ago=2)
    _seen("e cobra em 15 dias", quote=None, message_id="3EB0REPLY00000000003", minutes_ago=1)
    _seen("isso", quote=CHARGE_ID, message_id="3EB0REPLY00000000004", minutes_ago=0)
    _seen("outra pessoa, outra cobrança", quote="3EB0CHARGE0000000002", sender=STRANGER,
          message_id="3EB0OTHERPERSON00001", minutes_ago=0)

    run(world.gestor().registrar(current, resumo="Em andamento.", retorno_em_dias=15))

    assert world.portal.calls[1][2].correlation.token == TOKEN


def test_a_later_reply_blocks_however_long_the_turn_took(world):
    """A long agent turn can merge replies sent many minutes apart; elapsed time proves nothing."""
    world.charge_sent(days_ago=1)
    world.charge_sent(OTHER_TOKEN, "3EB0CHARGE0000000002", days_ago=1)
    current = _seen("a primeira ok", quote=CHARGE_ID, message_id="3EB0REPLY00000000001", minutes_ago=45)
    _seen("a segunda na prefeitura", quote="3EB0CHARGE0000000002", message_id="3EB0REPLY00000000002", minutes_ago=5)

    with pytest.raises(lg.GestorError) as error:
        run(world.gestor().registrar(current, resumo="Ok.", retorno_em_dias=10))

    assert error.value.code == "respostas_em_sequencia"


def test_a_later_reply_to_an_answered_charge_also_blocks_the_burst(world):
    """Answered or not, the later message is about another charge and the model saw both texts."""
    world.charge_sent()
    world.charge_sent(OTHER_TOKEN, "3EB0CHARGE0000000002")
    world.journal.mark_answered(OTHER_TOKEN, "2026-11-30T12:00:00.000000Z")
    current = _seen("estou vendo", quote=CHARGE_ID, message_id="3EB0REPLY00000000001", minutes_ago=2)
    _seen("sobre a outra: na verdade 30 dias", quote="3EB0CHARGE0000000002", message_id="3EB0REPLY00000000002",
          minutes_ago=1)

    with pytest.raises(lg.GestorError) as error:
        run(world.gestor().registrar(current, resumo="Em andamento.", retorno_em_dias=30))

    assert error.value.code == "respostas_em_sequencia"
    assert world.portal.calls == []


def test_an_older_open_charge_is_not_revived_after_the_subject_changed(world):
    """A is open and older. Ana then quoted and answered B. Her plain follow-up is about B, not A."""
    world.charge_sent(days_ago=1)
    world.charge_sent(OTHER_TOKEN, "3EB0CHARGE0000000002", days_ago=1)
    world.journal.mark_answered(OTHER_TOKEN, "2026-11-30T12:40:00.000000Z")
    _seen("sobre a primeira, estou vendo", quote=CHARGE_ID, message_id="3EB0REPLY00000000001", minutes_ago=120)
    _seen("a segunda está na prefeitura, 20 dias", quote="3EB0CHARGE0000000002",
          message_id="3EB0REPLY00000000002", minutes_ago=20)

    with pytest.raises(lg.GestorError) as error:
        run(world.gestor().registrar(
            message("na verdade 30 dias", quote=None, message_id="3EB0REPLY00000000003"),
            resumo="30 dias.", retorno_em_dias=30,
        ))

    assert error.value.code == "sem_referencia"
    assert world.portal.calls == []


def test_charge_timing_uses_when_the_person_wrote_not_when_the_bridge_delivered(world):
    """The message sat in the bridge queue; meanwhile a charge went out. It still cannot answer it."""
    world.charge_sent()
    wrote_at = OPEN - timedelta(minutes=10)
    queued = lg.GroupMessage(
        chat_id=GROUP, message_id="3EB0REPLY00000000007", sender_jid=ANA, sender_name="Ana", text="10 dias",
        sent_at=wrote_at, received_at=OPEN, quote_id=None, quote_actor=None,
    )

    with pytest.raises(lg.GestorError) as error:
        run(world.gestor().registrar(queued, resumo="Ok.", retorno_em_dias=10, codigo=TOKEN))

    assert error.value.code == "codigo_conflitante"


def test_a_charge_sent_after_the_message_cannot_be_what_it_answers(world):
    """The timer sends a new charge while an earlier plain message is still being handled."""
    world.charge_sent()
    earlier = message("já vi isso, 10 dias", quote=None, message_id="3EB0REPLY00000000003")
    late = (OPEN + timedelta(minutes=1)).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    world.journal.settle("seed-late", {"token": OTHER_TOKEN, "message_ids": ["3EB0CHARGE0000000009"],
                                       "text": "x", "sent_at": late, "answered_at": None})

    with pytest.raises(lg.GestorError) as error:
        run(world.gestor().registrar(earlier, resumo="Ok.", retorno_em_dias=10, codigo=OTHER_TOKEN))
    assert error.value.code == "codigo_conflitante"
    assert world.portal.calls == []

    run(world.gestor().registrar(earlier, resumo="Ok.", retorno_em_dias=10, codigo=TOKEN))
    assert world.portal.calls[1][2].correlation.token == TOKEN


def test_an_answered_charge_is_not_an_implicit_anchor(world):
    """Ana answered charge A an hour ago; her plain reply now does not inherit A."""
    world.charge_sent(days_ago=1)
    world.journal.mark_answered(TOKEN, "2026-11-30T12:00:00.000000Z")
    _seen("a primeira está ok", quote=CHARGE_ID, message_id="3EB0REPLY00000000001", minutes_ago=60)
    world.charge_sent(OTHER_TOKEN, "3EB0CHARGE0000000002")

    with pytest.raises(lg.GestorError) as error:
        run(world.gestor().registrar(
            message("a outra também, 10 dias", quote=None, message_id="3EB0REPLY00000000002"),
            resumo="Ok.", retorno_em_dias=10,
        ))

    assert error.value.code == "sem_referencia"


def test_reply_to_a_charge_whose_receipt_is_still_pending_is_deferred(world):
    """The message is out but the Portal has not taken its receipt yet: a reply cannot be recorded."""
    world.claim()
    world.portal.fail["confirm"] = [unavailable()]
    run(world.gestor().cobrar())
    world.portal.calls.clear()

    with pytest.raises(lg.GestorError) as error:
        run(world.gestor().registrar(message(quote=CHARGE_ID), resumo="Em andamento."))
    assert error.value.code == "cobranca_sem_recibo"
    assert world.portal.calls == []

    run(world.gestor().cobrar())
    world.portal.calls.clear()
    run(world.gestor().registrar(message(quote=CHARGE_ID), resumo="Em andamento."))
    assert world.portal.calls[1][2].correlation == lc.ReplyCorrelation(quote_message_id=CHARGE_ID, token=TOKEN)


def test_bot_messages_are_remembered_per_chat_and_bounded():
    lg._bot_messages.clear()

    lg.remember_bot_message(GROUP, BOT_QUESTION)
    lg.remember_bot_message(GROUP, None)
    lg.remember_bot_message(None, "x")

    assert lg.is_bot_message(GROUP, BOT_QUESTION) is True
    assert lg.is_bot_message(OTHER_GROUP, BOT_QUESTION) is False
    for index in range(lg.RECENT_MESSAGES + 5):
        lg.remember_bot_message(GROUP, f"3EB0BOT{index:013d}")
    assert len(lg._bot_messages) == lg.RECENT_MESSAGES
    assert lg.is_bot_message(GROUP, BOT_QUESTION) is False


def test_conversation_older_than_a_day_or_from_someone_else_is_not_an_anchor(world):
    world.charge_sent()
    world.charge_sent(OTHER_TOKEN, "3EB0CHARGE0000000002")
    _seen("estou vendo", quote="3EB0CHARGE0000000002", message_id="3EB0REPLY00000000001", minutes_ago=25 * 60)
    _seen("eu também", quote=CHARGE_ID, sender=STRANGER, message_id="3EB0OTHERPERSON00001", minutes_ago=3)

    with pytest.raises(lg.GestorError) as error:
        run(world.gestor().registrar(message("15 dias", quote=None, message_id="3EB0REPLY00000000002"), resumo="Vendo."))

    assert error.value.code == "sem_referencia"


def test_answered_and_old_charges_are_not_listed_as_open(world):
    world.charge_sent(days_ago=31)
    gestor = world.gestor()
    assert gestor.cobrancas_abertas() == []

    world.charge_sent(OTHER_TOKEN, "3EB0CHARGE0000000002")
    assert [c["codigo"] for c in gestor.cobrancas_abertas()] == [OTHER_TOKEN]

    run(gestor.registrar(message(quote="3EB0CHARGE0000000002"), resumo="Em andamento."))
    assert gestor.cobrancas_abertas() == []


@pytest.mark.parametrize(
    "kwargs, code",
    [
        ({"resumo": ""}, "resumo_invalido"),
        ({"resumo": None}, "resumo_invalido"),
        ({"resumo": "x" * 2001}, "resumo_invalido"),
        ({"resumo": "Ok.", "retorno_em_dias": 0}, "retorno_invalido"),
        ({"resumo": "Ok.", "retorno_em_dias": 366}, "retorno_invalido"),
        ({"resumo": "Ok.", "retorno_em_dias": "15"}, "retorno_invalido"),
        ({"resumo": "Ok.", "retorno_em_dias": True}, "retorno_invalido"),
        ({"resumo": "Ok.", "data_retorno": "2026-11-30"}, "retorno_invalido"),
        ({"resumo": "Ok.", "data_retorno": "2026-11-29"}, "retorno_invalido"),
        ({"resumo": "Ok.", "data_retorno": "2027-12-01"}, "retorno_invalido"),
        ({"resumo": "Ok.", "data_retorno": "15/12/2026"}, "retorno_invalido"),
        ({"resumo": "Ok.", "data_retorno": 20261215}, "retorno_invalido"),
        ({"resumo": "Ok.", "data_retorno": "2026-12-15", "retorno_em_dias": 15}, "retorno_invalido"),
        ({"resumo": "Ok.", "situacao": "concluido"}, "situacao_invalida"),
        ({"resumo": "Ok.", "situacao": "completed"}, "situacao_invalida"),
        ({"resumo": "Ok.", "situacao": "no_action_needed"}, "situacao_invalida"),
        ({"resumo": "Ok.", "codigo": "curto"}, "codigo_invalido"),
    ],
)
def test_invalid_input_never_reaches_the_portal(world, kwargs, code):
    world.charge_sent()
    target = message(quote=None) if "codigo" in kwargs else message()

    with pytest.raises(lg.GestorError) as error:
        run(world.gestor().registrar(target, **kwargs))

    assert error.value.code == code
    assert world.portal.calls == []


@pytest.mark.parametrize(
    "arrange, code",
    [
        (lambda w: setattr(w.bridge, "members", (INSTANCE, STRANGER)), "nao_participante"),
        (lambda w: setattr(w.bridge, "available", False), "participacao_indisponivel"),
    ],
)
def test_sender_must_be_an_attested_member_of_the_group(world, arrange, code):
    world.charge_sent()
    arrange(world)

    with pytest.raises(lg.GestorError) as error:
        run(world.gestor().registrar(message(), resumo="Em andamento."))

    assert error.value.code == code
    assert world.portal.calls == []


def test_message_from_another_chat_is_refused(world):
    world.charge_sent()

    with pytest.raises(lg.GestorError) as error:
        run(world.gestor().registrar(message(chat=OTHER_GROUP), resumo="Em andamento."))

    assert error.value.code == "fora_do_grupo"
    assert world.portal.calls == []


@pytest.mark.parametrize(
    "refusal, code, closes_as",
    [
        (rejected(409, "correlation_stale"), "cobranca_ja_respondida", lc.ClarificationReason.CORRELATION_STALE),
        (rejected(409, "cycle_conflict"), "cobranca_ja_respondida", lc.ClarificationReason.CORRELATION_STALE),
        (rejected(400, "invalid_correlation"), "cobranca_nao_identificada", lc.ClarificationReason.CORRELATION_INVALID),
        (rejected(409, "revision_conflict"), "portal_recusou", None),
        (rejected(400, "invalid_date"), "dados_recusados", lc.ClarificationReason.PATCH_REJECTED),
        (rejected(403, "forbidden_authority"), "portal_indisponivel", None),
        (rejected(409, "message_reused"), "mensagem_ja_usada", None),
        (rejected(422, "something_new"), "portal_recusou", None),
    ],
)
def test_portal_refusal_is_reported_and_the_capture_is_closed(world, refusal, code, closes_as):
    world.charge_sent()
    world.portal.fail["record"] = [refusal]

    with pytest.raises(lg.GestorError) as error:
        run(world.gestor().registrar(message(), resumo="Em andamento.", retorno_em_dias=10))

    assert error.value.code == code
    closing = [c[2] for c in world.portal.calls[2:] if c[0] == "record"]
    assert closing == ([lc.NeedsClarification(closes_as)] if closes_as else [])
    retired = "portal_stale" if code == "cobranca_ja_respondida" else None
    assert world.journal.snapshot()["charges"][0]["answered_at"] == retired


def test_write_whose_answer_never_arrived_is_reported_as_uncertain(world):
    """The Portal may have saved it: saying "nothing was recorded" would be a guess."""
    world.charge_sent()
    world.portal.fail["record"] = [
        lc.LicencasOutcomeUnknownError(operation="recordReply", request_id=None, status=None, code="timeout")
    ]

    with pytest.raises(lg.GestorError) as error:
        run(world.gestor().registrar(message(), resumo="Em andamento."))

    assert error.value.code == "resultado_incerto"
    assert "Nada foi gravado" not in error.value.detail


def test_portal_outage_records_nothing_and_says_so(world):
    world.charge_sent()
    world.portal.fail["ingest"] = [unavailable()]

    with pytest.raises(lg.GestorError) as error:
        run(world.gestor().registrar(message(), resumo="Em andamento."))

    assert error.value.code == "portal_indisponivel"
    assert world.portal.ops() == ["ingest"]


def test_busy_portal_is_retried_with_a_fresh_attestation(world):
    world.charge_sent()
    busy = lc.LicencasBusyError(operation="op", request_id=None, status=409, code="busy")
    world.portal.fail["record"] = [busy, busy]

    run(world.gestor().registrar(message(), resumo="Em andamento."))

    assert world.portal.ops() == ["ingest", "record", "record", "record"]
    assert world.slept == [0.5, 1.0]
    assert world.bridge.checks == 4


# ---------------------------------------------------------------- consultar


def _item(status: lc.OperationalStatus) -> lc.FollowupItem:
    return lc.FollowupItem(
        document_id=DOC, followup_id=FOLLOWUP, revision=1, operational_status=status, risk_level=lc.RiskLevel.LOW,
        owner_display_name=None, identity_state=None, next_action=None, next_action_due_at=None,
        current_next_contact=None,
    )


def test_summary_collects_every_page_and_closes_the_capture(world):
    world.portal.pages = [
        lc.FollowupPage(items=(_item(lc.OperationalStatus.IN_PROGRESS),), next_cursor="1"),
        lc.FollowupPage(items=(_item(lc.OperationalStatus.BLOCKED),), next_cursor=None),
    ]

    result = run(world.gestor().consultar(message("resumo", quote=None)))

    assert world.portal.ops() == ["ingest", "query", "query", "record"]
    assert "Documentos na fila: 2" in result["resumo"]
    assert world.portal.calls[-1][2] == lc.NeedsClarification(lc.ClarificationReason.UNRECOGNIZED_COMMAND)


def test_summary_does_not_reclose_a_message_already_applied(world):
    world.portal.state = lc.ProcessingState.APPLIED

    run(world.gestor().consultar(message("resumo", quote=None)))

    assert world.portal.ops() == ["ingest", "query"]


def test_summary_failure_is_reported(world):
    world.portal.fail["query"] = [unavailable()]

    with pytest.raises(lg.GestorError) as error:
        run(world.gestor().consultar(message("resumo", quote=None)))

    assert error.value.code == "portal_indisponivel"


# ---------------------------------------------------------------- cobrar


def test_charge_goes_out_and_the_receipt_reaches_the_portal(world):
    world.claim()

    result = run(world.gestor().cobrar())

    assert world.portal.ops() == ["claim", "prepare", "confirm", "claim"]
    assert world.portal.calls[0] == ("claim", 1, 60)
    assert world.sent == [(GROUP, world.portal.intent_text)]
    _, attempt, receipt = world.portal.calls[2]
    assert attempt == lc.AttemptRef(JOB, ATTEMPT[:-1] + "0", 1)
    assert isinstance(receipt, lc.ConfirmedReceipt)
    assert receipt.message_ids == (CHARGE_ID,) and receipt.intent_hash == "c3" * 32
    assert result == {"enviadas": 1, "incertas": 0, "estado": "sem_cobranca"}
    journal = world.journal.snapshot()
    assert journal["pending"] == []
    assert journal["charges"][0]["token"] == TOKEN and journal["charges"][0]["message_ids"] == [CHARGE_ID]
    assert world.gestor().cobrancas_abertas()[0]["codigo"] == TOKEN


def test_closed_window_never_calls_the_portal(tmp_path):
    world = World(tmp_path, now=CLOSED)
    world.claim()

    assert run(world.gestor().cobrar()) == {"enviadas": 0, "incertas": 0, "estado": "janela_fechada"}
    assert world.portal.calls == [] and world.sent == []


def test_portal_window_answer_is_respected(world):
    world.portal.next_window_at = "2026-12-01T10:30:00.000000Z"

    assert run(world.gestor().cobrar())["estado"] == "janela_fechada"
    assert world.sent == []


@pytest.mark.parametrize(
    "health, state",
    [
        (None, "bridge_desconectada"),
        ({"status": "disconnected"}, "bridge_desconectada"),
        ({"status": "connected", "mode": "bot", "allowedGroupChats": [GROUP], "durable": {"enabled": True}},
         "durable_ligado"),
        ({"status": "connected", "mode": "self-chat", "allowedGroupChats": [GROUP]}, "bridge_nao_ouve_o_grupo"),
        ({"status": "connected", "allowedGroupChats": [GROUP]}, "bridge_nao_ouve_o_grupo"),
        ({"status": "connected", "mode": "bot", "allowedGroupChats": [OTHER_GROUP]}, "bridge_nao_ouve_o_grupo"),
        ({"status": "connected", "mode": "bot"}, "bridge_nao_ouve_o_grupo"),
        ({"status": "connected", "mode": "bot", "allowedGroupChats": [GROUP]}, "gateway_nao_esta_ouvindo"),
        ({"status": "connected", "mode": "bot", "allowedGroupChats": [GROUP], "messagesPollAgeMs": None},
         "gateway_nao_esta_ouvindo"),
        ({"status": "connected", "mode": "bot", "allowedGroupChats": [GROUP], "messagesPollAgeMs": 120000},
         "gateway_nao_esta_ouvindo"),
        ({"status": "connected", "mode": "bot", "allowedGroupChats": [GROUP], "messagesPollAgeMs": True},
         "gateway_nao_esta_ouvindo"),
    ],
)
def test_nothing_is_claimed_when_the_bridge_cannot_send(world, health, state):
    world.claim()
    world.health = health

    assert run(world.gestor().cobrar())["estado"] == state
    assert world.portal.calls == [] and world.sent == []


def test_nothing_is_claimed_while_the_group_is_still_under_the_connector_guard(world, monkeypatch):
    """Handing the group to the agent means removing the guard; until then replies would not be heard."""
    world.claim()
    monkeypatch.setattr(lg.licencas_followup, "blocks_outbound", lambda chat_id: chat_id == GROUP)

    assert run(world.gestor().cobrar())["estado"] == "grupo_sob_guarda"
    assert world.portal.calls == [] and world.sent == []


def test_nothing_is_claimed_when_the_gateway_would_not_hear_the_replies(world):
    world.claim()
    world.gateway_block = "gateway_nao_atende_o_grupo"

    assert run(world.gestor().cobrar())["estado"] == "gateway_nao_atende_o_grupo"
    assert world.portal.calls == [] and world.sent == []


@pytest.mark.parametrize(
    "whatsapp, expected",
    [
        ({"group_policy": "allowlist", "group_allow_from": [GROUP], "channel_toolsets": {GROUP: ["licencas", "memory"]}}, None),
        ({"channel_toolsets": {GROUP: ["licencas"]}}, None),
        ({"group_policy": "allowlist", "group_allow_from": [OTHER_GROUP], "channel_toolsets": {GROUP: ["licencas"]}},
         "gateway_nao_atende_o_grupo"),
        ({"group_policy": "disabled", "channel_toolsets": {GROUP: ["licencas"]}}, "gateway_nao_atende_o_grupo"),
        ({"channel_toolsets": {GROUP: ["memory"]}}, "gateway_sem_ferramentas_de_licencas"),
        ({"channel_toolsets": {OTHER_GROUP: ["licencas"]}}, "gateway_sem_ferramentas_de_licencas"),
        ({}, "gateway_sem_ferramentas_de_licencas"),
        ({"require_mention": True, "channel_toolsets": {GROUP: ["licencas"]}}, "gateway_exige_mencao"),
        ({"require_mention": True, "free_response_chats": [GROUP], "channel_toolsets": {GROUP: ["licencas"]}}, None),
    ],
)
def test_gateway_readiness_reads_the_whatsapp_section(monkeypatch, whatsapp, expected):
    import gateway.channel_scope as channel_scope

    monkeypatch.setattr(channel_scope, "_last_section", channel_scope._UNSEEN)
    for name in ("WHATSAPP_GROUP_POLICY", "WHATSAPP_REQUIRE_MENTION", "WHATSAPP_FREE_RESPONSE_CHATS"):
        monkeypatch.delenv(name, raising=False)

    assert lg.gateway_ready(GROUP, config={"model": {"default": "m"}, "whatsapp": whatsapp}) == expected


@pytest.mark.parametrize("shared", [False, "false", "no", 0])
def test_gateway_readiness_needs_one_session_per_participant(monkeypatch, shared):
    """With one session for the whole group the tools refuse to record, so charging would be pointless."""
    import gateway.channel_scope as channel_scope

    monkeypatch.setattr(channel_scope, "_last_section", channel_scope._UNSEEN)
    config = {"group_sessions_per_user": shared, "whatsapp": {"channel_toolsets": {GROUP: ["licencas"]}}}

    assert lg.gateway_ready(GROUP, config=config) == "gateway_sessao_compartilhada"
    assert lg.gateway_ready(GROUP, config={**config, "group_sessions_per_user": True}) is None


def test_gateway_readiness_with_an_unreadable_config_blocks(monkeypatch):
    import gateway.channel_scope as channel_scope

    monkeypatch.setattr(channel_scope, "_last_section", channel_scope._UNSEEN)

    assert lg.gateway_ready(GROUP, config={}) == "gateway_sem_ferramentas_de_licencas"
    assert lg.gateway_ready(GROUP, config=None) == "gateway_sem_ferramentas_de_licencas"


def test_nothing_is_claimed_when_the_bridge_account_cannot_see_the_group(world):
    world.claim()
    world.bridge.available = False

    assert run(world.gestor().cobrar())["estado"] == "grupo_inacessivel"
    assert world.portal.calls == [] and world.sent == []


def test_uncertain_send_is_recorded_as_unknown_and_never_resent(world):
    world.claim(2)
    world.send_result = None

    result = run(world.gestor().cobrar())

    assert world.portal.ops() == ["claim", "prepare", "confirm"]
    assert world.portal.calls[2][2] == lc.DeliveryUnknownReceipt(lc.DeliveryUnknownReason.TRANSPORT_ERROR)
    assert len(world.sent) == 1
    assert result == {"enviadas": 0, "incertas": 1, "estado": "interrompido"}
    assert world.journal.snapshot() == {"charges": [], "pending": []}


def test_missed_deadline_sends_nothing(world):
    world.claim()
    world.portal.send_before_seconds = 0.2

    result = run(world.gestor().cobrar())

    assert world.sent == []
    assert world.portal.calls[2][2] == lc.DeliveryUnknownReceipt(lc.DeliveryUnknownReason.SEND_DEADLINE_EXCEEDED)
    assert result["incertas"] == 1


def test_text_without_its_code_is_not_sent(world):
    world.claim()
    world.portal.intent_text = "Cobrança sem código."

    run(world.gestor().cobrar())

    assert world.sent == []


def test_failed_prepare_sends_nothing_and_promises_nothing(world):
    world.claim()
    world.portal.fail["prepare"] = [rejected(409, "revision_conflict")]

    result = run(world.gestor().cobrar())

    assert world.portal.ops() == ["claim", "prepare"]
    assert world.sent == []
    assert result == {"enviadas": 0, "incertas": 0, "estado": "interrompido"}


def test_receipt_that_could_not_be_confirmed_is_retried_next_run_without_resending(world):
    world.claim()
    world.portal.fail["confirm"] = [unavailable()]

    first = run(world.gestor().cobrar())

    assert first == {"enviadas": 1, "incertas": 0, "estado": "interrompido"}
    pending = world.journal.snapshot()["pending"]
    assert len(pending) == 1 and pending[0]["message_ids"] == [CHARGE_ID]

    second = run(world.gestor().cobrar())

    assert len(world.sent) == 1, "the message is never sent twice"
    confirms = [c for c in world.portal.calls if c[0] == "confirm"]
    assert confirms[0][2] == confirms[1][2]
    assert second == {"enviadas": 0, "incertas": 0, "estado": "sem_cobranca"}
    journal = world.journal.snapshot()
    assert journal["pending"] == [] and journal["charges"][0]["token"] == TOKEN


def test_pending_receipt_is_confirmed_even_with_the_window_closed(world):
    world.claim()
    world.portal.fail["confirm"] = [unavailable()]
    run(world.gestor().cobrar())
    world.clock.now = CLOSED + timedelta(days=1)

    assert run(world.gestor().cobrar())["estado"] == "janela_fechada"
    assert world.journal.snapshot()["pending"] == []


@pytest.mark.parametrize("refusal", [rejected(409, "fence_stale"), rejected(409, "receipt_conflict"), rejected(404, "job_not_found")])
def test_receipt_the_portal_will_never_accept_stops_being_retried(world, refusal):
    world.claim()
    world.portal.fail["confirm"] = [refusal]

    run(world.gestor().cobrar())

    journal = world.journal.snapshot()
    assert journal["pending"] == [] and len(journal["charges"]) == 1
    assert world.gestor().cobrancas_abertas() == [], "a charge the Portal refused is not offered for replies"


@pytest.mark.parametrize("refusal", [rejected(401, "unauthorized"), rejected(403, "forbidden_authority"), rejected(409, "epoch_stale")])
def test_receipt_refused_for_a_fixable_reason_stays_pending(world, refusal):
    """Credentials or epoch can be fixed; the message is out and its receipt must still reach the Portal."""
    world.claim()
    world.portal.fail["confirm"] = [refusal]

    assert run(world.gestor().cobrar())["estado"] == "interrompido"
    assert len(world.journal.snapshot()["pending"]) == 1

    run(world.gestor().cobrar())
    journal = world.journal.snapshot()
    assert journal["pending"] == [] and len(journal["charges"]) == 1
    assert len(world.sent) == 1


def test_pending_receipt_is_given_up_after_a_week(world):
    world.claim()
    world.portal.fail["confirm"] = [rejected(403, "forbidden_authority")] * 3
    run(world.gestor().cobrar())
    world.clock.now = OPEN + timedelta(days=8)
    world.portal.calls.clear()

    run(world.gestor().cobrar())

    journal = world.journal.snapshot()
    assert journal["pending"] == [] and len(journal["charges"]) == 1
    assert "confirm" not in world.portal.ops()


def test_a_run_sends_at_most_three_charges(world):
    world.claim(5)
    world.portal.intent_text = f"Cobrança.\nCódigo: {TOKEN}"

    result = run(world.gestor().cobrar())

    assert len(world.sent) == 3
    assert result == {"enviadas": 3, "incertas": 0, "estado": "limite_da_rodada"}


def test_claim_failure_stops_the_run(world):
    world.portal.fail["claim"] = [unavailable()]

    assert run(world.gestor().cobrar())["estado"] == "portal_indisponivel"


# ---------------------------------------------------------------- diário


def test_journal_keeps_the_last_charges_and_private_permissions(world):
    for index in range(lg.JOURNAL_KEEP + 5):
        world.charge_sent(token=f"{index:040x}", message_id=f"3EB0CHARGE{index:010d}")

    charges = world.journal.snapshot()["charges"]
    directory = world.journal._dir

    assert len(charges) == lg.JOURNAL_KEEP and charges[-1]["token"] == f"{lg.JOURNAL_KEEP + 4:040x}"
    assert (directory.stat().st_mode & 0o777) == 0o700
    assert ((directory / "cobrancas.json").stat().st_mode & 0o777) == 0o600


def test_journal_belongs_to_one_group_and_one_account(monkeypatch, tmp_path):
    """Changing the configured group or account must not surface the old charges or receipts."""
    import dataclasses

    monkeypatch.setenv("HERMES_HOME", str(tmp_path))
    config = make_config()
    other_group = dataclasses.replace(config, client=dataclasses.replace(config.client, group_jid=OTHER_GROUP))
    other_instance = "5527990000042@s.whatsapp.net"
    other_account = dataclasses.replace(
        config,
        client=dataclasses.replace(
            config.client, instance_id=other_instance, account_binding_hash=lb.account_binding_hash(other_instance)
        ),
    )

    directories = {lg.default_journal_dir(c) for c in (config, other_group, other_account)}

    assert len(directories) == 3
    assert lg.default_journal_dir(config) == lg.default_journal_dir(make_config())
    assert all(d.parent == tmp_path / "licencas-gestor" for d in directories)
    assert GROUP.split("@")[0] not in "".join(d.name for d in directories)

    mine = lg.Gestor(config)
    mine._journal.settle("none", {"token": TOKEN, "message_ids": [CHARGE_ID], "text": "x",
                                  "sent_at": "2999-01-01T00:00:00.000000Z", "answered_at": None})
    assert len(mine.cobrancas_abertas()) == 1
    assert lg.Gestor(other_group).cobrancas_abertas() == []
    assert lg.Gestor(other_account).cobrancas_abertas() == []


def test_settling_the_same_receipt_twice_records_one_charge(world):
    """Two overlapping runs can both confirm the same pending receipt."""
    world.claim()
    world.portal.fail["confirm"] = [unavailable()]
    run(world.gestor().cobrar())
    pending = world.journal.snapshot()["pending"][0]

    first, second = world.gestor(), world.gestor()
    run(first._confirm(world.portal, pending))
    run(second._confirm(world.portal, pending))

    journal = world.journal.snapshot()
    assert journal["pending"] == []
    assert len(journal["charges"]) == 1
    assert len(world.gestor().cobrancas_abertas()) == 1


def test_no_charge_goes_out_while_the_journal_cannot_keep_its_receipt(world):
    """A message whose receipt cannot be saved could never be reconciled if the Portal is slow."""
    world.claim()
    world.journal._dir.mkdir(parents=True, exist_ok=True)
    (world.journal._dir / "cobrancas.json").write_text("{quebrado", encoding="utf-8")

    assert run(world.gestor().cobrar()) == {"enviadas": 0, "incertas": 0, "estado": "diario_indisponivel"}
    assert world.portal.calls == [] and world.sent == []


def test_no_charge_goes_out_while_the_journal_cannot_be_written(world, monkeypatch):
    world.claim()

    def refuse(_data):
        raise OSError("read-only")

    monkeypatch.setattr(world.journal, "_write", refuse)

    assert run(world.gestor().cobrar())["estado"] == "diario_indisponivel"
    assert world.portal.calls == [] and world.sent == []


def test_unreadable_journal_is_an_error_not_an_empty_list(world):
    world.charge_sent()
    (world.journal._dir / "cobrancas.json").write_text("{quebrado", encoding="utf-8")

    with pytest.raises(lg.GestorError) as error:
        world.gestor().cobrancas_abertas()
    assert error.value.code == "diario"


# ---------------------------------------------------------------- mensagens recentes


def _raw(**changes):
    data = {
        "messageId": "3EB0REPLY00000000001", "chatId": GROUP, "senderId": ANA, "senderName": "Ana\x07 Lima",
        "isGroup": True, "body": "ok", "quotedMessageId": CHARGE_ID, "quotedParticipant": INSTANCE,
        "timestamp": 1795870800,
    }
    data.update(changes)
    return data


def test_group_message_is_remembered_with_the_transport_facts():
    lg._recent.clear()

    lg.remember_group_message(_raw())
    found = lg.recent_message(GROUP, "3EB0REPLY00000000001")

    assert found is not None
    assert (found.sender_jid, found.sender_name, found.text) == (ANA, "Ana  Lima", "ok")
    assert (found.quote_id, found.quote_actor) == (CHARGE_ID, INSTANCE)
    assert found.sent_at == datetime.fromtimestamp(1795870800, UTC)
    assert lg.recent_message(OTHER_GROUP, "3EB0REPLY00000000001") is None


@pytest.mark.parametrize(
    "timestamp, expected",
    [
        ({"low": 1795870800, "high": 0, "unsigned": True}, 1795870800),
        ("1795870800", 1795870800),
        (1795870800.7, 1795870800),
    ],
)
def test_provider_timestamp_shapes(timestamp, expected):
    lg._recent.clear()
    lg.remember_group_message(_raw(timestamp=timestamp))

    assert lg.recent_message(GROUP, "3EB0REPLY00000000001").sent_at == datetime.fromtimestamp(expected, UTC)


@pytest.mark.parametrize("bad", [None, True, {"low": "x"}, "abc", 10**30])
def test_bad_provider_timestamp_falls_back_to_arrival(bad):
    lg._recent.clear()
    lg.remember_group_message(_raw(timestamp=bad))

    found = lg.recent_message(GROUP, "3EB0REPLY00000000001")
    assert abs((found.sent_at - datetime.now(UTC)).total_seconds()) < 5


def test_dms_and_malformed_events_are_not_remembered():
    lg._recent.clear()

    lg.remember_group_message(_raw(isGroup=False))
    lg.remember_group_message(_raw(messageId=None))
    lg.remember_group_message(_raw(senderId=5))

    assert len(lg._recent) == 0


def test_invalid_quote_is_dropped_and_memory_is_bounded():
    lg._recent.clear()
    lg.remember_group_message(_raw(quotedMessageId="x", quotedParticipant="not a jid"))
    found = lg.recent_message(GROUP, "3EB0REPLY00000000001")
    assert (found.quote_id, found.quote_actor) == (None, None)

    for index in range(lg.RECENT_MESSAGES + 10):
        lg.remember_group_message(_raw(messageId=f"3EB0REPLY{index:011d}"))
    assert len(lg._recent) == lg.RECENT_MESSAGES
    assert lg.recent_message(GROUP, "3EB0REPLY00000000001") is None


# ---------------------------------------------------------------- configuração e linha de comando


def test_missing_or_disabled_configuration_is_unavailable(monkeypatch, tmp_path):
    monkeypatch.setenv(lg.CONFIG_ENV, str(tmp_path / "nope.json"))
    assert lg.is_configured() is False
    with pytest.raises(lg.GestorError) as error:
        lg.load_config()
    assert error.value.code == "config"

    monkeypatch.setattr(lg.cc, "load_connector_config", lambda *a, **k: make_config(enabled=False))
    with pytest.raises(lg.GestorError) as error:
        lg.load_config()
    assert error.value.code == "desligado"


def test_command_line_runs_one_charge_cycle(monkeypatch, capsys, tmp_path):
    world = World(tmp_path)
    world.claim()
    ready = world.gestor()
    monkeypatch.setattr(lg, "load_config", make_config)
    monkeypatch.setattr(lg, "Gestor", lambda config: ready)

    assert lg.main(["cobrar"]) == 0
    assert json.loads(capsys.readouterr().out) == {"enviadas": 1, "incertas": 0, "estado": "sem_cobranca"}
    assert lg.main(["outra"]) == 64


def test_command_line_with_the_integration_off_is_quiet(monkeypatch, capsys):
    def off():
        raise lg.GestorError("desligado", "x")

    monkeypatch.setattr(lg, "load_config", off)

    assert lg.main(["cobrar"]) == 0
    assert json.loads(capsys.readouterr().out) == {"estado": "indisponivel", "codigo": "desligado"}


# ---------------------------------------------------------------- com o cliente REAL do Portal
# O Portal falso acima aceita qualquer coisa. Aqui o cliente de verdade valida cada campo que o
# gestor monta (JIDs, ids, instantes, recibo) antes de assinar o pedido, contra uma Edge sintética.


def _real_client_world(tmp_path):
    import httpx

    from tests.gateway.test_licencas_inbound import Clock as EpochClock
    from tests.gateway.test_licencas_inbound import Facade

    clock = EpochClock(OPEN)
    facade = Facade([], clock)
    world = World(tmp_path)
    world.clock = clock
    world.bridge = FakeBridge(clock)
    world.facade = facade
    config = make_config()

    def gestor() -> lg.Gestor:
        return lg.Gestor(
            config,
            journal=world.journal,
            portal=lambda: lc.LicencasClient(
                config.client, transport=httpx.MockTransport(facade.handler), clock=clock.epoch
            ),
            bridge=lambda: world.bridge,
            send=world._send,
            health=world._health,
            gateway_ready=lambda group: None,
            now=clock,
            sleep=world._sleep,
        )

    world.gestor = gestor
    return world


def test_real_client_accepts_what_registrar_builds(tmp_path):
    world = _real_client_world(tmp_path)
    world.charge_sent()

    result = run(
        world.gestor().registrar(
            message(), resumo="Aguardando a prefeitura.", retorno_em_dias=15, situacao="aguardando_orgao_publico"
        )
    )

    ingest, record = world.facade.calls
    assert [ingest["operation"], record["operation"]] == ["ingestEnvelope", "recordReply"]
    context = record["context"]
    assert context["actor_jid"] == ANA and context["wa_message_id"] == "3EB0REPLY00000000001"
    assert context["envelope_id"] == ingest["context"]["envelope_id"] and len(context["envelope_id"]) == 64
    assert context["group_jid"] == GROUP and context["actor_is_current_member"] is True
    assert context["phone_e164"] == "+5527990000052"
    envelope = ingest["payload"]["envelope"]
    assert envelope["text"] == "estou vendo com a prefeitura"
    assert envelope["quote_message_id"] == CHARGE_ID and envelope["quote_actor_jid"] == INSTANCE
    assert record["payload"]["correlation"] == {"quote_message_id": CHARGE_ID, "token": TOKEN}
    assert record["payload"]["patch"] == {
        "operational_status": "waiting_public_agency",
        "blocker_summary": "Aguardando a prefeitura.",
        "next_contact": {
            "intent": "schedule",
            "due_at": "2026-12-15T07:30:00-03:00",
            "timezone": "America/Sao_Paulo",
            "provenance": "owner_agreed",
        },
    }
    assert result["registrado"] is True


def test_real_client_accepts_a_lid_sender_without_inventing_a_phone(tmp_path):
    world = _real_client_world(tmp_path)
    world.charge_sent()
    lid = "267383306489914@lid"
    world.bridge.members = (lid, "111222333444555@lid")

    run(world.gestor().registrar(message(sender=lid), resumo="Em andamento."))

    context = world.facade.calls[0]["context"]
    assert context["actor_jid"] == lid
    assert context.get("phone_e164") is None


def test_real_client_accepts_the_summary_flow(tmp_path):
    world = _real_client_world(tmp_path)

    result = run(world.gestor().consultar(message("resumo", quote=None)))

    assert [call["operation"] for call in world.facade.calls] == ["ingestEnvelope", "queryFollowups", "recordReply"]
    assert result["resumo"]


def test_real_client_accepts_the_charge_cycle_and_its_receipt(tmp_path):
    from tests.gateway.test_licencas_inbound import ok

    world = _real_client_world(tmp_path)
    send_before = (OPEN + timedelta(seconds=5)).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    lease_until = (OPEN + timedelta(seconds=60)).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    text = f"Cobrança do alvará X.\nCódigo: {TOKEN}"
    world.facade.on(
        "claimDue",
        ok({"claims": [{
            "job_id": JOB, "attempt_id": ATTEMPT, "fence": 1, "lease_until": lease_until,
            "followup_id": FOLLOWUP, "revision": 1, "epoch": 5, "owner_jid": None,
        }]}),
        ok({"claims": []}),
    )
    world.facade.on(
        "prepareIntent",
        ok({
            "attempt_id": ATTEMPT, "fence": 1, "lease_until": lease_until, "send_before": send_before,
            "intent_hash": "c3" * 32, "group_jid": GROUP, "mention_jid": None, "text": text,
            "correlation_token": TOKEN,
        }),
    )
    world.facade.on(
        "confirmReceipt",
        lambda body: ok({
            "outcome": "confirmed", "state": "confirmed", "event_id": EVENT,
            "message_ids": body["payload"]["receipt"]["message_ids"],
        }),
    )

    result = run(world.gestor().cobrar())

    operations = [call["operation"] for call in world.facade.calls]
    assert operations == ["claimDue", "prepareIntent", "confirmReceipt", "claimDue"]
    assert world.sent == [(GROUP, text)]
    confirm = world.facade.calls[2]["payload"]
    assert confirm["job_id"] == JOB and confirm["attempt_id"] == ATTEMPT and confirm["fence"] == 1
    receipt = confirm["receipt"]
    assert sorted(receipt) == ["accepted_at", "account_binding_hash", "group_jid", "intent_hash", "message_ids", "state"]
    assert receipt["state"] == "confirmed" and receipt["message_ids"] == [CHARGE_ID]
    assert receipt["group_jid"] == GROUP and receipt["intent_hash"] == "c3" * 32
    assert result == {"enviadas": 1, "incertas": 0, "estado": "sem_cobranca"}
