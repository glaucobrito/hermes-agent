"""Entrada do grupo de Licenças (U7): pipeline completo com peças reais.

``LicencasClient`` real sobre ``httpx.MockTransport`` (fronteira HTTP da fachada), ``DurableBridge`` real
contra o servidor HTTP loopback sintético da U3 (``FakeA1``, fronteira HTTP do A1), ``LicencasJournal`` real
em ``tmp_path``, parser e textos reais. O único dublê de relógio é o ``Clock`` injetado (datetime aware).
Tudo sintético: sem rede de negócio, sem segredo real, sem perfil Hermes, sem modelo.
Requisito↔spec: docs/plans/licencas-connector-inbound-bdd.md.
"""

from __future__ import annotations

import ast
import asyncio
import dataclasses
import inspect
import json
import logging
import os
import re
import subprocess
import sys
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TypeVar

import httpx
import pytest

import gateway.licencas_bridge as lb
import gateway.licencas_client as lc
import gateway.licencas_inbound as li
import gateway.licencas_journal as lj
import gateway.licencas_messages as msg
import gateway.licencas_reply_parser as rp
from tests.gateway.test_licencas_bridge import (
    ACTOR,
    GROUP,
    INSTANCE,
    LID_ACTOR,
    NODE_ACCOUNT_HASH,
    NODE_ENVELOPE_ID,
    FakeA1,
    Req,
    Resp,
    make_config,
    make_envelope,
    make_lease,
    receipt_body,
    sha,
)

REPO = Path(__file__).resolve().parents[2]
MODULE = REPO / "gateway" / "licencas_inbound.py"
T = TypeVar("T")

T0 = datetime(2026, 11, 27, 14, 0, 0, tzinfo=UTC)  # sexta-feira, 11h00 em Brasília
SENT_AT = int((T0 - timedelta(seconds=10)).timestamp())
OTHER_GROUP = "120363000000000002@g.us"
OTHER_INSTANCE = "5527990000099@s.whatsapp.net"
QUOTE = "3EB0QUOTEDCOBRANCA01"
QUOTE_ACTOR = "5527990000077@s.whatsapp.net"
TOKEN = "ab12" * 10
OTHER_TOKEN = "cd34" * 10
MSG_A = "3EB0INBOUND000001"
MSG_B = "3EB0INBOUND000002"
DOC = "11111111-1111-4111-8111-111111111111"
FOLLOWUP = "22222222-2222-4222-8222-222222222222"
EVENT = "33333333-3333-4333-8333-333333333333"
JOB = "44444444-4444-4444-8444-444444444444"
PROGRESS = "Protocolado na prefeitura.\n15/12"
DUE_UTC = "2026-12-15T10:30:00.000000Z"

# Vetores do Node real (``JSON.stringify`` + sha256), evidência u7/node-vectors.txt.
NODE_ENVELOPE_A = "220c2dda69d5daa45039b3d6b6b0a1f96eb9b0d3debdefe54b0b7414e609d5fb"

T01 = (
    "Registrado no Portal.\nPróxima cobrança: 15/12/2026 (terça-feira), 7h30.\n"
    "Você ficou como responsável por este acompanhamento."
)
T01B = (
    "Data registrada no Portal. Não encontrei andamento nesta mensagem.\n"
    "Próxima cobrança: 15/12/2026 (terça-feira), 7h30.\n"
    "Você ficou como responsável por este acompanhamento."
)
T02 = (
    "Andamento registrado no Portal.\nNão agendei a próxima cobrança: a mensagem não traz a data.\n"
    "Este documento está sem cobrança agendada. Para agendar, defina a data no Portal.\n"
    "Você ficou como responsável por este acompanhamento."
)
T03 = "Registrado no Portal."
T10 = (
    "Não registrei: a mensagem é longa demais e chegou cortada. "
    "Envie um resumo de até 2.000 caracteres, citando a mensagem de cobrança."
)
T11 = (
    "Não registrei: não sei a qual documento esta mensagem se refere. "
    "Responda citando a mensagem de cobrança ou cole o código dela."
)
T12 = "Não registrei: a mensagem traz mais de um código. Envie uma resposta por documento."
T13 = (
    "Não registrei: não encontrei andamento nem data na mensagem. "
    "Responda com o andamento e a data da próxima cobrança (dd/mm/aaaa)."
)
T14 = "Não registrei: o texto passa de 2.000 caracteres. Envie um resumo, citando a mensagem de cobrança."
T15 = (
    "Não registrei: o código ou a mensagem citada não correspondem a uma cobrança deste grupo. "
    "Confira o código ou cite a mensagem de cobrança."
)
T16 = (
    "Não registrei: esta cobrança já foi respondida ou o acompanhamento mudou depois dela. "
    "Para atualizar agora, use o Portal; aqui no grupo, responda à próxima cobrança."
)
T17 = (
    "Não registrei: a data informada (15/12/2026) não é futura. Responda de novo citando a cobrança, "
    "com uma data a partir de amanhã; se for de outro ano, escreva o ano (dd/mm/aaaa)."
)
T18 = (
    "Não registrei: o Portal recusou os dados desta resposta. Responda de novo citando a cobrança, "
    "com o andamento e a data (dd/mm/aaaa)."
)
T19 = (
    "Não registrei esta mensagem. Para registrar, responda citando a mensagem de cobrança, "
    "com o andamento e a data (dd/mm/aaaa)."
)
T21 = "Nenhum documento na fila de acompanhamento neste momento."
T22 = "Não consegui consultar o Portal agora. Tente de novo em alguns minutos."
MORE = "A fila tem mais de 500 documentos; este resumo cobre os 500 primeiros."
FOOTER = "Os documentos e os detalhes estão no Portal."

ALLOWED_OPERATIONS = {"ingestEnvelope", "recordReply", "queryFollowups", "listCaptured"}


class Clock:
    """Relógio injetado (datetime aware); a bridge e o cliente leem o mesmo instante em epoch."""

    def __init__(self, now: datetime = T0) -> None:
        self.now = now

    def __call__(self) -> datetime:
        return self.now

    def epoch(self) -> float:
        return self.now.timestamp()

    def advance(self, seconds: float) -> None:
        self.now += timedelta(seconds=seconds)


def ok(data: object) -> httpx.Response:
    return httpx.Response(200, json=data)


def fail(status: int, code: str) -> httpx.Response:
    return httpx.Response(status, json={"error": code})


def uuid_n(prefix: str, index: int) -> str:
    return f"{prefix * 8}-{prefix * 4}-4{prefix * 3}-8{prefix * 3}-{index:012d}"


def q_item(
    index: int = 0,
    *,
    status: str = "in_progress",
    risk: str = "high",
    scheduled: bool = True,
) -> dict[str, object]:
    contact: dict[str, object] = (
        {"state": "scheduled", "job_id": JOB, "due_at": DUE_UTC}
        if scheduled
        else {"state": "none"}
    )
    return {
        "document_id": uuid_n("1", index),
        "followup_id": uuid_n("2", index),
        "revision": 4,
        "operational_status": status,
        "risk_level": risk,
        "owner_display_name": None,
        "identity_state": None,
        "next_action": None,
        "next_action_due_at": None,
        "current_next_contact": contact,
    }


def cap_item(
    message_id: str = MSG_A,
    *,
    text: str = PROGRESS,
    actor: str = ACTOR,
    quote: str | None = QUOTE,
    truncated: bool = False,
) -> dict[str, object]:
    return {
        "event_id": EVENT,
        "envelope_id": lb.envelope_id_for(INSTANCE, GROUP, message_id),
        "wa_message_id": message_id,
        "actor_jid": actor,
        "message_timestamp": "2026-11-27T13:59:50Z",
        "text": text,
        "text_truncated": truncated,
        "quote_message_id": quote,
        "quote_actor_jid": None if quote is None else QUOTE_ACTOR,
    }


def env_dict(
    text: str = PROGRESS,
    *,
    message_id: str = MSG_A,
    quote: str | None = QUOTE,
    participant: str = ACTOR,
    group: str = GROUP,
    instance: str = INSTANCE,
    **changes: object,
) -> dict[str, object]:
    env = make_envelope(
        message_id, participant=participant, group=group, instance=instance, text=text
    )
    env.update(
        provider_timestamp=SENT_AT,
        received_at="2026-11-27T13:59:50.250Z",
        received_at_ms=SENT_AT * 1000 + 250,
        quoted=None
        if quote is None
        else {"stanza_id": quote, "participant": QUOTE_ACTOR},
    )
    env.update(changes)
    return env


def attempt_of(lease: lb.A1Lease) -> str:
    return f"lic-r1-{lease.envelope_id}"


class Facade:
    """Fachada sintética sobre ``httpx.MockTransport``: respostas por operação, roteiro e registro."""

    def __init__(self, log: list[str], clock: Clock) -> None:
        self.log = log
        self.clock = clock
        self.calls: list[dict] = []
        self.sizes: list[int] = []
        self.scripts: dict[str, list] = {}
        self.ingest_state = "captured"
        self.ingest_outcome = "captured"
        self.apply_outcome = "applied"
        self.query_pages: list[list[dict[str, object]]] = []
        self.captured_pages: list[list[dict[str, object]]] = []
        self.on_serve: Callable[[str], None] | None = None
        self.defaults: dict[str, Callable[[dict], httpx.Response]] = {
            "ingestEnvelope": self.default_ingest,
            "recordReply": self.default_record,
            "queryFollowups": self.default_query,
            "listCaptured": self.default_captured,
        }

    def on(self, operation: str, *replies: object) -> None:
        """Respostas consumidas em ordem; ``"default"`` usa o comportamento padrão naquela chamada."""
        self.scripts.setdefault(operation, []).extend(replies)

    def ops(self, operation: str) -> list[dict]:
        return [call for call in self.calls if call["operation"] == operation]

    def payloads(self, operation: str) -> list[dict]:
        return [call["payload"] for call in self.ops(operation)]

    async def handler(self, request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        operation = body["operation"]
        self.calls.append(body)
        self.sizes.append(len(request.content))
        self.log.append(f"facade:{operation}")
        if self.on_serve is not None:
            self.on_serve(operation)
        queue = self.scripts.get(operation)
        if queue:
            item = queue.pop(0)
            if isinstance(item, Exception):
                raise item
            if item != "default":
                result = item(body) if callable(item) else item
                if inspect.isawaitable(result):
                    result = await result
                return httpx.Response(
                    result.status_code, content=result.content
                )  # o roteiro pode repetir
        return self.defaults[operation](body)

    def ingest_reply(
        self, state: str, outcome: str = "already_captured"
    ) -> Callable[[dict], httpx.Response]:
        def reply(body: dict) -> httpx.Response:
            return ok(self.ingest_body(body, state, outcome))

        return reply

    def ingest_body(self, body: dict, state: str, outcome: str) -> dict[str, object]:
        return {
            "outcome": outcome,
            "event_id": EVENT,
            "envelope_id": body["context"]["envelope_id"],
            "processing_state": state,
            "identity_state": "pending",
        }

    def default_ingest(self, body: dict) -> httpx.Response:
        return ok(self.ingest_body(body, self.ingest_state, self.ingest_outcome))

    def default_record(self, body: dict) -> httpx.Response:
        payload = body["payload"]
        envelope_id = body["context"]["envelope_id"]
        if payload["disposition"]["kind"] == "needs_clarification":
            return ok({
                "outcome": "needs_clarification",
                "envelope_id": envelope_id,
                "event_id": EVENT,
                "processing_state": "needs_clarification",
                "reason": payload["disposition"]["reason"],
                "recorded_at": "2026-11-27T14:00:00.000000Z",
            })
        contact = payload["patch"].get("next_contact")
        scheduled = contact is not None and contact["intent"] == "schedule"
        return ok({
            "outcome": self.apply_outcome,
            "document_id": DOC,
            "followup_id": FOLLOWUP,
            "event_ids": [EVENT],
            "revision": 5,
            "agenda_effect": "scheduled" if scheduled else "unchanged",
            "current_next_contact": {
                "state": "scheduled",
                "job_id": JOB,
                "due_at": DUE_UTC,
            }
            if scheduled
            else {"state": "none"},
            "recorded_at": "2026-11-27T14:00:00.000000Z",
            "envelope_id": envelope_id,
            "identity_state": "pending",
        })

    @staticmethod
    def _page(
        pages: list[list[dict[str, object]]], cursor: object
    ) -> dict[str, object]:
        index = 0 if cursor is None else int(str(cursor).rsplit(".p", 1)[1])
        items = pages[index] if pages else []
        more = index + 1 < len(pages)
        return {"items": items, "next_cursor": f"c1.kid.p{index + 1}" if more else None}

    def default_query(self, body: dict) -> httpx.Response:
        return ok(self._page(self.query_pages, body["payload"]["cursor"]))

    def default_captured(self, body: dict) -> httpx.Response:
        return ok(self._page(self.captured_pages, body["payload"]["cursor"]))


class World:
    """Tudo real, ligado por dois dublês de HTTP e um relógio. Um laço de eventos por mundo."""

    def __init__(
        self,
        tmp_path: Path,
        *,
        group: str = GROUP,
        instance: str = INSTANCE,
        binding: str = NODE_ACCOUNT_HASH,
    ) -> None:
        self.tmp_path = tmp_path
        self.log: list[str] = []
        self.sleeps: list[float] = []
        self.sleep_forever = False
        self.acks: list[dict] = []
        self.ack_hook: Callable[[dict], None] | None = None
        self.scripts: dict[str, list] = {}
        self.clock = Clock()
        self.facade = Facade(self.log, self.clock)
        self.a1 = FakeA1()
        self.runner = asyncio.Runner()
        self.root = tmp_path / "state"
        self.root.mkdir()
        self.root.chmod(0o700)
        for label in ("health", "chat", "claim", "ack", "send", "receipt"):
            self.a1.overrides[label] = self._route(label)
        self.connector = make_config(
            self.a1.port, group=group, instance=instance, binding=binding
        )
        self.journal = lj.LicencasJournal(self.root)
        self.runner.run(self._build())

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
            timeouts=lb.Timeouts(health=0.5, request=0.5, send=0.5, connect=0.5),
        )
        self.inbound = self.make_inbound(cfg.client)

    def make_inbound(self, config: lc.LicencasClientConfig) -> li.LicencasInbound:
        return li.LicencasInbound(
            client=self.client,
            config=config,
            bridge=self.bridge,
            journal=self.journal,
            clock=self.clock,
            sleep=self._sleep,
        )

    async def _sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        if self.sleep_forever:
            await asyncio.Event().wait()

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
        """Roteiro por rota do A1: ``Resp``, ``callable(req) -> Resp | None`` ou ``None`` (delegar)."""
        self.scripts.setdefault(label, []).extend(items)

    def run(self, coro: Awaitable[T]) -> T:
        async def main() -> T:
            return await coro

        return self.runner.run(main())

    def lease(
        self, text: str = PROGRESS, *, count: int = 1, **kw: object
    ) -> lb.A1Lease:
        return self.claim(make_lease(env_dict(text, **kw), count=count))

    def claim(self, raw: dict[str, object]) -> lb.A1Lease:
        self.a1.leases.append(raw)
        got = self.run(self.bridge.claim(limit=1))
        self.reset()
        return got[0]

    def reset(self) -> None:
        self.log.clear()
        self.a1.requests.clear()
        self.facade.calls.clear()
        self.facade.sizes.clear()
        self.acks.clear()
        self.sleeps.clear()

    def process(self, lease: lb.A1Lease) -> li.Settlement:
        return self.run(self.inbound.process_lease(lease))

    def resume(
        self, *, skip: frozenset[str] = frozenset(), stop: asyncio.Event | None = None
    ) -> int:
        return self.run(
            self.inbound.resume_captured(skip=skip, stop=stop or asyncio.Event())
        )

    def tombstones(self) -> list[Path]:
        return sorted((self.root / "tombstones").iterdir())

    def a1_paths(self) -> list[str]:
        return [f"{r.method} {r.path}" for r in self.a1.requests]

    def sent(self) -> list[dict]:
        return self.a1.sent

    def close(self) -> None:
        self.runner.run(self._aclose())
        self.runner.close()
        self.a1.close()

    async def _aclose(self) -> None:
        await self.bridge.aclose()
        await self.client.aclose()

    def assert_only_allowed_traffic(self) -> None:
        """E37: só as seis rotas do A1 e as quatro operações de entrada; envio sempre com tentativa."""
        for request in self.a1.requests:
            assert FakeA1.label(request) != "other", request.path
            if FakeA1.label(request) == "send":
                body = json.loads(request.body)
                assert set(body) <= {"chatId", "message", "attempt_id", "replyTo"}
                assert body["attempt_id"].startswith("lic-r1-")
        for call in self.facade.calls:
            assert call["operation"] in ALLOWED_OPERATIONS


@pytest.fixture
def world(tmp_path: Path):
    created = World(tmp_path)
    yield created
    created.assert_only_allowed_traffic()
    created.close()


def record_reasons(w: World) -> list[str]:
    return [
        p["disposition"]["reason"]
        for p in w.facade.payloads("recordReply")
        if p["disposition"]["kind"] == "needs_clarification"
    ]


def sent_texts(w: World) -> list[str]:
    return [str(item["message"]) for item in w.sent()]


# ---------------------------------------------------------------- R1/R2 superfície e pureza


def test_r1_surface_matches_section_10() -> None:
    assert [m.name for m in li.Settlement] == [
        "SETTLED",
        "TRANSIENT",
        "CLOSE_INTEGRATION",
    ]
    params = inspect.signature(li.LicencasInbound.__init__).parameters
    assert [name for name in params if name != "self"] == [
        "client",
        "config",
        "bridge",
        "journal",
        "clock",
        "sleep",
    ]
    assert all(
        p.kind is inspect.Parameter.KEYWORD_ONLY
        for name, p in params.items()
        if name != "self"
    )
    assert list(inspect.signature(li.LicencasInbound.process_lease).parameters) == [
        "self",
        "lease",
    ]
    resume = inspect.signature(li.LicencasInbound.resume_captured).parameters
    assert [(n, p.kind) for n, p in resume.items() if n != "self"] == [
        ("skip", inspect.Parameter.KEYWORD_ONLY),
        ("stop", inspect.Parameter.KEYWORD_ONLY),
    ]
    assert inspect.iscoroutinefunction(li.LicencasInbound.process_lease)
    assert inspect.iscoroutinefunction(li.LicencasInbound.resume_captured)
    assert li.CORRELATION_INVALID_CLOSES is True


def run_python(code: str) -> str:
    done = subprocess.run(  # sweep-ok: interpretador do próprio venv, script fixo
        [sys.executable, "-c", code],
        cwd=REPO,
        env={
            "PATH": os.environ["PATH"],
            "PYTHONPATH": str(REPO),
            "HOME": "/nonexistent",
        },
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    return done.stdout


def test_r1_import_adds_only_this_module_and_loads_no_model_or_adapter() -> None:
    out = run_python(
        "import sys, os\n"
        "import gateway.licencas_client, gateway.licencas_bridge, gateway.licencas_journal\n"
        "import gateway.licencas_messages, gateway.licencas_reply_parser\n"
        "before, env = set(sys.modules), dict(os.environ)\n"
        "import gateway.licencas_inbound\n"
        "added = sorted(m for m in set(sys.modules) - before if m.split('.')[0] in "
        "('gateway', 'hermes_cli', 'agent', 'tools', 'run_agent', 'dotenv'))\n"
        "bad = [m for m in ('dotenv', 'run_agent', 'model_tools', 'gateway.run', 'gateway.platforms', "
        "'tools', 'agent') if m in sys.modules and m not in before]\n"
        "print(added, bad, dict(os.environ) == env)\n"  # sweep-ok: print do script isolado
    )
    assert out.strip() == "['gateway.licencas_inbound'] [] True"


def module_tree() -> ast.Module:
    return ast.parse(MODULE.read_text(encoding="utf-8"))


def test_r1_module_has_no_ambient_io_clock_or_forbidden_routes() -> None:
    tree = module_tree()
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported |= {alias.name for alias in node.names}
        if isinstance(node, ast.ImportFrom):
            imported |= {f"{node.module}.{alias.name}" for alias in node.names}
    for forbidden in (
        "os",
        "sys",
        "subprocess",
        "socket",
        "time",
        "dotenv",
        "tools",
        "run_agent",
        "hermes_cli",
    ):
        assert not any(
            name == forbidden or name.startswith(forbidden + ".") for name in imported
        ), forbidden
    assert not any(
        name.startswith("gateway.run") or name.startswith("gateway.platforms")
        for name in imported
    )
    idents = {n.id for n in ast.walk(tree) if isinstance(n, ast.Name)}
    attrs = {n.attr for n in ast.walk(tree) if isinstance(n, ast.Attribute)}
    assert not idents & {
        "print",
        "open",
        "environ",
        "getenv",
        "HERMES_HOME",
        "get_hermes_home",
    }
    assert not attrs & {
        "environ",
        "getenv",
        "now",
        "utcnow",
        "today",
        "time",
        "monotonic",
        "open",
    }
    assert not attrs & {
        "claim_due",
        "prepare_intent",
        "confirm_receipt",
    }  # cobrança é da U8
    strings = [
        n.value
        for n in ast.walk(tree)
        if isinstance(n, ast.Constant) and isinstance(n.value, str)
    ]
    for literal in ("/messages", "/edit", "/send-media", "/typing"):
        assert not any(literal in text for text in strings if len(text) < 80)


def test_r2_nothing_from_the_client_bridge_parser_or_messages_is_redefined() -> None:
    tree = module_tree()
    defined = {
        n.name
        for n in tree.body
        if isinstance(n, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef)
    }
    existing: set[str] = set()
    patterns: set[str] = set()
    for module in (lc, lb, lj, rp, msg):
        for name, value in vars(module).items():
            if getattr(value, "__module__", None) == module.__name__:
                existing.add(name)
            if isinstance(value, re.Pattern):
                patterns.add(value.pattern)
    assert not defined & existing
    own = [
        n.args[0].value
        for n in ast.walk(tree)
        if isinstance(n, ast.Call)
        and isinstance(n.func, ast.Attribute)
        and n.func.attr == "compile"
        and n.args
        and isinstance(n.args[0], ast.Constant)
    ]
    assert not set(own) & patterns


# ---------------------------------------------------------------- E01–E05 caminho feliz


def test_e01_full_pipeline_order_requests_and_effects(world: World) -> None:
    lease = world.lease()
    assert world.process(lease) is li.Settlement.SETTLED
    assert world.log == [
        "bridge:chat",
        "facade:ingestEnvelope",
        "facade:recordReply",
        "bridge:receipt",
        "bridge:send",
        "bridge:ack",
    ]
    ingest, record = world.facade.calls[0], world.facade.calls[1]
    context = ingest["context"]
    assert context["actor_jid"] == ACTOR
    assert context["actor_display_name"] is None
    assert context["wa_message_id"] == MSG_A
    assert context["envelope_id"] == lease.envelope_id == NODE_ENVELOPE_A
    assert context["message_timestamp"] == "2026-11-27T13:59:50Z"
    assert context["observed_at"] == "2026-11-27T14:00:00.000000Z"
    assert context["actor_is_current_member"] is True
    assert context["member_checked_at"] == "2026-11-27T14:00:00.000000Z"
    assert context["phone_e164"] == "+5527990000052"
    assert context["phone_attestation_source"] == "transport_participant_mapping"
    assert ingest["payload"]["envelope"] == {
        "envelope_id": lease.envelope_id,
        "instance_id": INSTANCE,
        "group_jid": GROUP,
        "actor_jid": ACTOR,
        "wa_message_id": MSG_A,
        "message_timestamp": "2026-11-27T13:59:50Z",
        "received_at": "2026-11-27T13:59:50.250Z",
        "text": PROGRESS,
        "text_truncated": False,
        "quote_message_id": QUOTE,
        "quote_actor_jid": QUOTE_ACTOR,
        "attachment_metadata": None,
    }
    assert record["payload"] == {
        "envelope_id": lease.envelope_id,
        "disposition": {"kind": "apply"},
        "correlation": {"quote_message_id": QUOTE},
        "patch": {
            "blocker_summary": "Protocolado na prefeitura.",
            "next_contact": {
                "intent": "schedule",
                "due_at": "2026-12-15T07:30:00-03:00",
                "timezone": "America/Sao_Paulo",
                "provenance": "owner_agreed",
            },
        },
    }
    assert world.sent() == [
        {"attempt_id": f"lic-r1-{lease.envelope_id}", "message": T01, "replyTo": MSG_A}
    ]
    assert world.acks == [
        {"envelope_id": lease.envelope_id, "lease_token": lease.lease_token}
    ]


def test_e02_progress_only_sends_only_the_blocker_and_t02(world: World) -> None:
    assert (
        world.process(world.lease("Aguardando vistoria do órgão"))
        is li.Settlement.SETTLED
    )
    assert world.facade.payloads("recordReply")[0]["patch"] == {
        "blocker_summary": "Aguardando vistoria do órgão"
    }
    assert sent_texts(world) == [T02]


def test_e03_date_only_sends_only_next_contact_and_t01b(world: World) -> None:
    assert world.process(world.lease("15/12")) is li.Settlement.SETTLED
    patch = world.facade.payloads("recordReply")[0]["patch"]
    assert set(patch) == {"next_contact"}
    assert sent_texts(world) == [T01B]


@pytest.mark.parametrize(
    ("quote", "code", "expected"),
    [
        (None, TOKEN, {"token": TOKEN}),
        (QUOTE, TOKEN, {"quote_message_id": QUOTE, "token": TOKEN}),
    ],
)
def test_e04_e05_correlation_uses_the_transport_quote_and_or_the_code(
    world: World, quote: str | None, code: str, expected: dict[str, str]
) -> None:
    text = f"Andamento ok\nCódigo: {code}"
    assert world.process(world.lease(text, quote=quote)) is li.Settlement.SETTLED
    payload = world.facade.payloads("recordReply")[0]
    assert payload["correlation"] == expected
    assert payload["patch"] == {"blocker_summary": "Andamento ok"}


def test_e06_device_suffix_is_normalized_and_the_phone_never_carries_it(
    world: World,
) -> None:
    device = "5527990000052:3@s.whatsapp.net"
    assert world.process(world.lease(participant=device)) is li.Settlement.SETTLED
    context = world.facade.calls[0]["context"]
    assert context["actor_jid"] == device
    assert context["phone_e164"] == "+5527990000052"


def test_e07_lid_actor_is_a_member_but_never_gets_an_invented_phone(
    world: World,
) -> None:
    world.a1.participants = [LID_ACTOR, ACTOR]
    assert world.process(world.lease(participant=LID_ACTOR)) is li.Settlement.SETTLED
    context = world.facade.calls[0]["context"]
    assert context["actor_jid"] == LID_ACTOR
    assert context["actor_is_current_member"] is True
    assert (
        context["phone_e164"],
        context["phone_attestation_source"],
        context["phone_attested_at"],
    ) == (
        None,
        None,
        None,
    )


# ---------------------------------------------------------------- B4.6 mapeamento


def test_mapping_display_name_controls_become_spaces_and_blank_is_none(
    world: World,
) -> None:
    assert (
        world.process(world.lease(push_name="  Fulano\tda\nSilva\x0b "))
        is li.Settlement.SETTLED
    )
    assert world.facade.calls[0]["context"]["actor_display_name"] == "Fulano da Silva"
    world.reset()
    assert (
        world.process(world.lease(push_name="\r\x07", message_id=MSG_B))
        is li.Settlement.SETTLED
    )
    assert world.facade.calls[0]["context"]["actor_display_name"] is None


def test_mapping_timestamp_falls_back_to_received_at_when_the_provider_has_none(
    world: World,
) -> None:
    assert world.process(world.lease(provider_timestamp=None)) is li.Settlement.SETTLED
    assert (
        world.facade.calls[0]["context"]["message_timestamp"]
        == "2026-11-27T13:59:50.250Z"
    )


def test_mapping_short_quote_id_and_odd_quote_actor_are_dropped_and_a_short_id_does_not_correlate(
    world: World,
) -> None:
    lease = world.lease("Andamento sem código", quote="CURTO")
    assert world.process(lease) is li.Settlement.SETTLED
    envelope = world.facade.payloads("ingestEnvelope")[0]["envelope"]
    assert envelope["quote_message_id"] is None
    assert envelope["quote_actor_jid"] == QUOTE_ACTOR
    assert record_reasons(world) == ["missing_correlation"]
    assert world.sent() == []
    world.reset()
    odd = env_dict(
        message_id=MSG_B,
        quoted={"stanza_id": QUOTE, "participant": "abc@s.whatsapp.net"},
    )
    assert world.process(world.claim(make_lease(odd))) is li.Settlement.SETTLED
    envelope = world.facade.payloads("ingestEnvelope")[0]["envelope"]
    assert (envelope["quote_message_id"], envelope["quote_actor_jid"]) == (QUOTE, None)


def test_e10_attachment_metadata_and_caption_reply_without_quote(world: World) -> None:
    attachment = {
        "kind": "image",
        "mimetype": "Image/JPEG; charset=binary",
        "file_name": "foto.jpg",
        "file_length": 2048,
        "seconds": None,
        "ptt": False,
        "downloaded": False,
    }
    lease = world.lease(content_type="image", attachment=attachment)
    assert world.process(lease) is li.Settlement.SETTLED
    envelope = world.facade.payloads("ingestEnvelope")[0]["envelope"]
    assert envelope["attachment_metadata"] == {
        "media_type": "image/jpeg",
        "size_bytes": 2048,
    }
    assert world.sent() == [
        {"attempt_id": attempt_of(lease), "message": T01, "replyTo": None}
    ]
    world.reset()
    odd = dict(attachment, mimetype=None, file_length=None)
    world.process(world.lease(content_type="image", attachment=odd, message_id=MSG_B))
    envelope = world.facade.payloads("ingestEnvelope")[0]["envelope"]
    assert envelope["attachment_metadata"] == {
        "media_type": "application/octet-stream",
        "size_bytes": 0,
    }


def test_e33_worst_case_body_fits_the_facade_limit_with_no_local_refusal(
    tmp_path: Path,
) -> None:
    long_instance = "a" * 96 + "@" + "b" * 32
    long_group = "1" * 32 + "-" + "2" * 20 + "@g.us"
    binding = lb.account_binding_hash(long_instance)
    participant = "9" * 40 + ":65535@lid"
    created = World(tmp_path, group=long_group, instance=long_instance, binding=binding)
    try:
        created.a1.participants = [participant.replace(":65535", "")]
        raw = make_envelope(
            "M" * 128,
            participant=participant,
            group=long_group,
            instance=long_instance,
            text="—" * 3999,
        )
        raw.update(
            push_name="😀" * 128,
            quoted={"stanza_id": "Q" * 128, "participant": "8" * 40 + ":65535@lid"},
            content_type="image",
            attachment={
                "kind": "image",
                "mimetype": "image/jpeg",
                "file_name": None,
                "file_length": 2**53 - 1,
                "seconds": None,
                "ptt": False,
                "downloaded": False,
            },
        )
        lease = created.claim(make_lease(raw))
        assert created.process(lease) is li.Settlement.SETTLED
        assert 0 < created.facade.sizes[0] <= lc.MAX_BODY_BYTES
        assert (
            created.facade.payloads("ingestEnvelope")[0]["envelope"]["text_truncated"]
            is False
        )
    finally:
        created.close()


def test_e34_oversized_text_is_cut_by_fit_text_and_closed_as_truncated(
    world: World,
) -> None:
    text = "😀" * 8192
    assert world.process(world.lease(text)) is li.Settlement.SETTLED
    envelope = world.facade.payloads("ingestEnvelope")[0]["envelope"]
    expected, cut = rp.fit_text(text)
    assert cut is True
    assert envelope["text"] == expected
    assert envelope["text_truncated"] is True
    assert record_reasons(world) == ["text_truncated"]
    assert not [
        p
        for p in world.facade.payloads("recordReply")
        if p["disposition"] == {"kind": "apply"}
    ]
    assert sent_texts(world) == [T10]


def test_envelope_payload_is_stable_across_deliveries(world: World) -> None:
    world.facade.on("recordReply", fail(503, "unavailable_test"))
    first = world.lease()
    assert world.process(first) is li.Settlement.TRANSIENT
    first_payload = world.facade.payloads("ingestEnvelope")[0]["envelope"]
    world.clock.advance(3)
    world.reset()
    assert world.process(world.lease(count=2)) is li.Settlement.SETTLED
    assert world.facade.payloads("ingestEnvelope")[0]["envelope"] == first_payload


def test_js_hash_vectors_match_node(world: World) -> None:
    assert lb.account_binding_hash(INSTANCE) == NODE_ACCOUNT_HASH
    assert lb.envelope_id_for(INSTANCE, GROUP, MSG_A) == NODE_ENVELOPE_A
    lease = world.claim(make_lease(make_envelope()))
    assert lease.envelope_id == NODE_ENVELOPE_ID
    assert world.process(lease) is li.Settlement.SETTLED


# ---------------------------------------------------------------- E21–E23, E0, E49 escopo e tombstones


def other_scope(lease: lb.A1Lease, **changes: object) -> lb.A1Lease:
    assert lease.envelope is not None
    return dataclasses.replace(
        lease, envelope=dataclasses.replace(lease.envelope, **changes)
    )


@pytest.mark.parametrize(
    "changes",
    [{"group_jid": OTHER_GROUP}, {"instance_id": OTHER_INSTANCE}],
    ids=["group", "account"],
)
def test_e21_scope_drift_closes_the_integration_with_no_ack_tombstone_or_domain(
    world: World, changes: dict[str, str]
) -> None:
    lease = other_scope(world.lease(), **changes)
    assert world.process(lease) is li.Settlement.CLOSE_INTEGRATION
    assert world.log == []
    assert world.tombstones() == []


def test_e21_binding_hash_divergence_closes_the_integration(world: World) -> None:
    drifted = dataclasses.replace(
        world.connector.client, account_binding_hash="ab" * 32
    )
    inbound = world.make_inbound(drifted)
    assert (
        world.run(inbound.process_lease(world.lease()))
        is li.Settlement.CLOSE_INTEGRATION
    )
    assert world.log == []
    assert world.tombstones() == []


def tombstone_json(world: World, envelope_id: str) -> dict[str, object]:
    return json.loads(
        (world.root / "tombstones" / f"{envelope_id}.json").read_text(encoding="utf-8")
    )


def test_e0_envelope_outside_the_schema_gets_a_tombstone_before_the_ack(
    world: World,
) -> None:
    raw = make_lease(env_dict())
    raw["envelope"] = {"schema": "other.schema.v9"}
    lease = world.claim(raw)
    assert lease.envelope is None
    seen: list[bool] = []
    world.ack_hook = lambda data: seen.append(
        world.journal.has_tombstone(str(data["envelope_id"]))
    )
    assert world.process(lease) is li.Settlement.SETTLED
    assert seen == [True]
    assert world.log == ["bridge:ack"]
    assert tombstone_json(world, lease.envelope_id) == {
        "schema": "hermes.licencas.tombstone.v1",
        "envelope_id": lease.envelope_id,
        "reason": "envelope_malformed",
        "recorded_at": "2026-11-27T14:00:00.000000Z",
        "delivery_count": 1,
    }


def test_e22_integrity_mismatch_is_a_tombstone_with_zero_domain(world: World) -> None:
    lease = other_scope(world.lease(), message_id="3EB0FORGED000001")
    assert world.process(lease) is li.Settlement.SETTLED
    assert tombstone_json(world, lease.envelope_id)["reason"] == "envelope_integrity"
    assert world.log == ["bridge:ack"]


@pytest.mark.parametrize(
    ("raw", "reason"),
    [
        pytest.param(
            env_dict(participant="abc@s.whatsapp.net"),
            "invalid_actor_jid",
            id="actor-not-numeric",
        ),
        pytest.param(
            env_dict(participant="5527990000052@c.us"),
            "invalid_actor_jid",
            id="actor-domain",
        ),
        pytest.param(
            env_dict(message_id="SHORT"), "invalid_message_id", id="message-id-short"
        ),
    ],
)
def test_e23_shapes_the_database_would_refuse_become_tombstones(
    world: World, raw: dict[str, object], reason: str
) -> None:
    lease = world.claim(make_lease(raw))
    assert world.process(lease) is li.Settlement.SETTLED
    assert tombstone_json(world, lease.envelope_id)["reason"] == reason
    assert world.log == ["bridge:ack"]
    assert world.facade.calls == []


def test_mapping_impossible_provider_timestamp_is_malformed_not_a_crash(
    world: World,
) -> None:
    lease = world.lease(provider_timestamp=2**53 - 1)
    assert world.process(lease) is li.Settlement.SETTLED
    assert tombstone_json(world, lease.envelope_id)["reason"] == "envelope_malformed"
    assert world.facade.calls == []


def test_e49_an_existing_tombstone_acks_without_reevaluation(world: World) -> None:
    lease = world.lease()
    world.journal.write_tombstone(
        lease.envelope_id,
        lj.TombstoneReason.ACTOR_NOT_MEMBER,
        delivery_count=1,
        recorded_at="2026-11-27T13:00:00.000000Z",
    )
    assert world.process(lease) is li.Settlement.SETTLED
    assert world.log == ["bridge:ack"]


# ---------------------------------------------------------------- E24–E26 membership


def chat_500(_req: Req) -> Resp:
    return Resp(500, {"error": "boom"})


@pytest.mark.parametrize("how", ["empty", "http500"])
def test_e24_inconclusive_membership_is_transient_with_zero_domain_and_no_ack(
    world: World, how: str
) -> None:
    if how == "empty":
        world.a1.participants = []
    else:
        world.bridge_on("chat", chat_500)
    lease = world.lease()
    assert world.process(lease) is li.Settlement.TRANSIENT
    assert world.log == ["bridge:chat"]
    assert world.tombstones() == []


def test_e25_conclusive_absence_is_a_durable_tombstone_before_the_ack_and_zero_domain(
    world: World,
) -> None:
    world.a1.participants = ["5527990000053@s.whatsapp.net"]
    lease = world.lease()
    seen: list[bool] = []
    world.ack_hook = lambda data: seen.append(
        world.journal.has_tombstone(str(data["envelope_id"]))
    )
    assert world.process(lease) is li.Settlement.SETTLED
    assert seen == [True]
    assert world.log == ["bridge:chat", "bridge:ack"]
    assert tombstone_json(world, lease.envelope_id)["reason"] == "actor_not_member"


def test_e26_lid_actor_against_a_number_only_list_is_transient_and_alerts(
    world: World, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO)
    lease = world.lease(participant=LID_ACTOR)
    assert world.process(lease) is li.Settlement.TRANSIENT
    assert world.log == ["bridge:chat"]
    assert world.tombstones() == []
    assert "membership_domain_mismatch" in caplog.text


def test_membership_refresh_happens_before_an_rpc_when_the_attestation_is_older_than_10s(
    world: World,
) -> None:
    world.facade.query_pages = [[q_item(0)], [q_item(1)], [q_item(2)]]
    world.facade.on_serve = lambda op: (
        world.clock.advance(6) if op == "queryFollowups" else None
    )
    assert world.process(world.lease("resumo", quote=None)) is li.Settlement.SETTLED
    assert world.log.count("bridge:chat") == 2
    checked = [c["context"]["member_checked_at"] for c in world.facade.calls]
    assert checked[:3] == ["2026-11-27T14:00:00.000000Z"] * 3
    assert checked[3] == "2026-11-27T14:00:12.000000Z"
    assert world.log.index("bridge:chat", 1) > world.log.index(
        "facade:queryFollowups", 1
    )
    assert [c["context"]["observed_at"] for c in world.facade.calls][
        3
    ] == "2026-11-27T14:00:12.000000Z"


def test_membership_is_reused_within_10s_and_refreshed_when_the_clock_goes_backwards(
    world: World,
) -> None:
    world.facade.on_serve = lambda op: (
        world.clock.advance(-1) if op == "ingestEnvelope" else None
    )
    assert world.process(world.lease()) is li.Settlement.SETTLED
    assert world.log.count("bridge:chat") == 2


# ---------------------------------------------------------------- E27–E31 erros da fachada


def test_e29_record_busy_twice_then_success_repeats_the_same_envelope(
    world: World,
) -> None:
    world.facade.on("recordReply", fail(503, "busy"), fail(503, "busy"))
    lease = world.lease()
    assert world.process(lease) is li.Settlement.SETTLED
    records = world.facade.ops("recordReply")
    assert len(records) == 3
    assert records[0]["payload"] == records[1]["payload"] == records[2]["payload"]
    assert world.sleeps == [0.5, 1.0]
    assert sent_texts(world) == [T01]


def test_e30_replay_unconfirmed_gets_one_more_call_and_no_more(world: World) -> None:
    world.facade.on("recordReply", fail(409, "replay_unconfirmed"))
    assert world.process(world.lease()) is li.Settlement.SETTLED
    assert len(world.facade.ops("recordReply")) == 2
    world.reset()
    world.facade.on(
        "recordReply", fail(409, "replay_unconfirmed"), fail(409, "replay_unconfirmed")
    )
    assert world.process(world.lease(message_id=MSG_B)) is li.Settlement.TRANSIENT
    assert len(world.facade.ops("recordReply")) == 2
    assert world.acks == []


INGEST_TRANSIENT = [
    pytest.param([fail(503, "busy")] * 4, 4, [0.5, 1.0, 2.0], id="busy-exhausted"),
    pytest.param([fail(409, "replay_unconfirmed")] * 2, 2, [], id="replay-twice"),
    pytest.param([fail(429, "rate_limited")], 1, [], id="rate-limited"),
    pytest.param([httpx.ConnectError("x")], 1, [], id="not-sent"),
    pytest.param([httpx.ReadTimeout("x")], 1, [], id="timeout"),
    pytest.param([fail(503, "rpc_unavailable")], 1, [], id="unavailable"),
    pytest.param([ok({"unexpected": True})], 1, [], id="malformed-response"),
    pytest.param([fail(401, "unauthorized")], 1, [], id="401"),
    pytest.param([fail(403, "forbidden")], 1, [], id="403"),
    pytest.param([fail(404, "capture_not_found")], 1, [], id="404"),
]


@pytest.mark.parametrize(("replies", "calls", "sleeps"), INGEST_TRANSIENT)
def test_e27_ingest_failures_that_may_pass_are_transient_without_ack_or_reply(
    world: World, replies: list[object], calls: int, sleeps: list[float]
) -> None:
    world.facade.on("ingestEnvelope", *replies)
    assert world.process(world.lease()) is li.Settlement.TRANSIENT
    assert len(world.facade.ops("ingestEnvelope")) == calls
    assert world.sleeps == sleeps
    assert world.acks == []
    assert world.tombstones() == []
    assert world.facade.ops("recordReply") == []
    assert world.sent() == []


def test_e27_ingest_busy_then_success_continues_the_pipeline(world: World) -> None:
    world.facade.on(
        "ingestEnvelope", fail(503, "busy"), fail(503, "busy"), fail(503, "busy")
    )
    assert world.process(world.lease()) is li.Settlement.SETTLED
    assert len(world.facade.ops("ingestEnvelope")) == 4
    assert world.sleeps == [0.5, 1.0, 2.0]


@pytest.mark.parametrize("code", ["envelope_reused", "message_reused", "conflict"])
def test_e28_ingest_409_conflicts_are_a_durable_tombstone_then_ack(
    world: World, code: str
) -> None:
    world.facade.on("ingestEnvelope", fail(409, code))
    lease = world.lease()
    seen: list[bool] = []
    world.ack_hook = lambda data: seen.append(
        world.journal.has_tombstone(str(data["envelope_id"]))
    )
    assert world.process(lease) is li.Settlement.SETTLED
    assert seen == [True]
    assert tombstone_json(world, lease.envelope_id)["reason"] == "ingest_conflict"
    assert world.facade.ops("recordReply") == []
    assert world.sent() == []


def test_e28_ingest_413_is_a_payload_too_large_tombstone(world: World) -> None:
    world.facade.on("ingestEnvelope", fail(413, "payload_too_large"))
    lease = world.lease()
    assert world.process(lease) is li.Settlement.SETTLED
    assert tombstone_json(world, lease.envelope_id)["reason"] == "payload_too_large"


@pytest.mark.parametrize(
    "reply",
    [
        fail(400, "invalid_request"),
        fail(409, "capture_integrity"),
        fail(400, "invalid_input"),
    ],
)
def test_e15_ingest_defects_are_remembered_so_the_facade_is_not_called_again(
    world: World, reply: object
) -> None:
    world.facade.on("ingestEnvelope", reply)
    lease = world.lease()
    assert world.process(lease) is li.Settlement.TRANSIENT
    assert world.acks == []
    world.reset()
    assert world.process(world.lease(count=2)) is li.Settlement.TRANSIENT
    assert world.facade.calls == []
    assert world.acks == []


# ---------------------------------------------------------------- E11–E20 decisão e silêncio


SILENCE_CASES = [
    pytest.param(
        "bom dia pessoal",
        None,
        "missing_correlation",
        None,
        id="e11-chat-without-quote",
    ),
    pytest.param(
        "Protocolado, pode cobrar dia 15/12",
        None,
        "missing_correlation",
        T11,
        id="e12-cued-date-speaks",
    ),
    pytest.param(
        "ok", QUOTE, "unrecognized_command", None, id="e20-empty-with-quote-silent"
    ),
    pytest.param(
        f"Código: {TOKEN}",
        None,
        "unrecognized_command",
        T13,
        id="empty-with-code-speaks",
    ),
    pytest.param(
        f"Código: {TOKEN}\nCódigo: {OTHER_TOKEN}",
        QUOTE,
        "unrecognized_command",
        T12,
        id="e19-two-codes",
    ),
    pytest.param(
        "a" * 2001, QUOTE, "unrecognized_command", T14, id="too-long-with-quote"
    ),
]


@pytest.mark.parametrize(("text", "quote", "reason", "reply"), SILENCE_CASES)
def test_e11_to_e20_local_clarifications_follow_the_speak_table(
    world: World, text: str, quote: str | None, reason: str, reply: str | None
) -> None:
    assert world.process(world.lease(text, quote=quote)) is li.Settlement.SETTLED
    assert record_reasons(world) == [reason]
    assert not [
        p
        for p in world.facade.payloads("recordReply")
        if p["disposition"] == {"kind": "apply"}
    ]
    assert sent_texts(world) == ([] if reply is None else [reply])
    assert world.acks != []
    assert world.log[-1] == "bridge:ack"


@pytest.mark.parametrize(
    ("truncated", "quote", "text", "reply"),
    [
        (True, QUOTE, "texto longo", T10),
        (True, None, "texto longo", None),
        (True, None, f"Código: {TOKEN}", T10),
    ],
)
def test_e18_truncated_text_never_tries_apply_and_speaks_only_with_quote_or_code(
    world: World, truncated: bool, quote: str | None, text: str, reply: str | None
) -> None:
    assert (
        world.process(world.lease(text, quote=quote, text_truncated=truncated))
        is li.Settlement.SETTLED
    )
    assert record_reasons(world) == ["text_truncated"]
    assert sent_texts(world) == ([] if reply is None else [reply])


APPLY_REFUSALS = [
    pytest.param(
        fail(400, "invalid_correlation"),
        "correlation_invalid",
        None,
        id="e13-invalid-correlation",
    ),
    pytest.param(
        fail(409, "correlation_stale"), "correlation_stale", T16, id="e16-stale"
    ),
    pytest.param(fail(409, "cycle_conflict"), "correlation_stale", T16, id="e16-cycle"),
    pytest.param(
        fail(400, "invalid_date"), "patch_rejected", T17, id="e17-invalid-date"
    ),
    *[
        pytest.param(fail(400, code), "patch_rejected", T18, id=f"e17-{code}")
        for code in (
            "invalid_next_contact",
            "invalid_operational_status",
            "invalid_timezone",
            "invalid_provenance",
            "missing_due_date",
            "text_too_long",
        )
    ],
]


@pytest.mark.parametrize(("refusal", "reason", "reply"), APPLY_REFUSALS)
def test_apply_matrix_refusals_close_the_capture_with_the_mapped_reason(
    world: World, refusal: object, reason: str, reply: str | None
) -> None:
    world.facade.on("recordReply", refusal)
    assert world.process(world.lease()) is li.Settlement.SETTLED
    assert record_reasons(world) == [reason]
    assert sent_texts(world) == ([] if reply is None else [reply])
    assert world.log[-1] == "bridge:ack"


def test_e14_invalid_correlation_speaks_t15_only_when_the_text_carries_a_code(
    world: World,
) -> None:
    world.facade.on("recordReply", fail(400, "invalid_correlation"))
    assert (
        world.process(world.lease(f"Andamento\nCódigo: {TOKEN}"))
        is li.Settlement.SETTLED
    )
    assert record_reasons(world) == ["correlation_invalid"]
    assert sent_texts(world) == [T15]


def test_e15_invalid_correlation_without_closing_keeps_the_capture_and_the_process_memory(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(li, "CORRELATION_INVALID_CLOSES", False)
    world.facade.on("recordReply", fail(400, "invalid_correlation"))
    assert world.process(world.lease()) is li.Settlement.TRANSIENT
    assert record_reasons(world) == []
    assert world.acks == []
    assert world.sent() == []
    world.reset()
    assert world.process(world.lease(count=2)) is li.Settlement.TRANSIENT
    assert world.facade.calls == []


@pytest.mark.parametrize(
    "code", ["invalid_request", "invalid_disposition", "invalid_patch", "invalid_reply"]
)
def test_apply_matrix_shape_defects_do_not_close_and_are_remembered(
    world: World, code: str
) -> None:
    world.facade.on("recordReply", fail(400, code))
    assert world.process(world.lease()) is li.Settlement.TRANSIENT
    assert record_reasons(world) == []
    assert world.acks == []
    world.reset()
    assert world.process(world.lease(count=2)) is li.Settlement.TRANSIENT
    assert world.facade.calls == []


def test_apply_matrix_capture_integrity_is_a_defect_without_ack(world: World) -> None:
    world.facade.on("recordReply", fail(409, "capture_integrity"))
    assert world.process(world.lease()) is li.Settlement.TRANSIENT
    assert world.acks == []
    assert world.sent() == []


@pytest.mark.parametrize(
    "refusal",
    [
        fail(401, "unauthorized"),
        fail(403, "forbidden"),
        fail(404, "capture_not_found"),
        fail(429, "rate_limited"),
        fail(503, "rpc_unavailable"),
        httpx.ReadTimeout("x"),
    ],
    ids=["401", "403", "404", "429", "503", "timeout"],
)
def test_e31_apply_failures_that_may_pass_do_not_close_ack_or_reply_and_are_retried(
    world: World, refusal: object
) -> None:
    world.facade.on("recordReply", refusal)
    assert world.process(world.lease()) is li.Settlement.TRANSIENT
    assert world.acks == [] and world.sent() == []
    world.reset()
    assert world.process(world.lease(count=2)) is li.Settlement.SETTLED
    assert len(world.facade.ops("recordReply")) == 1


@pytest.mark.parametrize(
    "code", ["conflict", "message_reused", "envelope_reused", "command_key_reused"]
)
def test_apply_matrix_409_conflicts_reread_the_state_and_act_on_it(
    world: World, code: str
) -> None:
    world.facade.on("recordReply", fail(409, code))
    world.facade.on("ingestEnvelope", "default", world.facade.ingest_reply("applied"))
    world.facade.apply_outcome = "already_applied"
    assert world.process(world.lease()) is li.Settlement.SETTLED
    assert len(world.facade.ops("ingestEnvelope")) == 2
    assert len(world.facade.ops("recordReply")) == 2
    assert sent_texts(world) == [T01]


def test_apply_matrix_invalid_input_rereads_and_a_captured_state_is_an_alert_without_ack(
    world: World,
) -> None:
    world.facade.on("recordReply", fail(400, "invalid_input"))
    assert world.process(world.lease()) is li.Settlement.TRANSIENT
    assert len(world.facade.ops("ingestEnvelope")) == 2
    assert len(world.facade.ops("recordReply")) == 1
    assert world.acks == []


@pytest.mark.parametrize(("code_in_text", "reply"), [(False, None), (True, T19)])
def test_apply_matrix_invalid_input_with_state_needs_clarification_is_concluded(
    world: World, code_in_text: bool, reply: str | None
) -> None:
    world.facade.on("recordReply", fail(400, "invalid_input"))
    world.facade.on(
        "ingestEnvelope", "default", world.facade.ingest_reply("needs_clarification")
    )
    text = f"Andamento\nCódigo: {TOKEN}" if code_in_text else "Andamento"
    assert world.process(world.lease(text)) is li.Settlement.SETTLED
    assert len(world.facade.ops("recordReply")) == 1
    assert sent_texts(world) == ([] if reply is None else [reply])


def test_e31_record_timeout_gets_no_ack_and_the_next_delivery_repeats_as_applied(
    world: World,
) -> None:
    world.facade.on("recordReply", httpx.ReadTimeout("x"))
    assert world.process(world.lease()) is li.Settlement.TRANSIENT
    assert world.acks == []
    world.reset()
    world.facade.ingest_state, world.facade.ingest_outcome = (
        "applied",
        "already_captured",
    )
    world.facade.apply_outcome = "already_applied"
    assert world.process(world.lease(count=2)) is li.Settlement.SETTLED
    assert sent_texts(world) == [T01]


# ---------------------------------------------------------------- E40–E48, E54 reinício e repetição


def test_e40_a_second_delivery_of_a_captured_envelope_finishes_the_pipeline(
    world: World,
) -> None:
    world.facade.ingest_outcome = "already_captured"
    assert world.process(world.lease(count=2)) is li.Settlement.SETTLED
    assert world.log == [
        "bridge:chat",
        "facade:ingestEnvelope",
        "facade:recordReply",
        "bridge:receipt",
        "bridge:send",
        "bridge:ack",
    ]


def test_e41_applied_state_repeats_the_apply_and_answers_from_the_receipt(
    world: World,
) -> None:
    world.facade.ingest_state, world.facade.ingest_outcome = (
        "applied",
        "already_captured",
    )
    world.facade.apply_outcome = "already_applied"
    assert world.process(world.lease(count=2)) is li.Settlement.SETTLED
    assert world.log == [
        "bridge:chat",
        "facade:ingestEnvelope",
        "bridge:receipt",
        "facade:recordReply",
        "bridge:send",
        "bridge:ack",
    ]
    assert sent_texts(world) == [T01]


@pytest.mark.parametrize("state", ["confirmed", "unknown"])
def test_e42_e43_a_closed_reply_is_never_sent_again_and_the_envelope_is_acked(
    world: World, state: str
) -> None:
    world.facade.ingest_state, world.facade.ingest_outcome = (
        "applied",
        "already_captured",
    )
    lease = world.lease(count=2)
    ids = ["3EB0SYNTH000001"] if state == "confirmed" else []
    world.a1.ledger[attempt_of(lease)] = {
        "request_sha256": "x",
        "state": state,
        "ids": ids,
    }
    assert world.process(lease) is li.Settlement.SETTLED
    assert world.log == [
        "bridge:chat",
        "facade:ingestEnvelope",
        "bridge:receipt",
        "bridge:ack",
    ]


def test_e44_a_reply_in_progress_waits_for_the_next_delivery_without_ack(
    world: World,
) -> None:
    world.facade.ingest_state, world.facade.ingest_outcome = (
        "applied",
        "already_captured",
    )
    lease = world.lease(count=2)
    world.bridge_on(
        "receipt", Resp(200, receipt_body(attempt_of(lease), "in_progress", []))
    )
    assert world.process(lease) is li.Settlement.TRANSIENT
    assert world.log == ["bridge:chat", "facade:ingestEnvelope", "bridge:receipt"]


def test_e45_needs_clarification_with_a_local_clarification_records_it_again(
    world: World,
) -> None:
    world.facade.ingest_state, world.facade.ingest_outcome = (
        "needs_clarification",
        "already_captured",
    )
    world.facade.on(
        "recordReply",
        lambda body: ok({
            "outcome": "already_needs_clarification",
            "envelope_id": body["context"]["envelope_id"],
            "event_id": EVENT,
            "processing_state": "needs_clarification",
            "reason": body["payload"]["disposition"]["reason"],
            "recorded_at": "2026-11-27T14:00:00.000000Z",
        }),
    )
    assert world.process(world.lease("ok", count=2)) is li.Settlement.SETTLED
    assert record_reasons(world) == ["unrecognized_command"]
    assert world.sent() == []
    world.reset()
    world.facade.ingest_state, world.facade.ingest_outcome = (
        "needs_clarification",
        "already_captured",
    )
    both = f"Código: {TOKEN}\nCódigo: {OTHER_TOKEN}"
    assert (
        world.process(world.lease(both, message_id=MSG_B, count=2))
        is li.Settlement.SETTLED
    )
    assert sent_texts(world) == [T12]


@pytest.mark.parametrize(
    ("text", "reply"), [(PROGRESS, None), (f"Andamento\nCódigo: {TOKEN}", T19)]
)
def test_e46_e47_needs_clarification_with_an_applicable_text_never_applies_again(
    world: World, text: str, reply: str | None
) -> None:
    world.facade.ingest_state, world.facade.ingest_outcome = (
        "needs_clarification",
        "already_captured",
    )
    assert world.process(world.lease(text, count=2)) is li.Settlement.SETTLED
    assert world.facade.ops("recordReply") == []
    assert sent_texts(world) == ([] if reply is None else [reply])
    assert world.log[-1] == "bridge:ack"


def test_e48_applied_state_with_command_key_reused_answers_the_plain_text(
    world: World,
) -> None:
    world.facade.ingest_state, world.facade.ingest_outcome = (
        "applied",
        "already_captured",
    )
    world.facade.on("recordReply", fail(409, "command_key_reused"))
    assert world.process(world.lease(count=2)) is li.Settlement.SETTLED
    assert sent_texts(world) == [T03]
    assert len(world.facade.ops("ingestEnvelope")) == 1


def test_applied_state_without_an_applicable_parse_answers_the_plain_text(
    world: World,
) -> None:
    world.facade.ingest_state, world.facade.ingest_outcome = (
        "applied",
        "already_captured",
    )
    assert world.process(world.lease("ok", count=2)) is li.Settlement.SETTLED
    assert world.facade.ops("recordReply") == []
    assert sent_texts(world) == [T03]


def test_applied_receipt_without_the_requested_schedule_falls_back_to_the_plain_text(
    world: World, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO)
    world.facade.on(
        "recordReply",
        lambda body: ok({
            "outcome": "applied",
            "document_id": DOC,
            "followup_id": FOLLOWUP,
            "event_ids": [EVENT],
            "revision": 5,
            "agenda_effect": "unchanged",
            "current_next_contact": {"state": "none"},
            "recorded_at": "2026-11-27T14:00:00.000000Z",
            "envelope_id": body["context"]["envelope_id"],
            "identity_state": "pending",
        }),
    )
    assert world.process(world.lease()) is li.Settlement.SETTLED
    assert sent_texts(world) == [T03]
    assert "render_fallback" in caplog.text


def test_e54_a_lost_ack_is_transient_and_the_second_delivery_closes_with_one_send(
    world: World,
) -> None:
    world.bridge_on("ack", Resp(409, {"error": "lease_expired"}))
    first = world.lease()
    assert world.process(first) is li.Settlement.TRANSIENT
    assert len(world.sent()) == 1
    world.facade.ingest_state, world.facade.ingest_outcome = (
        "applied",
        "already_captured",
    )
    world.reset()
    assert world.process(world.lease(count=2)) is li.Settlement.SETTLED
    assert len(world.sent()) == 1
    assert world.facade.ops("recordReply") == []
    assert world.log == [
        "bridge:chat",
        "facade:ingestEnvelope",
        "bridge:receipt",
        "bridge:ack",
    ]


def test_ack_is_the_last_step_and_missing_when_any_step_failed(world: World) -> None:
    assert world.process(world.lease()) is li.Settlement.SETTLED
    assert world.log[-1] == "bridge:ack"
    assert world.log.count("bridge:ack") == 1
    world.reset()
    world.bridge_on("send", Resp(503, {"error": "not_connected"}))
    assert world.process(world.lease(message_id=MSG_B)) is li.Settlement.TRANSIENT
    assert "bridge:ack" not in world.log


def test_no_ack_when_the_ack_route_itself_fails(world: World) -> None:
    world.bridge_on("ack", Resp(503, {"error": "durable_internal_error"}))
    assert world.process(world.lease()) is li.Settlement.TRANSIENT


# ---------------------------------------------------------------- B2.5–B2.8, B4.9 resposta ao grupo


@pytest.mark.parametrize(
    ("age", "sends"),
    [
        (timedelta(hours=24), True),
        (timedelta(hours=24, seconds=1), False),
        (timedelta(hours=25), False),
    ],
)
def test_reply_age_older_than_24h_is_silent_but_the_record_still_happens(
    world: World, age: timedelta, sends: bool
) -> None:
    lease = world.lease()
    world.clock.now = datetime.fromtimestamp(SENT_AT, UTC) + age
    assert world.process(lease) is li.Settlement.SETTLED
    assert len(world.facade.ops("recordReply")) == 1
    assert bool(world.sent()) is sends
    assert ("bridge:receipt" in world.log) is sends
    assert world.log[-1] == "bridge:ack"


def test_e32_a_422_reply_target_retries_once_without_quote_with_the_same_attempt(
    world: World,
) -> None:
    world.bridge_on("send", Resp(422, {"error": "reply_target_not_found"}))
    lease = world.lease()
    assert world.process(lease) is li.Settlement.SETTLED
    sends = [json.loads(r.body) for r in world.a1.requests if r.path == "/send"]
    assert len(sends) == 2
    assert sends[0]["replyTo"] == MSG_A and "replyTo" not in sends[1]
    assert sends[0]["attempt_id"] == sends[1]["attempt_id"] == attempt_of(lease)
    assert sends[0]["message"] == sends[1]["message"] == T01


def test_e32_a_second_422_closes_the_reply_step_with_ack(world: World) -> None:
    world.bridge_on(
        "send",
        Resp(422, {"error": "reply_target_not_found"}),
        Resp(422, {"error": "reply_target_not_found"}),
    )
    assert world.process(world.lease()) is li.Settlement.SETTLED
    assert len([r for r in world.a1.requests if r.path == "/send"]) == 2


def send_in_progress(req: Req) -> Resp:
    return Resp(
        409,
        {
            "error": "attempt_in_progress",
            "attempt_id": json.loads(req.body)["attempt_id"],
        },
    )


def send_conflict(req: Req) -> Resp:
    return Resp(
        409,
        {"error": "attempt_conflict", "attempt_id": json.loads(req.body)["attempt_id"]},
    )


SEND_CASES = [
    pytest.param(
        send_in_progress, li.Settlement.TRANSIENT, False, id="attempt-in-progress"
    ),
    pytest.param(
        send_conflict, li.Settlement.SETTLED, True, id="attempt-conflict-closed"
    ),
    pytest.param(
        Resp(403, {"error": "chat_not_configured"}),
        li.Settlement.CLOSE_INTEGRATION,
        False,
        id="403",
    ),
    pytest.param(
        Resp(503, {"error": "not_connected"}),
        li.Settlement.TRANSIENT,
        False,
        id="not-connected",
    ),
    pytest.param(
        Resp(503, {"error": "account_unknown"}),
        li.Settlement.TRANSIENT,
        False,
        id="account-unknown",
    ),
    pytest.param(
        Resp(503, {"error": "durable_quarantined"}),
        li.Settlement.TRANSIENT,
        False,
        id="quarantined",
    ),
    pytest.param(
        Resp(409, {"error": "account_mismatch"}),
        li.Settlement.TRANSIENT,
        False,
        id="account-mismatch",
    ),
    pytest.param(
        Resp(500, {"error": "ledger_persist_failed"}),
        li.Settlement.TRANSIENT,
        False,
        id="ledger",
    ),
    pytest.param(
        Resp(400, {"error": "invalid_request"}),
        li.Settlement.SETTLED,
        True,
        id="400-closed",
    ),
    pytest.param(
        Resp(200, {"success": True}, delay=0.8),
        li.Settlement.TRANSIENT,
        False,
        id="timeout",
    ),
    pytest.param(
        Resp(200, {"nonsense": 1}), li.Settlement.TRANSIENT, False, id="malformed-200"
    ),
]


@pytest.mark.parametrize(("response", "settlement", "acked"), SEND_CASES)
def test_send_matrix_maps_every_bridge_answer_to_a_settlement(
    world: World, response: object, settlement: li.Settlement, acked: bool
) -> None:
    world.bridge_on("send", response)
    assert world.process(world.lease()) is settlement
    assert bool(world.acks) is acked
    assert len([r for r in world.a1.requests if r.path == "/send"]) == 1


def test_send_matrix_delivery_unknown_is_closed_and_never_resent(world: World) -> None:
    world.a1.unknown_on_send = True
    lease = world.lease()
    assert world.process(lease) is li.Settlement.SETTLED
    assert world.acks != []
    world.facade.ingest_state, world.facade.ingest_outcome = (
        "applied",
        "already_captured",
    )
    world.reset()
    assert world.process(world.lease(count=2)) is li.Settlement.SETTLED
    assert [r for r in world.a1.requests if r.path == "/send"] == []


def test_receipt_route_failure_is_transient_with_no_send_and_no_ack(
    world: World,
) -> None:
    world.bridge_on("receipt", Resp(500, {"error": "durable_internal_error"}))
    assert world.process(world.lease()) is li.Settlement.TRANSIENT
    assert world.sent() == [] and world.acks == []


# ---------------------------------------------------------------- B3 consulta


def test_e08_e09_query_pages_follow_the_cursor_and_the_answer_is_counts_only(
    world: World,
) -> None:
    world.facade.query_pages = [
        [q_item(0), q_item(1, status="needs_update", risk="critical", scheduled=False)],
        [q_item(2), q_item(3, status="blocked")],
        [q_item(4, status="waiting_third_party", scheduled=False)],
    ]
    lease = world.lease("Resumo?", quote=None)
    assert world.process(lease) is li.Settlement.SETTLED
    assert world.log == [
        "bridge:chat",
        "facade:ingestEnvelope",
        "bridge:receipt",
        "facade:queryFollowups",
        "facade:queryFollowups",
        "facade:queryFollowups",
        "bridge:send",
        "facade:recordReply",
        "bridge:ack",
    ]
    queries = world.facade.payloads("queryFollowups")
    assert [q["cursor"] for q in queries] == [None, "c1.kid.p1", "c1.kid.p2"]
    assert all(q["limit"] == 50 and q["filter"] == {} for q in queries)
    assert sent_texts(world) == [
        "*Acompanhamento de licenças — resumo*\nDocumentos na fila: 5\nPrecisa atualização: 1\n"
        "Em andamento: 2\nAguardando terceiro: 1\nBloqueado: 1\nRisco crítico: 1\n"
        f"Sem cobrança agendada: 2\n{FOOTER}"
    ]
    assert world.sent()[0]["replyTo"] == MSG_A
    assert world.facade.payloads("recordReply")[-1]["disposition"] == {
        "kind": "needs_clarification",
        "reason": "unrecognized_command",
    }


def test_query_of_an_empty_queue_answers_t21(world: World) -> None:
    assert world.process(world.lease("resumo", quote=None)) is li.Settlement.SETTLED
    assert sent_texts(world) == [T21]


def test_query_stops_at_ten_pages_and_says_so(world: World) -> None:
    world.facade.query_pages = [
        [q_item(page * 50 + n) for n in range(50)] for page in range(11)
    ]
    assert world.process(world.lease("resumo", quote=None)) is li.Settlement.SETTLED
    assert len(world.facade.ops("queryFollowups")) == 10
    assert sent_texts(world) == [
        f"*Acompanhamento de licenças — resumo*\nDocumentos na fila: 500\nEm andamento: 500\n{MORE}\n{FOOTER}"
    ]


def test_query_restarts_once_from_the_start_on_invalid_cursor(world: World) -> None:
    world.facade.query_pages = [[q_item(0)], [q_item(1)]]
    world.facade.on("queryFollowups", "default", fail(400, "invalid_cursor"))
    assert world.process(world.lease("resumo", quote=None)) is li.Settlement.SETTLED
    cursors = [q["cursor"] for q in world.facade.payloads("queryFollowups")]
    assert cursors == [None, "c1.kid.p1", None, "c1.kid.p1"]
    assert sent_texts(world)[0].splitlines()[1] == "Documentos na fila: 2"


def test_query_second_invalid_cursor_is_a_failure_without_reply_or_ack(
    world: World,
) -> None:
    world.facade.query_pages = [[q_item(0)], [q_item(1)]]
    world.facade.on(
        "queryFollowups",
        "default",
        fail(400, "invalid_cursor"),
        "default",
        fail(400, "invalid_cursor"),
    )
    assert world.process(world.lease("resumo", quote=None)) is li.Settlement.TRANSIENT
    assert world.sent() == [] and world.acks == []
    assert len(world.facade.ops("queryFollowups")) == 4


def test_e36_query_failures_wait_for_the_third_delivery_then_answer_t22_and_close(
    world: World,
) -> None:
    world.facade.on("queryFollowups", *[fail(503, "rpc_unavailable")] * 3)
    for delivery in (1, 2):
        world.reset()
        assert (
            world.process(world.lease("resumo", quote=None, count=delivery))
            is li.Settlement.TRANSIENT
        )
        assert world.sent() == [] and world.acks == []
        assert record_reasons(world) == []
    world.reset()
    assert (
        world.process(world.lease("resumo", quote=None, count=3))
        is li.Settlement.SETTLED
    )
    assert sent_texts(world) == [T22]
    assert record_reasons(world) == ["unrecognized_command"]
    assert world.log[-1] == "bridge:ack"
    assert world.log.index("bridge:send") < world.log.index("facade:recordReply")


def test_query_summary_that_cannot_be_rendered_is_a_failure_not_a_success(
    world: World,
) -> None:
    world.facade.query_pages = [[q_item(0, status="completed")]]
    assert world.process(world.lease("resumo", quote=None)) is li.Settlement.TRANSIENT
    assert world.sent() == [] and world.acks == [] and record_reasons(world) == []


def test_query_already_answered_skips_the_query_and_still_closes_the_capture(
    world: World,
) -> None:
    lease = world.lease("resumo", quote=None)
    world.a1.ledger[attempt_of(lease)] = {
        "request_sha256": "x",
        "state": "confirmed",
        "ids": ["3EB0SYNTH000001"],
    }
    assert world.process(lease) is li.Settlement.SETTLED
    assert world.log == [
        "bridge:chat",
        "facade:ingestEnvelope",
        "bridge:receipt",
        "facade:recordReply",
        "bridge:ack",
    ]


def test_query_in_needs_clarification_state_is_answered_again(world: World) -> None:
    world.facade.ingest_state, world.facade.ingest_outcome = (
        "needs_clarification",
        "already_captured",
    )
    assert (
        world.process(world.lease("resumo", quote=None, count=2))
        is li.Settlement.SETTLED
    )
    assert sent_texts(world) == [T21]


# ---------------------------------------------------------------- E50–E53 retomada


def test_e50_resume_restarts_from_none_each_pass_and_one_failing_item_does_not_stop_the_pass(
    world: World,
) -> None:
    world.facade.captured_pages = [
        [cap_item(MSG_A), cap_item(MSG_B)],
        [cap_item("3EB0INBOUND000003")],
    ]
    world.facade.on(
        "recordReply", "default", fail(400, "invalid_request")
    )  # o 2º item falha por defeito
    assert world.resume() == 2
    listed = [p["cursor"] for p in world.facade.payloads("listCaptured")]
    assert listed == [None, "c1.kid.p1"]
    assert (
        world.resume() == 2
    )  # o item defeituoso fica na memória do processo e é pulado
    listed = [p["cursor"] for p in world.facade.payloads("listCaptured")]
    assert listed == [None, "c1.kid.p1", None, "c1.kid.p1"]
    assert [
        r.path for r in world.a1.requests if r.path.startswith("/durable/inbox")
    ] == []


def test_resume_applies_with_the_same_decision_and_sends_without_ack_or_tombstone(
    world: World,
) -> None:
    world.facade.captured_pages = [[cap_item(MSG_A)]]
    assert world.resume() == 1
    context = world.facade.ops("recordReply")[0]["context"]
    assert context["actor_display_name"] is None
    assert context["phone_e164"] == "+5527990000052"
    assert world.facade.ops("ingestEnvelope") == []
    assert world.sent() == [
        {
            "attempt_id": f"lic-r1-{lb.envelope_id_for(INSTANCE, GROUP, MSG_A)}",
            "message": T01,
            "replyTo": MSG_A,
        }
    ]
    assert world.acks == [] and world.tombstones() == []


def test_e51_resume_of_an_actor_who_left_makes_zero_calls_beyond_the_listing(
    world: World,
) -> None:
    world.a1.participants = ["5527990000053@s.whatsapp.net"]
    world.facade.captured_pages = [[cap_item(MSG_A)]]
    assert world.resume() == 0
    assert [call["operation"] for call in world.facade.calls] == ["listCaptured"]
    assert world.sent() == [] and world.acks == [] and world.tombstones() == []


def test_e52_resume_skips_envelopes_already_handled_in_the_same_pass(
    world: World,
) -> None:
    done = lb.envelope_id_for(INSTANCE, GROUP, MSG_A)
    world.facade.captured_pages = [[cap_item(MSG_A), cap_item(MSG_B)]]
    assert world.resume(skip=frozenset({done})) == 1
    assert len(world.facade.ops("recordReply")) == 1
    assert world.log.count("bridge:chat") == 1


def test_e53_resume_tries_the_quote_and_falls_back_without_it(world: World) -> None:
    world.bridge_on("send", Resp(422, {"error": "reply_target_not_quotable"}))
    world.facade.captured_pages = [[cap_item(MSG_A)]]
    assert world.resume() == 1
    sends = [json.loads(r.body) for r in world.a1.requests if r.path == "/send"]
    assert "replyTo" in sends[0] and "replyTo" not in sends[1]
    assert sends[0]["attempt_id"] == sends[1]["attempt_id"]


def test_resume_answers_a_captured_query_and_closes_it(world: World) -> None:
    world.facade.captured_pages = [[cap_item(MSG_A, text="resumo", quote=None)]]
    assert world.resume() == 1
    assert sent_texts(world) == [T21]
    assert record_reasons(world) == ["unrecognized_command"]


def test_resume_stop_event_prevents_the_next_item_and_even_the_listing(
    world: World,
) -> None:
    world.facade.captured_pages = [[cap_item(MSG_A), cap_item(MSG_B)]]
    stop = asyncio.Event()
    world.facade.on_serve = lambda op: stop.set() if op == "recordReply" else None
    assert world.resume(stop=stop) == 1
    assert len(world.facade.ops("recordReply")) == 1
    world.reset()
    assert world.resume(stop=stop) == 0
    assert world.facade.calls == []


def test_resume_invalid_cursor_restarts_once_and_other_listing_failures_end_the_pass(
    world: World,
) -> None:
    world.facade.captured_pages = [[cap_item(MSG_A)], [cap_item(MSG_B)]]
    world.facade.on("listCaptured", "default", fail(400, "invalid_cursor"))
    assert world.resume() == 2
    assert [p["cursor"] for p in world.facade.payloads("listCaptured")] == [
        None,
        "c1.kid.p1",
        None,
        "c1.kid.p1",
    ]
    world.reset()
    world.facade.on("listCaptured", fail(503, "rpc_unavailable"))
    assert world.resume() == 0
    world.reset()
    world.facade.on("listCaptured", fail(503, "busy"), "default")
    assert world.resume() == 2
    assert world.sleeps == [0.5]


def test_resume_a_truncated_capture_is_closed_without_an_apply(world: World) -> None:
    world.facade.captured_pages = [[cap_item(MSG_A, truncated=True)]]
    assert world.resume() == 1
    assert record_reasons(world) == ["text_truncated"]
    assert sent_texts(world) == [T10]


# ---------------------------------------------------------------- fronteira de erros, cancelamento, logs


def test_boundary_a_corrupt_tombstone_is_a_journal_failure_never_a_success(
    world: World,
) -> None:
    lease = world.lease()
    path = world.root / "tombstones" / f"{lease.envelope_id}.json"
    path.write_text("{not json", encoding="utf-8")
    path.chmod(0o600)
    assert world.process(lease) is li.Settlement.TRANSIENT
    assert world.log == []


@pytest.mark.skipif(os.geteuid() == 0, reason="root ignora permissão de diretório")
def test_boundary_a_tombstone_that_cannot_be_written_is_transient_and_never_acked(
    world: World,
) -> None:
    world.a1.participants = ["5527990000053@s.whatsapp.net"]
    lease = world.lease()
    directory = world.root / "tombstones"
    directory.chmod(0o500)
    try:
        assert world.process(lease) is li.Settlement.TRANSIENT
    finally:
        directory.chmod(0o700)
    assert world.acks == []


def test_boundary_unencodable_text_is_a_defect_without_ack_or_domain(
    world: World,
) -> None:
    lease = other_scope(world.lease(), text="\ud800")
    assert world.process(lease) is li.Settlement.TRANSIENT
    assert world.log == []


def test_cancellation_is_not_swallowed_by_the_facade_call(world: World) -> None:
    async def block(_body: dict) -> httpx.Response:
        await asyncio.Event().wait()
        raise AssertionError

    world.facade.on("ingestEnvelope", block)
    lease = world.lease()

    async def scenario() -> None:
        task = asyncio.create_task(world.inbound.process_lease(lease))
        while not world.facade.calls:
            await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    world.run(scenario())
    assert world.acks == []


def test_cancellation_is_not_swallowed_by_the_busy_backoff(world: World) -> None:
    world.facade.on("ingestEnvelope", fail(503, "busy"))
    world.sleep_forever = True
    lease = world.lease()

    async def scenario() -> None:
        task = asyncio.create_task(world.inbound.process_lease(lease))
        while not world.sleeps:
            await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    world.run(scenario())


def test_cancellation_is_not_swallowed_by_the_bridge_send(world: World) -> None:
    world.bridge_on("send", Resp(200, {"success": True}, delay=0.4))
    lease = world.lease()

    async def scenario() -> None:
        task = asyncio.create_task(world.inbound.process_lease(lease))
        while "bridge:send" not in world.log:
            await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    world.run(scenario())
    assert world.acks == []


SENSITIVE = (
    "SENTINELA-ANDAMENTO",
    "5527990000052",
    "SENTINELA-NOME",
    MSG_A,
    TOKEN,
    QUOTE,
    "lic-r1-",
    "15/12",
)


def test_e38_no_log_line_carries_text_jid_phone_message_id_token_attempt_or_dto(
    world: World, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    text = f"SENTINELA-ANDAMENTO\n15/12\nCódigo: {TOKEN}"
    world.process(world.lease(text, push_name="SENTINELA-NOME"))  # feliz
    world.facade.on("recordReply", fail(400, "invalid_request"))
    world.process(
        world.lease(text, message_id=MSG_B, push_name="SENTINELA-NOME")
    )  # defeito
    world.facade.on("ingestEnvelope", fail(503, "rpc_unavailable"))
    world.process(world.lease(text, message_id="3EB0INBOUND000003"))  # transitório
    world.facade.on("ingestEnvelope", fail(413, "payload_too_large"))
    world.process(world.lease(text, message_id="3EB0INBOUND000004"))  # tombstone
    world.bridge_on("send", Resp(422, {"error": "reply_target_not_found"}))
    world.process(world.lease(text, message_id="3EB0INBOUND000005"))  # 422
    world.a1.participants = ["5527990000053@s.whatsapp.net"]
    world.process(world.lease(text, message_id="3EB0INBOUND000006"))  # fora do grupo
    assert caplog.records
    for record in caplog.records:
        line = record.getMessage()
        for secret in SENSITIVE:
            assert secret not in line, (record.name, secret)
        assert (
            "ActorContext" not in line
            and "A1Envelope" not in line
            and "AppliedReceipt" not in line
        )
