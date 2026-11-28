"""Porta tipada do transporte durável A1 (U3): testes contra um servidor HTTP loopback REAL.

O servidor (``FakeA1``) é um ``ThreadingHTTPServer`` em 127.0.0.1 que reproduz, com payloads
sintéticos, o contrato dos handlers reais do A1 (``durable-inbox.js`` + ``bridge.js``): guarda de
Host, limite de corpo de 100 KB do ``express.json()``, corpos com chaves desconhecidas → 400,
ledger idempotente de envio, recibo, ``/chat`` com lista vazia no fallback. Não há dublê de
``httpx``: o cliente real fala TCP com este servidor. A única injeção é o relógio, para provar
o TTL de 10 s sem dormir (justificativa técnica registrada no BDD). Tudo sintético, sem rede de
negócio, sem segredo real, sem perfil Hermes.
Requisito↔spec: docs/plans/licencas-connector-bridge-bdd.md.
"""

from __future__ import annotations

import ast
import asyncio
import dataclasses
import hashlib
import inspect
import json
import logging
import os
import re
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Coroutine
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import TypeVar

import pytest

import gateway.licencas_bridge as lb
import gateway.licencas_client as lc
import gateway.licencas_connector_config as cc

REPO = Path(__file__).resolve().parents[2]
T = TypeVar("T")

INSTANCE = "5527990000041@s.whatsapp.net"
# Vetores calculados pelo Node real (JSON.stringify + sha256), ver evidência u3/node-vectors.txt.
NODE_ACCOUNT_HASH = "03b2c5981b9c6d5eb04d921428839369793d7ae239212f48c704c4cf218116e9"
NODE_ENVELOPE_ID = "db8486a5a09d142c65e9784cd019a911c824e3062cb704817376977f56cd9640"
GROUP = "120363000000000001@g.us"
OTHER_GROUP = "120363000000000002@g.us"
MESSAGE_ID = "ABCDEF1234567890"
ACTOR = "5527990000052@s.whatsapp.net"
LID_ACTOR = "98765432109876@lid"
CAPABILITY = "synthetic-capability-" + "0" * 32
HMAC_KEY = bytes(range(32))
ATTEMPT = "lic-r1-synthetic-0001"
SECRET_TEXT = "Alvará SENTINELA-TEXTO-NEGOCIO 42"
LEASE_TOKEN = "a" * 64

GOOD_STATS: dict[str, object] = {
    "enabled": True, "groups": 1, "inbox_pending": 0, "inbox_leased": 0, "inbox_acked": 0,
    "inbox_unconfigured_group": 0, "sends_confirmed": 0, "sends_unknown": 0, "sends_in_flight": 0,
    "degraded": False, "quarantined": False, "account_bound": True, "account_mismatch": False,
    "closed": False, "ingest_failures": 0, "ingest_retry_buffered": 0, "ingest_recovered": 0,
    "ingest_dropped": 0, "last_ingest_failure": None,
}


def sha(parts: list[str]) -> str:
    return hashlib.sha256(
        json.dumps(parts, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    ).hexdigest()


def run(coro: Coroutine[object, object, T]) -> T:
    return asyncio.run(coro)


def make_envelope(
    message_id: str = MESSAGE_ID,
    *,
    participant: str = ACTOR,
    group: str = GROUP,
    instance: str = INSTANCE,
    text: str = SECRET_TEXT,
) -> dict[str, object]:
    return {
        "schema": "hermes.whatsapp.durable-inbound.v1",
        "envelope_id": sha(["inbound.v1", instance, group, message_id]),
        "instance_id": instance,
        "group_jid": group,
        "message_id": message_id,
        "participant": participant,
        "push_name": None,
        "received_at": "2026-11-28T12:00:00.123Z",
        "received_at_ms": 1795003200123,
        "provider_timestamp": 1795003200,
        "content_type": "text",
        "text": text,
        "text_truncated": False,
        "text_original_chars": len(text),
        "attachment": None,
        "quoted": None,
    }


def make_lease(envelope: dict[str, object], token: str = LEASE_TOKEN, count: int = 1) -> dict[str, object]:
    return {
        "envelope_id": envelope["envelope_id"],
        "lease_token": token,
        "lease_expires_at": "2026-11-28T12:02:00.123Z",
        "delivery_count": count,
        "envelope": envelope,
    }


@dataclass
class Req:
    method: str
    path: str
    headers: dict[str, str]
    body: bytes


@dataclass
class Resp:
    status: int = 200
    body: object = None
    headers: dict[str, str] = field(default_factory=dict)
    delay: float = 0.0
    raw: bytes | None = None


class FakeA1:
    """Handlers sintéticos com a semântica do A1 real (status, corpos e validações)."""

    def __init__(self) -> None:
        self.requests: list[Req] = []
        self.overrides: dict[str, Callable[[Req], Resp]] = {}
        self.leases: list[dict[str, object]] = []
        self.participants: list[str] = [ACTOR, "5527990000053:7@s.whatsapp.net"]
        self.ledger: dict[str, dict[str, object]] = {}
        self.sent: list[dict[str, object]] = []
        self.in_progress: set[str] = set()
        self.unknown_on_send = False
        self.stats = dict(GOOD_STATS)
        self.lock = threading.Lock()
        outer = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.0"

            def log_message(self, *_args: object) -> None:
                return None

            def _serve(self) -> None:
                length = int(self.headers.get("Content-Length") or 0)
                body = self.rfile.read(length) if length else b""
                request = Req(self.command, self.path, {k.lower(): v for k, v in self.headers.items()}, body)
                with outer.lock:
                    outer.requests.append(request)
                resp = outer.dispatch(request)
                if resp.delay:
                    time.sleep(resp.delay)
                raw = resp.raw if resp.raw is not None else json.dumps(resp.body).encode("utf-8")
                try:
                    self.send_response(resp.status)
                    headers = {"Content-Type": "application/json; charset=utf-8", **resp.headers}
                    for key, value in headers.items():
                        self.send_header(key, value)
                    self.send_header("Content-Length", str(len(raw)))
                    self.end_headers()
                    self.wfile.write(raw)
                except (BrokenPipeError, ConnectionResetError):
                    return None

            do_GET = do_POST = do_PUT = do_DELETE = _serve

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
        self.thread.start()

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()

    def count(self, method: str, prefix: str) -> int:
        return sum(1 for r in self.requests if r.method == method and r.path.startswith(prefix))

    # ------------------------------------------------------------ roteamento (como bridge.js)

    def dispatch(self, req: Req) -> Resp:
        host = req.headers["host"].rsplit(":", 1)[0].strip("[]").lower()
        if host not in {"localhost", "127.0.0.1", "::1"}:
            return Resp(400, {"error": "Invalid Host header. Bridge accepts loopback hosts only."})
        label = self.label(req)
        if label in self.overrides:
            return self.overrides[label](req)
        if req.method == "POST" and len(req.body) > 100 * 1024:
            return Resp(413, {"error": "request entity too large"})
        handler = {
            "health": self.health, "chat": self.chat, "claim": self.claim, "ack": self.ack,
            "send": self.send, "receipt": self.receipt,
        }.get(label)
        if handler is None:
            return Resp(404, {"error": "not found"})
        return handler(req)

    @staticmethod
    def label(req: Req) -> str:
        path = req.path
        if req.method == "GET" and path == "/health":
            return "health"
        if req.method == "GET" and path.startswith("/chat/"):
            return "chat"
        if req.method == "POST" and path == "/durable/inbox/claim":
            return "claim"
        if req.method == "POST" and path == "/durable/inbox/ack":
            return "ack"
        if req.method == "POST" and path == "/send":
            return "send"
        if req.method == "GET" and path.startswith("/durable/send/receipt/"):
            return "receipt"
        return "other"

    @staticmethod
    def _json(req: Req, allowed: set[str]) -> dict[str, object] | Resp:
        try:
            data = json.loads(req.body.decode("utf-8"))
        except ValueError:
            return Resp(400, {"error": "invalid_request", "detail": "body"})
        if not isinstance(data, dict) or set(data) - allowed:
            return Resp(400, {"error": "invalid_request", "detail": "unknown field"})
        return data

    def health(self, _req: Req) -> Resp:
        return Resp(200, {"status": "connected", "queueLength": 0, "uptime": 12.5, "durable": self.stats})

    def chat(self, req: Req) -> Resp:
        chat_id = req.path.removeprefix("/chat/")
        return Resp(200, {"name": "Grupo sintético", "isGroup": chat_id.endswith("@g.us"),
                          "participants": self.participants})

    def claim(self, req: Req) -> Resp:
        data = self._json(req, {"limit"})
        if isinstance(data, Resp):
            return data
        limit = data["limit"] if "limit" in data else 10
        if type(limit) is not int or not 1 <= limit <= 50:
            return Resp(400, {"error": "invalid_request", "detail": "limit"})
        taken, self.leases = self.leases[:limit], self.leases[limit:]
        return Resp(200, {"leases": taken})

    def ack(self, req: Req) -> Resp:
        data = self._json(req, {"envelope_id", "lease_token"})
        if isinstance(data, Resp):
            return data
        known = {str(lease["envelope_id"]) for lease in self.leases}
        if data.get("envelope_id") not in known | {sha(["inbound.v1", INSTANCE, GROUP, MESSAGE_ID])}:
            return Resp(404, {"error": "unknown_envelope"})
        return Resp(200, {"status": "acked", "envelope_id": data["envelope_id"]})

    def send(self, req: Req) -> Resp:
        data = self._json(req, {"chatId", "message", "replyTo", "attempt_id"})
        if isinstance(data, Resp):
            return data
        attempt = data.get("attempt_id")
        if not isinstance(attempt, str) or re.fullmatch(r"[A-Za-z0-9._:-]{8,128}", attempt) is None:
            return Resp(400, {"error": "invalid_request", "detail": "attempt_id"})
        message = data.get("message")
        if not isinstance(message, str) or not message:
            return Resp(400, {"error": "invalid_request", "detail": "message"})
        if data.get("chatId") != GROUP:
            return Resp(403, {"error": "chat_not_configured"})
        request_sha = sha([GROUP, message, str(data.get("replyTo"))])
        with self.lock:
            if attempt in self.in_progress:
                return Resp(409, {"error": "attempt_in_progress", "attempt_id": attempt})
            existing = self.ledger.get(attempt)
            if existing is not None:
                if existing["request_sha256"] != request_sha:
                    return Resp(409, {"error": "attempt_conflict", "attempt_id": attempt})
                if existing["state"] != "confirmed":
                    return Resp(409, {"success": False, "error": "delivery_unknown", "state": "delivery_unknown",
                                      "attempt_id": attempt, "messageIds": []})
                ids = list(existing["ids"])
                return Resp(200, {"success": True, "attempt_id": attempt, "state": "confirmed",
                                  "messageId": ids[-1], "messageIds": ids, "replayed": True})
            self.sent.append({"attempt_id": attempt, "message": message, "replyTo": data.get("replyTo")})
            if self.unknown_on_send:
                self.ledger[attempt] = {"request_sha256": request_sha, "state": "unknown", "ids": []}
                return Resp(502, {"success": False, "error": "delivery_unknown", "state": "delivery_unknown",
                                  "attempt_id": attempt, "messageIds": []})
            ids = [f"3EB0SYNTH{len(self.sent):06d}"]
            self.ledger[attempt] = {"request_sha256": request_sha, "state": "confirmed", "ids": ids}
        return Resp(200, {"success": True, "attempt_id": attempt, "state": "confirmed",
                          "messageId": ids[-1], "messageIds": ids, "replayed": False})

    def receipt(self, req: Req) -> Resp:
        attempt = req.path.removeprefix("/durable/send/receipt/")
        record = self.ledger.get(attempt)
        if record is None:
            return Resp(404, {"error": "unknown_attempt"})
        ids = list(record["ids"])
        state = "confirmed" if record["state"] == "confirmed" else "delivery_unknown"
        return Resp(200, receipt_body(attempt, state, ids))


def receipt_body(attempt: str, state: str, ids: list[str], *, chat: str = GROUP, chunks: int | None = None) -> dict[str, object]:
    total = max(len(ids), 1) if chunks is None else chunks
    return {
        "attempt_id": attempt, "chat_jid": chat, "state": state,
        "ledger_state": "confirmed" if state == "confirmed" else "unknown",
        "message_ids": ids, "chunks_total": total,
        "chunks": [{"index": i, "state": "accepted", "message_id": m} for i, m in enumerate(ids)],
        "reply_to_message_id": None, "reply_to_envelope_id": None,
        "error": None if state == "confirmed" else "send_error: SENTINELA-ERRO-PROVEDOR",
        "created_at": "2026-11-28T12:00:00.000Z", "updated_at": "2026-11-28T12:00:01.000Z",
    }


@pytest.fixture
def a1() -> FakeA1:
    server = FakeA1()
    yield server
    server.close()


def make_config(port: int, *, group: str = GROUP, instance: str = INSTANCE, binding: str = NODE_ACCOUNT_HASH,
                url: str | None = None) -> cc.ConnectorConfig:
    client = lc.LicencasClientConfig(
        endpoint="https://licencas.invalid/functions/v1/licencas-api",
        signed_pathname="/licencas-api",
        capability=CAPABILITY,
        hmac_key=HMAC_KEY,
        key_id="k1",
        principal_id="hermes-gateway",
        instance_id=instance,
        policy_id="0a0a0a0a-1111-4222-8333-444444444444",
        group_jid=group,
        policy_epoch=3,
        account_binding_hash=binding,
    )
    return cc.ConnectorConfig(
        client=client, enabled=False, bridge_url=url or f"http://127.0.0.1:{port}", state_dir="/var/lib/synthetic",
    )


class Clock:
    def __init__(self, now: float = 1_795_867_200.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now


def short(**kw: float) -> lb.Timeouts:
    base = {"health": 0.5, "request": 0.5, "send": 0.5, "connect": 0.5}
    return lb.Timeouts(**{**base, **kw})


def bridge_for(a1: FakeA1, *, clock: Callable[[], float] | None = None, timeouts: lb.Timeouts | None = None,
               **config: object) -> lb.DurableBridge:
    return lb.DurableBridge(make_config(a1.port, **config), clock=clock or time.time, timeouts=timeouts or short())


def with_bridge(a1: FakeA1, body: Callable[[lb.DurableBridge], Coroutine[object, object, T]], **kw: object) -> T:
    async def main() -> T:
        bridge = bridge_for(a1, **kw)
        try:
            return await body(bridge)
        finally:
            await bridge.aclose()

    return run(main())


def expect_error(a1: FakeA1, call: Callable[[lb.DurableBridge], Coroutine[object, object, object]],
                 kind: lb.BridgeFailure, code: str, **kw: object) -> lb.BridgeError:
    async def main() -> lb.BridgeError:
        bridge = bridge_for(a1, **kw)
        try:
            with pytest.raises(lb.BridgeError) as info:
                await call(bridge)
        finally:
            await bridge.aclose()
        return info.value

    err = run(main())
    assert (err.kind, err.code) == (kind, code)
    return err


# ------------------------------------------------------------------ vetores do hash do A1 real


def test_hash_vectors_match_real_node_json_stringify() -> None:
    assert lb.account_binding_hash(INSTANCE) == NODE_ACCOUNT_HASH
    assert lb.envelope_id_for(INSTANCE, GROUP, MESSAGE_ID) == NODE_ENVELOPE_ID
    assert make_envelope()["envelope_id"] == NODE_ENVELOPE_ID


def test_config_with_binding_hash_that_is_not_the_account_hash_is_refused_before_any_io(a1: FakeA1) -> None:
    with pytest.raises(lb.BridgeError) as info:
        lb.DurableBridge(make_config(a1.port, binding="ab" * 32))
    assert (info.value.kind, info.value.code) == (lb.BridgeFailure.SCOPE, "account_binding_config")
    assert a1.requests == []


@pytest.mark.parametrize("url", [
    "http://example.invalid:80", "https://127.0.0.1:3000", "http://127.0.0.1", "http://localhost:3000",
    "http://127.0.0.1:3000/x", "http://user@127.0.0.1:3000",
])
def test_non_loopback_or_unusual_bridge_url_is_refused(url: str) -> None:
    config = make_config(1, url=url)
    with pytest.raises(lb.BridgeError) as info:
        lb.DurableBridge(config)
    assert (info.value.kind, info.value.code) == (lb.BridgeFailure.SCOPE, "bridge_url")


def test_constructor_requires_the_validated_connector_config() -> None:
    with pytest.raises(lb.BridgeError) as info:
        lb.DurableBridge({"bridge_url": "http://127.0.0.1:3000"})
    assert info.value.code == "config"


def test_default_timeouts_follow_the_contract() -> None:
    assert dataclasses.astuple(lb.DEFAULT_TIMEOUTS) == (2.0, 10.0, 75.0, 2.0)
    assert lb.DEFAULT_TIMEOUTS.health == 2.0 and lb.DEFAULT_TIMEOUTS.request == 10.0
    assert lb.DEFAULT_TIMEOUTS.send == 75.0


# ------------------------------------------------------------------ health


def test_health_returns_typed_dto_from_real_server(a1: FakeA1) -> None:
    health = with_bridge(a1, lambda b: b.health())
    assert isinstance(health, lb.DurableHealth)
    assert health.status == "connected" and health.durable.groups == 1
    assert health.durable.account_bound is True and health.durable.last_ingest_failure is None
    assert len(dataclasses.fields(lb.DurableStats)) == 19
    assert health.blocking_reason is None


def test_health_last_ingest_failure_is_typed_when_present(a1: FakeA1) -> None:
    a1.stats["last_ingest_failure"] = {"at": "2026-11-28T12:00:00.000Z", "code": "persist_failed"}
    a1.stats["degraded"] = True
    health = with_bridge(a1, lambda b: b.health())
    assert health.durable.last_ingest_failure == lb.IngestFailure(at="2026-11-28T12:00:00.000Z", code="persist_failed")
    assert health.blocking_reason == "durable_degraded"


@pytest.mark.parametrize(("change", "reason"), [
    ({"degraded": True}, "durable_degraded"),
    ({"quarantined": True}, "quarantined"),
    ({"account_bound": False}, "account_unbound"),
    ({"account_mismatch": True}, "account_mismatch"),
    ({"closed": True}, "durable_degraded"),
    ({"groups": 2}, "scope_count"),
    ({"groups": 0}, "scope_count"),
])
def test_health_blocking_reason_per_failed_check(a1: FakeA1, change: dict[str, object], reason: str) -> None:
    a1.stats.update(change)
    assert with_bridge(a1, lambda b: b.health()).blocking_reason == reason


def test_health_not_connected_blocks(a1: FakeA1) -> None:
    a1.overrides["health"] = lambda _r: Resp(200, {"status": "disconnected", "queueLength": 0, "uptime": 1, "durable": GOOD_STATS})
    assert with_bridge(a1, lambda b: b.health()).blocking_reason == "not_connected"


def test_health_with_durable_disabled_is_refused_not_malformed(a1: FakeA1) -> None:
    a1.overrides["health"] = lambda _r: Resp(200, {"status": "connected", "queueLength": 0, "uptime": 1, "durable": {"enabled": False}})
    expect_error(a1, lambda b: b.health(), lb.BridgeFailure.REFUSED, "durable_disabled")


def _stats_without(key: str) -> dict[str, object]:
    return {k: v for k, v in GOOD_STATS.items() if k != key}


@pytest.mark.parametrize("durable", [
    _stats_without("closed"),
    {**GOOD_STATS, "extra": 1},
    {**GOOD_STATS, "groups": "1"},
    {**GOOD_STATS, "groups": True},
    {**GOOD_STATS, "degraded": 0},
    {**GOOD_STATS, "ingest_dropped": -1},
    {**GOOD_STATS, "last_ingest_failure": {"at": "ontem", "code": "x"}},
    {**GOOD_STATS, "last_ingest_failure": {"at": "2026-11-28T12:00:00.000Z"}},
    "durable",
    None,
])
def test_health_with_wrong_stats_is_malformed(a1: FakeA1, durable: object) -> None:
    a1.overrides["health"] = lambda _r: Resp(200, {"status": "connected", "queueLength": 0, "uptime": 1, "durable": durable})
    expect_error(a1, lambda b: b.health(), lb.BridgeFailure.MALFORMED, "health")


@pytest.mark.parametrize("body", [
    {"status": "connected", "queueLength": 0, "durable": GOOD_STATS},
    {"status": "connected", "queueLength": 0, "uptime": 1, "durable": GOOD_STATS, "extra": 1},
    {"status": 7, "queueLength": 0, "uptime": 1, "durable": GOOD_STATS},
    {"status": "connected", "queueLength": -1, "uptime": 1, "durable": GOOD_STATS},
    [],
])
def test_health_with_wrong_envelope_is_malformed(a1: FakeA1, body: object) -> None:
    a1.overrides["health"] = lambda _r: Resp(200, body)
    expect_error(a1, lambda b: b.health(), lb.BridgeFailure.MALFORMED, "health")


# ------------------------------------------------------------------ claim


def test_claim_sends_exact_body_and_returns_typed_leases(a1: FakeA1) -> None:
    a1.leases = [make_lease(make_envelope())]
    leases = with_bridge(a1, lambda b: b.claim(limit=5))
    assert json.loads(a1.requests[0].body) == {"limit": 5}
    assert len(leases) == 1 and isinstance(leases[0], lb.A1Lease)
    lease = leases[0]
    assert lease.envelope_id == NODE_ENVELOPE_ID and lease.lease_token == LEASE_TOKEN
    assert lease.delivery_count == 1 and lease.lease_expires_at == "2026-11-28T12:02:00.123Z"
    envelope = lease.envelope
    assert isinstance(envelope, lb.A1Envelope)
    assert len(dataclasses.fields(lb.A1Envelope)) == 16
    assert envelope.text == SECRET_TEXT and envelope.participant == ACTOR and envelope.quoted is None
    assert envelope.integrity_ok is True


def test_claim_preserves_order_attachment_and_quote(a1: FakeA1) -> None:
    first = make_envelope("AAAAAAAA1111")
    second = make_envelope("BBBBBBBB2222")
    second.update(content_type="document", text="", text_original_chars=0, attachment={
        "kind": "document", "mimetype": "application/pdf", "file_name": "a.pdf", "file_length": 10,
        "seconds": None, "ptt": False, "downloaded": False,
    }, quoted={"stanza_id": "3EB0SYNTH000001", "participant": None})
    a1.leases = [make_lease(first, count=2), make_lease(second)]
    leases = with_bridge(a1, lambda b: b.claim(limit=2))
    assert [x.envelope_id for x in leases] == [first["envelope_id"], second["envelope_id"]]
    assert leases[0].delivery_count == 2
    att = leases[1].envelope.attachment
    assert att == lb.A1Attachment("document", "application/pdf", "a.pdf", 10, None, False, False)
    assert leases[1].envelope.quoted == lb.A1Quote("3EB0SYNTH000001", None)


def test_claim_invalid_envelope_yields_none_and_keeps_other_leases(a1: FakeA1) -> None:
    good = make_envelope("AAAAAAAA1111")
    no_participant = make_envelope("BBBBBBBB2222")
    del no_participant["participant"]
    wrong_type = make_envelope("CCCCCCCC3333")
    wrong_type["text_truncated"] = "no"
    unknown_schema = make_envelope("DDDDDDDD4444")
    unknown_schema["schema"] = "hermes.whatsapp.durable-inbound.v2"
    extra_key = make_envelope("EEEEEEEE5555")
    extra_key["novo"] = 1
    id_mismatch = make_envelope("FFFFFFFF6666")
    lease_id_mismatch = make_lease(id_mismatch)
    lease_id_mismatch["envelope_id"] = "f" * 64
    a1.leases = [make_lease(x) for x in (no_participant, wrong_type, unknown_schema, extra_key)] + [lease_id_mismatch, make_lease(good)]
    leases = with_bridge(a1, lambda b: b.claim(limit=10))
    assert [lease.envelope is None for lease in leases] == [True, True, True, True, True, False]
    assert leases[-1].envelope.message_id == "AAAAAAAA1111"


@pytest.mark.parametrize("limit", [0, 51, -1, True, "5", None, 2.0])
def test_claim_limit_outside_contract_is_refused_without_request(a1: FakeA1, limit: object) -> None:
    expect_error(a1, lambda b: b.claim(limit=limit), lb.BridgeFailure.REFUSED, "invalid_argument")
    assert a1.requests == []


@pytest.mark.parametrize("field_name", ["group_jid", "instance_id"])
def test_claim_with_envelope_of_other_group_or_account_is_scope_drift_not_ack(a1: FakeA1, field_name: str) -> None:
    if field_name == "group_jid":
        bad = make_envelope(group=OTHER_GROUP)
    else:
        bad = make_envelope(instance="5527990000099@s.whatsapp.net")
    a1.leases = [make_lease(make_envelope("AAAAAAAA1111")), make_lease(bad)]
    expect_error(a1, lambda b: b.claim(limit=5), lb.BridgeFailure.SCOPE, "scope_drift")
    assert a1.count("POST", "/durable/inbox/ack") == 0


@pytest.mark.parametrize("leases", [
    [{"envelope_id": "x", "lease_token": LEASE_TOKEN, "lease_expires_at": "2026-11-28T12:02:00.123Z", "delivery_count": 1, "envelope": None}],
    [{**make_lease(make_envelope()), "lease_token": "short"}],
    [{**make_lease(make_envelope()), "delivery_count": 0}],
    [{**make_lease(make_envelope()), "delivery_count": True}],
    [{**make_lease(make_envelope()), "lease_expires_at": "amanha"}],
    [{**make_lease(make_envelope()), "extra": 1}],
    [make_lease(make_envelope()), make_lease(make_envelope())],
    [make_lease(make_envelope("AAAAAAAA1111")), make_lease(make_envelope("BBBBBBBB2222"))],
    "leases",
])
def test_claim_malformed_lease_list_is_malformed(a1: FakeA1, leases: object) -> None:
    a1.overrides["claim"] = lambda _r: Resp(200, {"leases": leases})
    expect_error(a1, lambda b: b.claim(limit=1), lb.BridgeFailure.MALFORMED, "claim")


def test_claim_response_with_extra_top_level_key_is_malformed(a1: FakeA1) -> None:
    a1.overrides["claim"] = lambda _r: Resp(200, {"leases": [], "extra": 1})
    expect_error(a1, lambda b: b.claim(limit=1), lb.BridgeFailure.MALFORMED, "claim")


def test_claim_empty_is_empty_tuple(a1: FakeA1) -> None:
    assert with_bridge(a1, lambda b: b.claim(limit=3)) == ()


@pytest.mark.parametrize(("status", "error", "kind", "code"), [
    (409, "account_mismatch", lb.BridgeFailure.REFUSED, "account_mismatch"),
    (503, "account_unknown", lb.BridgeFailure.TRANSIENT, "account_unknown"),
    (503, "account_bind_failed", lb.BridgeFailure.TRANSIENT, "account_bind_failed"),
    (503, "durable_quarantined", lb.BridgeFailure.TRANSIENT, "durable_quarantined"),
    (404, "durable_transport_disabled", lb.BridgeFailure.REFUSED, "durable_transport_disabled"),
    (400, "invalid_request", lb.BridgeFailure.REFUSED, "invalid_request"),
    (500, "durable_internal_error", lb.BridgeFailure.TRANSIENT, "durable_internal_error"),
    (500, "Erro com SENTINELA-TEXTO-NEGOCIO", lb.BridgeFailure.TRANSIENT, "unexpected_error"),
])
def test_claim_error_matrix(a1: FakeA1, status: int, error: str, kind: lb.BridgeFailure, code: str) -> None:
    a1.overrides["claim"] = lambda _r: Resp(status, {"error": error})
    err = expect_error(a1, lambda b: b.claim(limit=1), kind, code)
    assert "SENTINELA" not in str(err) and "SENTINELA" not in repr(err)


# ------------------------------------------------------------------ ack


def test_ack_sends_exact_body_and_true_on_acked(a1: FakeA1) -> None:
    assert with_bridge(a1, lambda b: b.ack(NODE_ENVELOPE_ID, LEASE_TOKEN)) is True
    assert json.loads(a1.requests[0].body) == {"envelope_id": NODE_ENVELOPE_ID, "lease_token": LEASE_TOKEN}


def test_ack_true_on_already_acked(a1: FakeA1) -> None:
    a1.overrides["ack"] = lambda _r: Resp(200, {"status": "already_acked", "envelope_id": NODE_ENVELOPE_ID})
    assert with_bridge(a1, lambda b: b.ack(NODE_ENVELOPE_ID, LEASE_TOKEN)) is True


@pytest.mark.parametrize(("status", "error"), [
    (409, "lease_expired"), (409, "lease_invalid"), (404, "unknown_envelope"), (500, "durable_internal_error"),
])
def test_ack_definitive_refusals_are_false_not_exceptions(a1: FakeA1, status: int, error: str) -> None:
    a1.overrides["ack"] = lambda _r: Resp(status, {"error": error})
    assert with_bridge(a1, lambda b: b.ack(NODE_ENVELOPE_ID, LEASE_TOKEN)) is False


@pytest.mark.parametrize(("status", "error", "kind"), [
    (409, "account_mismatch", lb.BridgeFailure.REFUSED),
    (503, "durable_quarantined", lb.BridgeFailure.TRANSIENT),
    (400, "invalid_request", lb.BridgeFailure.REFUSED),
])
def test_ack_environment_failures_raise(a1: FakeA1, status: int, error: str, kind: lb.BridgeFailure) -> None:
    a1.overrides["ack"] = lambda _r: Resp(status, {"error": error})
    expect_error(a1, lambda b: b.ack(NODE_ENVELOPE_ID, LEASE_TOKEN), kind, error)


@pytest.mark.parametrize("body", [
    {"status": "acked", "envelope_id": "b" * 64},
    {"status": "acked"},
    {"status": "maybe", "envelope_id": NODE_ENVELOPE_ID},
    {"status": "acked", "envelope_id": NODE_ENVELOPE_ID, "extra": 1},
    [],
])
def test_ack_malformed_success_never_counts_as_acked(a1: FakeA1, body: object) -> None:
    a1.overrides["ack"] = lambda _r: Resp(200, body)
    expect_error(a1, lambda b: b.ack(NODE_ENVELOPE_ID, LEASE_TOKEN), lb.BridgeFailure.MALFORMED, "ack")


@pytest.mark.parametrize(("envelope_id", "token"), [
    ("x" * 64, LEASE_TOKEN), (NODE_ENVELOPE_ID, "A" * 64), (NODE_ENVELOPE_ID, "a" * 63), (7, LEASE_TOKEN), (NODE_ENVELOPE_ID, None),
])
def test_ack_invalid_arguments_refused_without_request(a1: FakeA1, envelope_id: object, token: object) -> None:
    expect_error(a1, lambda b: b.ack(envelope_id, token), lb.BridgeFailure.REFUSED, "invalid_argument")
    assert a1.requests == []


def test_ack_timeout_is_transient_and_not_repeated(a1: FakeA1) -> None:
    a1.overrides["ack"] = lambda _r: Resp(200, {"status": "acked", "envelope_id": NODE_ENVELOPE_ID}, delay=1.5)
    expect_error(a1, lambda b: b.ack(NODE_ENVELOPE_ID, LEASE_TOKEN), lb.BridgeFailure.TRANSIENT, "timeout")
    assert a1.count("POST", "/durable/inbox/ack") == 1


# ------------------------------------------------------------------ participantes e atestado


def verdict_of(a1: FakeA1, actor: str, *, clock: Callable[[], float] | None = None) -> lb.MembershipVerdict:
    return with_bridge(a1, lambda b: b.membership(actor), clock=clock)


def test_membership_member_has_attestation_with_query_timestamp(a1: FakeA1) -> None:
    clock = Clock()
    verdict = verdict_of(a1, ACTOR, clock=clock)
    assert verdict.kind is lb.MembershipKind.MEMBER and verdict.reason is None
    assert verdict.attestation == lc.MembershipAttestation(is_current_member=True, checked_at="2026-11-28T12:00:00.000000Z")
    assert lc._UTC_MICROS.fullmatch(verdict.attestation.checked_at) is not None
    assert a1.requests[0].path == f"/chat/{GROUP}" and a1.requests[0].method == "GET"


def test_membership_ignores_device_suffix_on_both_sides(a1: FakeA1) -> None:
    assert verdict_of(a1, "5527990000053@s.whatsapp.net").kind is lb.MembershipKind.MEMBER
    assert verdict_of(a1, "5527990000052:9@s.whatsapp.net").kind is lb.MembershipKind.MEMBER


def test_membership_conclusive_negative_has_no_attestation(a1: FakeA1) -> None:
    verdict = verdict_of(a1, "5527990000077@s.whatsapp.net")
    assert verdict.kind is lb.MembershipKind.NOT_MEMBER and verdict.attestation is None


def test_membership_verdict_carries_no_phone_and_no_name(a1: FakeA1) -> None:
    verdict = verdict_of(a1, ACTOR)
    assert {f.name for f in dataclasses.fields(verdict)} == {"kind", "attestation", "reason"}


@pytest.mark.parametrize("participants", [
    [],
    ["lixo"],
    [ACTOR, 7],
    [ACTOR, "no-domain"],
    ["5527990000053@lid"],
])
def test_membership_inconclusive_list_is_unavailable_not_negative(a1: FakeA1, participants: list[object]) -> None:
    a1.participants = participants
    verdict = verdict_of(a1, ACTOR)
    assert verdict.kind is lb.MembershipKind.UNAVAILABLE and verdict.attestation is None


def test_membership_empty_list_from_bridge_failure_fallback_is_unavailable(a1: FakeA1) -> None:
    a1.overrides["chat"] = lambda _r: Resp(200, {"name": "120363000000000001", "isGroup": True, "participants": []})
    assert verdict_of(a1, ACTOR).reason == "participants_empty"


def test_membership_lid_actor_with_only_phone_list_is_unavailable(a1: FakeA1) -> None:
    verdict = verdict_of(a1, LID_ACTOR)
    assert verdict.kind is lb.MembershipKind.UNAVAILABLE and verdict.reason == "domain_mismatch"


def test_membership_lid_actor_in_lid_list_is_member_without_inventing_a_phone(a1: FakeA1) -> None:
    a1.participants = [LID_ACTOR, "11111111111111@lid"]
    verdict = verdict_of(a1, LID_ACTOR)
    assert verdict.kind is lb.MembershipKind.MEMBER
    assert {f.name for f in dataclasses.fields(verdict)} == {"kind", "attestation", "reason"}


@pytest.mark.parametrize("override", [
    lambda _r: Resp(200, {"name": "g", "isGroup": False, "participants": [ACTOR]}),
    lambda _r: Resp(500, {"error": "x"}),
    lambda _r: Resp(404, {"error": "x"}),
    lambda _r: Resp(200, {"name": "g", "isGroup": True}),
    lambda _r: Resp(200, {"name": "g", "isGroup": True, "participants": [ACTOR], "extra": 1}),
    lambda _r: Resp(200, ["x"]),
    lambda _r: Resp(200, raw=b"<html>proxy</html>", headers={"Content-Type": "text/html"}),
    lambda _r: Resp(200, raw=b"{not json"),
    lambda _r: Resp(302, {}, headers={"Location": "http://127.0.0.1:9/chat/x"}),
])
def test_membership_any_bad_response_is_unavailable(a1: FakeA1, override: Callable[[Req], Resp]) -> None:
    a1.overrides["chat"] = override
    verdict = verdict_of(a1, ACTOR)
    assert verdict.kind is lb.MembershipKind.UNAVAILABLE and verdict.attestation is None


def test_membership_timeout_is_unavailable(a1: FakeA1) -> None:
    a1.overrides["chat"] = lambda _r: Resp(200, {"name": "g", "isGroup": True, "participants": [ACTOR]}, delay=1.5)
    verdict = verdict_of(a1, ACTOR)
    assert (verdict.kind, verdict.reason) == (lb.MembershipKind.UNAVAILABLE, "timeout")


def test_membership_bridge_down_is_unavailable() -> None:
    server = FakeA1()
    port = server.port
    server.close()
    bridge = lb.DurableBridge(make_config(port), timeouts=short())

    async def main() -> lb.MembershipVerdict:
        try:
            return await bridge.membership(ACTOR)
        finally:
            await bridge.aclose()

    verdict = run(main())
    assert (verdict.kind, verdict.reason) == (lb.MembershipKind.UNAVAILABLE, "unreachable")


@pytest.mark.parametrize("actor", ["", "sem-dominio", "5527990000052@s.whatsapp.net\n", 7, None, "a@b@lid"])
def test_membership_invalid_actor_is_unavailable_without_request(a1: FakeA1, actor: object) -> None:
    verdict = verdict_of(a1, actor)
    assert (verdict.kind, verdict.reason) == (lb.MembershipKind.UNAVAILABLE, "invalid_actor")
    assert a1.requests == []


def test_participants_snapshot_expires_after_ten_seconds() -> None:
    assert lb.ATTESTATION_TTL_S == 10.0
    clock = Clock()
    snapshot = lb.Participants(jids=frozenset({ACTOR}), checked_at="2026-11-28T12:00:00.000000Z", checked_epoch=clock())
    assert snapshot.verdict(ACTOR, now=clock.now + 10.0).kind is lb.MembershipKind.MEMBER
    stale = snapshot.verdict(ACTOR, now=clock.now + 10.001)
    assert (stale.kind, stale.reason, stale.attestation) == (lb.MembershipKind.UNAVAILABLE, "attestation_expired", None)
    backwards = snapshot.verdict(ACTOR, now=clock.now - 0.001)
    assert (backwards.kind, backwards.reason) == (lb.MembershipKind.UNAVAILABLE, "clock_backwards")


def test_participants_fetch_preserves_query_instant_and_reuse_inside_ttl(a1: FakeA1) -> None:
    clock = Clock()

    async def body(bridge: lb.DurableBridge) -> tuple[lb.Participants, lb.MembershipVerdict, lb.MembershipVerdict]:
        snapshot = await bridge.participants()
        assert snapshot is not None
        clock.now += 9.0
        inside = snapshot.verdict(ACTOR, now=clock())
        clock.now += 2.0
        outside = snapshot.verdict(ACTOR, now=clock())
        return snapshot, inside, outside

    snapshot, inside, outside = with_bridge(a1, body, clock=clock)
    assert snapshot.checked_at == "2026-11-28T12:00:00.000000Z"
    assert inside.attestation is not None and inside.attestation.checked_at == snapshot.checked_at
    assert outside.kind is lb.MembershipKind.UNAVAILABLE
    assert a1.count("GET", "/chat/") == 1


def test_participants_returns_none_when_inconclusive(a1: FakeA1) -> None:
    a1.participants = []
    assert with_bridge(a1, lambda b: b.participants()) is None


def test_membership_query_uses_only_configured_group_not_caller_input(a1: FakeA1) -> None:
    for method in (lb.DurableBridge.membership, lb.DurableBridge.participants, lb.DurableBridge.send, lb.DurableBridge.receipt):
        assert "group" not in " ".join(inspect.signature(method).parameters)
        assert "chat" not in " ".join(inspect.signature(method).parameters)
    with_bridge(a1, lambda b: b.participants(), group=OTHER_GROUP)
    assert a1.requests[0].path == f"/chat/{OTHER_GROUP}"


# ------------------------------------------------------------------ send


def test_send_confirmed_sends_exact_body_with_original_attempt(a1: FakeA1) -> None:
    text = "Olá — cobrança sintética ✓ 𝄞"
    result = with_bridge(a1, lambda b: b.send(text=text, attempt_id=ATTEMPT, reply_to=None))
    assert isinstance(result, lb.SendResult) and result.outcome is lb.SendOutcome.CONFIRMED
    assert result.message_ids == ("3EB0SYNTH000001",) and result.replayed is False and result.code is None
    request = a1.requests[0]
    assert request.method == "POST" and request.path == "/send"
    assert json.loads(request.body) == {"chatId": GROUP, "message": text, "attempt_id": ATTEMPT}
    assert a1.sent[0]["message"] == text


def test_send_with_reply_to_adds_only_that_key(a1: FakeA1) -> None:
    with_bridge(a1, lambda b: b.send(text="resposta", attempt_id=ATTEMPT, reply_to=MESSAGE_ID))
    assert json.loads(a1.requests[0].body) == {"chatId": GROUP, "message": "resposta", "attempt_id": ATTEMPT, "replyTo": MESSAGE_ID}


def test_send_replay_of_same_attempt_is_confirmed_replayed_once_on_the_wire(a1: FakeA1) -> None:
    async def body(bridge: lb.DurableBridge) -> tuple[lb.SendResult, lb.SendResult]:
        return (await bridge.send(text="uma", attempt_id=ATTEMPT, reply_to=None),
                await bridge.send(text="uma", attempt_id=ATTEMPT, reply_to=None))

    first, second = with_bridge(a1, body)
    assert (first.replayed, second.replayed) == (False, True)
    assert first.message_ids == second.message_ids and len(a1.sent) == 1


def test_send_group_is_always_the_configured_one(a1: FakeA1) -> None:
    a1.overrides["send"] = lambda r: Resp(200, {"success": True, "attempt_id": ATTEMPT, "state": "confirmed",
                                                "messageId": "3EB0SYNTH000009", "messageIds": ["3EB0SYNTH000009"], "replayed": False})
    with_bridge(a1, lambda b: b.send(text="x", attempt_id=ATTEMPT, reply_to=None), group=OTHER_GROUP)
    assert json.loads(a1.requests[0].body)["chatId"] == OTHER_GROUP


@pytest.mark.parametrize(("status", "body", "outcome", "ids"), [
    (502, {"success": False, "error": "delivery_unknown", "state": "delivery_unknown", "attempt_id": ATTEMPT, "messageIds": []},
     lb.SendOutcome.DELIVERY_UNKNOWN, ()),
    (409, {"success": False, "error": "delivery_unknown", "state": "delivery_unknown", "attempt_id": ATTEMPT, "messageIds": ["3EB0PARTIAL1"]},
     lb.SendOutcome.DELIVERY_UNKNOWN, ("3EB0PARTIAL1",)),
    (409, {"error": "attempt_in_progress", "attempt_id": ATTEMPT}, lb.SendOutcome.IN_PROGRESS, ()),
    (409, {"error": "attempt_conflict", "attempt_id": ATTEMPT}, lb.SendOutcome.CONFLICT, ()),
])
def test_send_typed_domain_outcomes_are_returned_not_raised(a1: FakeA1, status: int, body: dict[str, object],
                                                            outcome: lb.SendOutcome, ids: tuple[str, ...]) -> None:
    a1.overrides["send"] = lambda _r: Resp(status, body)
    result = with_bridge(a1, lambda b: b.send(text="x", attempt_id=ATTEMPT, reply_to=None))
    assert (result.outcome, result.message_ids) == (outcome, ids)
    assert a1.count("POST", "/send") == 1


@pytest.mark.parametrize(("status", "error", "kind"), [
    (403, "chat_not_configured", lb.BridgeFailure.REFUSED),
    (422, "reply_target_not_found", lb.BridgeFailure.REFUSED),
    (422, "reply_target_not_quotable", lb.BridgeFailure.REFUSED),
    (503, "not_connected", lb.BridgeFailure.TRANSIENT),
    (503, "account_unknown", lb.BridgeFailure.TRANSIENT),
    (503, "account_bind_failed", lb.BridgeFailure.TRANSIENT),
    (503, "durable_quarantined", lb.BridgeFailure.TRANSIENT),
    (409, "account_mismatch", lb.BridgeFailure.REFUSED),
    (500, "ledger_persist_failed", lb.BridgeFailure.TRANSIENT),
    (400, "invalid_request", lb.BridgeFailure.REFUSED),
    (413, "request entity too large", lb.BridgeFailure.REFUSED),
])
def test_send_definitive_nothing_sent_statuses_raise_with_code(a1: FakeA1, status: int, error: str, kind: lb.BridgeFailure) -> None:
    a1.overrides["send"] = lambda _r: Resp(status, {"error": error, "attempt_id": ATTEMPT})
    expected = "payload_too_large" if status == 413 else error
    expect_error(a1, lambda b: b.send(text="x", attempt_id=ATTEMPT, reply_to=None), kind, expected)
    assert a1.count("POST", "/send") == 1


def test_send_timeout_is_outcome_unknown_never_repeated(a1: FakeA1) -> None:
    a1.overrides["send"] = lambda _r: Resp(200, {"success": True}, delay=1.5)
    result = with_bridge(a1, lambda b: b.send(text="x", attempt_id=ATTEMPT, reply_to=None))
    assert (result.outcome, result.code) == (lb.SendOutcome.NO_RESPONSE, "timeout")
    assert a1.count("POST", "/send") == 1


@pytest.mark.parametrize("override", [
    lambda _r: Resp(307, {}, headers={"Location": "/send"}),
    lambda _r: Resp(200, raw=b"<html>x</html>", headers={"Content-Type": "text/html"}),
    lambda _r: Resp(200, raw=b'{"success": true', ),
    lambda _r: Resp(200, {"success": True, "attempt_id": "outro-attempt-id", "state": "confirmed", "messageId": "3EB0A1B2C3", "messageIds": ["3EB0A1B2C3"], "replayed": False}),
    lambda _r: Resp(200, {"success": True, "attempt_id": ATTEMPT, "state": "confirmed", "messageId": "3EB0A1B2C3", "messageIds": [], "replayed": False}),
    lambda _r: Resp(200, {"success": True, "attempt_id": ATTEMPT, "state": "confirmed", "messageId": "ZZZ", "messageIds": ["3EB0A1B2C3"], "replayed": False}),
    lambda _r: Resp(200, {"success": True, "attempt_id": ATTEMPT, "state": "intent", "messageId": "3EB0A1B2C3", "messageIds": ["3EB0A1B2C3"], "replayed": False}),
    lambda _r: Resp(500, {"error": "boom SENTINELA"}),
    lambda _r: Resp(502, {"error": "bad gateway"}),
    lambda _r: Resp(200, raw=b"", headers={"Content-Length": "0"}),
])
def test_send_unproven_response_is_no_response_and_single_post(a1: FakeA1, override: Callable[[Req], Resp]) -> None:
    a1.overrides["send"] = override
    result = with_bridge(a1, lambda b: b.send(text="x", attempt_id=ATTEMPT, reply_to=None))
    assert result.outcome is lb.SendOutcome.NO_RESPONSE and result.message_ids == ()
    assert a1.count("POST", "/send") == 1 and a1.count("GET", "/") == 0


def test_send_redirect_is_not_followed(a1: FakeA1) -> None:
    target = FakeA1()
    try:
        a1.overrides["send"] = lambda _r: Resp(307, {}, headers={"Location": f"http://127.0.0.1:{target.port}/send"})
        result = with_bridge(a1, lambda b: b.send(text="x", attempt_id=ATTEMPT, reply_to=None))
        assert result.outcome is lb.SendOutcome.NO_RESPONSE
        assert target.requests == [] and target.sent == []
    finally:
        target.close()


def test_send_connection_refused_is_unreachable_with_nothing_sent() -> None:
    server = FakeA1()
    port = server.port
    server.close()
    bridge = lb.DurableBridge(make_config(port), timeouts=short())

    async def main() -> lb.BridgeError:
        try:
            with pytest.raises(lb.BridgeError) as info:
                await bridge.send(text="x", attempt_id=ATTEMPT, reply_to=None)
            return info.value
        finally:
            await bridge.aclose()

    err = run(main())
    assert (err.kind, err.code) == (lb.BridgeFailure.UNREACHABLE, "connect_failed")


@pytest.mark.parametrize(("text", "attempt", "reply_to", "code"), [
    ("", ATTEMPT, None, "invalid_argument"),
    (7, ATTEMPT, None, "invalid_argument"),
    ("x", "curto", None, "invalid_argument"),
    ("x", "tem espaço-no-id", None, "invalid_argument"),
    ("x", "a" * 129, None, "invalid_argument"),
    ("x", ATTEMPT, "id inválido", "invalid_argument"),
    ("x", ATTEMPT, "", "invalid_argument"),
    ("x" * 65_537, ATTEMPT, None, "payload_too_large"),
    ("𝄞" * 32_769, ATTEMPT, None, "payload_too_large"),
    ("é" * 60_000, ATTEMPT, None, "payload_too_large"),
    ("ok\ud800", ATTEMPT, None, "invalid_argument"),
])
def test_send_invalid_or_oversized_input_refused_before_network(a1: FakeA1, text: object, attempt: object,
                                                                 reply_to: object, code: str) -> None:
    expect_error(a1, lambda b: b.send(text=text, attempt_id=attempt, reply_to=reply_to), lb.BridgeFailure.REFUSED, code)
    assert a1.requests == []


def test_send_accepts_the_largest_ascii_message_the_bridge_body_limit_allows(a1: FakeA1) -> None:
    result = with_bridge(a1, lambda b: b.send(text="x" * 65_536, attempt_id=ATTEMPT, reply_to=None))
    assert result.outcome is lb.SendOutcome.CONFIRMED and len(a1.requests[0].body) <= 100 * 1024


# ------------------------------------------------------------------ recibo


def test_receipt_each_state_is_typed(a1: FakeA1) -> None:
    a1.overrides["receipt"] = lambda r: Resp(200, receipt_body(ATTEMPT, "confirmed", ["3EB0AAAA0001", "3EB0AAAA0002"]))
    receipt = with_bridge(a1, lambda b: b.receipt(ATTEMPT))
    assert receipt == lb.SendReceipt(
        state=lb.ReceiptState.CONFIRMED, message_ids=("3EB0AAAA0001", "3EB0AAAA0002"), chunks_total=2,
        updated_at="2026-11-28T12:00:01.000Z",
    )
    assert a1.requests[0].method == "GET" and a1.requests[0].path == f"/durable/send/receipt/{ATTEMPT}"
    assert a1.requests[0].body == b""


@pytest.mark.parametrize(("state", "ids", "chunks", "expected"), [
    ("delivery_unknown", [], 1, lb.ReceiptState.DELIVERY_UNKNOWN),
    ("delivery_unknown", ["3EB0AAAA0001"], 2, lb.ReceiptState.DELIVERY_UNKNOWN),
    ("in_progress", ["3EB0AAAA0001"], 2, lb.ReceiptState.IN_PROGRESS),
])
def test_receipt_non_confirmed_states(a1: FakeA1, state: str, ids: list[str], chunks: int, expected: lb.ReceiptState) -> None:
    a1.overrides["receipt"] = lambda r: Resp(200, receipt_body(ATTEMPT, state, ids, chunks=chunks))
    receipt = with_bridge(a1, lambda b: b.receipt(ATTEMPT))
    assert receipt is not None and receipt.state is expected and receipt.chunks_total == chunks
    assert "SENTINELA" not in repr(receipt)


def test_receipt_404_unknown_attempt_is_none(a1: FakeA1) -> None:
    assert with_bridge(a1, lambda b: b.receipt(ATTEMPT)) is None


@pytest.mark.parametrize("override", [
    lambda _r: Resp(404, {"error": "durable_transport_disabled"}),
    lambda _r: Resp(404, raw=b"<html>Cannot GET</html>", headers={"Content-Type": "text/html"}),
    lambda _r: Resp(404, {}),
])
def test_receipt_404_that_is_not_unknown_attempt_is_an_error_not_none(a1: FakeA1, override: Callable[[Req], Resp]) -> None:
    a1.overrides["receipt"] = override
    async def call(b: lb.DurableBridge) -> object:
        return await b.receipt(ATTEMPT)
    async def main() -> None:
        bridge = bridge_for(a1)
        try:
            with pytest.raises(lb.BridgeError):
                await call(bridge)
        finally:
            await bridge.aclose()
    run(main())


def test_receipt_of_another_chat_is_scope_drift(a1: FakeA1) -> None:
    a1.overrides["receipt"] = lambda _r: Resp(200, receipt_body(ATTEMPT, "confirmed", ["3EB0AAAA0001"], chat=OTHER_GROUP))
    expect_error(a1, lambda b: b.receipt(ATTEMPT), lb.BridgeFailure.SCOPE, "scope_drift")


@pytest.mark.parametrize("body", [
    receipt_body("outro-attempt-id", "confirmed", ["3EB0AAAA0001"]),
    receipt_body(ATTEMPT, "confirmed", ["3EB0AAAA0001"], chunks=2),
    receipt_body(ATTEMPT, "confirmed", [], chunks=0),
    receipt_body(ATTEMPT, "outro", []),
    {**receipt_body(ATTEMPT, "confirmed", ["3EB0AAAA0001"]), "updated_at": "ontem"},
    {**receipt_body(ATTEMPT, "confirmed", ["3EB0AAAA0001"]), "message_ids": "3EB0AAAA0001"},
    {k: v for k, v in receipt_body(ATTEMPT, "confirmed", ["3EB0AAAA0001"]).items() if k != "chat_jid"},
    {**receipt_body(ATTEMPT, "confirmed", ["3EB0AAAA0001"]), "chunks_total": True},
])
def test_receipt_malformed_never_becomes_confirmed(a1: FakeA1, body: object) -> None:
    a1.overrides["receipt"] = lambda _r: Resp(200, body)
    expect_error(a1, lambda b: b.receipt(ATTEMPT), lb.BridgeFailure.MALFORMED, "receipt")


def test_receipt_invalid_attempt_id_refused_without_request(a1: FakeA1) -> None:
    for attempt in ("curto", "../../etc/passwd", "a/b/c/d/e/f/g/h", "x" * 129, 7):
        expect_error(a1, lambda b, a=attempt: b.receipt(a), lb.BridgeFailure.REFUSED, "invalid_argument")
    assert a1.requests == []


def test_receipt_replay_never_sends(a1: FakeA1) -> None:
    async def body(bridge: lb.DurableBridge) -> list[object]:
        sent = await bridge.send(text="uma", attempt_id=ATTEMPT, reply_to=None)
        first = await bridge.receipt(ATTEMPT)
        second = await bridge.receipt(ATTEMPT)
        return [sent, first, second]

    sent, first, second = with_bridge(a1, body)
    assert sent.outcome is lb.SendOutcome.CONFIRMED
    assert first == second and first.state is lb.ReceiptState.CONFIRMED
    assert a1.count("POST", "/send") == 1 and a1.count("GET", "/durable/send/receipt/") == 2
    assert len(a1.sent) == 1


def test_receipt_after_unknown_send_stays_delivery_unknown_without_new_send(a1: FakeA1) -> None:
    a1.unknown_on_send = True

    async def body(bridge: lb.DurableBridge) -> tuple[lb.SendResult, lb.SendReceipt | None]:
        return (await bridge.send(text="x", attempt_id=ATTEMPT, reply_to=None), await bridge.receipt(ATTEMPT))

    sent, receipt = with_bridge(a1, body)
    assert sent.outcome is lb.SendOutcome.DELIVERY_UNKNOWN
    assert receipt is not None and receipt.state is lb.ReceiptState.DELIVERY_UNKNOWN
    assert a1.count("POST", "/send") == 1


# ------------------------------------------------------------------ transporte: cabeçalhos, redirect, conteúdo


def test_headers_are_minimal_and_carry_no_credentials_or_cookies(a1: FakeA1, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:9")
    monkeypatch.setenv("http_proxy", "http://127.0.0.1:9")
    monkeypatch.setenv("ALL_PROXY", "http://127.0.0.1:9")
    a1.overrides["health"] = lambda _r: Resp(200, {"status": "connected", "queueLength": 0, "uptime": 1, "durable": GOOD_STATS},
                                             headers={"Set-Cookie": "sid=SENTINELA-COOKIE; Path=/"})

    async def body(bridge: lb.DurableBridge) -> None:
        await bridge.health()
        await bridge.health()
        await bridge.send(text="x", attempt_id=ATTEMPT, reply_to=None)

    with_bridge(a1, body)
    for request in a1.requests:
        assert request.headers["host"] == f"127.0.0.1:{a1.port}"
        assert request.headers["accept"] == "application/json"
        assert request.headers["accept-encoding"] == "identity"
        assert request.headers["user-agent"] == "hermes-licencas-bridge/1"
        assert "cookie" not in request.headers and "authorization" not in request.headers
        assert "proxy-authorization" not in request.headers
        assert not any("licencas" in key for key in request.headers if key != "user-agent")
        blob = request.body + json.dumps(request.headers).encode()
        assert CAPABILITY.encode() not in blob and b"SENTINELA-COOKIE" not in blob
    assert [r.headers.get("content-type") for r in a1.requests] == [None, None, "application/json"]
    assert len(a1.requests) == 3


@pytest.mark.parametrize("override", [
    lambda _r: Resp(302, {}, headers={"Location": "/health"}),
    lambda _r: Resp(200, raw=b"<html></html>", headers={"Content-Type": "text/html"}),
    lambda _r: Resp(200, raw=b"{}", headers={"Content-Type": "application/xml"}),
    lambda _r: Resp(200, raw=b"{}", headers={"Content-Type": "application/json", "Content-Encoding": "gzip"}),
    lambda _r: Resp(200, raw=b'{"a": 1, "a": 2}'),
    lambda _r: Resp(200, raw=b'{"status": NaN}'),
    lambda _r: Resp(200, raw=b"\xef\xbb\xbf{}"),
    lambda _r: Resp(200, raw=b"\xff\xfe"),
    lambda _r: Resp(200, raw=b"x" * (70 * 1024)),
])
def test_content_handling_failures_are_malformed(a1: FakeA1, override: Callable[[Req], Resp]) -> None:
    a1.overrides["health"] = override
    expect_error(a1, lambda b: b.health(), lb.BridgeFailure.MALFORMED, "health")
    assert a1.count("GET", "/health") == 1


def test_redirect_is_never_followed_even_to_loopback(a1: FakeA1) -> None:
    target = FakeA1()
    try:
        a1.overrides["health"] = lambda _r: Resp(301, {}, headers={"Location": f"http://127.0.0.1:{target.port}/health"})
        expect_error(a1, lambda b: b.health(), lb.BridgeFailure.MALFORMED, "health")
        assert target.requests == []
    finally:
        target.close()


def test_health_timeout_is_transient(a1: FakeA1) -> None:
    a1.overrides["health"] = lambda _r: Resp(200, {}, delay=1.5)
    expect_error(a1, lambda b: b.health(), lb.BridgeFailure.TRANSIENT, "timeout")


def test_slow_drip_response_hits_the_total_deadline(a1: FakeA1) -> None:
    a1.overrides["health"] = lambda _r: Resp(200, {"status": "connected"}, delay=0.9)
    expect_error(a1, lambda b: b.health(), lb.BridgeFailure.TRANSIENT, "timeout", timeouts=short(health=0.3))


# ------------------------------------------------------------------ vazamento e fronteira


def test_errors_logs_and_reprs_leak_no_business_data_ids_or_secrets(a1: FakeA1, caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG)
    a1.leases = [make_lease(make_envelope())]
    a1.overrides["receipt"] = lambda _r: Resp(200, receipt_body(ATTEMPT, "delivery_unknown", []))
    secret_error = "erro SENTINELA-ERRO-PROVEDOR"

    async def body(bridge: lb.DurableBridge) -> list[str]:
        seen = [repr(bridge), str(bridge)]
        leases = await bridge.claim(limit=1)
        seen += [repr(leases[0]), str(leases[0])]
        seen.append(repr(await bridge.membership(ACTOR)))
        seen.append(repr(await bridge.send(text=SECRET_TEXT, attempt_id=ATTEMPT, reply_to=MESSAGE_ID)))
        seen.append(repr(await bridge.receipt(ATTEMPT)))
        await bridge.ack(NODE_ENVELOPE_ID, LEASE_TOKEN)
        for call in (
            lambda: bridge.send(text=SECRET_TEXT, attempt_id="curto", reply_to=None),
            lambda: bridge.ack("x", LEASE_TOKEN),
        ):
            try:
                await call()
            except lb.BridgeError as err:
                seen += [str(err), repr(err)]
        return seen

    seen = with_bridge(a1, body)
    a1.overrides["claim"] = lambda _r: Resp(503, {"error": secret_error})
    a1.overrides["send"] = lambda _r: Resp(500, {"error": secret_error})
    expect_error(a1, lambda b: b.claim(limit=1), lb.BridgeFailure.TRANSIENT, "unexpected_error")
    forbidden = (SECRET_TEXT, "SENTINELA", ACTOR, GROUP, ATTEMPT, LEASE_TOKEN, NODE_ENVELOPE_ID, MESSAGE_ID,
                 CAPABILITY, INSTANCE, "3EB0SYNTH")
    blobs = seen + [r.getMessage() for r in caplog.records] + [str(r.args) for r in caplog.records]
    for blob in blobs:
        for item in forbidden:
            assert item not in blob, item


def test_log_lines_only_carry_event_route_status_and_code(a1: FakeA1, caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG, logger="gateway.licencas_bridge")
    a1.overrides["claim"] = lambda _r: Resp(503, {"error": "durable_quarantined"})
    expect_error(a1, lambda b: b.claim(limit=1), lb.BridgeFailure.TRANSIENT, "durable_quarantined")
    messages = [r.getMessage() for r in caplog.records if r.name == "gateway.licencas_bridge"]
    assert messages == ["licencas_bridge route=claim status=503 code=durable_quarantined"]


def test_full_cycle_uses_only_the_contracted_routes_and_never_the_legacy_ones(a1: FakeA1) -> None:
    a1.leases = [make_lease(make_envelope())]

    async def body(bridge: lb.DurableBridge) -> None:
        await bridge.health()
        leases = await bridge.claim(limit=1)
        verdict = await bridge.membership(leases[0].envelope.participant)
        assert verdict.kind is lb.MembershipKind.MEMBER
        sent = await bridge.send(text="resposta", attempt_id=ATTEMPT, reply_to=leases[0].envelope.message_id)
        assert sent.outcome is lb.SendOutcome.CONFIRMED
        assert (await bridge.receipt(ATTEMPT)).state is lb.ReceiptState.CONFIRMED
        assert await bridge.ack(leases[0].envelope_id, leases[0].lease_token) is True

    with_bridge(a1, body)
    assert [(r.method, r.path.split("/durable")[0] if "/durable" in r.path else r.path) for r in a1.requests] == [
        ("GET", "/health"), ("POST", ""), ("GET", f"/chat/{GROUP}"), ("POST", "/send"), ("GET", ""), ("POST", ""),
    ]
    assert all(not r.path.startswith("/messages") and r.path != "/edit" and r.path != "/send-media" for r in a1.requests)
    for request in a1.requests:
        if request.path == "/send":
            assert "attempt_id" in json.loads(request.body)


def test_source_has_no_legacy_route_literals_and_no_model_or_profile_imports() -> None:
    tree = ast.parse((REPO / "gateway" / "licencas_bridge.py").read_text(encoding="utf-8"))
    imported = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported |= {alias.name for alias in node.names}
        elif isinstance(node, ast.ImportFrom):
            imported.add(node.module or "")
            imported |= {f"{node.module}.{alias.name}" for alias in node.names}
    assert {name for name in imported if name.split(".")[0] in {"gateway", "hermes_cli", "run_agent", "tools", "agent", "dotenv", "os", "subprocess"}} == {
        "gateway", "gateway.licencas_client", "gateway.licencas_connector_config",
    }
    names = {n.id for n in ast.walk(tree) if isinstance(n, ast.Name)} | {n.attr for n in ast.walk(tree) if isinstance(n, ast.Attribute)}
    assert not names & {"environ", "getenv", "HERMES_HOME", "get_hermes_home"}
    strings = [n.value for n in ast.walk(tree) if isinstance(n, ast.Constant) and isinstance(n.value, str)]
    for literal in ("/messages", "/edit", "/send-media", "/typing"):
        assert not any(literal in text for text in strings if not text.startswith("Porta tipada"))


def run_python(code: str) -> str:
    result = subprocess.run(
        [sys.executable, "-c", code], cwd=REPO,
        env={"PATH": os.environ["PATH"], "PYTHONPATH": str(REPO), "HOME": "/nonexistent"},
        capture_output=True, text=True, timeout=60, check=False,
    )
    assert result.returncode == 0, result.stderr
    return result.stdout


def test_import_has_no_side_effects_and_adds_only_the_bridge_module() -> None:
    out = run_python(
        "import sys, os\n"
        "import gateway.licencas_connector_config\n"
        "before_modules, before_env = set(sys.modules), dict(os.environ)\n"
        "import gateway.licencas_bridge\n"
        "added = sorted(set(sys.modules) - before_modules)\n"
        "ours = [m for m in added if m.split('.')[0] in ('gateway', 'hermes_cli', 'agent', 'tools', 'run_agent', 'dotenv')]\n"
        "bad = [m for m in ('dotenv', 'run_agent', 'gateway.run', 'tools') if m in sys.modules]\n"
        "print(ours, bad, dict(os.environ) == before_env)\n"
    )
    assert out.strip() == "['gateway.licencas_bridge'] [] True"


def test_aclose_is_idempotent_and_blocks_further_calls(a1: FakeA1) -> None:
    async def main() -> None:
        bridge = bridge_for(a1)
        await bridge.aclose()
        await bridge.aclose()
        with pytest.raises(lb.BridgeError) as info:
            await bridge.health()
        assert info.value.code == "closed"

    run(main())
    assert a1.requests == []
