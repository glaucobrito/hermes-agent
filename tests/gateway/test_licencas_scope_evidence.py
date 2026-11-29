"""Evidência de escopo do dono da bridge (U10): codec, origem /proc, prova fresca e adaptador sobre a DurableBridge.

#atende SPEC-LICENCAS-U10/A07 A08 A09 (docs/plans/licencas-connector-deployment-bdd.md §11).

Peças reais: o PRODUTOR é o ``durable-inbox.js`` verdadeiro (``createDurableTransport`` + ``installDurableRoutes`` com
spool temporário real e fsync real) atrás de um servidor HTTP loopback de porta efêmera num processo Node; o consumidor
é ``OwnerScopeEvidence``/``ScopedDurableBridge``/``DurableBridge`` reais sobre httpx real. Dublês explícitos: o provider
WhatsApp (envio sintético) e o Express (um shim ``node:http`` com a mesma superfície, pois ``express`` não está
instalado). Limitação registrada: o runner não tem um segundo UID sem privilégio; a conferência de UID diferente é
exercida com uma tabela ``/proc/net`` sintética e com UID esperado errado contra o listener real.
"""

from __future__ import annotations

import asyncio
import base64
import dataclasses
import inspect
import json
import os
import shutil
import subprocess
import sys
import threading
import time
from collections.abc import Awaitable, Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import TypeVar

import httpx
import pytest

import gateway.licencas_bridge as lb
import gateway.licencas_scope_evidence as se
from tests.gateway.test_licencas_bridge import (
    GROUP,
    INSTANCE,
    NODE_ACCOUNT_HASH,
    make_config,
)

T = TypeVar("T")
REPO = Path(__file__).resolve().parents[2]
DURABLE_JS = REPO / "scripts" / "whatsapp-bridge" / "durable-inbox.js"
NODE = shutil.which("node")
FLOCK = shutil.which("flock")
NEEDS_NODE = pytest.mark.skipif(
    NODE is None or FLOCK is None, reason="node and flock(1) are required"
)
ACCOUNT_RAW = INSTANCE.replace("@", ":7@")
UID = os.getuid()


def run(coro: Awaitable[T]) -> T:
    return asyncio.run(coro)  # type: ignore[arg-type]  # os testes passam corrotinas; o stub tipa Awaitable


# ---------------------------------------------------------------- codec


def doc(**over: object) -> dict[str, object]:
    base: dict[str, object] = {
        "schema": se.EVIDENCE_SCHEMA,
        "challenge": "ab" * 32,
        "endpoint": "127.0.0.1:8081",
        "bridge_instance": "11111111-1111-4111-8111-111111111111",
        "connection_epoch": 2,
        "owner_epoch": "22222222-2222-4222-8222-222222222222",
        "spool_id": "c" * 64,
        "group_jid": GROUP,
        "group_count": 1,
        "connected": True,
        "ownership_held": True,
        "binding_durable": True,
        "account_jid": INSTANCE,
        "binding_id": NODE_ACCOUNT_HASH,
        "mode": "bot",
        "effective_prefix": "",
    }
    base.update(over)
    return base


def enc(obj: object, *, raw: str | None = None) -> str:
    text = (
        raw
        if raw is not None
        else json.dumps(obj, separators=(",", ":"), ensure_ascii=False)
    )
    return (
        base64
        .urlsafe_b64encode(text.encode("utf-8", "surrogatepass"))
        .rstrip(b"=")
        .decode("ascii")
    )


def test_codec_accepts_the_closed_object_and_returns_typed_fields() -> None:
    parsed = se.decode_evidence(enc(doc()), challenge="ab" * 32)
    assert dataclasses.asdict(parsed) == {
        k: v for k, v in doc().items() if k != "schema"
    }


@pytest.mark.parametrize(
    "mutate",
    [
        lambda d: {**d, "extra": 1},
        lambda d: {k: v for k, v in d.items() if k != "mode"},
        lambda d: {**d, "connection_epoch": True},
        lambda d: {**d, "group_count": 1.0},
        lambda d: {**d, "connection_epoch": -1},
        lambda d: {**d, "connection_epoch": 2**53},
        lambda d: {**d, "connected": 1},
        lambda d: {**d, "schema": "hermes.whatsapp.scope-evidence.v2"},
        lambda d: {**d, "challenge": "cd" * 32},
        lambda d: {**d, "endpoint": "10.0.0.5:8081"},
        lambda d: {**d, "endpoint": "127.0.0.1:99999"},
        lambda d: {**d, "bridge_instance": "11111111-1111-1111-8111-111111111111"},
        lambda d: {**d, "owner_epoch": "not-a-uuid"},
        lambda d: {**d, "spool_id": "C" * 64},
        lambda d: {**d, "binding_id": "d" * 63},
        lambda d: {**d, "account_jid": 5},
        lambda d: {**d, "mode": "group"},
        lambda d: {**d, "effective_prefix": "x" * 513},
        lambda d: {**d, "effective_prefix": None},
        lambda d: dict(reversed(list(d.items()))),
    ],
)
def test_codec_rejects_every_deviation(
    mutate: Callable[[dict[str, object]], dict[str, object]],
) -> None:
    with pytest.raises(se.EvidenceError) as excinfo:
        se.decode_evidence(enc(mutate(doc())), challenge="ab" * 32)
    assert excinfo.value.code == "codec"


def test_codec_rejects_encoding_level_violations() -> None:
    good = json.dumps(doc(), separators=(",", ":"))
    pretty = json.dumps(doc())
    duplicate = good[:-1] + ',"mode":"bot"}'
    lone_surrogate = json.dumps(
        doc(effective_prefix="x"), separators=(",", ":")
    ).replace('"x"', '"\\ud800"')
    cases = {
        "padding": enc(None, raw=good) + "=",
        "non_canonical_trailing_bits": enc(None, raw=good)[:-1]
        + chr(ord(enc(None, raw=good)[-1]) ^ 1),
        "standard_alphabet": base64.b64encode(good.encode()).decode().replace("-", "+")
        + "+/",
        "non_compact": enc(None, raw=pretty),
        "duplicate_key": enc(None, raw=duplicate),
        "lone_surrogate": enc(None, raw=lone_surrogate),
        "nan": enc(
            None, raw=good.replace('"connection_epoch":2', '"connection_epoch":NaN')
        ),
        "oversize": "A" * (se.MAX_EVIDENCE_HEADER + 1),
        "empty": "",
        "not_json": enc(None, raw="[]"),
    }
    for name, header in cases.items():
        with pytest.raises(se.EvidenceError, match="codec"):
            se.decode_evidence(header, challenge="ab" * 32)
        assert name


def test_codec_bounds_the_effective_prefix_in_bytes_not_characters() -> None:
    se.decode_evidence(enc(doc(effective_prefix="é" * 256)), challenge="ab" * 32)
    with pytest.raises(se.EvidenceError):
        se.decode_evidence(enc(doc(effective_prefix="é" * 257)), challenge="ab" * 32)


# ---------------------------------------------------------------- origem /proc/net (tabela sintética: UID diferente)


def hex4(ip: str) -> str:
    return bytes(int(p) for p in ip.split("."))[::-1].hex().upper()


def hex6_loopback() -> str:
    return "00000000000000000000000001000000"


def proc_row(local: str, remote: str, state: str, uid: int, inode: int) -> str:
    return f"   0: {local} {remote} {state} 00000000:00000000 00:00000000 00000000 {uid:>5} 0 {inode} 1 0 100 0 0 10 0"


def write_proc(root: Path, tcp: list[str], tcp6: list[str] | None = None) -> se.ProcNet:
    header = "  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode"
    root.mkdir(parents=True, exist_ok=True)
    (root / "tcp").write_text("\n".join([header, *tcp]) + "\n", encoding="ascii")
    (root / "tcp6").write_text(
        "\n".join([header, *(tcp6 or [])]) + "\n", encoding="ascii"
    )
    return se.ProcNet(root)


SERVER = f"{hex4('127.0.0.1')}:1F90"
CLIENT = f"{hex4('127.0.0.1')}:C350"
ENDPOINT = ("127.0.0.1", 8080)
PEER = ("127.0.0.1", 50000)


def test_verifier_accepts_listener_and_reverse_tuple_of_the_expected_other_uid(
    tmp_path: Path,
) -> None:
    proc = write_proc(
        tmp_path / "p",
        [
            proc_row(SERVER, "00000000:0000", "0A", 1500, 777),
            proc_row(SERVER, CLIENT, "01", 1500, 778),
            proc_row(CLIENT, SERVER, "01", 1000, 779),
        ],
    )
    assert se.verify_origin(
        proc.rows(), endpoint=ENDPOINT, peer=PEER, uid=1500
    ) == se.Listener(1500, 777)


@pytest.mark.parametrize(
    "case",
    [
        "wrong_listener_uid",
        "wrong_connection_uid",
        "two_listeners",
        "wildcard_twin",
        "no_listener",
        "no_connection",
    ],
)
def test_verifier_fails_closed(tmp_path: Path, case: str) -> None:
    listener_uid = 1000 if case == "wrong_listener_uid" else 1500
    conn_uid = 1000 if case == "wrong_connection_uid" else 1500
    rows = (
        []
        if case == "no_listener"
        else [proc_row(SERVER, "00000000:0000", "0A", listener_uid, 777)]
    )
    if case == "two_listeners":
        rows.append(proc_row(SERVER, "00000000:0000", "0A", 1500, 780))
    if case == "wildcard_twin":
        rows.append(proc_row("00000000:1F90", "00000000:0000", "0A", 1500, 781))
    if case != "no_connection":
        rows.append(proc_row(SERVER, CLIENT, "01", conn_uid, 778))
    proc = write_proc(tmp_path / "p", rows)
    with pytest.raises(se.EvidenceError):
        se.verify_origin(proc.rows(), endpoint=ENDPOINT, peer=PEER, uid=1500)


def test_verifier_reads_tcp6_loopback_and_rejects_unreadable_or_garbage_tables(
    tmp_path: Path,
) -> None:
    proc = write_proc(
        tmp_path / "p6",
        [],
        [
            proc_row(f"{hex6_loopback()}:1F90", f"{'0' * 32}:0000", "0A", 1500, 5),
            proc_row(
                f"{hex6_loopback()}:1F90", f"{hex6_loopback()}:C350", "01", 1500, 6
            ),
        ],
    )
    assert (
        se.verify_origin(
            proc.rows(), endpoint=("::1", 8080), peer=("::1", 50000), uid=1500
        ).inode
        == 5
    )
    with pytest.raises(se.EvidenceError, match="proc_unreadable"):
        se.ProcNet(tmp_path / "absent").rows()
    (tmp_path / "p6" / "tcp").write_text("hdr\nthis is not a row\n", encoding="ascii")
    with pytest.raises(se.EvidenceError, match="proc_unparsable"):
        se.ProcNet(tmp_path / "p6").rows()


class FakeSocket:
    def __init__(self, local: tuple[str, int], remote: tuple[str, int]) -> None:
        self._local, self._remote = local, remote

    def getsockname(self) -> tuple[str, int]:
        return self._local

    def getpeername(self) -> tuple[str, int]:
        return self._remote


def test_transport_check_binds_endpoint_uid_and_pinned_listener(tmp_path: Path) -> None:
    proc = write_proc(
        tmp_path / "p",
        [
            proc_row(SERVER, "00000000:0000", "0A", 1500, 777),
            proc_row(SERVER, CLIENT, "01", 1500, 778),
        ],
    )
    transport = se.OwnerTransport("127.0.0.1:8080", owner_uid=1500, proc=proc)
    run(transport.check(FakeSocket(PEER, ENDPOINT)))
    assert transport.last_listener == se.Listener(1500, 777)
    with pytest.raises(se.EvidenceError, match="endpoint"):
        run(transport.check(FakeSocket(PEER, ("127.0.0.1", 9999))))
    transport.pin(se.Listener(1500, 1))
    with pytest.raises(se.EvidenceError, match="listener_changed"):
        run(transport.check(FakeSocket(PEER, ENDPOINT)))
    with pytest.raises(se.EvidenceError, match="socket"):
        run(transport.check(object()))
    with pytest.raises(se.EvidenceError, match="owner_uid"):
        se.OwnerTransport("127.0.0.1:8080", owner_uid=True)  # type: ignore[arg-type]  # bool no lugar de int: o teste exercita o tipo inválido de propósito


# ---------------------------------------------------------------- produtor real (Node) + servidores sintéticos

HARNESS = r"""
import http from 'node:http';
import { createInterface } from 'node:readline';
import { rmSync, writeFileSync } from 'node:fs';
import path from 'node:path';
const [modUrl, spool, group, portArg, account] = process.argv.slice(2);
const mod = await import(modUrl);
const ctx = { connectionEpoch: 1, mode: 'bot', effectivePrefix: '', connected: true, account };
const counts = {};
const transport = mod.createDurableTransport(mod.parseDurableConfig({
  WHATSAPP_DURABLE_GROUP_IDS: JSON.stringify([group]), WHATSAPP_DURABLE_SPOOL_DIR: spool,
}, { homeDir: '/nonexistent' }), {
  sendMessage: async (jid) => ({ key: { id: 'FAKEOUT1', remoteJid: jid, fromMe: true } }),
  isConnected: () => ctx.connected, prepareChunks: (m) => [m], getAccountJid: () => ctx.account,
  betweenChunks: async () => {}, log: () => {},
  getScopeContext: () => ({ connectionEpoch: ctx.connectionEpoch, mode: ctx.mode, effectivePrefix: ctx.effectivePrefix }),
});
const routes = [];
const app = {
  post: (r, h) => routes.push({ m: 'POST', p: [r], h }),
  all: (l, h) => routes.push({ m: '*', p: l, h }),
};
mod.installDurableRoutes(app, transport, () => {}, mod.scopeEvidenceFor);
const server = http.createServer(async (req, res) => {
  const chunks = [];
  for await (const c of req) chunks.push(c);
  const raw = Buffer.concat(chunks).toString('utf8');
  req.body = raw ? JSON.parse(raw) : {};
  req.path = new URL(req.url, 'http://127.0.0.1').pathname;
  counts[req.path] = (counts[req.path] ?? 0) + 1;
  res.status = (c) => { res.statusCode = c; return res; };
  res.json = (b) => { res.setHeader('content-type', 'application/json'); res.end(JSON.stringify(b)); };
  if (req.method === 'GET' && req.path === '/health') {
    res.json({ status: ctx.connected ? 'connected' : 'disconnected', queueLength: 0, uptime: 1, durable: transport.stats() });
    return;
  }
  const hit = routes.find((r) => (r.m === '*' || r.m === req.method) && r.p.some((p) => (p.endsWith('/*') ? req.path.startsWith(p.slice(0, -1)) : req.path === p)));
  if (!hit) { res.statusCode = 404; res.end('{"error":"not_found"}'); return; }
  await hit.h(req, res, () => { res.statusCode = 404; res.end('{"error":"not_found"}'); });
});
server.listen(Number(portArg), '127.0.0.1', () => console.log(`READY ${server.address().port}`));
createInterface({ input: process.stdin }).on('line', (line) => {
  const cmd = JSON.parse(line);
  if (cmd.set) Object.assign(ctx, cmd.set);
  if (cmd.bind) {
    transport.ingest(mod.captureInboundOrigin({ user: { id: ctx.account } }), {
      key: { remoteJid: group, fromMe: false, id: '3EB0HARNESS0000001', participant: '100000000000001@lid' },
      message: { conversation: 'texto sintetico' }, pushName: 'Membro', messageTimestamp: 1_700_000_000,
    });
  }
  if (cmd.replace_lock) { const p = path.join(spool, 'owner.lock'); rmSync(p); writeFileSync(p, '', { mode: 0o600 }); }
  if (cmd.close) transport.close();
  console.log(`OK ${JSON.stringify(counts)}`);
});
process.on('SIGTERM', () => { server.closeAllConnections(); process.exit(0); });
"""


class NodeBridge:
    """O produtor real (durable-inbox.js) num processo Node em loopback com porta efêmera."""

    def __init__(self, tmp: Path, *, spool: Path | None = None, port: int = 0) -> None:
        self.tmp = tmp
        self.spool = spool or tmp / "spool"
        script = tmp / "harness.mjs"
        script.write_text(HARNESS, encoding="utf-8")
        self.proc = subprocess.Popen(
            [
                NODE or "node",
                str(script),
                DURABLE_JS.as_uri(),
                str(self.spool),
                GROUP,
                str(port),
                ACCOUNT_RAW,
            ],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            cwd=tmp,
        )
        assert self.proc.stdout is not None
        line = self.proc.stdout.readline()
        if not line.startswith("READY "):
            raise AssertionError(
                f"harness failed: {line!r} {self.proc.stderr.read() if self.proc.stderr else ''}"
            )
        self.port = int(line.split()[1])

    @property
    def endpoint(self) -> str:
        return f"127.0.0.1:{self.port}"

    def cmd(self, **command: object) -> dict[str, int]:
        assert self.proc.stdin is not None and self.proc.stdout is not None
        self.proc.stdin.write(json.dumps(command) + "\n")
        self.proc.stdin.flush()
        reply = self.proc.stdout.readline()
        assert reply.startswith("OK "), reply
        return json.loads(reply[3:])

    def counts(self) -> dict[str, int]:
        return self.cmd()

    def stop(self) -> None:
        if self.proc.poll() is None:
            self.proc.terminate()
            self.proc.wait(timeout=10)
        for stream in (self.proc.stdin, self.proc.stdout, self.proc.stderr):
            if stream:
                stream.close()


@pytest.fixture
def bridge(tmp_path: Path):
    started: list[NodeBridge] = []

    def make(**kwargs: object) -> NodeBridge:
        item = NodeBridge(tmp_path / f"b{len(started)}", **kwargs)  # type: ignore[arg-type]  # kwargs genéricos do fixture repassados ao harness
        started.append(item)
        return item

    (tmp_path / "b0").mkdir()
    (tmp_path / "b1").mkdir()
    (tmp_path / "b2").mkdir()
    yield make
    for item in started:
        item.stop()


class Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


def evidence_for(
    item: NodeBridge, *, uid: int = UID, clock: Callable[[], float] | None = None
) -> se.OwnerScopeEvidence:
    config = make_config(item.port)
    return se.OwnerScopeEvidence(
        config, bridge_owner_uid=uid, clock_mono=clock or time.monotonic
    )


def gates(ev: se.OwnerScopeEvidence) -> tuple[bool, bool, bool]:
    async def go() -> tuple[bool, bool, bool]:
        proof = await ev.refresh()
        return proof.h4, proof.h5, proof.h7

    return run(go())


def reason(ev: se.OwnerScopeEvidence) -> str | None:
    return run(ev.refresh()).reason


@NEEDS_NODE
def test_real_producer_proves_h4_h7_before_binding_and_h5_only_after_the_durable_binding(
    bridge,
) -> None:
    item = bridge()
    ev = evidence_for(item)
    before = sorted(p.name for p in (item.spool / "account").iterdir())
    assert gates(ev) == (True, False, True), "unbound spool: scope proven, account not"
    assert gates(ev) == (True, False, True)
    assert sorted(p.name for p in (item.spool / "account").iterdir()) == before == []
    item.cmd(bind=True)
    assert gates(ev) == (True, True, True)
    assert (
        run(ev.legacy_route_disabled())
        and run(ev.account_proven())
        and run(ev.prefix_free())
    )
    run(ev.aclose())


@NEEDS_NODE
def test_h7_follows_the_prefix_really_applied_not_a_declared_one(bridge) -> None:
    item = bridge()
    item.cmd(bind=True)
    ev = evidence_for(item)
    assert gates(ev) == (True, True, True)
    item.cmd(set={"mode": "bot", "effectivePrefix": ""})
    assert gates(ev)[2] is True, (
        "bot mode: nothing is prepended even if a prefix is configured elsewhere"
    )
    item.cmd(set={"mode": "self-chat", "effectivePrefix": "⚕ Hermes\n"})
    assert gates(ev) == (True, True, False), (
        "self-chat with an applied prefix denies H7 only"
    )
    item.cmd(set={"mode": "self-chat", "effectivePrefix": ""})
    assert gates(ev)[2] is True
    item.cmd(set={"mode": "weird"})
    assert reason(ev) == "evidence_missing", (
        "an invalid mode cannot be encoded: no evidence at all"
    )
    run(ev.aclose())


@NEEDS_NODE
def test_h5_needs_connection_ownership_durable_binding_and_the_configured_account(
    bridge,
) -> None:
    item = bridge()
    ev = evidence_for(item)
    item.cmd(bind=True)
    assert gates(ev) == (True, True, True)
    item.cmd(set={"connected": False})
    assert gates(ev) == (True, False, True)
    item.cmd(set={"connected": True})
    assert gates(ev)[1] is True
    item.cmd(replace_lock=True)
    assert gates(ev) == (True, False, True), "lock path no longer the held inode"
    item.cmd(close=True)
    assert gates(ev)[1] is False
    run(ev.aclose())
    other = se.OwnerScopeEvidence(
        make_config(item.port, instance="5527990000099@s.whatsapp.net"),
        bridge_owner_uid=UID,
        clock_mono=time.monotonic,
    )
    assert gates(other)[1] is False, (
        "account of the config differs from the socket's account"
    )
    run(other.aclose())
    wrong_binding = se.OwnerScopeEvidence(
        make_config(item.port, binding="f" * 64),
        bridge_owner_uid=UID,
        clock_mono=time.monotonic,
    )
    assert gates(wrong_binding)[1] is False
    run(wrong_binding.aclose())


@NEEDS_NODE
def test_wrong_owner_uid_never_transmits_and_denies_everything(bridge) -> None:
    item = bridge()
    ev = evidence_for(item, uid=UID + 1)
    assert gates(ev) == (False, False, False)
    assert reason(ev) == "owner_uid"
    assert item.counts() == {}, "not one byte reached the bridge"
    run(ev.aclose())


@NEEDS_NODE
def test_connection_epoch_change_denies_that_proof_then_a_fresh_integral_proof_is_accepted(
    bridge,
) -> None:
    item = bridge()
    item.cmd(bind=True)
    ev = evidence_for(item)
    assert gates(ev) == (True, True, True)
    item.cmd(set={"connectionEpoch": 2})
    assert gates(ev) == (False, False, False)
    assert reason(ev) is None
    assert gates(ev) == (True, True, True)
    run(ev.aclose())


@NEEDS_NODE
def test_replaced_bridge_process_is_a_drift_even_with_the_same_uid_and_port(
    bridge, tmp_path: Path
) -> None:
    first = bridge()
    first.cmd(bind=True)
    ev = evidence_for(first)
    assert gates(ev) == (True, True, True)
    port, spool = first.port, first.spool
    first.stop()
    second = NodeBridge(tmp_path / "b2", spool=spool, port=port)
    try:
        second.cmd(bind=True)
        assert reason(ev) == "identity_drift", (
            "new bridge_instance/owner_epoch/listener: previous proof does not carry over"
        )
        assert gates(ev) == (True, True, True)
    finally:
        second.stop()
        run(ev.aclose())


@NEEDS_NODE
def test_pinned_listener_is_enforced_before_any_byte_when_the_listener_is_replaced(
    bridge, tmp_path: Path
) -> None:
    first = bridge()
    ev = evidence_for(first)
    proof = run(ev.refresh())
    assert proof.listener is not None
    port, spool = first.port, first.spool
    first.stop()
    second = NodeBridge(tmp_path / "b2", spool=spool, port=port)
    try:
        client = ev.transport.new_client()
        ev.transport.pin(proof.listener)
        ev.transport.reset_attempt()

        async def go() -> None:
            with pytest.raises(httpx.ConnectError):
                await client.get(f"http://{first.endpoint}/health")

        run(go())
        assert ev.transport.failure == "listener_changed"
        assert second.counts() == {}, "the replacement listener never saw a request"
    finally:
        second.stop()
        run(ev.aclose())


@NEEDS_NODE
def test_unreadable_proc_fails_closed_without_transmitting(
    bridge, tmp_path: Path
) -> None:
    item = bridge()
    transport = se.OwnerTransport(
        item.endpoint, owner_uid=UID, proc=se.ProcNet(tmp_path / "no-proc")
    )
    ev = se.OwnerScopeEvidence(
        make_config(item.port),
        bridge_owner_uid=UID,
        clock_mono=time.monotonic,
        transport=transport,
    )
    assert gates(ev) == (False, False, False)
    assert reason(ev) == "proc_unreadable"
    assert item.counts() == {}
    run(ev.aclose())


class Legacy:
    """Bridge sintética sem/mal evidência. Responde 403 legado e o que o teste mandar no header."""

    def __init__(
        self, evidence: Callable[[str], list[tuple[str, str]]], delay: float = 0.0
    ) -> None:
        outer = self
        self.requests = 0

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.0"

            def log_message(self, *_a: object) -> None:
                return None

            def do_POST(self) -> None:
                outer.requests += 1
                length = int(self.headers.get("Content-Length") or 0)
                self.rfile.read(length)
                time.sleep(delay)
                raw = json.dumps({
                    "error": "legacy_route_disabled_for_durable_group",
                    "route": "/edit",
                }).encode()
                try:
                    self.send_response(403)
                    self.send_header("Content-Type", "application/json")
                    for key, value in evidence(
                        self.headers.get("X-Hermes-Scope-Challenge", "")
                    ):
                        self.send_header(key, value)
                    self.send_header("Content-Length", str(len(raw)))
                    self.end_headers()
                    self.wfile.write(raw)
                except (BrokenPipeError, ConnectionResetError):
                    return

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()


def legacy_ev(
    server: Legacy, clock: Callable[[], float] | None = None
) -> se.OwnerScopeEvidence:
    return se.OwnerScopeEvidence(
        make_config(server.port),
        bridge_owner_uid=UID,
        clock_mono=clock or time.monotonic,
    )


def good_header(challenge: str, **over: object) -> str:
    return enc(doc(challenge=challenge, **over))


def test_old_bridge_without_the_header_denies_everything() -> None:
    server = Legacy(lambda _c: [("Cache-Control", "no-store")])
    try:
        ev = legacy_ev(server)
        assert gates(ev) == (False, False, False)
        assert reason(ev) == "evidence_missing"
        run(ev.aclose())
    finally:
        server.close()


def test_evidence_is_rejected_when_duplicated_replayed_uncached_or_for_another_endpoint() -> (
    None
):
    state: dict[str, str] = {}

    def duplicate(c: str) -> list[tuple[str, str]]:
        return [
            (se.EVIDENCE_HEADER, good_header(c)),
            (se.EVIDENCE_HEADER, good_header(c)),
            ("Cache-Control", "no-store"),
        ]

    def replay(c: str) -> list[tuple[str, str]]:
        state.setdefault("first", c)
        return [
            (se.EVIDENCE_HEADER, good_header(state["first"])),
            ("Cache-Control", "no-store"),
        ]

    def uncached(c: str) -> list[tuple[str, str]]:
        return [(se.EVIDENCE_HEADER, good_header(c))]

    def other_endpoint(c: str) -> list[tuple[str, str]]:
        return [
            (se.EVIDENCE_HEADER, good_header(c, endpoint="127.0.0.1:1")),
            ("Cache-Control", "no-store"),
        ]

    def bad_codec(c: str) -> list[tuple[str, str]]:
        return [
            (se.EVIDENCE_HEADER, good_header(c)[:-2] + "!!"),
            ("Cache-Control", "no-store"),
        ]

    expected = {
        duplicate: "evidence_duplicate",
        replay: "codec",
        uncached: "cache_control",
        other_endpoint: "endpoint",
        bad_codec: "codec",
    }
    for factory, code in expected.items():
        server = Legacy(factory)
        try:
            ev = legacy_ev(server)
            first = gates(ev)
            second = reason(ev)
            if factory is replay:
                assert first == (False, False, False) and second == "codec"
            else:
                assert first == (False, False, False)
                assert second == code, factory.__name__
            run(ev.aclose())
        finally:
            server.close()


def test_a_forged_but_well_formed_header_from_a_listener_proves_scope_only_for_the_checked_uid() -> (
    None
):
    """Sanity of the threat model: nonce+loopback+codec alone are what the origin check complements (same UID here)."""
    server = Legacy(
        lambda c: [
            (se.EVIDENCE_HEADER, good_header(c, endpoint=f"127.0.0.1:{server.port}")),
            ("Cache-Control", "no-store"),
        ]
    )
    try:
        ev = legacy_ev(server)
        assert gates(ev) == (True, True, True)
        wrong_uid = se.OwnerScopeEvidence(
            make_config(server.port),
            bridge_owner_uid=UID + 1,
            clock_mono=time.monotonic,
        )
        assert gates(wrong_uid) == (False, False, False)
        run(wrong_uid.aclose())
        run(ev.aclose())
    finally:
        server.close()


def test_probe_has_a_total_two_second_deadline_and_never_blocks_longer() -> None:
    server = Legacy(
        lambda c: [(se.EVIDENCE_HEADER, good_header(c)), ("Cache-Control", "no-store")],
        delay=4.0,
    )
    try:
        ev = legacy_ev(server)
        started = time.monotonic()
        assert gates(ev) == (False, False, False)
        assert time.monotonic() - started < 3.0
        assert reason(ev) == "timeout"
        run(ev.aclose())
    finally:
        server.close()


def test_proof_expires_after_two_monotonic_seconds_and_each_probe_uses_a_new_nonce() -> (
    None
):
    nonces: list[str] = []

    def answer(c: str) -> list[tuple[str, str]]:
        nonces.append(c)
        return [
            (se.EVIDENCE_HEADER, good_header(c, endpoint=f"127.0.0.1:{server.port}")),
            ("Cache-Control", "no-store"),
        ]

    server = Legacy(answer)
    clock = Clock()
    try:
        ev = legacy_ev(server, clock)
        assert run(ev.legacy_route_disabled())
        assert run(ev.prefix_free()) and run(ev.account_proven())
        assert server.requests == 1, (
            "one proof serves the three questions inside its window"
        )
        clock.now += 1.99
        assert run(ev.legacy_route_disabled())
        assert server.requests == 1
        clock.now += 0.02
        assert run(ev.legacy_route_disabled())
        assert server.requests == 2, "expired: a fresh probe"
        ev.invalidate()
        assert run(ev.prefix_free())
        assert server.requests == 3
        assert len(set(nonces)) == 3 and all(
            len(n) == 64 and n == n.lower() for n in nonces
        )
        run(ev.aclose())
    finally:
        server.close()


# ---------------------------------------------------------------- adaptador sobre a DurableBridge real


async def scoped(item: NodeBridge, ev: se.OwnerScopeEvidence) -> se.ScopedDurableBridge:
    return se.ScopedDurableBridge(lb.DurableBridge(make_config(item.port)), ev)


@NEEDS_NODE
def test_scoped_bridge_probes_before_every_operation_and_reaches_the_real_a1_routes(
    bridge,
) -> None:
    item = bridge()
    item.cmd(bind=True)

    async def go() -> None:
        ev = evidence_for(item)
        sb = await scoped(item, ev)
        health = await sb.health()
        assert health.blocking_reason is None and health.durable.account_bound
        leases = await sb.claim(limit=5)
        assert len(leases) == 1
        assert await sb.ack(leases[0].envelope_id, leases[0].lease_token)
        assert await sb.receipt("lic-probe-00000000") is None
        assert (
            await sb.membership("5527990000052@s.whatsapp.net")
        ).kind is lb.MembershipKind.UNAVAILABLE
        assert sb._group == GROUP and sb._instance == INSTANCE
        await sb.aclose()

    run(go())
    counts = item.counts()
    assert counts["/edit"] == 5, (
        "exactly one fresh probe per operation (health, claim, ack, receipt, membership)"
    )
    assert (
        counts["/health"] == 1
        and counts["/durable/inbox/claim"] == 1
        and counts["/durable/inbox/ack"] == 1
    )


@NEEDS_NODE
def test_scoped_bridge_denies_before_any_business_request_when_h4_or_h7_fail(
    bridge,
) -> None:
    item = bridge()
    item.cmd(bind=True, set={"mode": "self-chat", "effectivePrefix": "⚕ Hermes\n"})

    async def go() -> None:
        sb = await scoped(item, evidence_for(item))
        for operation in (
            sb.health,
            lambda: sb.claim(limit=1),
            lambda: sb.receipt("lic-probe-00000000"),
        ):
            with pytest.raises(lb.BridgeError) as excinfo:
                await operation()
            assert (excinfo.value.kind, excinfo.value.code) == (
                lb.BridgeFailure.SCOPE,
                "scope_evidence",
            )
        await sb.aclose()

    run(go())
    counts = item.counts()
    assert set(counts) == {"/edit"} and counts["/edit"] == 3, (
        "only probes reached the bridge"
    )


@NEEDS_NODE
def test_h7_turning_false_within_the_old_300s_window_denies_the_very_next_operation(
    bridge,
) -> None:
    item = bridge()
    item.cmd(bind=True)

    async def go() -> None:
        sb = await scoped(item, evidence_for(item))
        assert (await sb.health()).status == "connected"
        item.cmd(set={"mode": "self-chat", "effectivePrefix": "⚕\n"})
        with pytest.raises(lb.BridgeError) as excinfo:
            await sb.health()
        assert excinfo.value.kind is lb.BridgeFailure.SCOPE
        item.cmd(set={"effectivePrefix": ""})
        assert (await sb.health()).status == "connected"
        await sb.aclose()

    run(go())


@NEEDS_NODE
def test_h5_false_does_not_block_entry_operations(bridge) -> None:
    item = bridge()
    item.cmd(bind=True, set={"connected": False})

    async def go() -> None:
        ev = evidence_for(item)
        sb = await scoped(item, ev)
        assert (await sb.health()).status == "disconnected"
        assert await ev.account_proven() is False
        assert len(await sb.claim(limit=1)) == 1
        await sb.aclose()

    run(go())


SEND_ATTEMPT = "lic-send-00000001"
OTHER_ACCOUNT_RAW = "5527990000099:7@s.whatsapp.net"


@NEEDS_NODE
def test_send_with_h5_still_valid_reaches_the_real_send_route_once(bridge) -> None:
    item = bridge()
    item.cmd(bind=True)

    async def go() -> None:
        ev = evidence_for(item)
        sb = await scoped(item, ev)
        assert await ev.account_proven() is True
        result = await sb.send(text="texto", attempt_id=SEND_ATTEMPT, reply_to=None)
        assert result.outcome is lb.SendOutcome.CONFIRMED
        await sb.aclose()

    run(go())
    counts = item.counts()
    assert counts["/send"] == 1 and counts["/edit"] == 2, (
        "one probe by the H5 check, one by send"
    )


@NEEDS_NODE
@pytest.mark.parametrize(
    "lost",
    [
        {"set": {"connected": False}},
        {"set": {"account": OTHER_ACCOUNT_RAW}},
        {"replace_lock": True},
        {"close": True},
    ],
    ids=["disconnected", "account_divergent", "ownership_replaced", "ownership_closed"],
)
def test_send_denies_before_post_when_h5_is_lost_after_a_valid_h5_before_prepare(
    bridge, lost: dict[str, object]
) -> None:
    """H5 valid before the facade prepare, false on the fresh probe of send: no POST /send."""
    item = bridge()
    item.cmd(bind=True)

    async def go() -> None:
        ev = evidence_for(item)
        sb = await scoped(item, ev)
        assert await ev.account_proven() is True, "H5 verified before prepare"
        item.cmd(**lost)
        with pytest.raises(lb.BridgeError) as excinfo:
            await sb.send(text="texto", attempt_id=SEND_ATTEMPT, reply_to=None)
        assert (excinfo.value.kind, excinfo.value.code) == (
            lb.BridgeFailure.SCOPE,
            "scope_evidence",
        )
        await sb.aclose()

    run(go())
    counts = item.counts()
    assert "/send" not in counts and counts["/edit"] >= 1


@NEEDS_NODE
def test_h5_lost_still_allows_inbound_and_receipt_but_not_send(bridge) -> None:
    item = bridge()
    item.cmd(bind=True, set={"connected": False})

    async def go() -> None:
        sb = await scoped(item, evidence_for(item))
        assert len(await sb.claim(limit=1)) == 1
        assert await sb.receipt("lic-probe-00000000") is None
        with pytest.raises(lb.BridgeError):
            await sb.send(text="texto", attempt_id=SEND_ATTEMPT, reply_to=None)
        await sb.aclose()

    run(go())
    assert "/send" not in item.counts()


@NEEDS_NODE
def test_scoped_bridge_keeps_the_durable_bridge_public_signatures() -> None:
    for name in (
        "health",
        "claim",
        "ack",
        "participants",
        "membership",
        "send",
        "receipt",
        "aclose",
    ):
        assert (
            inspect.signature(getattr(se.ScopedDurableBridge, name)).parameters.keys()
            == inspect.signature(getattr(lb.DurableBridge, name)).parameters.keys()
        ), name
        assert inspect.iscoroutinefunction(getattr(se.ScopedDurableBridge, name)), name


@NEEDS_NODE
def test_scoped_bridge_does_not_retry_after_a_failed_origin_check(bridge) -> None:
    item = bridge()

    async def go() -> None:
        sb = await scoped(item, evidence_for(item, uid=UID + 1))
        with pytest.raises(lb.BridgeError):
            await sb.claim(limit=1)
        await sb.aclose()

    run(go())
    assert item.counts() == {}


def test_module_has_no_import_time_io_and_no_env_or_profile_access(
    tmp_path: Path,
) -> None:
    source = (REPO / "gateway" / "licencas_scope_evidence.py").read_text(
        encoding="utf-8"
    )
    for forbidden in (
        "os.environ",
        "getenv",
        "~/.hermes",
        "dotenv",
        "print(",
        "TODO",
        "FIXME",
        "# type: ignore[no",
        "noqa",
    ):
        assert forbidden not in source, forbidden
    out = subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys; sys.path.insert(0, sys.argv[1]); import gateway.licencas_scope_evidence as m; print(m.EVIDENCE_SCHEMA)",
            str(REPO),
        ],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert out.returncode == 0 and out.stdout.strip() == se.EVIDENCE_SCHEMA


@NEEDS_NODE
def test_scoped_bridge_denies_before_any_probe_or_request_when_the_consumer_guard_is_false(
    bridge,
) -> None:
    item = bridge()
    item.cmd(bind=True)

    async def go() -> None:
        held = {"ok": True}
        sb = se.ScopedDurableBridge(
            lb.DurableBridge(make_config(item.port)),
            evidence_for(item),
            guard=lambda: held["ok"],
        )
        assert (await sb.health()).blocking_reason is None
        before = dict(item.counts())
        held["ok"] = False
        for call in (
            lambda: sb.health(),
            lambda: sb.claim(limit=1),
            lambda: sb.ack("e", "t"),
            lambda: sb.participants(),
            lambda: sb.membership("5527990000052@s.whatsapp.net"),
            lambda: sb.send(text="x", attempt_id="lic-probe-00000000", reply_to=None),
            lambda: sb.receipt("lic-probe-00000000"),
        ):
            with pytest.raises(lb.BridgeError) as caught:
                await call()
            assert caught.value.kind is lb.BridgeFailure.SCOPE
            assert caught.value.code == "consumer_lock"
        assert item.counts() == before, (
            "no probe and no business request after the loss"
        )
        await sb.aclose()

    run(go())
