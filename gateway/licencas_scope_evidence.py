"""Evidência de escopo do dono da bridge para o conector de Licenças (unidade U10).

Requisito -> spec (docs/plans/licencas-connector-deployment-bdd.md §11; SPEC-LICENCAS-U10):

* A01/A07 ``OwnerScopeEvidence`` implementa o protocolo ``ScopeEvidence`` da U9 (H4/H5/H7), sem valor padrão:
  ausência, erro, expiração ou divergência = não provado.
* A08 sonda ``POST /edit`` existente com ``{"chatId": grupo}`` e nonce de uso único; só a recusa exata do guard
  durável + header ``X-Hermes-Scope-Evidence`` com codec fechado vale como prova. Bridge antiga (sem header) nega.
* A09 origem: nonce e loopback não provam dono. O verificador Linux (``/proc/net/tcp{,6}``) exige listener único
  do UID esperado no endpoint exato e conexão estabelecida do mesmo UID, conferidos DEPOIS do ``connect`` e ANTES
  do primeiro byte (backend de rede do httpcore). Sem visibilidade, ambiguidade ou inode trocado: fail closed.
* A07 frescor: sonda com prazo total de 2 s (conexão, origem, leitura, codec), validade monotônica início+2 s,
  renovada antes de CADA operação U3 por ``ScopedDurableBridge``, que reutiliza a ``DurableBridge`` real (U3).

Não lê ambiente, perfil, credencial, auth-state nem conteúdo de spool; não cria binding/claim/ack/envio. Logs só
com código fixo. Não protege contra root (G5-root universal segue gate aberto).
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import ipaddress
import json
import logging
import re
import secrets
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Final, Protocol, TypeVar

import httpcore
import httpx

from gateway import licencas_bridge as lb
from gateway import licencas_connector_config as cc

logger = logging.getLogger(__name__)

T = TypeVar("T")

EVIDENCE_SCHEMA: Final = "hermes.whatsapp.scope-evidence.v1"
EVIDENCE_HEADER: Final = "X-Hermes-Scope-Evidence"
CHALLENGE_HEADER: Final = "X-Hermes-Scope-Challenge"
PROBE_PATH: Final = "/edit"
PROBE_TOTAL_S: Final = 2.0
MAX_EVIDENCE_HEADER: Final = 4096
MAX_PREFIX_BYTES: Final = 512
MAX_PROBE_BODY: Final = 4096
_SAFE_INT_MAX: Final = 2**53 - 1
_REFUSAL: Final = {
    "error": "legacy_route_disabled_for_durable_group",
    "route": PROBE_PATH,
}

_HEX64 = re.compile(r"[0-9a-f]{64}")
_UUID4 = re.compile(
    r"[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}"
)
_BASE64URL = re.compile(r"[A-Za-z0-9_-]+")
_ENDPOINT = re.compile(r"(?:127\.0\.0\.1|\[::1\]):([1-9][0-9]{0,4})")
_KEYS: Final = (
    "schema",
    "challenge",
    "endpoint",
    "bridge_instance",
    "connection_epoch",
    "owner_epoch",
    "spool_id",
    "group_jid",
    "group_count",
    "connected",
    "ownership_held",
    "binding_durable",
    "account_jid",
    "binding_id",
    "mode",
    "effective_prefix",
)
_MODES: Final = frozenset({"bot", "self-chat"})
_LISTEN: Final = "0A"
_ESTABLISHED: Final = "01"


class EvidenceError(Exception):
    """Falha de prova. ``code`` é fixo e técnico; nunca texto recebido."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


# ---------------------------------------------------------------- codec do header


@dataclass(frozen=True, slots=True)
class ScopeDocument:
    """O objeto fechado de ``hermes.whatsapp.scope-evidence.v1``, já validado."""

    challenge: str
    endpoint: str
    bridge_instance: str
    connection_epoch: int
    owner_epoch: str
    spool_id: str
    group_jid: str
    group_count: int
    connected: bool
    ownership_held: bool
    binding_durable: bool
    account_jid: str | None
    binding_id: str | None
    mode: str
    effective_prefix: str


class _DuplicateKey(ValueError):
    pass


def _unique(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise _DuplicateKey(key)
        result[key] = value
    return result


def _reject_constant(_name: str) -> object:
    raise ValueError("non-finite")


def _is_str(value: object) -> bool:
    return type(value) is str


def _is_epoch(value: object) -> bool:
    return type(value) is int and 0 <= value <= _SAFE_INT_MAX


def _matches(pattern: re.Pattern[str], value: object) -> bool:
    return type(value) is str and pattern.fullmatch(value) is not None


def decode_evidence(header: str, *, challenge: str) -> ScopeDocument:
    """Decodifica o header de evidência; qualquer desvio do codec é ``EvidenceError('codec')``."""
    if (
        not _matches(_BASE64URL, header)
        or len(header) > MAX_EVIDENCE_HEADER
        or not _matches(_HEX64, challenge)
    ):
        raise EvidenceError("codec")
    try:
        raw = base64.urlsafe_b64decode(header + "=" * (-len(header) % 4))
        if base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii") != header:
            raise EvidenceError("codec")
        text = raw.decode("utf-8")
        obj = json.loads(
            text, object_pairs_hook=_unique, parse_constant=_reject_constant
        )
    except (binascii.Error, UnicodeError, ValueError):
        raise EvidenceError("codec") from None
    if type(obj) is not dict or tuple(obj) != _KEYS:
        raise EvidenceError("codec")
    try:
        compact = json.dumps(obj, separators=(",", ":"), ensure_ascii=False)
        prefix_bytes = (
            len(obj["effective_prefix"].encode("utf-8"))
            if _is_str(obj["effective_prefix"])
            else None
        )
    except (UnicodeError, ValueError):
        raise EvidenceError("codec") from None
    ok = (
        compact == text
        and obj["schema"] == EVIDENCE_SCHEMA
        and obj["challenge"] == challenge
        and _matches(_ENDPOINT, obj["endpoint"])
        and int(str(obj["endpoint"]).rsplit(":", 1)[1]) < 65536
        and _matches(_UUID4, obj["bridge_instance"])
        and _is_epoch(obj["connection_epoch"])
        and _matches(_UUID4, obj["owner_epoch"])
        and _matches(_HEX64, obj["spool_id"])
        and _is_str(obj["group_jid"])
        and _is_epoch(obj["group_count"])
        and all(
            type(obj[k]) is bool
            for k in ("connected", "ownership_held", "binding_durable")
        )
        and (obj["account_jid"] is None or _is_str(obj["account_jid"]))
        and (obj["binding_id"] is None or _matches(_HEX64, obj["binding_id"]))
        and obj["mode"] in _MODES
        and prefix_bytes is not None
        and prefix_bytes <= MAX_PREFIX_BYTES
    )
    if not ok:
        raise EvidenceError("codec")
    return ScopeDocument(
        challenge=obj["challenge"],
        endpoint=obj["endpoint"],
        bridge_instance=obj["bridge_instance"],
        connection_epoch=obj["connection_epoch"],
        owner_epoch=obj["owner_epoch"],
        spool_id=obj["spool_id"],
        group_jid=obj["group_jid"],
        group_count=obj["group_count"],
        connected=obj["connected"],
        ownership_held=obj["ownership_held"],
        binding_durable=obj["binding_durable"],
        account_jid=obj["account_jid"],
        binding_id=obj["binding_id"],
        mode=obj["mode"],
        effective_prefix=obj["effective_prefix"],
    )


# ---------------------------------------------------------------- origem (/proc/net)


@dataclass(frozen=True, slots=True)
class Listener:
    """Identidade do listener provado: UID dono e inode do socket."""

    uid: int
    inode: int


@dataclass(frozen=True, slots=True)
class _Row:
    local: tuple[str, int]
    remote: tuple[str, int]
    state: str
    uid: int
    inode: int


def _parse_address(raw: str) -> tuple[str, int]:
    host, port = raw.split(":")
    packed = bytes.fromhex(host)
    if len(packed) == 4:
        address: ipaddress.IPv4Address | ipaddress.IPv6Address = ipaddress.IPv4Address(
            packed[::-1]
        )
    elif len(packed) == 16:
        words = [packed[i : i + 4][::-1] for i in range(0, 16, 4)]
        address = ipaddress.IPv6Address(b"".join(words))
    else:
        raise ValueError("address")
    if isinstance(address, ipaddress.IPv6Address) and address.ipv4_mapped is not None:
        return str(address.ipv4_mapped), int(port, 16)
    return str(address), int(port, 16)


class ProcNet:
    """Leitor de ``tcp`` e ``tcp6`` de ``/proc/net`` (raiz injetável para fixtures sintéticas)."""

    def __init__(self, root: str | Path = "/proc/net") -> None:
        self._root = Path(root)

    def rows(self) -> list[_Row]:
        rows: list[_Row] = []
        for name in ("tcp", "tcp6"):
            try:
                lines = (self._root / name).read_text(encoding="ascii").splitlines()[1:]
            except (OSError, UnicodeError):
                raise EvidenceError("proc_unreadable") from None
            for line in lines:
                fields = line.split()
                try:
                    rows.append(
                        _Row(
                            local=_parse_address(fields[1]),
                            remote=_parse_address(fields[2]),
                            state=fields[3],
                            uid=int(fields[7]),
                            inode=int(fields[9]),
                        )
                    )
                except (IndexError, ValueError):
                    raise EvidenceError("proc_unparsable") from None
        return rows


def split_endpoint(endpoint: str) -> tuple[str, int]:
    """``127.0.0.1:P`` ou ``[::1]:P`` -> (ip, porta)."""
    if _ENDPOINT.fullmatch(endpoint) is None:
        raise EvidenceError("endpoint")
    host, port = endpoint.rsplit(":", 1)
    return host.strip("[]"), int(port)


def verify_origin(
    rows: Iterable[_Row], *, endpoint: tuple[str, int], peer: tuple[str, int], uid: int
) -> Listener:
    """Listener único do UID esperado no endpoint e conexão estabelecida (tupla reversa) do mesmo UID."""
    rows = list(rows)
    host, port = endpoint
    unspecified = {"0.0.0.0", "::"}
    listeners = [
        r
        for r in rows
        if r.state == _LISTEN
        and r.local[1] == port
        and (r.local[0] == host or r.local[0] in unspecified)
    ]
    if len(listeners) != 1:
        raise EvidenceError("listener_ambiguous" if listeners else "listener_missing")
    listener = listeners[0]
    if listener.uid != uid or listener.inode <= 0:
        raise EvidenceError("owner_uid")
    served = [
        r
        for r in rows
        if r.state == _ESTABLISHED and r.local == endpoint and r.remote == peer
    ]
    if len(served) != 1:
        raise EvidenceError(
            "connection_unseen" if not served else "connection_ambiguous"
        )
    if served[0].uid != uid:
        raise EvidenceError("owner_uid")
    return Listener(listener.uid, listener.inode)


# ---------------------------------------------------------------- transporte verificador


_SocketOption = (
    tuple[int, int, int]
    | tuple[int, int, bytes | bytearray]
    | tuple[int, int, None, int]
)


class _Socket(Protocol):
    """O mínimo do socket que a origem confere (``asyncio.trsock.TransportSocket`` e fixtures de teste)."""

    def getsockname(self) -> object: ...

    def getpeername(self) -> object: ...


class _VerifyingBackend(httpcore.AsyncNetworkBackend):
    """Backend de rede do httpcore: confere a origem DEPOIS do ``connect`` e ANTES de qualquer byte."""

    def __init__(self, owner: OwnerTransport) -> None:
        self._inner = httpcore.AnyIOBackend()
        self._owner = owner

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,
        local_address: str | None = None,
        socket_options: Iterable[_SocketOption] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        stream = await self._inner.connect_tcp(
            host, port, timeout, local_address, socket_options
        )
        try:
            await self._owner.check(stream.get_extra_info("socket"))
        except EvidenceError as error:
            await stream.aclose()
            self._owner.failure = error.code
            raise httpcore.ConnectError(error.code) from None
        return stream

    async def connect_unix_socket(
        self, *args: object, **kwargs: object
    ) -> httpcore.AsyncNetworkStream:
        raise httpcore.ConnectError("unix_socket")

    async def sleep(self, seconds: float) -> None:
        await self._inner.sleep(seconds)


class _VerifyingTransport(httpx.AsyncHTTPTransport):
    """``AsyncHTTPTransport`` com o pool trocado por um que usa o backend verificador, sem keep-alive nem retry."""

    def __init__(self, owner: OwnerTransport) -> None:
        super().__init__(retries=0, trust_env=False)
        self._pool = httpcore.AsyncConnectionPool(
            max_connections=4,
            max_keepalive_connections=0,
            keepalive_expiry=0,
            http1=True,
            http2=False,
            retries=0,
            network_backend=_VerifyingBackend(owner),
        )


class OwnerTransport:
    """Camada HTTP que só entrega bytes a um listener do UID esperado, no endpoint configurado.

    ``pin(listener)`` exige que a conexão seguinte caia no MESMO listener (inode) da sonda; sem pin, a conexão
    registra o listener visto em ``last_listener`` (é a sonda).
    """

    def __init__(
        self,
        endpoint: str,
        *,
        owner_uid: int,
        proc: ProcNet | None = None,
        settle: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        if type(owner_uid) is not int or owner_uid < 0:
            raise EvidenceError("owner_uid")
        self.endpoint = endpoint
        self._address = split_endpoint(endpoint)
        self._uid = owner_uid
        self._proc = ProcNet() if proc is None else proc
        self._settle = settle
        self._pinned: Listener | None = None
        self.last_listener: Listener | None = None
        self.failure: str | None = None
        self._clients: list[httpx.AsyncClient] = []

    def pin(self, listener: Listener | None) -> None:
        self._pinned = listener

    def new_client(
        self, template: httpx.AsyncClient | None = None
    ) -> httpx.AsyncClient:
        """Cliente httpx verificador; com ``template`` herda cabeçalhos/cookies/política da ``DurableBridge``."""
        transport = _VerifyingTransport(self)
        if template is None:
            client = httpx.AsyncClient(
                transport=transport, follow_redirects=False, trust_env=False
            )
        else:
            client = httpx.AsyncClient(
                transport=transport,
                follow_redirects=False,
                trust_env=False,
                cookies=template.cookies,
                headers=template.headers,
            )
        self._clients.append(client)
        return client

    def reset_attempt(self) -> None:
        self.last_listener = None
        self.failure = None

    async def check(self, sock: _Socket) -> None:
        """Origem do socket recém-conectado. ``EvidenceError`` = nada pode ser transmitido."""
        try:
            local = _socket_address(sock.getsockname())
            remote = _socket_address(sock.getpeername())
        except (AttributeError, OSError, ValueError):
            raise EvidenceError("socket") from None
        if remote != self._address:
            raise EvidenceError("endpoint")
        listener = await self._verify(local)
        if self._pinned is not None and listener != self._pinned:
            raise EvidenceError("listener_changed")
        self.last_listener = listener

    async def _verify(self, local: tuple[str, int]) -> Listener:
        # A tupla do lado servidor pode demorar alguns ms a aparecer em /proc: até 10 leituras de 5 ms.
        for attempt in range(10):
            try:
                return verify_origin(
                    self._proc.rows(), endpoint=self._address, peer=local, uid=self._uid
                )
            except EvidenceError as error:
                if error.code not in ("connection_unseen",) or attempt == 9:
                    raise
            await self._settle(0.005)
        raise EvidenceError("connection_unseen")

    async def aclose(self) -> None:
        clients, self._clients = self._clients, []
        for client in clients:
            await client.aclose()


def _socket_address(value: object) -> tuple[str, int]:
    if not isinstance(value, tuple) or len(value) < 2:
        raise ValueError("address")
    host, port = value[0], value[1]
    if not isinstance(host, str) or type(port) is not int:
        raise ValueError("address")
    address = ipaddress.ip_address(host)
    if isinstance(address, ipaddress.IPv6Address) and address.ipv4_mapped is not None:
        return str(address.ipv4_mapped), port
    return str(address), port


# ---------------------------------------------------------------- prova e adaptador ScopeEvidence


@dataclass(frozen=True, slots=True)
class Proof:
    """Resultado de UMA sonda. ``reason`` é código fixo quando algo falhou."""

    h4: bool
    h5: bool
    h7: bool
    reason: str | None
    expires_at: float
    listener: Listener | None
    identity: tuple[object, ...] | None


def _endpoint_for(config: cc.ConnectorConfig) -> str:
    match = cc._BRIDGE_URL.fullmatch(config.bridge_url)
    if match is None:
        raise EvidenceError("bridge_url")
    return config.bridge_url.removeprefix("http://")


class OwnerScopeEvidence:
    """``ScopeEvidence`` (U9) sobre a sonda ``/edit``: H4/H7 do escopo e H5 da conta, todos por prova fresca."""

    def __init__(
        self,
        config: cc.ConnectorConfig,
        *,
        bridge_owner_uid: int,
        clock_mono: Callable[[], float],
        transport: OwnerTransport | None = None,
    ) -> None:
        self._config = config
        self._clock = clock_mono
        self._endpoint = _endpoint_for(config)
        self._transport = (
            OwnerTransport(self._endpoint, owner_uid=bridge_owner_uid)
            if transport is None
            else transport
        )
        if self._transport.endpoint != self._endpoint:
            raise EvidenceError("endpoint")
        self._client = self._transport.new_client()
        self._lock = asyncio.Lock()
        self._proof: Proof | None = None
        self._baseline: tuple[object, ...] | None = None

    @property
    def transport(self) -> OwnerTransport:
        return self._transport

    # -- protocolo ScopeEvidence ------------------------------------------------

    async def legacy_route_disabled(self) -> bool:
        return (await self._current()).h4

    async def account_proven(self) -> bool:
        return (await self._current()).h5

    async def prefix_free(self) -> bool:
        return (await self._current()).h7

    # -- ciclo de vida da prova -------------------------------------------------

    def invalidate(self) -> None:
        self._proof = None

    async def aclose(self) -> None:
        self._proof = None
        await self._transport.aclose()

    async def _current(self) -> Proof:
        proof = self._proof
        if proof is not None and self._clock() < proof.expires_at:
            return proof
        return await self.refresh()

    async def refresh(self) -> Proof:
        """Sonda nova (nonce novo). Nunca levanta: qualquer falha é uma prova com todos os portões falsos."""
        async with self._lock:
            self._proof = None
            started = self._clock()
            nonce = secrets.token_hex(32)
            try:
                async with asyncio.timeout(PROBE_TOTAL_S):
                    document, listener = await self._probe(nonce)
                proof = self._judge(document, listener, started)
            except TimeoutError:
                proof = self._failed("timeout", started)
            except EvidenceError as error:
                proof = self._failed(error.code, started)
            if proof.reason is not None:
                logger.warning(
                    "licencas_scope_evidence event=proof_failed code=%s", proof.reason
                )
            self._proof = proof if self._clock() < proof.expires_at else None
            return proof

    def _failed(self, reason: str, started: float) -> Proof:
        return Proof(False, False, False, reason, started + PROBE_TOTAL_S, None, None)

    async def _probe(self, nonce: str) -> tuple[ScopeDocument, Listener]:
        transport = self._transport
        transport.pin(None)
        transport.reset_attempt()
        body = json.dumps(
            {"chatId": self._config.client.group_jid}, separators=(",", ":")
        ).encode("utf-8")
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json",
            "Accept-Encoding": "identity",
            CHALLENGE_HEADER: nonce,
        }
        timeout = httpx.Timeout(PROBE_TOTAL_S)
        received = bytearray()
        try:
            async with self._client.stream(
                "POST",
                f"http://{self._endpoint}{PROBE_PATH}",
                content=body,
                headers=headers,
                timeout=timeout,
            ) as response:
                status = response.status_code
                evidence = response.headers.get_list(EVIDENCE_HEADER)
                cache = response.headers.get_list("cache-control")
                media = (
                    response.headers
                    .get("content-type", "")
                    .split(";", 1)[0]
                    .strip()
                    .lower()
                )
                async for chunk in response.aiter_bytes():
                    received += chunk
                    if len(received) > MAX_PROBE_BODY:
                        raise EvidenceError("response_too_large")
        except httpx.ConnectError:
            raise EvidenceError(transport.failure or "connect_failed") from None
        except httpx.TimeoutException:
            raise EvidenceError("timeout") from None
        except httpx.HTTPError:
            raise EvidenceError("network_error") from None
        listener = transport.last_listener
        if listener is None:
            raise EvidenceError("origin_unverified")
        if (
            status != 403
            or media != "application/json"
            or self._body(bytes(received)) != _REFUSAL
        ):
            raise EvidenceError("not_refused")
        if len(evidence) != 1:
            raise EvidenceError(
                "evidence_missing" if not evidence else "evidence_duplicate"
            )
        if cache != ["no-store"]:
            raise EvidenceError("cache_control")
        return decode_evidence(evidence[0], challenge=nonce), listener

    @staticmethod
    def _body(raw: bytes) -> object:
        try:
            return json.loads(
                raw.decode("utf-8"),
                object_pairs_hook=_unique,
                parse_constant=_reject_constant,
            )
        except (UnicodeError, ValueError):
            raise EvidenceError("not_refused") from None

    def _judge(self, doc: ScopeDocument, listener: Listener, started: float) -> Proof:
        config = self._config.client
        identity = (
            doc.endpoint,
            doc.bridge_instance,
            doc.connection_epoch,
            doc.owner_epoch,
            doc.spool_id,
            listener.inode,
            doc.group_jid,
        )
        expires = started + PROBE_TOTAL_S
        previous, self._baseline = self._baseline, identity
        if doc.endpoint != self._endpoint:
            return Proof(False, False, False, "endpoint", expires, listener, identity)
        if previous is not None and previous != identity:
            # Troca de bridge/conexão/dono/spool/listener: esta prova não vale; a próxima, íntegra, vira a referência.
            return Proof(
                False, False, False, "identity_drift", expires, listener, identity
            )
        scope = doc.group_jid == config.group_jid and doc.group_count == 1
        h4 = scope
        h7 = scope and doc.mode in _MODES and doc.effective_prefix == ""
        h5 = (
            h4
            and doc.connected
            and doc.ownership_held
            and doc.binding_durable
            and doc.account_jid == config.instance_id
            and doc.binding_id == config.account_binding_hash
        )
        reason = None if h4 else "scope_group"
        return Proof(h4, h5, h7, reason, expires, listener, identity)


# ---------------------------------------------------------------- adaptador sobre a DurableBridge real (U3)


class ScopedDurableBridge:
    """``DurableBridge`` real com prova fresca antes de CADA operação e origem conferida antes dos bytes.

    Assinaturas preservadas. H4/H7 falsos negam a operação (``BridgeError(SCOPE)``) antes de qualquer pedido de
    negócio; ``send`` exige também H5 (conta/binding/ownership) da própria sonda fresca; falha na operação invalida a prova. ``_group``/``_instance`` espelham a ``DurableBridge``
    (a U8 os confere na construção).
    """

    def __init__(
        self,
        inner: lb.DurableBridge,
        evidence: OwnerScopeEvidence,
        guard: Callable[[], bool] | None = None,
    ) -> None:
        self._inner = inner
        self._evidence = evidence
        # ``guard`` (SPEC-LICENCAS-U10/A03): exclusão do consumidor ainda válida; falso nega antes de qualquer E/S.
        self._guard = guard
        self._gate = asyncio.Lock()
        # A ``DurableBridge`` (U3) não aceita transporte injetado: troca-se o cliente httpx dela por um
        # verificador com os mesmos cabeçalhos, cookies e política; o cliente original nunca fez conexão.
        self._template = inner._http
        inner._http = evidence.transport.new_client(self._template)

    @property
    def _group(self) -> str:
        return self._inner._group

    @property
    def _instance(self) -> str:
        return self._inner._instance

    async def aclose(self) -> None:
        await self._inner.aclose()
        await self._template.aclose()
        await self._evidence.aclose()

    async def _run(
        self, operation: Callable[[], Awaitable[T]], *, account: bool = False
    ) -> T:
        async with self._gate:
            self._require_guard()
            proof = await self._evidence.refresh()
            self._require_guard()
            if not (proof.h4 and proof.h7 and (proof.h5 or not account)) or (
                proof.listener is None
            ):
                raise lb.BridgeError(*_refusal(proof.reason))
            self._evidence.transport.pin(proof.listener)
            try:
                return await operation()
            except BaseException:
                self._evidence.invalidate()
                raise
            finally:
                self._evidence.transport.pin(None)

    def _require_guard(self) -> None:
        if self._guard is not None and not self._guard():
            raise lb.BridgeError(lb.BridgeFailure.SCOPE, "consumer_lock")

    async def health(self) -> lb.DurableHealth:
        return await self._run(self._inner.health)

    async def claim(self, *, limit: int) -> tuple[lb.A1Lease, ...]:
        return await self._run(lambda: self._inner.claim(limit=limit))

    async def ack(self, envelope_id: str, lease_token: str) -> bool:
        return await self._run(lambda: self._inner.ack(envelope_id, lease_token))

    async def participants(self) -> lb.Participants | None:
        return await self._run(self._inner.participants)

    async def membership(self, actor_jid: str) -> lb.MembershipVerdict:
        return await self._run(lambda: self._inner.membership(actor_jid))

    async def send(
        self, *, text: str, attempt_id: str, reply_to: str | None
    ) -> lb.SendResult:
        # Só o envio exige H5 na sonda fresca: a posse da conta pode ter se perdido durante o prepare da fachada.
        return await self._run(
            lambda: self._inner.send(
                text=text, attempt_id=attempt_id, reply_to=reply_to
            ),
            account=True,
        )

    async def receipt(self, attempt_id: str) -> lb.SendReceipt | None:
        return await self._run(lambda: self._inner.receipt(attempt_id))


def _refusal(reason: str | None) -> tuple[lb.BridgeFailure, str]:
    """Falha da prova -> ``BridgeError`` (U9 fecha com código próprio). Código fixo, nunca texto recebido."""
    if reason in ("connect_failed", "listener_missing"):
        return lb.BridgeFailure.UNREACHABLE, "connect_failed"
    if reason in ("timeout", "network_error"):
        return lb.BridgeFailure.TRANSIENT, "timeout"
    return lb.BridgeFailure.SCOPE, "scope_evidence"
