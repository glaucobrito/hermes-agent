"""Hermes como gestor do grupo de Alvarás/Licenças.

Substitui o conector isolado quando o grupo sai do transporte durável e passa a ser atendido pelo
agente Hermes (``DESENHO-HERMES-GESTOR-2026-11-30``). Três serviços sobre o MESMO cliente do Portal,
a MESMA configuração e as MESMAS credenciais do conector:

* ``registrar``: grava no Portal a resposta de um participante a uma cobrança (``ingest_envelope`` +
  ``record_reply``). O modelo interpreta o texto; quem respondeu, a mensagem e a cobrança vêm do
  transporte e do diário, nunca do modelo.
* ``consultar``: o resumo da fila, igual ao que o conector devolvia.
* ``cobrar``: envia as cobranças que o Portal liberou (``claim_due`` -> ``prepare_intent`` ->
  ``POST /send`` -> ``confirm_receipt``). Sem modelo: roda por ``python -m gateway.licencas_gestor
  cobrar``. O texto vem do Portal.

Portal é a fonte de verdade. O diário local (``cobrancas.json``) guarda só o que o transporte durável
guardava: que mensagem foi enviada para qual cobrança, para amarrar a resposta de quem não citou a
mensagem, e o recibo que ainda falta confirmar.
"""

from __future__ import annotations

import asyncio
import contextlib
import fcntl
import hashlib
import json
import logging
import os
import sys
import tempfile
import threading
from collections import OrderedDict
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, Final, TypeVar
from zoneinfo import ZoneInfo

import httpx

from gateway import licencas_bridge as lb
from gateway import licencas_client as lc
from gateway import licencas_connector_config as cc
from gateway import licencas_followup
from gateway import licencas_inbound as li
from gateway import licencas_messages as msg
from gateway import licencas_reply_parser as rp
from gateway.whatsapp_identity import canonical_whatsapp_identifier

logger = logging.getLogger(__name__)

T = TypeVar("T")

CONFIG_ENV: Final = "HERMES_LICENCAS_CONFIG"
CREDENTIALS_ENV: Final = "HERMES_LICENCAS_CREDENTIALS"
DEFAULT_CONFIG_PATH: Final = "/etc/hermes-licencas/connector.json"
DEFAULT_CREDENTIALS_DIR: Final = "/etc/hermes-licencas/credentials"

#: Só situações que não encerram o acompanhamento. Concluir ou dispensar fica no Portal.
SITUACOES: Final[Mapping[str, lc.OperationalStatus]] = {
    "em_andamento": lc.OperationalStatus.IN_PROGRESS,
    "aguardando_terceiro": lc.OperationalStatus.WAITING_THIRD_PARTY,
    "aguardando_orgao_publico": lc.OperationalStatus.WAITING_PUBLIC_AGENCY,
    "bloqueado": lc.OperationalStatus.BLOCKED,
}
MIN_RESUMO_CHARS: Final = 3
MAX_RETORNO_DIAS: Final = 365

LEASE_SECONDS: Final = 60
SEND_MARGIN: Final = timedelta(milliseconds=500)
SEND_TIMEOUT_S: Final = 20.0
HEALTH_TIMEOUT_S: Final = 3.0
MAX_CHARGES_PER_RUN: Final = 3
BUSY_BACKOFF_S: Final = (0.5, 1.0, 2.0)
QUERY_PAGE_SIZE: Final = 50
QUERY_MAX_PAGES: Final = 10

RECENT_MESSAGES: Final = 256
JOURNAL_KEEP: Final = 200
OPEN_CHARGE_MAX_AGE: Final = timedelta(days=30)
#: Até quando uma mensagem anterior da mesma pessoa ainda diz de que cobrança ela está falando.
CONVERSATION_MAX_AGE: Final = timedelta(hours=24)
#: Uma citação que o diário não conhece só conduz a conversa enquanto a troca está em curso.
UNKNOWN_QUOTE_MAX_AGE: Final = timedelta(minutes=30)
#: Há quanto tempo, no máximo, o gateway buscou mensagens na bridge para contar como "ouvindo".
GATEWAY_POLL_MAX_AGE_MS: Final = 60_000
PENDING_MAX_AGE: Final = timedelta(days=7)
#: Uma mensagem anterior ou posterior que aponta para mais de uma cobrança: nem assunto, nem continuação.
_AMBIGUOUS: Final = lc.ReplyCorrelation(quote_message_id=None, token=None)
#: Recusas do recibo que nenhuma correção faz passar (as demais ficam pendentes).
_CONFIRM_TERMINAL: Final = frozenset({"receipt_conflict", "fence_stale", "intent_missing"})
_ZONE: Final = ZoneInfo(rp.TIMEZONE)


class GestorError(Exception):
    """Falha com código fixo e uma frase para o modelo repassar. Sem dado de pessoa nem segredo."""

    def __init__(self, code: str, detail: str) -> None:
        super().__init__(code)
        self.code = code
        self.detail = detail


# ---------------------------------------------------------------- mensagens recentes do grupo


@dataclass(frozen=True, slots=True)
class GroupMessage:
    """O que o transporte disse sobre uma mensagem de grupo. Nada aqui vem do modelo."""

    chat_id: str
    message_id: str
    sender_jid: str
    sender_name: str | None
    text: str
    sent_at: datetime
    received_at: datetime
    quote_id: str | None
    quote_actor: str | None


_recent: OrderedDict[tuple[str, str], GroupMessage] = OrderedDict()
_recent_lock = threading.Lock()


def _provider_time(value: object) -> datetime | None:
    """``messageTimestamp`` do Baileys: número, texto de dígitos ou ``Long`` serializado."""
    if isinstance(value, Mapping) and isinstance(value.get("low"), int):
        high = value.get("high")
        value = (value["low"] & 0xFFFFFFFF) + ((high if isinstance(high, int) else 0) << 32)
    if isinstance(value, str) and value.isdigit():
        value = int(value)
    if isinstance(value, bool) or not isinstance(value, int | float):
        return None
    try:
        return datetime.fromtimestamp(int(value), UTC)
    except (OverflowError, OSError, ValueError):
        return None


def remember_group_message(data: Mapping[str, object]) -> None:
    """Chamado pelo adaptador do WhatsApp para cada mensagem de grupo aceita. Sem E/S."""
    chat_id, message_id, sender = data.get("chatId"), data.get("messageId"), data.get("senderId")
    if data.get("isGroup") is not True:
        return
    if not (isinstance(chat_id, str) and isinstance(message_id, str) and isinstance(sender, str)):
        return
    now = datetime.now(UTC)
    body, name = data.get("body"), data.get("senderName")
    quote, quote_actor = data.get("quotedMessageId"), data.get("quotedParticipant")
    message = GroupMessage(
        chat_id=chat_id,
        message_id=message_id,
        sender_jid=sender,
        sender_name=li._clean_name(name) if isinstance(name, str) else None,
        text=body if isinstance(body, str) else "",
        sent_at=_provider_time(data.get("timestamp")) or now,
        received_at=now,
        quote_id=li._quote_id(quote) if isinstance(quote, str) else None,
        quote_actor=li._quote_actor(quote_actor) if isinstance(quote_actor, str) else None,
    )
    with _recent_lock:
        _recent[(chat_id, message_id)] = message
        _recent.move_to_end((chat_id, message_id))
        while len(_recent) > RECENT_MESSAGES:
            _recent.popitem(last=False)


def recent_message(chat_id: str, message_id: str) -> GroupMessage | None:
    with _recent_lock:
        return _recent.get((chat_id, message_id))


_bot_messages: OrderedDict[tuple[str, str], None] = OrderedDict()


def remember_bot_message(chat_id: object, message_id: object) -> None:
    """Chamado pelo adaptador quando o próprio Hermes envia uma mensagem a um grupo. Sem E/S."""
    if not (isinstance(chat_id, str) and chat_id.endswith("@g.us") and isinstance(message_id, str)):
        return
    with _recent_lock:
        _bot_messages[(chat_id, message_id)] = None
        _bot_messages.move_to_end((chat_id, message_id))
        while len(_bot_messages) > RECENT_MESSAGES:
            _bot_messages.popitem(last=False)


def is_bot_message(chat_id: str, message_id: str) -> bool:
    with _recent_lock:
        return (chat_id, message_id) in _bot_messages


#: Mensagens que já viraram um registro neste processo: cada mensagem responde a uma cobrança só.
_registered: OrderedDict[tuple[str, str], None] = OrderedDict()


def _claim_registration(message: GroupMessage) -> bool:
    key = (message.chat_id, message.message_id)
    with _recent_lock:
        if key in _registered:
            return False
        _registered[key] = None
        while len(_registered) > RECENT_MESSAGES:
            _registered.popitem(last=False)
        return True


def _release_registration(message: GroupMessage) -> None:
    with _recent_lock:
        _registered.pop((message.chat_id, message.message_id), None)


def _person(jid: str) -> str:
    """A mesma identidade que o gateway usa para a sessão: número e LID da mesma pessoa são um só."""
    try:
        canonical = canonical_whatsapp_identifier(jid)
    except Exception:
        canonical = ""
    if canonical:
        return canonical
    user, _, domain = jid.partition("@")
    return f"{user.partition(':')[0]}@{domain}"


def other_messages_from(message: GroupMessage) -> list[GroupMessage]:
    """As outras mensagens lembradas da mesma pessoa nesta conversa, da mais recente para a mais antiga."""
    person = _person(message.sender_jid)
    with _recent_lock:
        candidates = list(_recent.values())
    return [
        other
        for other in reversed(candidates)
        if other.chat_id == message.chat_id
        and other.message_id != message.message_id
        and _person(other.sender_jid) == person
    ]


# ---------------------------------------------------------------- configuração


def config_path() -> str:
    return os.environ.get(CONFIG_ENV) or DEFAULT_CONFIG_PATH


def is_configured() -> bool:
    """Barato e sem ler segredo: a configuração do conector existe neste host."""
    return os.path.isfile(config_path())


def load_config() -> cc.ConnectorConfig:
    """Configuração e credenciais do conector. Desligada (``enabled=false``) ou ilegível: indisponível."""
    try:
        config = cc.load_connector_config(
            config_path(),
            credentials_dir=os.environ.get(CREDENTIALS_ENV) or DEFAULT_CREDENTIALS_DIR,
        )
    except lc.LicencasConfigError as error:
        raise GestorError("config", "A integração de Licenças não está configurada neste servidor.") from error
    if not config.enabled:
        raise GestorError("desligado", "A integração de Licenças está desligada.")
    return config


# ---------------------------------------------------------------- diário das cobranças enviadas


class Journal:
    """``cobrancas.json``: cobranças enviadas e recibos por confirmar. Um arquivo, trava e troca atômica."""

    def __init__(self, directory: Path) -> None:
        self._dir = directory
        self._path = directory / "cobrancas.json"

    @contextlib.contextmanager
    def _locked(self):
        self._dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        with open(self._dir / "cobrancas.lock", "a+", encoding="utf-8") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(lock, fcntl.LOCK_UN)

    def _read(self) -> dict[str, list[dict[str, Any]]]:
        try:
            data = json.loads(self._path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            data = {}
        except (OSError, ValueError) as error:
            raise GestorError("diario", "O diário local das cobranças está ilegível.") from error
        if not isinstance(data, dict):
            raise GestorError("diario", "O diário local das cobranças está ilegível.")
        return {
            "charges": [c for c in data.get("charges", []) if isinstance(c, dict)],
            "pending": [p for p in data.get("pending", []) if isinstance(p, dict)],
        }

    def _write(self, data: dict[str, list[dict[str, Any]]]) -> None:
        data["charges"] = data["charges"][-JOURNAL_KEEP:]
        fd, tmp = tempfile.mkstemp(dir=str(self._dir), prefix=".cobrancas.", suffix=".tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump({"version": 1, **data}, handle, ensure_ascii=False)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp, self._path)
        except BaseException:
            with contextlib.suppress(OSError):
                os.unlink(tmp)
            raise

    def _change(self, change: Callable[[dict[str, list[dict[str, Any]]]], T]) -> T:
        with self._locked():
            data = self._read()
            result = change(data)
            self._write(data)
            return result

    def snapshot(self) -> dict[str, list[dict[str, Any]]]:
        with self._locked():
            return self._read()

    def usable(self) -> bool:
        """Dá para ler e regravar agora? Sem isso um recibo não teria onde esperar o Portal."""
        try:
            self._change(lambda data: None)
        except (GestorError, OSError):
            return False
        return True

    def add_pending(self, entry: dict[str, Any]) -> None:
        self._change(lambda data: data["pending"].append(entry))

    def settle(self, attempt_id: str, charge: dict[str, Any] | None) -> None:
        """Tira o recibo pendente; ``charge`` (se houver) entra como cobrança enviada, uma vez por tentativa."""

        def change(data: dict[str, list[dict[str, Any]]]) -> None:
            data["pending"] = [p for p in data["pending"] if p.get("attempt_id") != attempt_id]
            known = any(c.get("attempt_id") == attempt_id for c in data["charges"])
            if charge is not None and not known:
                data["charges"].append({**charge, "attempt_id": attempt_id})

        self._change(change)

    def mark_answered(self, token: str, at: str) -> None:
        def change(data: dict[str, list[dict[str, Any]]]) -> None:
            for charge in data["charges"]:
                if charge.get("token") == token and not charge.get("answered_at"):
                    charge["answered_at"] = at

        self._change(change)


def default_journal_dir(config: cc.ConnectorConfig) -> Path:
    """Um diário por grupo e por conta: trocar um dos dois não expõe nem reaproveita o diário anterior."""
    from hermes_constants import get_hermes_home

    scope = json.dumps(["licencas-gestor.v1", config.client.group_jid, config.client.account_binding_hash])
    return get_hermes_home() / "licencas-gestor" / hashlib.sha256(scope.encode("utf-8")).hexdigest()[:24]


# ---------------------------------------------------------------- transporte comum da bridge


async def bridge_health(bridge_url: str) -> Mapping[str, object] | None:
    """``/health`` da bridge mais ``/inbound-policy`` (modo e grupos admitidos), quando a rota existe."""
    try:
        async with httpx.AsyncClient(trust_env=False, timeout=HEALTH_TIMEOUT_S) as http:
            reply = await http.get(f"{bridge_url}/health")
            data = reply.json() if reply.status_code == 200 else None
            if not isinstance(data, Mapping):
                return None
            policy_reply = await http.get(f"{bridge_url}/inbound-policy")
            policy = policy_reply.json() if policy_reply.status_code == 200 else None
    except (httpx.HTTPError, ValueError):
        return None
    return {**data, **policy} if isinstance(policy, Mapping) else data


async def bridge_send(bridge_url: str, chat_id: str, text: str) -> tuple[str, ...] | None:
    """Um ``POST /send`` comum, sem repetição. ``None`` = não se sabe se a mensagem saiu."""
    try:
        async with httpx.AsyncClient(trust_env=False, timeout=SEND_TIMEOUT_S) as http:
            reply = await http.post(f"{bridge_url}/send", json={"chatId": chat_id, "message": text})
        data = reply.json() if reply.status_code == 200 else None
    except (httpx.HTTPError, ValueError):
        return None
    ids = data.get("messageIds") if isinstance(data, Mapping) and data.get("success") is True else None
    if not isinstance(ids, list) or not ids or len(set(ids)) != len(ids):
        return None
    if not all(isinstance(i, str) and lc._RECEIPT_MESSAGE_ID.fullmatch(i) for i in ids):
        return None
    return tuple(ids)


# ---------------------------------------------------------------- o gateway ouve este grupo?

_READ_CONFIG: Final = object()


def _as_set(value: object) -> set[str]:
    if isinstance(value, str):
        return {part.strip() for part in value.split(",") if part.strip()}
    if isinstance(value, list | tuple | set):
        return {str(part).strip() for part in value if str(part).strip()}
    return set()


def _truthy(value: object) -> bool:
    return value.strip().lower() in {"true", "1", "yes", "on"} if isinstance(value, str) else bool(value)


def gateway_ready(group_jid: str, *, config: object = _READ_CONFIG) -> str | None:
    """Motivo pelo qual o gateway não trataria as respostas deste grupo; ``None`` = pronto.

    Cobrar sem que o agente ouça a resposta deixaria a cobrança sem saída. Lê a seção
    ``whatsapp:`` do ``config.yaml`` (e os mesmos espelhos de ambiente que o adaptador lê).
    """
    from gateway.channel_scope import resolve_channel_toolsets

    if config is _READ_CONFIG:
        from hermes_cli.config import read_raw_config

        config = read_raw_config()
    toolsets = resolve_channel_toolsets(config, "whatsapp", "group", group_jid)
    if not toolsets or "licencas" not in toolsets:
        return "gateway_sem_ferramentas_de_licencas"
    section = config.get("whatsapp") if isinstance(config, Mapping) else None
    whatsapp: Mapping[str, object] = section if isinstance(section, Mapping) else {}
    policy = str(whatsapp.get("group_policy") or os.getenv("WHATSAPP_GROUP_POLICY", "open")).strip().lower()
    if policy == "disabled" or (policy == "allowlist" and group_jid not in _as_set(whatsapp.get("group_allow_from"))):
        return "gateway_nao_atende_o_grupo"
    mention = whatsapp.get("require_mention")
    if mention is None:
        mention = os.getenv("WHATSAPP_REQUIRE_MENTION", "false")
    free = whatsapp.get("free_response_chats")
    if free is None:
        free = os.getenv("WHATSAPP_FREE_RESPONSE_CHATS", "")
    if _truthy(mention) and group_jid not in _as_set(free):
        # Só mensagens que citam ou mencionam o Hermes chegariam: a resposta à pergunta dele se perderia.
        return "gateway_exige_mencao"
    per_user = config.get("group_sessions_per_user", True) if isinstance(config, Mapping) else True
    if not _truthy(per_user):
        # Com uma sessão única do grupo as ferramentas de Licenças se recusam a registrar.
        return "gateway_sessao_compartilhada"
    return None


# ---------------------------------------------------------------- o gestor


def _micros(moment: datetime) -> str:
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _seconds(moment: datetime) -> str:
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _local_day(stamp: str) -> str:
    return datetime.fromisoformat(stamp).astimezone(_ZONE).strftime("%d/%m/%Y")


def _note(event: str, **fields: object) -> None:
    logger.info("licencas_gestor %s %s", event, " ".join(f"{k}={v}" for k, v in fields.items()))


class Gestor:
    """Uma instância por operação. Dependências injetáveis só para os testes."""

    def __init__(
        self,
        config: cc.ConnectorConfig,
        *,
        journal: Journal | None = None,
        portal: Callable[[], Any] | None = None,
        bridge: Callable[[], Any] | None = None,
        send: Callable[[str, str, str], Awaitable[tuple[str, ...] | None]] = bridge_send,
        health: Callable[[str], Awaitable[Mapping[str, object] | None]] = bridge_health,
        gateway_ready: Callable[[str], str | None] = gateway_ready,
        now: Callable[[], datetime] = lambda: datetime.now(UTC),
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self._config = config
        self._group = config.client.group_jid
        self._journal = journal or Journal(default_journal_dir(config))
        self._portal = portal or (lambda: lc.LicencasClient(config.client))
        self._bridge = bridge or (lambda: lb.DurableBridge(config))
        self._send = send
        self._health = health
        self._gateway_ready = gateway_ready
        self._now = now
        self._sleep = sleep

    @property
    def group_jid(self) -> str:
        return self._group

    @contextlib.asynccontextmanager
    async def _open(self) -> AsyncIterator[tuple[Any, Any]]:
        portal, bridge = self._portal(), self._bridge()
        try:
            yield portal, bridge
        finally:
            for resource in (portal, bridge):
                with contextlib.suppress(Exception):
                    await resource.aclose()

    async def _repeat(self, call: Callable[[], Awaitable[T]]) -> T:
        """``busy`` repete até 3x; ``replay_unconfirmed`` repete 1x. O resto sobe."""
        busy, replayed = 0, False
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

    def _worker(self) -> lc.WorkerContext:
        return lc.WorkerContext(observed_at=_micros(self._now()))

    # ------------------------------------------------------------ quem falou e o que foi dito

    def _envelope_id(self, message: GroupMessage) -> str:
        """Estável por mensagem: repetir a operação reusa a mesma captura no Portal."""
        material = ["hermes-gestor.v1", self._config.client.account_binding_hash, self._group, message.message_id]
        return hashlib.sha256(json.dumps(material).encode("utf-8")).hexdigest()

    async def _actor(self, bridge: Any, message: GroupMessage) -> lc.ActorContext:
        """Contexto de ator com participação atestada AGORA pela bridge (o Portal exige atestado fresco)."""
        if message.chat_id != self._group:
            raise GestorError("fora_do_grupo", "Esta conversa não é o grupo de Alvarás/Licenças.")
        verdict = await bridge.membership(message.sender_jid)
        if verdict.kind is lb.MembershipKind.NOT_MEMBER:
            raise GestorError("nao_participante", "Quem enviou a mensagem não é participante atual do grupo.")
        if verdict.kind is not lb.MembershipKind.MEMBER or verdict.attestation is None:
            _note("membership_unavailable", reason=verdict.reason)
            raise GestorError("participacao_indisponivel", "Não consegui confirmar agora quem participa do grupo.")
        return lc.ActorContext(
            actor_jid=message.sender_jid,
            actor_display_name=message.sender_name,
            wa_message_id=message.message_id,
            envelope_id=self._envelope_id(message),
            message_timestamp=_seconds(message.sent_at),
            observed_at=_micros(self._now()),
            membership=verdict.attestation,
            phone=li.LicencasInbound._phone(message.sender_jid, verdict.attestation.checked_at),
        )

    async def _ingest(self, portal: Any, bridge: Any, message: GroupMessage) -> lc.IngestReceipt:
        text, cut = rp.fit_text(message.text)
        envelope = lc.InboundEnvelope(
            received_at=_micros(message.received_at),
            text=text,
            text_truncated=cut,
            quote_message_id=message.quote_id,
            quote_actor_jid=message.quote_actor,
            attachment_metadata=None,
        )

        async def call() -> lc.IngestReceipt:
            return await portal.ingest_envelope(await self._actor(bridge, message), envelope)

        return await self._repeat(call)

    async def _close(self, portal: Any, bridge: Any, message: GroupMessage, reason: lc.ClarificationReason) -> None:
        """Fecha a captura que não virou atualização. Melhor esforço: a falha aqui não muda a resposta."""
        try:
            await portal.record_reply(await self._actor(bridge, message), lc.NeedsClarification(reason))
        except (lc.LicencasError, GestorError) as error:
            _note("close_failed", code=getattr(error, "code", "error"))

    # ------------------------------------------------------------ registrar

    def _correlation(self, message: GroupMessage, codigo: str | None) -> lc.ReplyCorrelation:
        """A que cobrança esta mensagem responde. Só o transporte e o diário decidem; o Portal confere.

        * A mensagem aponta, sozinha, para no máximo um assunto: a cobrança que ela cita ou cujo código
          traz. Uma citação que o diário não conhece vai ao Portal como veio (pode ser uma cobrança
          anterior ao diário); se ele não a reconhecer, nada é gravado.
        * Citar a pergunta do próprio Hermes, ou não citar nada, é continuar a conversa: vale a
          cobrança que a MESMA pessoa citou por último nas últimas 24 h, se ainda sem resposta.
        * Não há palpite: sem assunto e sem conversa, só o código informado vale. Quem escolhe o
          código é o modelo, olhando ``licencas_cobrancas_abertas``; ele não pode contrariar o que a
          mensagem ou a conversa apontam, nem apontar para uma cobrança enviada depois da mensagem.
        """
        if codigo is not None and lc._PROMPT_TOKEN.fullmatch(codigo) is None:
            raise GestorError("codigo_invalido", "O código da cobrança não tem o formato esperado.")
        journal = self._journal.snapshot()
        charges = journal["charges"]
        awaiting = {entry.get("token") for entry in journal["pending"]}
        by_message = {mid: entry for entry in (*charges, *journal["pending"]) for mid in entry.get("message_ids", [])}
        answered = {charge.get("token") for charge in charges if charge.get("answered_at")}
        sent_at = {entry.get("token"): str(entry.get("sent_at") or entry.get("accepted_at") or "")
                   for entry in (*charges, *journal["pending"])}
        now = self._now()

        def subject(candidate: GroupMessage) -> lc.ReplyCorrelation | None:
            """Para onde a mensagem aponta sozinha; ``None`` = continuação da conversa."""
            current = candidate is message
            quote = candidate.quote_id
            codes = rp.extract_codes(candidate.text)
            code = codes[0] if len(codes) == 1 else None
            charge = by_message.get(quote) if quote is not None else None
            conflicting = len(codes) > 1 or (charge is not None and code not in (None, charge.get("token")))
            if conflicting:
                if current:
                    raise GestorError(
                        "mensagem_ambigua",
                        "A mensagem aponta para mais de uma cobrança (citação e códigos diferentes). Peça uma "
                        "resposta por cobrança.",
                    )
                return _AMBIGUOUS
            if charge is not None:
                return lc.ReplyCorrelation(quote_message_id=quote if current else None, token=charge.get("token"))
            if quote is not None and not is_bot_message(candidate.chat_id, quote):
                return lc.ReplyCorrelation(quote_message_id=quote, token=code)
            return lc.ReplyCorrelation(quote_message_id=None, token=code) if code is not None else None

        def same(a: lc.ReplyCorrelation, b: lc.ReplyCorrelation) -> bool:
            if a.token is not None and b.token is not None:
                return a.token == b.token
            return a.token is None and b.token is None and a.quote_message_id == b.quote_message_id

        others = other_messages_from(message)
        found = subject(message)
        if found is None:
            # A conversa desta pessoa: a última mensagem dela que apontou para algo decide. Se foi uma
            # cobrança já respondida, ou algo ambíguo, a conversa não aponta para nada (não se volta
            # a uma cobrança mais antiga).
            for earlier in others:
                age = now - earlier.received_at
                if earlier.received_at > message.received_at or age > CONVERSATION_MAX_AGE:
                    continue
                anchor = subject(earlier)
                if anchor is None:
                    continue
                unknown_quote = anchor.quote_message_id is not None and anchor.token is None
                if unknown_quote and age > UNKNOWN_QUOTE_MAX_AGE:
                    continue
                if anchor is not _AMBIGUOUS and anchor.token not in answered:
                    found = anchor
                break
        if codigo is not None:
            given = lc.ReplyCorrelation(quote_message_id=None, token=codigo)
            if found is not None and not same(found, given):
                raise GestorError(
                    "codigo_conflitante",
                    "A mensagem ou a conversa desta pessoa aponta para outra cobrança. Não informe código "
                    "nesse caso.",
                )
            # Quando a pessoa escreveu (carimbo do WhatsApp, em segundos), não quando a bridge entregou.
            wrote_at = min(message.received_at, message.sent_at + timedelta(seconds=5))
            if sent_at.get(codigo, "") > _micros(wrote_at):
                raise GestorError(
                    "codigo_conflitante",
                    "Essa cobrança foi enviada depois da mensagem da pessoa: ela não pode ser a resposta.",
                )
            found = found if found is not None else given
        if found is None:
            raise GestorError(
                "sem_referencia",
                "A mensagem não cita nenhuma cobrança e a pessoa não vinha respondendo a uma. Veja "
                "licencas_cobrancas_abertas: se uma única cobrança corresponde ao que a pessoa disse, informe "
                "o código dela; senão, peça para a pessoa responder citando a mensagem da cobrança.",
            )
        if found.token is not None and found.token in awaiting:
            raise GestorError(
                "cobranca_sem_recibo",
                "Essa cobrança acabou de ser enviada e o Portal ainda não confirmou o recebimento. Não "
                "registre agora; avise que você registra em alguns minutos e peça para a pessoa repetir.",
            )
        # Mensagens que chegam enquanto o agente está ocupado são juntadas à primeira e viram um turno
        # só, com o id da primeira. Se uma mensagem POSTERIOR aponta para outra cobrança, não dá para
        # saber qual o modelo está registrando: nenhuma é gravada. Não importa quanto tempo depois:
        # se ela já existe enquanto esta ainda é a mensagem do turno, pode estar nele. Uma nova
        # resposta, sozinha, passa: nada chegou depois dela.
        for other in others:
            if other.received_at <= message.received_at:
                continue
            theirs = subject(other)
            if theirs is not _AMBIGUOUS and (theirs is None or same(theirs, found)):
                continue
            raise GestorError(
                "respostas_em_sequencia",
                "A pessoa respondeu a mais de uma cobrança em seguida e não dá para saber qual resposta é de "
                "qual. Não registre nada agora: peça para ela responder uma cobrança por vez, citando a "
                "mensagem, e esperar a sua confirmação antes da seguinte.",
            )
        return found

    def _open_charges(self, charges: list[dict[str, Any]]) -> list[dict[str, Any]]:
        oldest = _micros(self._now() - OPEN_CHARGE_MAX_AGE)
        return [c for c in charges if not c.get("answered_at") and str(c.get("sent_at", "")) >= oldest]

    def _due_at(self, retorno_em_dias: object, data_retorno: object, wrote_at: datetime) -> str | None:
        """Instante da próxima cobrança: o dia pedido, na abertura da janela em Brasília.

        "Em N dias" conta do dia em que a pessoa escreveu; o dia resultante tem de ser futuro agora.
        """
        if retorno_em_dias is None and data_retorno is None:
            return None
        today = self._now().astimezone(_ZONE).date()
        said_on = min(wrote_at.astimezone(_ZONE).date(), today)
        if retorno_em_dias is not None and data_retorno is not None:
            raise GestorError("retorno_invalido", "Informe retorno_em_dias ou data_retorno, não os dois.")
        if retorno_em_dias is not None:
            if isinstance(retorno_em_dias, bool) or not isinstance(retorno_em_dias, int):
                raise GestorError("retorno_invalido", "retorno_em_dias deve ser um número inteiro de dias.")
            days = retorno_em_dias + (said_on - today).days
        else:
            try:
                days = (date.fromisoformat(data_retorno) - today).days  # type: ignore[arg-type]
            except (TypeError, ValueError):
                raise GestorError("retorno_invalido", "data_retorno deve ser uma data AAAA-MM-DD.") from None
        if not 1 <= days <= MAX_RETORNO_DIAS:
            raise GestorError(
                "retorno_invalido",
                f"A data de retorno deve ficar entre amanhã e {MAX_RETORNO_DIAS} dias (hoje é {today.isoformat()}).",
            )
        day = today + timedelta(days=days)
        hour, minute = rp.DEFAULT_CONTACT_TIME
        return datetime(day.year, day.month, day.day, hour, minute, tzinfo=_ZONE).isoformat()

    async def registrar(
        self,
        message: GroupMessage,
        *,
        resumo: object,
        retorno_em_dias: object = None,
        data_retorno: object = None,
        situacao: str | None = None,
        codigo: str | None = None,
    ) -> dict[str, object]:
        """Grava a resposta desta mensagem na cobrança correspondente. Uma vez por cobrança."""
        if not isinstance(resumo, str) or len(resumo.strip()) < MIN_RESUMO_CHARS:
            raise GestorError("resumo_invalido", "Informe um resumo do que a pessoa respondeu.")
        resumo = resumo.strip()
        if len(resumo) > rp.MAX_SUMMARY_CHARS:
            raise GestorError("resumo_invalido", f"O resumo passa de {rp.MAX_SUMMARY_CHARS} caracteres.")
        if situacao is not None and situacao not in SITUACOES:
            raise GestorError("situacao_invalida", "Situação fora da lista: " + ", ".join(SITUACOES) + ".")
        due_at = self._due_at(retorno_em_dias, data_retorno, message.sent_at)
        correlation = self._correlation(message, codigo)
        if not _claim_registration(message):
            raise GestorError(
                "mensagem_ja_registrada",
                "Esta mensagem já foi registrada. Cada mensagem registra uma cobrança: para outra cobrança, "
                "peça à pessoa uma resposta citando essa cobrança.",
            )
        try:
            return await self._record(message, correlation, resumo, situacao, due_at)
        except BaseException:
            _release_registration(message)
            raise

    async def _record(
        self,
        message: GroupMessage,
        correlation: lc.ReplyCorrelation,
        resumo: str,
        situacao: str | None,
        due_at: str | None,
    ) -> dict[str, object]:
        disposition = lc.ApplyReply(
            correlation=correlation,
            patch=lc.ReplyPatch(
                operational_status=SITUACOES[situacao] if situacao is not None else lc.UNSET,
                blocker_summary=resumo,
                next_contact=lc.NextContactSchedule(due_at=due_at, timezone=rp.TIMEZONE)
                if due_at is not None
                else lc.UNSET,
            ),
        )
        async with self._open() as (portal, bridge):
            try:
                await self._ingest(portal, bridge, message)

                async def apply() -> object:
                    return await portal.record_reply(await self._actor(bridge, message), disposition)

                receipt = await self._repeat(apply)
            except lc.LicencasRejectedError as error:
                if error.status == 409 and error.code in li._STALE and correlation.token is not None:
                    # Respondida ou alterada por fora: deixa de atrair respostas por aqui.
                    with contextlib.suppress(GestorError, OSError):
                        self._journal.mark_answered(correlation.token, "portal_stale")
                raise await self._refused(portal, bridge, message, error) from None
            except lc.LicencasOutcomeUnknownError as error:
                # O pedido pode ter chegado e sido gravado: dizer "nada foi gravado" seria palpite.
                _note("registrar_unknown", code=error.code)
                raise GestorError(
                    "resultado_incerto",
                    "O Portal não confirmou se gravou a resposta. Peça para conferirem no Portal antes de "
                    "tentar de novo.",
                ) from None
            except lc.LicencasError as error:
                _note("registrar_failed", code=error.code)
                raise GestorError("portal_indisponivel", "O Portal não respondeu. Nada foi gravado.") from None
        if not isinstance(receipt, lc.AppliedReceipt):
            raise GestorError("portal_resposta", "O Portal devolveu uma resposta inesperada.")
        if correlation.token is not None:
            with contextlib.suppress(GestorError, OSError):
                self._journal.mark_answered(correlation.token, _micros(self._now()))
        scheduled = receipt.current_next_contact
        _note("registrado", outcome=receipt.outcome.value, agenda=receipt.agenda_effect.value)
        return {
            "registrado": True,
            "ja_estava_registrado": receipt.outcome is lc.ApplyOutcome.ALREADY_APPLIED,
            "proxima_cobranca": _local_day(scheduled.due_at) if scheduled is not None else None,
        }

    async def _refused(
        self, portal: Any, bridge: Any, message: GroupMessage, error: lc.LicencasRejectedError
    ) -> GestorError:
        status, code = error.status, error.code
        _note("registrar_refused", status=status, code=code)
        reasons = lc.ClarificationReason
        if status in li._AUTH_STATUSES:
            return GestorError("portal_indisponivel", "O Portal recusou a autorização. Nada foi gravado.")
        if status == 409 and code in li._INGEST_CONFLICTS:
            return GestorError(
                "mensagem_ja_usada",
                "Esta mensagem já foi tratada antes. Peça para a pessoa responder de novo, citando a cobrança.",
            )
        if status == 409 and code in li._STALE:
            await self._close(portal, bridge, message, reasons.CORRELATION_STALE)
            return GestorError(
                "cobranca_ja_respondida",
                "Essa cobrança já teve resposta registrada ou o acompanhamento mudou depois dela. "
                "Atualização nova só pelo Portal ou na próxima cobrança.",
            )
        if status == 400 and code == "invalid_correlation":
            await self._close(portal, bridge, message, reasons.CORRELATION_INVALID)
            return GestorError("cobranca_nao_identificada", "O Portal não reconheceu a cobrança respondida.")
        if status == 400 and code in li._PATCH_REFUSALS:
            await self._close(portal, bridge, message, reasons.PATCH_REJECTED)
            return GestorError("dados_recusados", f"O Portal recusou os dados informados ({code}).")
        return GestorError("portal_recusou", f"O Portal recusou o registro ({code}). Nada foi gravado.")

    # ------------------------------------------------------------ consultar

    async def consultar(self, message: GroupMessage) -> dict[str, object]:
        """Resumo da fila do Portal, pedido por um participante do grupo."""
        async with self._open() as (portal, bridge):
            try:
                ingest = await self._ingest(portal, bridge, message)
                items: list[lc.FollowupItem] = []
                cursor: str | None = None
                more = False
                for page_number in range(QUERY_MAX_PAGES):

                    async def page(after: str | None = cursor) -> lc.FollowupPage:
                        return await portal.query_followups(
                            await self._actor(bridge, message),
                            lc.FollowupFilter(),
                            limit=QUERY_PAGE_SIZE,
                            cursor=after,
                        )

                    result = await self._repeat(page)
                    items.extend(result.items)
                    cursor = result.next_cursor
                    if cursor is None:
                        break
                    more = page_number == QUERY_MAX_PAGES - 1
                text = msg.render_summary(items, more_pages=more)
            except (lc.LicencasError, msg.MessageError) as error:
                _note("consultar_failed", code=getattr(error, "code", "render"))
                raise GestorError("portal_indisponivel", "Não consegui consultar o Portal agora.") from None
            if ingest.processing_state is lc.ProcessingState.CAPTURED:
                await self._close(portal, bridge, message, lc.ClarificationReason.UNRECOGNIZED_COMMAND)
        return {"resumo": text}

    # ------------------------------------------------------------ cobranças enviadas

    def cobrancas_abertas(self) -> list[dict[str, object]]:
        """Cobranças enviadas que ainda não tiveram resposta registrada por aqui."""
        return [
            {
                "codigo": charge.get("token"),
                "enviada_em": _local_day(str(charge.get("sent_at"))),
                "texto": str(charge.get("text", "")),
            }
            for charge in self._open_charges(self._journal.snapshot()["charges"])
        ]

    # ------------------------------------------------------------ cobrar

    async def cobrar(self) -> dict[str, object]:
        """Envia as cobranças liberadas pelo Portal. Nunca reenvia: envio incerto fica incerto."""
        outcome: dict[str, object] = {"enviadas": 0, "incertas": 0}
        if not self._journal.usable():
            _note("cobrar_blocked", reason="diario_indisponivel")
            return {**outcome, "estado": "diario_indisponivel"}
        async with self._open() as (portal, bridge):
            await self._reconcile(portal, outcome)
            if not msg.delivery_window_open(self._now()):
                return {**outcome, "estado": "janela_fechada"}
            blocked = await self._blocked(bridge)
            if blocked is not None:
                _note("cobrar_blocked", reason=blocked)
                return {**outcome, "estado": blocked}
            for _ in range(MAX_CHARGES_PER_RUN):
                try:
                    claimed = await self._repeat(
                        lambda: portal.claim_due(self._worker(), limit=1, lease_seconds=LEASE_SECONDS)
                    )
                except lc.LicencasError as error:
                    _note("claim_failed", code=error.code)
                    return {**outcome, "estado": "portal_indisponivel"}
                if not claimed.claims:
                    estado = "janela_fechada" if claimed.next_window_at is not None else "sem_cobranca"
                    return {**outcome, "estado": estado}
                if not await self._charge(portal, bridge, claimed.claims[0], outcome):
                    return {**outcome, "estado": "interrompido"}
        return {**outcome, "estado": "limite_da_rodada"}

    async def _blocked(self, bridge: Any) -> str | None:
        """Motivo para não liberar cobrança agora: liberar sem conseguir enviar deixa a cobrança incerta."""
        if licencas_followup.blocks_outbound(self._group):
            # O grupo ainda está sob a guarda do conector: o agente não ouviria as respostas.
            return "grupo_sob_guarda"
        not_ready = self._gateway_ready(self._group)
        if not_ready is not None:
            return not_ready
        health = await self._health(self._config.bridge_url)
        if health is None or health.get("status") != "connected":
            return "bridge_desconectada"
        durable = health.get("durable")
        if isinstance(durable, Mapping) and durable.get("enabled") is True:
            # Com o transporte durável ligado a bridge recusa o envio comum para o grupo.
            return "durable_ligado"
        groups = health.get("allowedGroupChats")
        if health.get("mode") != "bot" or not isinstance(groups, list) or self._group not in groups:
            # Fora do modo bot, ou sem o grupo liberado, a bridge descarta as respostas dos participantes.
            return "bridge_nao_ouve_o_grupo"
        poll_age = health.get("messagesPollAgeMs")
        polling = isinstance(poll_age, int | float) and not isinstance(poll_age, bool)
        if not polling or not 0 <= poll_age <= GATEWAY_POLL_MAX_AGE_MS:
            # Ninguém está buscando as mensagens na bridge (gateway parado ou WhatsApp desligado nele).
            return "gateway_nao_esta_ouvindo"
        if await bridge.participants() is None:
            # A conta logada na bridge não enxerga o grupo configurado.
            return "grupo_inacessivel"
        return None

    async def _owner_membership(self, bridge: Any, owner_jid: str | None) -> lc.OwnerMembership | None:
        if owner_jid is None:
            return None
        participants = await bridge.participants()
        if participants is None:
            return None
        verdict = participants.verdict(owner_jid, now=self._now().timestamp())
        if verdict.kind is lb.MembershipKind.MEMBER:
            return lc.OwnerMembership(owner_jid, True, participants.checked_at)
        if verdict.kind is lb.MembershipKind.NOT_MEMBER:
            return lc.OwnerMembership(owner_jid, False, participants.checked_at)
        return None

    async def _charge(self, portal: Any, bridge: Any, claim: lc.Claim, outcome: dict[str, object]) -> bool:
        """Uma cobrança, do preparo ao recibo. ``False`` interrompe a rodada."""
        attempt = lc.AttemptRef(claim.job_id, claim.attempt_id, claim.fence)
        membership = await self._owner_membership(bridge, claim.owner_jid)
        try:
            intent = await self._repeat(lambda: portal.prepare_intent(self._worker(), attempt, membership))
        except lc.LicencasError as error:
            # Sem intent nada foi prometido: a lease vence sozinha e a cobrança volta a ser liberada.
            _note("prepare_failed", code=error.code)
            return False
        late = self._now() >= datetime.fromisoformat(intent.send_before) - SEND_MARGIN
        unfit = (
            late
            or not msg.delivery_window_open(self._now())
            or len(intent.text) > msg.MAX_OUTBOUND_CHARS
            or intent.correlation_token not in intent.text
            or intent.group_jid != self._group
        )
        if unfit:
            _note("send_refused", late=late)
            await self._settle_unknown(portal, attempt, lc.DeliveryUnknownReason.SEND_DEADLINE_EXCEEDED, outcome)
            return False
        message_ids = await self._send(self._config.bridge_url, self._group, intent.text)
        if message_ids is None:
            _note("send_unknown")
            await self._settle_unknown(portal, attempt, lc.DeliveryUnknownReason.TRANSPORT_ERROR, outcome)
            return False
        accepted_at = _micros(self._now())
        pending = {
            "job_id": claim.job_id,
            "attempt_id": claim.attempt_id,
            "fence": claim.fence,
            "intent_hash": intent.intent_hash,
            "message_ids": list(message_ids),
            "accepted_at": accepted_at,
            "token": intent.correlation_token,
            "text": intent.text,
        }
        try:
            self._journal.add_pending(pending)
        except (GestorError, OSError):
            _note("journal_failed")  # a mensagem saiu; segue para confirmar agora mesmo
        outcome["enviadas"] = int(outcome["enviadas"]) + 1  # type: ignore[call-overload]
        return await self._confirm(portal, pending)

    async def _confirm(self, portal: Any, pending: Mapping[str, Any]) -> bool:
        """Leva ao Portal o recibo de uma mensagem que saiu. Falhou: fica pendente para a próxima rodada."""
        attempt = lc.AttemptRef(pending["job_id"], pending["attempt_id"], pending["fence"])
        receipt = lc.ConfirmedReceipt(
            message_ids=tuple(pending["message_ids"]),
            accepted_at=pending["accepted_at"],
            intent_hash=pending["intent_hash"],
        )
        try:
            await self._repeat(lambda: portal.confirm_receipt(self._worker(), attempt, receipt))
        except lc.LicencasRejectedError as error:
            _note("confirm_refused", status=error.status, code=error.code)
            if error.status == 404 or (error.status == 409 and error.code in _CONFIRM_TERMINAL):
                # Tentativa superada ou cobrança inexistente: este recibo nunca será aceito, e uma
                # resposta a esta mensagem não teria onde ser gravada.
                self._settle(pending, sent=True, usable=False)
            # O resto (autorização, epoch) pode ser corrigido: o recibo espera a próxima rodada.
            return False
        except lc.LicencasError as error:
            _note("confirm_pending", code=error.code)
            return False
        self._settle(pending, sent=True)
        return True

    def _settle(self, pending: Mapping[str, Any], *, sent: bool, usable: bool = True) -> None:
        charge = None
        if sent:
            charge = {
                "token": pending["token"],
                "message_ids": list(pending["message_ids"]),
                "text": pending["text"],
                "sent_at": pending["accepted_at"],
                # ``answered_at`` preenchido tira a cobrança das abertas e das âncoras de conversa.
                "answered_at": None if usable else "recibo_recusado",
            }
        with contextlib.suppress(GestorError, OSError):
            self._journal.settle(pending["attempt_id"], charge)

    async def _settle_unknown(
        self, portal: Any, attempt: lc.AttemptRef, reason: lc.DeliveryUnknownReason, outcome: dict[str, object]
    ) -> None:
        outcome["incertas"] = int(outcome["incertas"]) + 1  # type: ignore[call-overload]
        try:
            await self._repeat(
                lambda: portal.confirm_receipt(self._worker(), attempt, lc.DeliveryUnknownReceipt(reason))
            )
        except lc.LicencasError as error:
            # O Portal marca a incerteza sozinho quando a lease do intent vencer.
            _note("unknown_not_recorded", code=error.code)

    async def _reconcile(self, portal: Any, outcome: dict[str, object]) -> None:
        """Recibos de mensagens que saíram e ainda não chegaram ao Portal."""
        try:
            pending = self._journal.snapshot()["pending"]
        except GestorError:
            return
        oldest = _micros(self._now() - PENDING_MAX_AGE)
        for entry in pending:
            try:
                if str(entry["accepted_at"]) < oldest:
                    _note("pending_given_up", attempt=entry["attempt_id"])
                    self._settle(entry, sent=True, usable=False)
                    continue
                await self._confirm(portal, entry)
            except (KeyError, TypeError, ValueError):
                _note("pending_malformed")


# ---------------------------------------------------------------- linha de comando (timer)


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if args != ["cobrar"]:
        print("uso: python -m gateway.licencas_gestor cobrar", file=sys.stderr)
        return 64
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")
    try:
        result = asyncio.run(Gestor(load_config()).cobrar())
    except GestorError as error:
        print(json.dumps({"estado": "indisponivel", "codigo": error.code}))
        return 0 if error.code == "desligado" else 3
    print(json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
