"""Diário técnico durável do conector de Licenças (unidade U4 do isolamento).

Requisito -> spec (docs/plans/licencas-connector-journal-bdd.md; DELTA-ISOLAMENTO-2026-11-28 U4,
A2-CONSUMER-COMPLEMENTO §9 B7.1-B7.3 e §10 ``LicencasJournal``):

* Raiz é um ``Path`` injetado (``state_dir`` próprio, U2/U10); nunca ``HERMES_HOME`` nem perfil.
* ``tombstones/<envelope_id>.json`` e ``attempts/<attempt_id>.json``; só estado técnico: nenhum
  texto, token, JID, telefone, nome ou destino.
* Diretórios ``0700`` e arquivos ``0600`` do UID atual; symlink, dono divergente, traversal, link
  físico e arquivo não regular são recusados sem seguir o link antes de validar.
* Escrita atômica: temporário no mesmo diretório, ``fsync`` do arquivo, ``rename``, ``fsync`` do
  diretório. Remoção só é sucesso depois do ``fsync`` do diretório.
* Arquivo inválido nunca vira "ausente", lista vazia nem sucesso: levanta ``JournalError``.
* Regravação idêntica é idempotente; conteúdo diferente falha fechado (``JournalConflictError``) e
  preserva o que já está em disco. ``needs_reconcile`` nunca volta a ``pending`` por ``record_attempt``.
* Retenção de 45 dias só para tombstone; tentativa nunca expira por idade.
* Mutações de um diretório são serializadas por ``flock`` não bloqueante (``busy`` se ocupado).
  Isso NÃO é eleição de instância única nem processo global: U9/U10 decidem isso.

Este módulo não abre rede, não lê ambiente, não importa perfil, modelo, ferramentas nem ``dotenv``.
Importar não faz E/S. Não há delivery, parser, entrada nem ciclo aqui (U5-U9): ``record_attempt``
persiste antes do envio e ``clear_attempt`` só é chamado pelo futuro delivery depois da confirmação
ou recusa; ``pending``/``needs_reconcile`` nunca causam reenvio por si.
"""

from __future__ import annotations

import contextlib
import enum
import errno
import fcntl
import json
import logging
import os
import re
import stat
import uuid
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Final, Literal, NoReturn

from gateway import licencas_client as lc

logger = logging.getLogger(__name__)

TOMBSTONE_SCHEMA: Final = "hermes.licencas.tombstone.v1"
ATTEMPT_SCHEMA: Final = "hermes.licencas.delivery-attempt.v1"
TOMBSTONE_RETENTION: Final = timedelta(days=45)
MAX_ENTRY_BYTES: Final = 4096

_TOMBSTONES: Final = "tombstones"
_ATTEMPTS: Final = "attempts"
_TOMBSTONE_KEYS: Final = ("schema", "envelope_id", "reason", "recorded_at", "delivery_count")
_ATTEMPT_KEYS: Final = (
    "schema",
    "job_id",
    "attempt_id",
    "fence",
    "intent_hash",
    "send_before",
    "prepared_at",
    "state",
)
_STATES: Final = ("pending", "needs_reconcile")
_TEMP_NAME = re.compile(r"\.tmp-[0-9a-f]{2,64}")
_DIR_FLAGS: Final = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
_UTC_FORMAT: Final = "%Y-%m-%dT%H:%M:%S.%fZ"

ERROR_REASONS: Final = frozenset({
    "platform_unsupported",
    "root_invalid",
    "root_missing",
    "root_untrusted",
    "subdir_untrusted",
    "entry_untrusted",
    "entry_unexpected",
    "entry_unreadable",
    "entry_too_large",
    "entry_invalid",
    "invalid_argument",
    "write_failed",
    "conflict",
    "not_found",
    "busy",
})


class JournalError(Exception):
    """Diário recusado ou falho. ``reason`` é código fixo; ``field`` nomeia o campo técnico.

    A mensagem só tem esses dois: nunca conteúdo, caminho, identificador nem causa.
    """

    def __init__(self, reason: str, field_name: str) -> None:
        if reason not in ERROR_REASONS:
            raise ValueError("unknown_reason")
        super().__init__(f"licencas journal reason={reason} field={field_name}")
        self.reason = reason
        self.field = field_name


class JournalConflictError(JournalError):
    """Já existe registro diferente para a mesma chave; o registro em disco foi preservado."""

    def __init__(self, field_name: str) -> None:
        super().__init__("conflict", field_name)


def _fail(reason: str, field_name: str) -> NoReturn:
    raise JournalError(reason, field_name) from None


def _bad_argument(path: str) -> NoReturn:
    _fail("invalid_argument", path)


def _bad_entry(path: str) -> NoReturn:
    _fail("entry_invalid", path)


class TombstoneReason(enum.Enum):
    ENVELOPE_MALFORMED = "envelope_malformed"
    ENVELOPE_INTEGRITY = "envelope_integrity"
    INVALID_ACTOR_JID = "invalid_actor_jid"
    INVALID_MESSAGE_ID = "invalid_message_id"
    ACTOR_NOT_MEMBER = "actor_not_member"
    INGEST_CONFLICT = "ingest_conflict"
    PAYLOAD_TOO_LARGE = "payload_too_large"


@dataclass(frozen=True, slots=True)
class DeliveryAttempt:
    job_id: str
    attempt_id: str
    fence: int
    intent_hash: str
    send_before: str
    prepared_at: str
    state: Literal["pending", "needs_reconcile"]


@dataclass(frozen=True, slots=True)
class _Tombstone:
    envelope_id: str
    reason: TombstoneReason
    recorded_at: str
    delivery_count: int


@dataclass(frozen=True, slots=True)
class _Syscalls:
    """Ponto único das syscalls de escrita; os testes injetam falha real de ``fsync``/``rename``."""

    fsync: Callable[[int], None]
    write: Callable[[int, memoryview], int]
    rename: Callable[..., None]
    unlink: Callable[..., None]


_SYSCALLS = _Syscalls(fsync=os.fsync, write=os.write, rename=os.rename, unlink=os.unlink)


def _euid() -> int:
    return os.geteuid()


# ---------------------------------------------------------------- validação (reusa a gramática do cliente)


def _tombstone_record(
    envelope_id: object,
    reason: object,
    delivery_count: object,
    recorded_at: object,
    fail: lc._Fail,
) -> _Tombstone:
    return _Tombstone(
        envelope_id=lc._text(envelope_id, "envelope_id", fail, lc._HEX64),
        reason=lc._member(reason, "reason", fail, TombstoneReason),
        recorded_at=lc._instant(recorded_at, "recorded_at", fail, lc._UTC_MICROS),
        delivery_count=lc._integer(delivery_count, "delivery_count", fail, 1, lc.MAX_SAFE_INTEGER),
    )


def _attempt_fields(
    job_id: object,
    attempt_id: object,
    fence: object,
    intent_hash: object,
    send_before: object,
    prepared_at: object,
    state: object,
    fail: lc._Fail,
) -> DeliveryAttempt:
    if type(state) is not str or state not in _STATES:
        fail("state")
    return DeliveryAttempt(
        job_id=lc._text(job_id, "job_id", fail, lc._UUID),
        attempt_id=lc._text(attempt_id, "attempt_id", fail, lc._UUID),
        fence=lc._integer(fence, "fence", fail, 1, lc.MAX_SAFE_INTEGER),
        intent_hash=lc._text(intent_hash, "intent_hash", fail, lc._HEX64),
        send_before=lc._instant(send_before, "send_before", fail, lc._UTC_MICROS),
        prepared_at=lc._instant(prepared_at, "prepared_at", fail, lc._UTC_MICROS),
        state="pending" if state == "pending" else "needs_reconcile",
    )


def _attempt_record(value: object, fail: lc._Fail) -> DeliveryAttempt:
    if not isinstance(value, DeliveryAttempt):
        fail("attempt")
    return _attempt_fields(
        value.job_id,
        value.attempt_id,
        value.fence,
        value.intent_hash,
        value.send_before,
        value.prepared_at,
        value.state,
        fail,
    )


def _parse_json(raw: bytes) -> object:
    try:
        return lc._strict_loads(raw)
    except lc._Malformed:
        _bad_entry("json")


def _parse_tombstone(raw: bytes, expected_id: str) -> _Tombstone:
    body = lc._fields(_parse_json(raw), "tombstone", _bad_entry, _TOMBSTONE_KEYS)
    if body["schema"] != TOMBSTONE_SCHEMA:
        _bad_entry("tombstone.schema")
    reason = lc._parse_enum(body["reason"], "tombstone.reason", _bad_entry, TombstoneReason)
    record = _tombstone_record(
        body["envelope_id"], reason, body["delivery_count"], body["recorded_at"], _bad_entry
    )
    if record.envelope_id != expected_id:
        _bad_entry("tombstone.envelope_id")
    return record


def _parse_attempt(raw: bytes, expected_id: str) -> DeliveryAttempt:
    body = lc._fields(_parse_json(raw), "attempt", _bad_entry, _ATTEMPT_KEYS)
    if body["schema"] != ATTEMPT_SCHEMA:
        _bad_entry("attempt.schema")
    record = _attempt_fields(
        body["job_id"],
        body["attempt_id"],
        body["fence"],
        body["intent_hash"],
        body["send_before"],
        body["prepared_at"],
        body["state"],
        _bad_entry,
    )
    if record.attempt_id != expected_id:
        _bad_entry("attempt.attempt_id")
    return record


def _tombstone_bytes(record: _Tombstone) -> bytes:
    document = {
        "schema": TOMBSTONE_SCHEMA,
        "envelope_id": record.envelope_id,
        "reason": record.reason.value,
        "recorded_at": record.recorded_at,
        "delivery_count": record.delivery_count,
    }
    return _encode(document)


def _attempt_bytes(record: DeliveryAttempt) -> bytes:
    document = {
        "schema": ATTEMPT_SCHEMA,
        "job_id": record.job_id,
        "attempt_id": record.attempt_id,
        "fence": record.fence,
        "intent_hash": record.intent_hash,
        "send_before": record.send_before,
        "prepared_at": record.prepared_at,
        "state": record.state,
    }
    return _encode(document)


def _encode(document: dict[str, object]) -> bytes:
    return json.dumps(document, separators=(",", ":"), ensure_ascii=True).encode("ascii") + b"\n"


# ---------------------------------------------------------------- diretórios confiáveis


def _require_platform() -> None:
    if not (hasattr(os, "O_NOFOLLOW") and hasattr(os, "geteuid") and hasattr(fcntl, "flock")):
        _fail("platform_unsupported", "platform")


def _check_directory(fd: int, reason: str, field_name: str) -> None:
    try:
        info = os.fstat(fd)
    except OSError:
        _fail(reason, field_name)
    if (
        not stat.S_ISDIR(info.st_mode)
        or info.st_uid != _euid()
        or stat.S_IMODE(info.st_mode) != 0o700
    ):
        _fail(reason, field_name)


def _fsync(fd: int) -> None:
    try:
        _SYSCALLS.fsync(fd)
    except OSError:
        _fail("write_failed", "fsync")


def _open_root(parts: tuple[str, ...]) -> int:
    """Percorre ``/`` até a raiz sem seguir nenhum link; confere dono e modo da raiz."""
    try:
        fd = os.open("/", os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    except OSError:
        _fail("root_untrusted", "root")
    try:
        for part in parts:
            try:
                nxt = os.open(part, _DIR_FLAGS, dir_fd=fd)
            except FileNotFoundError:
                _fail("root_missing", "root")
            except OSError:
                _fail("root_untrusted", "root")
            os.close(fd)
            fd = nxt
        _check_directory(fd, "root_untrusted", "root")
    except BaseException:
        os.close(fd)
        raise
    return fd


def _open_subdir(root_fd: int, name: str, *, create: bool) -> int:
    try:
        fd = os.open(name, _DIR_FLAGS, dir_fd=root_fd)
    except FileNotFoundError:
        if not create:
            _fail("subdir_untrusted", name)
        try:
            os.mkdir(name, 0o700, dir_fd=root_fd)
            fd = os.open(name, _DIR_FLAGS, dir_fd=root_fd)
        except OSError:
            _fail("subdir_untrusted", name)
        try:
            os.fchmod(fd, 0o700)  # a umask do processo não decide o modo
            _fsync(fd)
            _fsync(root_fd)
        except BaseException:
            os.close(fd)
            raise
    except OSError:
        _fail("subdir_untrusted", name)
    try:
        _check_directory(fd, "subdir_untrusted", name)
    except BaseException:
        os.close(fd)
        raise
    return fd


def _lock(dir_fd: int) -> None:
    """Serializa mutações do diretório entre instâncias; falha rápida se ocupado.

    O ``flock`` é da descrição de arquivo aberta: soltar = fechar o descritor (``_directory``).
    """
    try:
        fcntl.flock(dir_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        _fail("busy", "lock")
    except OSError:
        _fail("write_failed", "lock")


# ---------------------------------------------------------------- arquivos


def _read_entry(dir_fd: int, name: str) -> bytes | None:
    """Conteúdo do arquivo ``name``, ``None`` se ausente. Abre sem seguir link e confere o descritor."""
    try:
        fd = os.open(
            name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC, dir_fd=dir_fd
        )
    except FileNotFoundError:
        return None
    except OSError as error:
        raise JournalError(
            "entry_untrusted" if error.errno == errno.ELOOP else "entry_unreadable", "entry"
        ) from None
    try:
        info = os.fstat(fd)
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_nlink != 1
            or info.st_uid != _euid()
            or stat.S_IMODE(info.st_mode) != 0o600
        ):
            _fail("entry_untrusted", "entry")
        chunks: list[bytes] = []
        size = 0
        while size <= MAX_ENTRY_BYTES:
            chunk = os.read(fd, MAX_ENTRY_BYTES + 1 - size)
            if not chunk:
                break
            chunks.append(chunk)
            size += len(chunk)
        if size > MAX_ENTRY_BYTES:
            _fail("entry_too_large", "entry")
        return b"".join(chunks)
    except OSError:
        _fail("entry_unreadable", "entry")
    finally:
        os.close(fd)


def _cleanup_temp(dir_fd: int, name: str) -> None:
    try:
        _SYSCALLS.unlink(name, dir_fd=dir_fd)
    except OSError:
        # Sobra só um temporário órfão; ``purge`` o remove. Registra o evento sem dado algum.
        logger.warning("licencas journal event=temp_cleanup_failed")


def _write_atomic(dir_fd: int, name: str, payload: bytes) -> None:
    """Temporário no mesmo diretório, fsync, rename, fsync do diretório. O destino nunca fica parcial."""
    temp = f".tmp-{uuid.uuid4().hex}"
    try:
        fd = os.open(
            temp,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC,
            0o600,
            dir_fd=dir_fd,
        )
    except OSError:
        _fail("write_failed", "create")
    try:
        os.fchmod(fd, 0o600)
        view = memoryview(payload)
        while view:
            written = _SYSCALLS.write(fd, view)
            view = view[written:]
        _fsync(fd)
    except OSError:
        os.close(fd)
        _cleanup_temp(dir_fd, temp)
        _fail("write_failed", "write")
    except JournalError:
        os.close(fd)
        _cleanup_temp(dir_fd, temp)
        raise
    os.close(fd)
    try:
        _SYSCALLS.rename(temp, name, src_dir_fd=dir_fd, dst_dir_fd=dir_fd)
    except OSError:
        _cleanup_temp(dir_fd, temp)
        _fail("write_failed", "rename")
    _fsync(dir_fd)


def _entry_names(dir_fd: int, suffix_pattern: re.Pattern[str]) -> tuple[list[str], list[str]]:
    """Separa ``(entradas, temporários)``; qualquer outro nome é inesperado e falha fechado."""
    try:
        names = sorted(os.listdir(dir_fd))
    except OSError:
        _fail("entry_unreadable", "directory")
    entries: list[str] = []
    temps: list[str] = []
    for name in names:
        if _TEMP_NAME.fullmatch(name):
            temps.append(name)
        elif name.endswith(".json") and suffix_pattern.fullmatch(name[: -len(".json")]):
            entries.append(name)
        else:
            _fail("entry_unexpected", "directory")
    return entries, temps


class LicencasJournal:
    """Diário técnico local. Cada operação revalida raiz e subdiretório; nada fica em cache de caminho."""

    def __init__(self, root: Path) -> None:
        _require_platform()
        if (
            not isinstance(root, Path)
            or not root.is_absolute()
            or ".." in root.parts
            or len(root.parts) < 2
            or "\x00" in str(root)
        ):
            _fail("root_invalid", "root")
        self._parts = root.parts[1:]
        root_fd = _open_root(self._parts)
        try:
            for name in (_TOMBSTONES, _ATTEMPTS):
                os.close(_open_subdir(root_fd, name, create=True))
            # Barreira de durabilidade dos vínculos: subdir que já existia pode ser de uma init
            # interrompida pelo EIO do fsync da raiz; só há sucesso depois de a raiz sincronizar.
            _fsync(root_fd)
        finally:
            os.close(root_fd)
        self._validate_everything()

    def __repr__(self) -> str:
        return "LicencasJournal()"

    @contextlib.contextmanager
    def _directory(self, name: str) -> Iterator[int]:
        root_fd = _open_root(self._parts)
        try:
            fd = _open_subdir(root_fd, name, create=False)
        finally:
            os.close(root_fd)
        try:
            yield fd
        finally:
            os.close(fd)

    def _load_tombstones(self, dir_fd: int) -> list[_Tombstone]:
        entries, _temps = _entry_names(dir_fd, lc._HEX64)
        loaded: list[_Tombstone] = []
        for name in entries:
            found = self._tombstone_at(dir_fd, name[: -len(".json")])
            if found is None:
                _fail("entry_unreadable", "entry")  # sumiu entre a listagem e a leitura
            loaded.append(found)
        return loaded

    def _tombstone_at(self, dir_fd: int, envelope_id: str) -> _Tombstone | None:
        raw = _read_entry(dir_fd, f"{envelope_id}.json")
        return None if raw is None else _parse_tombstone(raw, envelope_id)

    def _attempt_at(self, dir_fd: int, attempt_id: str) -> DeliveryAttempt | None:
        raw = _read_entry(dir_fd, f"{attempt_id}.json")
        return None if raw is None else _parse_attempt(raw, attempt_id)

    def _load_attempts(self, dir_fd: int) -> list[DeliveryAttempt]:
        entries, _temps = _entry_names(dir_fd, lc._UUID)
        loaded: list[DeliveryAttempt] = []
        for name in entries:
            found = self._attempt_at(dir_fd, name[: -len(".json")])
            if found is None:
                _fail("entry_unreadable", "entry")  # sumiu entre a listagem e a leitura
            loaded.append(found)
        return loaded

    def _validate_everything(self) -> None:
        with self._directory(_TOMBSTONES) as dir_fd:
            self._load_tombstones(dir_fd)
        with self._directory(_ATTEMPTS) as dir_fd:
            self._load_attempts(dir_fd)

    # ------------------------------------------------------------ tombstone

    def has_tombstone(self, envelope_id: str) -> bool:
        key = lc._text(envelope_id, "envelope_id", _bad_argument, lc._HEX64)
        with self._directory(_TOMBSTONES) as dir_fd:
            if self._tombstone_at(dir_fd, key) is None:
                return False
            # ``True`` é evidência para ack (B7.2): um rename sem fsync do diretório pode estar só
            # visível (falha anterior ou outro processo). Sem a barreira o EIO sobe, nunca ``True``.
            _fsync(dir_fd)
            return True

    def write_tombstone(
        self,
        envelope_id: str,
        reason: TombstoneReason,
        *,
        delivery_count: int,
        recorded_at: str,
    ) -> None:
        """Grava uma vez. Idêntico = idempotente (e sincroniza o diretório); diferente = conflito."""
        record = _tombstone_record(envelope_id, reason, delivery_count, recorded_at, _bad_argument)
        name = f"{record.envelope_id}.json"
        with self._directory(_TOMBSTONES) as dir_fd:
            _lock(dir_fd)
            existing = self._tombstone_at(dir_fd, record.envelope_id)
            if existing is None:
                _write_atomic(dir_fd, name, _tombstone_bytes(record))
            elif existing == record:
                _fsync(dir_fd)
            else:
                raise JournalConflictError("tombstone") from None

    # ------------------------------------------------------------ tentativas

    def record_attempt(self, attempt: DeliveryAttempt) -> None:
        """Persiste antes do ``/send``. Idêntico = idempotente; diferente = conflito (sem rebaixar estado)."""
        record = _attempt_record(attempt, _bad_argument)
        with self._directory(_ATTEMPTS) as dir_fd:
            _lock(dir_fd)
            existing = self._attempt_at(dir_fd, record.attempt_id)
            if existing is None:
                _write_atomic(dir_fd, f"{record.attempt_id}.json", _attempt_bytes(record))
            elif existing == record:
                _fsync(dir_fd)
            else:
                raise JournalConflictError("attempt") from None

    def pending_attempts(self) -> tuple[DeliveryAttempt, ...]:
        """Tentativas ``pending``, por ``attempt_id``. Arquivo inválido levanta; nunca lista vazia."""
        with self._directory(_ATTEMPTS) as dir_fd:
            return tuple(a for a in self._load_attempts(dir_fd) if a.state == "pending")

    def reconcile_attempts(self) -> tuple[DeliveryAttempt, ...]:
        """Tentativas ``needs_reconcile`` (acréscimo ao §10: sem isso o estado seria inalcançável)."""
        with self._directory(_ATTEMPTS) as dir_fd:
            return tuple(a for a in self._load_attempts(dir_fd) if a.state == "needs_reconcile")

    def mark_needs_reconcile(self, attempt_id: str) -> None:
        key = lc._text(attempt_id, "attempt_id", _bad_argument, lc._UUID)
        with self._directory(_ATTEMPTS) as dir_fd:
            _lock(dir_fd)
            existing = self._attempt_at(dir_fd, key)
            if existing is None:
                _fail("not_found", "attempt")
            if existing.state == "needs_reconcile":
                _fsync(dir_fd)
                return
            marked = DeliveryAttempt(
                job_id=existing.job_id,
                attempt_id=existing.attempt_id,
                fence=existing.fence,
                intent_hash=existing.intent_hash,
                send_before=existing.send_before,
                prepared_at=existing.prepared_at,
                state="needs_reconcile",
            )
            _write_atomic(dir_fd, f"{key}.json", _attempt_bytes(marked))

    def clear_attempt(self, attempt_id: str) -> None:
        """Remove a tentativa de forma durável. Ausente é idempotente; arquivo inválido não é apagado."""
        key = lc._text(attempt_id, "attempt_id", _bad_argument, lc._UUID)
        with self._directory(_ATTEMPTS) as dir_fd:
            _lock(dir_fd)
            if self._attempt_at(dir_fd, key) is not None:
                self._unlink(dir_fd, f"{key}.json")
            _fsync(dir_fd)

    # ------------------------------------------------------------ limpeza técnica

    def purge(self, *, now: datetime) -> int:
        """Remove tombstones com mais de 45 dias e temporários órfãos; devolve só os tombstones.

        Tentativas nunca saem por idade. Tudo é validado antes de apagar qualquer coisa.
        """
        if not isinstance(now, datetime) or now.utcoffset() is None:
            _fail("invalid_argument", "now")
        cutoff = now.astimezone(UTC) - TOMBSTONE_RETENTION
        with self._directory(_TOMBSTONES) as tombstones, self._directory(_ATTEMPTS) as attempts:
            _lock(tombstones)
            _lock(attempts)
            records = self._load_tombstones(tombstones)
            self._load_attempts(attempts)
            _entries, tomb_temps = _entry_names(tombstones, lc._HEX64)
            _entries, attempt_temps = _entry_names(attempts, lc._UUID)
            for dir_fd, temps in ((tombstones, tomb_temps), (attempts, attempt_temps)):
                for temp in temps:
                    self._require_removable_temp(dir_fd, temp)
            expired = [
                record
                for record in records
                if datetime.strptime(record.recorded_at, _UTC_FORMAT).replace(tzinfo=UTC) < cutoff
            ]
            for record in expired:
                self._unlink(tombstones, f"{record.envelope_id}.json")
            for dir_fd, temps in ((tombstones, tomb_temps), (attempts, attempt_temps)):
                for temp in temps:
                    self._unlink(dir_fd, temp)
            _fsync(tombstones)
            _fsync(attempts)
        return len(expired)

    @staticmethod
    def _require_removable_temp(dir_fd: int, name: str) -> None:
        if _read_entry(dir_fd, name) is None:
            _fail("entry_unreadable", "temp")

    @staticmethod
    def _unlink(dir_fd: int, name: str) -> None:
        try:
            _SYSCALLS.unlink(name, dir_fd=dir_fd)
        except OSError:
            _fail("write_failed", "unlink")
