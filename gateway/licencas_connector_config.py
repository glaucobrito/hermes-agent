"""Configuração própria do conector de Licenças (unidade U2 do isolamento).

Requisito -> spec (docs/plans/licencas-connector-config-bdd.md; DELTA-ISOLAMENTO-2026-11-28):

* Config própria NÃO secreta, fora do perfil Hermes: arquivo JSON de caminho injetado.
* Nove campos do cliente validados pelo validador do cliente (``load_licencas_config`` com leitor
  próprio e mapa fechado), sem cópia de regra.
* Segredos (capability e chave HMAC) só de arquivos ``LoadCredential`` (``CREDENTIALS_DIRECTORY``
  como caminho, ou caminho injetado); nunca de perfil, ``.env`` ou variável de ambiente.
* Falha fechada com erro sanitizado (código e nome de campo, nunca valor ou caminho).
* ``enabled=false`` nunca devolve o grupo ao legado: a proteção é da guarda/manifesto (U1).

Este módulo não abre rede, não lê ``HERMES_HOME`` e não importa perfil, modelo, ferramentas nem
``dotenv``. A guarda do gateway nunca importa este módulo. Importar não faz leitura nenhuma.
"""

from __future__ import annotations

import errno
import json
import os
import re
import stat
import struct
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Final, NoReturn

from gateway import licencas_client as lc
from gateway.licencas_followup import _SECRET_SECTION_KEYS

SCHEMA_VERSION: Final = 1
CREDENTIAL_CAPABILITY_FILE: Final = "licencas-capability"
CREDENTIAL_HMAC_FILE: Final = "licencas-hmac-key-b64"
CREDENTIALS_DIRECTORY_ENV: Final = "CREDENTIALS_DIRECTORY"

MAX_CONFIG_BYTES = 16 * 1024
MAX_CREDENTIAL_BYTES = 1024
MAX_STATE_DIR_CHARS = 1024

ERROR_REASONS: Final = frozenset({
    "platform_unsupported",
    "config_path",
    "config_untrusted",
    "config_unreadable",
    "config_too_large",
    "config_json",
    "config_duplicate_key",
    "config_root",
    "config_version",
    "unexpected_key",
    "missing_key",
    "secret_in_config",
    "secret_in_environment",
    "enabled",
    "client_config",
    "bridge_url",
    "state_dir",
    "credentials_dir_missing",
    "credentials_dir_untrusted",
    "credential_missing",
    "credential_untrusted",
    "credential_unreadable",
    "credential_too_large",
    "credential_encoding",
})

# Nome que o cliente consulta no leitor -> arquivo de credencial deste conector.
_SECRET_FILES: Final[Mapping[str, str]] = {
    "LICENCAS_CAPABILITY": CREDENTIAL_CAPABILITY_FILE,
    "LICENCAS_HMAC_KEY_B64": CREDENTIAL_HMAC_FILE,
}

_TOP_KEYS: Final = ("version", "enabled", "client", "bridge", "state_dir")
_BRIDGE_KEYS: Final = ("url",)
_BRIDGE_URL = re.compile(r"http://(?:127\.0\.0\.1|\[::1\]):([1-9][0-9]{0,4})")
_STATE_DIR = re.compile(r"(?:/[A-Za-z0-9._@:+=~-]+)+")


class ConnectorConfigError(lc.LicencasConfigError):
    """Configuração do conector recusada. ``reason`` é código fixo; ``field`` nomeia o campo.

    A mensagem só tem esses dois: nunca valor, caminho, causa nem contexto.
    """

    def __init__(self, reason: str, field_name: str) -> None:
        if reason not in ERROR_REASONS:
            raise ValueError("unknown_reason")
        super().__init__(field_name)
        self.reason = reason
        self.args = (f"licencas connector reason={reason} field={field_name}",)


@dataclass(frozen=True, slots=True)
class ConnectorConfig:
    """Configuração validada. ``client`` guarda os segredos (``repr`` do cliente já os oculta)."""

    client: lc.LicencasClientConfig
    enabled: bool
    bridge_url: str
    state_dir: str


def _fail(reason: str, field_name: str) -> NoReturn:
    raise ConnectorConfigError(reason, field_name)


class _DuplicateKey(ValueError):
    """Interno: chave repetida num objeto JSON."""


class _NonFinite(ValueError):
    """Interno: ``NaN``/``Infinity`` no JSON."""


def _unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise _DuplicateKey
        result[key] = value
    return result


def _reject_constant(_name: str) -> NoReturn:
    raise _NonFinite


# ---------------------------------------------------------------- arquivos confiáveis


def _require_platform() -> None:
    if not (hasattr(os, "O_NOFOLLOW") and hasattr(os, "geteuid")):
        _fail("platform_unsupported", "platform")


def _owner_ok(info: os.stat_result) -> bool:
    return info.st_uid in (os.geteuid(), 0)


# ACL POSIX de acesso (xattr do kernel Linux). O ``LoadCredential`` do systemd (257 no host real)
# entrega ``CREDENTIALS_DIRECTORY`` como root com ``user:<serviço>`` e ``group::---``: os bits de grupo
# do ``stat`` passam a ser a máscara da ACL, não acesso de grupo. Só esse formato exato é aceito.
_ACL_XATTR: Final = "system.posix_acl_access"
_ACL_VERSION: Final = 2
_ACL_HEADER: Final = struct.Struct("<I")
_ACL_ENTRY: Final = struct.Struct("<HHI")
_ACL_USER_OBJ: Final = 0x01
_ACL_USER: Final = 0x02
_ACL_GROUP_OBJ: Final = 0x04
_ACL_MASK: Final = 0x10
_ACL_OTHER: Final = 0x20
_ACL_SINGLETONS: Final = (
    _ACL_USER_OBJ,
    _ACL_USER,
    _ACL_GROUP_OBJ,
    _ACL_MASK,
    _ACL_OTHER,
)
_ACL_WRITE: Final = 0o2


def _acl_only_for_euid(fd: int) -> bool:
    """Verdadeiro só para a ACL do systemd: um único ``user:<euid>`` sem escrita, grupo e outros sem acesso.

    Grupo nomeado, segundo usuário nomeado, etiqueta desconhecida, xattr ausente ou malformado: falso.
    """
    getxattr = getattr(os, "getxattr", None)
    if getxattr is None:
        return False
    try:
        raw = getxattr(fd, _ACL_XATTR)
    except OSError:
        return False
    body = len(raw) - _ACL_HEADER.size
    if (
        body <= 0
        or body % _ACL_ENTRY.size
        or _ACL_HEADER.unpack_from(raw)[0] != _ACL_VERSION
    ):
        return False
    counts = dict.fromkeys(_ACL_SINGLETONS, 0)
    for offset in range(_ACL_HEADER.size, len(raw), _ACL_ENTRY.size):
        tag, perm, ident = _ACL_ENTRY.unpack_from(raw, offset)
        if tag not in counts:
            return False
        counts[tag] += 1
        if tag in (_ACL_GROUP_OBJ, _ACL_OTHER) and perm:
            return False
        if tag in (_ACL_USER, _ACL_MASK) and perm & _ACL_WRITE:
            return False
        if tag == _ACL_USER and ident != os.geteuid():
            return False
    return all(count == 1 for count in counts.values())


def _mode_trusted(
    fd: int, mode: int, unwanted: int, unwanted_with_acl: int | None
) -> bool:
    """Modo sem ``unwanted``; ou, com a ACL do systemd, sem ``unwanted_with_acl`` (máscara só leitura)."""
    if not mode & unwanted:
        return True
    return (
        unwanted_with_acl is not None
        and not mode & unwanted_with_acl
        and _acl_only_for_euid(fd)
    )


def _read_limited(fd: int, limit: int) -> bytes | None:
    """Até ``limit`` bytes; ``None`` se houver mais."""
    chunks: list[bytes] = []
    size = 0
    while size <= limit:
        chunk = os.read(fd, limit + 1 - size)
        if not chunk:
            break
        chunks.append(chunk)
        size += len(chunk)
    return None if size > limit else b"".join(chunks)


def _read_trusted_file(
    path: str,
    *,
    dir_fd: int | None,
    field_name: str,
    unwanted_mode_bits: int,
    unwanted_mode_bits_with_acl: int | None = None,
    untrusted: str,
    unreadable: str,
    missing: str | None,
    too_large: str,
    limit: int,
) -> bytes:
    """Abre sem seguir link, confere o descritor aberto e lê no máximo ``limit`` bytes."""
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC
    reason: str | None = None
    data: bytes | None = None
    try:
        fd = os.open(path, flags, dir_fd=dir_fd)
    except FileNotFoundError:
        reason = missing or unreadable
    except OSError as error:
        reason = untrusted if error.errno == errno.ELOOP else unreadable
    else:
        try:
            info = os.fstat(fd)
            if (
                not stat.S_ISREG(info.st_mode)
                or info.st_nlink != 1
                or not _owner_ok(info)
                or not _mode_trusted(
                    fd,
                    stat.S_IMODE(info.st_mode),
                    unwanted_mode_bits,
                    unwanted_mode_bits_with_acl,
                )
            ):
                reason = untrusted
            else:
                data = _read_limited(fd, limit)
                if data is None:
                    reason = too_large
        except OSError:
            reason = unreadable
        finally:
            os.close(fd)
    if reason is not None:
        _fail(reason, field_name)
    assert data is not None
    return data



# ---------------------------------------------------------------- credenciais (LoadCredential)


class _Credentials:
    """Leitor fechado dos dois arquivos de credencial; abre o diretório só no primeiro uso."""

    def __init__(
        self,
        directory: str | os.PathLike[str] | None,
        environ: Mapping[str, str],
        state_dir: str,
    ) -> None:
        self._directory = directory
        self._environ = environ
        self._state_dir = state_dir
        self._fd: int | None = None
        self.failure: ConnectorConfigError | None = None

    def _open_directory(self) -> int:
        raw = self._directory
        if raw is None:
            raw = self._environ.get(CREDENTIALS_DIRECTORY_ENV)
        if raw is None or raw == "":
            _fail("credentials_dir_missing", CREDENTIALS_DIRECTORY_ENV)
        try:
            path = os.fspath(raw)
        except TypeError:
            _fail("credentials_dir_untrusted", "credentials_dir")
        if (
            not isinstance(path, str)
            or "\x00" in path
            or not os.path.isabs(path)
            or os.path.normpath(path) != path
            or path == "/"
        ):
            _fail("credentials_dir_untrusted", "credentials_dir")
        if self._state_dir == path or self._state_dir.startswith(path + "/"):
            _fail("state_dir", "state_dir")
        reason: str | None = None
        fd = -1
        try:
            fd = os.open(
                path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
            )
            info = os.fstat(fd)
            if not _owner_ok(info) or not _mode_trusted(
                fd, stat.S_IMODE(info.st_mode), 0o077, 0o7027
            ):
                reason = "credentials_dir_untrusted"
        except OSError:
            reason = "credentials_dir_untrusted"
        if reason is not None:
            if fd >= 0:
                os.close(fd)
            _fail(reason, "credentials_dir")
        return fd

    def read(self, name: str) -> str | None:
        """Leitor do cliente: só os dois nomes conhecidos; qualquer falha guarda o motivo e levanta."""
        file_name = _SECRET_FILES.get(name)
        if file_name is None:
            return None
        try:
            if self._fd is None:
                self._fd = self._open_directory()
            raw = _read_trusted_file(
                file_name,
                dir_fd=self._fd,
                field_name=file_name,
                unwanted_mode_bits=0o7177,
                unwanted_mode_bits_with_acl=0o7137,
                untrusted="credential_untrusted",
                unreadable="credential_unreadable",
                missing="credential_missing",
                too_large="credential_too_large",
                limit=MAX_CREDENTIAL_BYTES,
            )
            text = raw.decode("utf-8", errors="strict")
        except ConnectorConfigError as error:
            self.failure = error
            raise
        except UnicodeDecodeError:
            self.failure = ConnectorConfigError("credential_encoding", file_name)
            raise self.failure from None
        return text[:-1] if text.endswith("\n") else text

    def close(self) -> None:
        if self._fd is not None:
            os.close(self._fd)
            self._fd = None


# ---------------------------------------------------------------- documento público


def _parse_document(raw: bytes) -> dict[str, object]:
    try:
        parsed = json.loads(
            raw.decode("utf-8"),
            object_pairs_hook=_unique_object,
            parse_constant=_reject_constant,
        )
    except _DuplicateKey:
        _fail("config_duplicate_key", "config")
    except (ValueError, RecursionError):
        _fail("config_json", "config")
    if not isinstance(parsed, dict):
        _fail("config_root", "config")
    return parsed


def _exact_keys(value: Mapping[str, object], expected: tuple[str, ...], where: str) -> None:
    if any(key not in expected for key in value):
        _fail("unexpected_key", where)
    if any(key not in value for key in expected):
        _fail("missing_key", where)


def _reject_secret_keys(doc: Mapping[str, object]) -> None:
    levels: list[object] = [doc, doc.get("client"), doc.get("bridge")]
    for level in levels:
        if isinstance(level, dict) and any(
            key.lower() in _SECRET_SECTION_KEYS for key in level
        ):
            _fail("secret_in_config", "config")


def _public_settings(doc: dict[str, object]) -> tuple[bool, dict[str, object], str, str]:
    _reject_secret_keys(doc)
    _exact_keys(doc, _TOP_KEYS, "config")
    if type(doc["version"]) is not int or doc["version"] != SCHEMA_VERSION:
        _fail("config_version", "version")
    enabled = doc["enabled"]
    if type(enabled) is not bool:
        _fail("enabled", "enabled")
    client = doc["client"]
    if not isinstance(client, dict):
        _fail("client_config", "client")
    _exact_keys(client, lc.LICENCAS_YAML_KEYS, "client")
    bridge = doc["bridge"]
    if not isinstance(bridge, dict):
        _fail("bridge_url", "bridge")
    _exact_keys(bridge, _BRIDGE_KEYS, "bridge")
    url = bridge["url"]
    match = _BRIDGE_URL.fullmatch(url) if isinstance(url, str) else None
    if match is None or int(match[1]) > 65535:
        _fail("bridge_url", "url")
    state_dir = doc["state_dir"]
    if (
        not isinstance(state_dir, str)
        or len(state_dir) > MAX_STATE_DIR_CHARS
        or _STATE_DIR.fullmatch(state_dir) is None
        or os.path.normpath(state_dir) != state_dir
    ):
        _fail("state_dir", "state_dir")
    return enabled, client, url, state_dir


def load_connector_config(
    config_path: str | os.PathLike[str],
    *,
    credentials_dir: str | os.PathLike[str] | None = None,
    environ: Mapping[str, str] | None = None,
) -> ConnectorConfig:
    """Carrega e valida a configuração do conector; qualquer falha é ``ConnectorConfigError``.

    ``config_path`` é obrigatório e absoluto (sem caminho padrão: nada vem do perfil Hermes).
    ``credentials_dir`` é o diretório ``LoadCredential``; omitido, vale ``CREDENTIALS_DIRECTORY`` de
    ``environ`` (por padrão ``os.environ``, só como caminho). Variáveis com os nomes dos segredos no
    ambiente são recusadas pelo nome, sem ler o valor.
    """
    _require_platform()
    env = os.environ if environ is None else environ
    for name in lc.LICENCAS_SECRET_ENV_NAMES:
        if name in env:
            _fail("secret_in_environment", name)
    try:
        path = os.fspath(config_path)
    except TypeError:
        _fail("config_path", "config_path")
    if not isinstance(path, str) or "\x00" in path or not os.path.isabs(path):
        _fail("config_path", "config_path")
    raw = _read_trusted_file(
        path,
        dir_fd=None,
        field_name="config",
        unwanted_mode_bits=0o7022,
        untrusted="config_untrusted",
        unreadable="config_unreadable",
        missing=None,
        too_large="config_too_large",
        limit=MAX_CONFIG_BYTES,
    )
    enabled, client_section, bridge_url, state_dir = _public_settings(_parse_document(raw))

    credentials = _Credentials(credentials_dir, env, state_dir)
    try:
        try:
            client = lc.load_licencas_config(
                credentials.read, raw_config={lc.CONFIG_SECTION: client_section}
            )
        except lc.LicencasConfigError as error:
            if credentials.failure is not None:
                raise credentials.failure from None
            field_name = _SECRET_FILES.get(error.field, error.field)
            raise ConnectorConfigError("client_config", field_name) from None
    finally:
        credentials.close()
    return ConnectorConfig(
        client=client, enabled=enabled, bridge_url=bridge_url, state_dir=state_dir
    )
