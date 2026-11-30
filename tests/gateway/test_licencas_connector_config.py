"""Fronteira de ARQUIVO da configuração própria do conector de Licenças (U2).

Arquivos, diretórios, modos, symlinks, FIFOs e links físicos são reais (``tmp_path``);
``load_licencas_config`` e ``LicencasClientConfig`` são os reais do cliente. O único dublê é o
mapa de ambiente injetado (porta ``Mapping[str, str]`` do processo). Nenhum socket, perfil
Hermes ou credencial real participa; todos os valores são sintéticos.
Requisito↔spec: docs/plans/licencas-connector-config-bdd.md.
"""

from __future__ import annotations

import base64
import copy
import errno
import json
import os
import socket
import stat
import struct
import subprocess
import sys
import traceback
from collections.abc import Callable, Mapping
from pathlib import Path

import pytest

import gateway.licencas_client as lc
import gateway.licencas_connector_config as cc

REPO = Path(__file__).resolve().parents[2]

HMAC_KEY = bytes(range(32))
CAPABILITY = "synthetic-capability-" + "0" * 32
HMAC_B64 = base64.b64encode(HMAC_KEY).decode("ascii")
CLIENT_SECTION: dict[str, object] = {
    "api_url": "https://licencas.invalid/functions/v1/licencas-api",
    "signed_pathname": "/licencas-api",
    "key_id": "k1",
    "principal_id": "hermes-gateway",
    "instance_id": "5511999990000@s.whatsapp.net",
    "policy_id": "0a0a0a0a-1111-4222-8333-444444444444",
    "group_jid": "120363000000000001@g.us",
    "policy_epoch": 3,
    "account_binding_hash": "ab" * 32,
}
DOCUMENT: dict[str, object] = {
    "version": 1,
    "enabled": False,
    "client": CLIENT_SECTION,
    "bridge": {"url": "http://127.0.0.1:3000"},
    "state_dir": "/var/lib/synthetic-connector",
}
CRED_CAPABILITY = "licencas-capability"
CRED_HMAC = "licencas-hmac-key-b64"


class Setup:
    def __init__(self, root: Path) -> None:
        self.root = root
        self.config = root / "connector.json"
        self.creds = root / "creds"

    def write_config(self, document: object = DOCUMENT, mode: int = 0o600) -> Path:
        self.config.write_bytes(
            document if isinstance(document, bytes) else json.dumps(document).encode()
        )
        self.config.chmod(mode)
        return self.config

    def write_creds(self, mode: int = 0o400) -> Path:
        self.creds.mkdir(mode=0o700, exist_ok=True)
        self.creds.chmod(0o700)
        for name, value in ((CRED_CAPABILITY, CAPABILITY), (CRED_HMAC, HMAC_B64)):
            path = self.creds / name
            path.write_text(value + "\n")
            path.chmod(mode)
        return self.creds

    def load(
        self,
        credentials_dir: str | os.PathLike[str] | None = None,
        environ: Mapping[str, str] | None = None,
    ) -> cc.ConnectorConfig:
        return cc.load_connector_config(
            self.config,
            credentials_dir=self.creds if credentials_dir is None else credentials_dir,
            environ={} if environ is None else environ,
        )


@pytest.fixture
def setup(tmp_path: Path) -> Setup:
    ready = Setup(tmp_path)
    ready.write_config()
    ready.write_creds()
    return ready


def document(**changes: object) -> dict[str, object]:
    doc = copy.deepcopy(DOCUMENT)
    doc.update(changes)
    return doc


def with_client(**changes: object) -> dict[str, object]:
    doc = copy.deepcopy(DOCUMENT)
    client = doc["client"]
    assert isinstance(client, dict)
    client.update(changes)
    return doc


def refused(call: Callable[[], object], reason: str, field: str | None = None) -> cc.ConnectorConfigError:
    with pytest.raises(cc.ConnectorConfigError) as caught:
        call()
    assert caught.value.reason == reason
    if field is not None:
        assert caught.value.field == field
    return caught.value


# ------------------------------------------------------------------ carga correta


def test_valid_files_load_and_preserve_scope_literally(setup: Setup) -> None:
    config = setup.load()
    assert isinstance(config.client, lc.LicencasClientConfig)
    assert config.client.endpoint == CLIENT_SECTION["api_url"]
    assert config.client.signed_pathname == CLIENT_SECTION["signed_pathname"]
    assert config.client.key_id == CLIENT_SECTION["key_id"]
    assert config.client.principal_id == CLIENT_SECTION["principal_id"]
    assert config.client.instance_id == CLIENT_SECTION["instance_id"]
    assert config.client.policy_id == CLIENT_SECTION["policy_id"]
    assert config.client.group_jid == CLIENT_SECTION["group_jid"]
    assert config.client.policy_epoch == CLIENT_SECTION["policy_epoch"]
    assert config.client.account_binding_hash == CLIENT_SECTION["account_binding_hash"]
    assert config.client.capability == CAPABILITY
    assert config.client.hmac_key == HMAC_KEY
    assert config.bridge_url == "http://127.0.0.1:3000"
    assert config.state_dir == "/var/lib/synthetic-connector"
    assert config.enabled is False


def test_credentials_directory_comes_from_the_injected_environment(setup: Setup) -> None:
    config = cc.load_connector_config(
        setup.config, environ={"CREDENTIALS_DIRECTORY": str(setup.creds)}
    )
    assert config.client.hmac_key == HMAC_KEY


def test_missing_credentials_directory_fails_closed(setup: Setup) -> None:
    refused(
        lambda: cc.load_connector_config(setup.config, environ={}),
        "credentials_dir_missing",
    )
    refused(
        lambda: cc.load_connector_config(setup.config, environ={"CREDENTIALS_DIRECTORY": ""}),
        "credentials_dir_missing",
    )


def test_disabled_config_still_loads_with_the_same_scope(setup: Setup) -> None:
    setup.write_config(document(enabled=True))
    enabled = setup.load()
    setup.write_config(document(enabled=False))
    disabled = setup.load()
    assert (enabled.enabled, disabled.enabled) == (True, False)
    assert enabled.client == disabled.client
    assert disabled.client.group_jid == CLIENT_SECTION["group_jid"]
    for bad in ("false", 0, None):
        setup.write_config(document(enabled=bad))
        refused(setup.load, "enabled", "enabled")


# ------------------------------------------------------------------ forma do documento


def test_unexpected_missing_and_duplicate_keys_are_refused(setup: Setup) -> None:
    setup.write_config(document(extra=1))
    refused(setup.load, "unexpected_key", "config")
    top = {k: v for k, v in DOCUMENT.items() if k != "state_dir"}
    setup.write_config(top)
    refused(setup.load, "missing_key", "config")
    setup.write_config({**with_client(), "client": {**CLIENT_SECTION, "extra": 1}})
    refused(setup.load, "unexpected_key", "client")
    client = {k: v for k, v in CLIENT_SECTION.items() if k != "key_id"}
    setup.write_config(document(client=client))
    refused(setup.load, "missing_key", "client")
    setup.write_config(document(bridge={"url": "http://127.0.0.1:3000", "x": 1}))
    refused(setup.load, "unexpected_key", "bridge")
    setup.write_config(document(bridge="http://127.0.0.1:3000"))
    refused(setup.load, "bridge_url", "bridge")
    setup.write_config(
        b'{"version": 1, "version": 1, "enabled": false, "client": {}, "bridge": {}, "state_dir": "/x"}'
    )
    refused(setup.load, "config_duplicate_key")
    nested = json.dumps(DOCUMENT).replace('"key_id": "k1"', '"key_id": "k1", "key_id": "k2"')
    setup.write_config(nested.encode())
    refused(setup.load, "config_duplicate_key")


def test_malformed_config_documents_are_refused(setup: Setup) -> None:
    cases: list[tuple[bytes, str]] = [
        (b"{not json", "config_json"),
        (b"\xff\xfe{}", "config_json"),
        (b"", "config_json"),
        (json.dumps(DOCUMENT).replace("false", "NaN").encode(), "config_json"),
        (b"[]", "config_root"),
        (b'"text"', "config_root"),
        (b" " * (16 * 1024 + 1), "config_too_large"),
    ]
    for raw, reason in cases:
        setup.write_config(raw)
        refused(setup.load, reason)
    for version in (2, 0, True, "1", None):
        setup.write_config(document(version=version))
        refused(setup.load, "config_version", "version")


@pytest.mark.parametrize(
    "key,bad",
    [
        ("api_url", "http://licencas.invalid/licencas-api"),
        ("api_url", "https://licencas.invalid/other"),
        ("signed_pathname", "licencas-api"),
        ("key_id", ""),
        ("principal_id", "has space"),
        ("instance_id", "no-at-sign"),
        ("policy_id", "not-a-uuid"),
        ("group_jid", "5511999990000@s.whatsapp.net"),
        ("policy_epoch", 0),
        ("policy_epoch", True),
        ("policy_epoch", "3"),
        ("account_binding_hash", "AB" * 32),
        ("api_url", None),
        ("group_jid", 7),
    ],
)
def test_each_client_field_is_validated_by_the_client_validator(
    setup: Setup, key: str, bad: object
) -> None:
    setup.write_config(with_client(**{key: bad}))
    refused(setup.load, "client_config", key)


@pytest.mark.parametrize(
    "url",
    [
        "http://127.0.0.1:3000/",
        "http://127.0.0.1",
        "https://127.0.0.1:3000",
        "http://localhost:3000",
        "http://10.0.0.5:3000",
        "http://user@127.0.0.1:3000",
        "http://127.0.0.1:0",
        "http://127.0.0.1:65536",
        "http://127.0.0.1:3000?x=1",
        "http://127.0.0.1:3000#x",
        "http://127.0.0.1:3000/path",
        " http://127.0.0.1:3000",
        "",
    ],
)
def test_bridge_url_must_be_exact_loopback_http(setup: Setup, url: str) -> None:
    setup.write_config(document(bridge={"url": url}))
    refused(setup.load, "bridge_url", "url")


def test_bridge_url_accepts_ipv6_loopback(setup: Setup) -> None:
    setup.write_config(document(bridge={"url": "http://[::1]:65535"}))
    assert setup.load().bridge_url == "http://[::1]:65535"


@pytest.mark.parametrize(
    "path",
    ["relative/dir", "/a//b", "/a/./b", "/a/../b", "/a/b/", "/", "", "/a b", "/a\x00b", "/" + "a" * 1024, 7, None],
)
def test_state_dir_must_be_absolute_normalized(setup: Setup, path: object) -> None:
    setup.write_config(document(state_dir=path))
    refused(setup.load, "state_dir", "state_dir")


def test_state_dir_must_stay_outside_the_credentials_directory(setup: Setup) -> None:
    for inside in (str(setup.creds), str(setup.creds / "sub")):
        setup.write_config(document(state_dir=inside))
        refused(setup.load, "state_dir", "state_dir")
    sibling = str(setup.creds) + "-state"
    setup.write_config(document(state_dir=sibling))
    assert setup.load().state_dir == sibling


# ------------------------------------------------------------------ confiança dos arquivos


def test_untrusted_config_files_are_refused(setup: Setup, tmp_path: Path) -> None:
    refused(lambda: cc.load_connector_config(tmp_path / "missing.json", credentials_dir=setup.creds, environ={}), "config_unreadable")
    refused(lambda: cc.load_connector_config("relative.json", credentials_dir=setup.creds, environ={}), "config_path")
    refused(lambda: cc.load_connector_config(tmp_path, credentials_dir=setup.creds, environ={}), "config_untrusted")
    for mode in (0o620, 0o602, 0o4600):
        setup.config.chmod(mode)
        refused(setup.load, "config_untrusted")
    setup.config.chmod(0o600)
    link = tmp_path / "link.json"
    link.symlink_to(setup.config)
    refused(lambda: cc.load_connector_config(link, credentials_dir=setup.creds, environ={}), "config_untrusted")
    hard = tmp_path / "hard.json"
    os.link(setup.config, hard)
    refused(setup.load, "config_untrusted")
    hard.unlink()
    fifo = tmp_path / "fifo.json"
    os.mkfifo(fifo, 0o600)
    refused(lambda: cc.load_connector_config(fifo, credentials_dir=setup.creds, environ={}), "config_untrusted")
    setup.load()


def test_untrusted_credential_files_are_refused(setup: Setup, tmp_path: Path) -> None:
    refused(lambda: setup.load(credentials_dir=tmp_path / "nowhere"), "credentials_dir_untrusted")
    refused(lambda: setup.load(credentials_dir="relative"), "credentials_dir_untrusted")
    refused(lambda: setup.load(credentials_dir=setup.creds / ".." / "creds"), "credentials_dir_untrusted")
    refused(lambda: setup.load(credentials_dir=setup.config), "credentials_dir_untrusted")
    dir_link = tmp_path / "creds-link"
    dir_link.symlink_to(setup.creds)
    refused(lambda: setup.load(credentials_dir=dir_link), "credentials_dir_untrusted")
    for mode in (0o750, 0o705, 0o770):
        setup.creds.chmod(mode)
        refused(setup.load, "credentials_dir_untrusted")
    setup.creds.chmod(0o700)

    for name in (CRED_CAPABILITY, CRED_HMAC):
        path = setup.creds / name
        original = path.read_bytes()
        for mode in (0o640, 0o604, 0o700, 0o4400):
            path.chmod(mode)
            refused(setup.load, "credential_untrusted", name)
        path.chmod(0o400)
        path.unlink()
        refused(setup.load, "credential_missing", name)
        path.symlink_to(setup.config)
        refused(setup.load, "credential_untrusted", name)
        path.unlink()
        os.mkfifo(path, 0o400)
        refused(setup.load, "credential_untrusted", name)
        path.unlink()
        other = tmp_path / "other"
        other.write_bytes(original)
        other.chmod(0o400)
        os.link(other, path)
        refused(setup.load, "credential_untrusted", name)
        path.unlink()
        other.unlink()
        path.write_bytes(original)
        path.chmod(0o400)
    setup.load()


def test_credential_content_is_validated_by_the_client(setup: Setup) -> None:
    def put(name: str, raw: bytes) -> None:
        path = setup.creds / name
        path.chmod(0o600)
        path.write_bytes(raw)
        path.chmod(0o400)

    put(CRED_CAPABILITY, b"x" * 1025)
    refused(setup.load, "credential_too_large", CRED_CAPABILITY)
    put(CRED_CAPABILITY, b"\xff\xfe")
    refused(setup.load, "credential_encoding", CRED_CAPABILITY)
    for bad in (b"", b"\n", b"short", b"has space " + b"0" * 40, (CAPABILITY + "\n\n").encode(), b"eyJ" + b"0" * 40):
        put(CRED_CAPABILITY, bad)
        refused(setup.load, "client_config", CRED_CAPABILITY)
    put(CRED_CAPABILITY, CAPABILITY.encode())
    assert setup.load().client.capability == CAPABILITY
    for bad in (b"", b"!!!!", base64.b64encode(b"short"), HMAC_B64.encode() + b"\n\n"):
        put(CRED_HMAC, bad)
        refused(setup.load, "client_config", CRED_HMAC)


# ------------------------------------------------------------------ segredo fora do lugar


def test_secret_key_in_config_is_refused_without_revealing_it(setup: Setup) -> None:
    leak = "synthetic-leaked-value-" + "7" * 40
    docs: list[dict[str, object]] = [
        document(capability=leak),
        document(hmac_key_b64=leak),
        with_client(LICENCAS_CAPABILITY=leak),
        with_client(hmac_key=leak),
        document(bridge={"url": "http://127.0.0.1:3000", "licencas_hmac_key_b64": leak}),
    ]
    for doc in docs:
        setup.write_config(doc)
        error = refused(setup.load, "secret_in_config")
        assert leak not in str(error) + repr(error)


def test_inherited_secret_environment_is_refused_by_name_only(setup: Setup) -> None:
    leak = "synthetic-inherited-value-" + "9" * 40
    for name in lc.LICENCAS_SECRET_ENV_NAMES:
        for value in (leak, ""):
            error = refused(lambda: setup.load(environ={name: value}), "secret_in_environment", name)
            assert leak not in str(error) + repr(error)
    setup.load(environ={"LICENCAS_API_URL": "https://licencas.invalid/x", "PATH": "/usr/bin"})


def test_secrets_never_surface_in_errors_repr_or_logs(
    setup: Setup, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(0)
    secrets = [CAPABILITY, HMAC_B64, HMAC_KEY.hex(), repr(HMAC_KEY)]
    blobs: list[str] = []
    config = setup.load()
    blobs += [repr(config), str(config), repr(config.client)]
    attempts: list[Callable[[], object]] = [
        lambda: setup.load(environ={"LICENCAS_CAPABILITY": CAPABILITY}),
        lambda: cc.load_connector_config(setup.config, credentials_dir=setup.creds / "nope", environ={}),
    ]
    setup.write_config(with_client(key_id=""))
    attempts.append(setup.load)
    (setup.creds / CRED_HMAC).chmod(0o640)
    setup.write_config()
    attempts.append(setup.load)
    (setup.creds / CRED_HMAC).chmod(0o400)
    (setup.creds / CRED_CAPABILITY).chmod(0o600)
    (setup.creds / CRED_CAPABILITY).write_text("bad capability value with spaces " + CAPABILITY)
    attempts.append(setup.load)
    for attempt in attempts:
        with pytest.raises(cc.ConnectorConfigError) as caught:
            attempt()
        error = caught.value
        assert error.__cause__ is None and error.__context__ is None or error.__suppress_context__
        blobs += [str(error), repr(error), "".join(traceback.format_exception(error))]
        blobs += [str(arg) for arg in error.args]
    blobs.append(caplog.text)
    for blob in blobs:
        for secret in secrets:
            assert secret not in blob
    assert "bad capability value" not in "".join(blobs)


# ------------------------------------------------------------------ não toca perfil, rede nem import


def test_loader_never_touches_the_hermes_profile(
    setup: Setup, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "hermes-home"
    home.mkdir()
    (home / "config.yaml").write_text("licencas_followup:\n  enabled: true\n")
    (home / ".env").write_text(f"LICENCAS_CAPABILITY={CAPABILITY}\nLICENCAS_HMAC_KEY_B64={HMAC_B64}\n")
    (home / "auth-state").mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    seen: list[str] = []
    real_open = os.open

    def recording(path: str, flags: int, mode: int = 0o777, *, dir_fd: int | None = None) -> int:
        seen.append(path)
        return real_open(path, flags, mode, dir_fd=dir_fd)

    monkeypatch.setattr(os, "open", recording)
    setup.load()
    assert seen
    assert not [path for path in seen if str(home) in path]
    # sem credencial própria o perfil não serve de fallback
    (setup.creds / CRED_HMAC).unlink()
    refused(setup.load, "credential_missing", CRED_HMAC)
    assert not [path for path in seen if str(home) in path]


def test_loader_opens_no_socket(setup: Setup, monkeypatch: pytest.MonkeyPatch) -> None:
    def forbidden(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("socket aberto")

    monkeypatch.setattr(socket, "socket", forbidden)
    monkeypatch.setattr(socket, "create_connection", forbidden)
    monkeypatch.setattr(socket, "getaddrinfo", forbidden)
    assert setup.load().bridge_url == "http://127.0.0.1:3000"


def run_python(code: str) -> str:
    result = subprocess.run(
        [sys.executable, "-c", code],
        cwd=REPO,
        env={"PATH": os.environ.get("PATH", ""), "PYTHONPATH": str(REPO), "HOME": "/nonexistent"},
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    return result.stdout


def test_import_has_no_side_effects_or_forbidden_modules() -> None:
    out = run_python(
        "import sys, os\n"
        "import gateway.licencas_client\n"
        "before_modules, before_env = set(sys.modules), dict(os.environ)\n"
        "import gateway.licencas_connector_config\n"
        "added = sorted(set(sys.modules) - before_modules)\n"
        "bad = [m for m in ('dotenv', 'run_agent', 'gateway.run', 'tools') if m in sys.modules]\n"
        "print(added, bad, dict(os.environ) == before_env)\n"
    )
    assert out.strip() == "['gateway.licencas_connector_config'] [] True"


def test_guard_does_not_import_the_connector_config() -> None:
    assert "licencas_connector_config" not in (REPO / "gateway" / "licencas_followup.py").read_text()
    out = run_python(
        "import sys, gateway.licencas_followup\n"
        "print('gateway.licencas_connector_config' in sys.modules)\n"
    )
    assert out.strip() == "False"


# ------------------------------------------------------------------ ordem e contrato de erro


def test_public_fields_fail_before_any_credential_is_opened(
    setup: Setup, monkeypatch: pytest.MonkeyPatch
) -> None:
    setup.write_config(with_client(key_id=""))
    opened: list[str] = []
    real_open = os.open

    def recording(path: str, flags: int, mode: int = 0o777, *, dir_fd: int | None = None) -> int:
        opened.append(path)
        return real_open(path, flags, mode, dir_fd=dir_fd)

    monkeypatch.setattr(os, "open", recording)
    refused(lambda: setup.load(credentials_dir=setup.creds / "nowhere"), "client_config", "key_id")
    assert opened == [str(setup.config)]


def test_error_contract(setup: Setup) -> None:
    setup.write_config(with_client(key_id=""))
    error = refused(setup.load, "client_config", "key_id")
    assert isinstance(error, lc.LicencasConfigError)
    assert error.action is lc.LicencasAction.DO_NOT_RETRY
    assert str(error) == "licencas connector reason=client_config field=key_id"
    assert error.__cause__ is None
    assert error.__suppress_context__ or error.__context__ is None
    assert cc.ERROR_REASONS >= {
        "client_config", "secret_in_config", "secret_in_environment", "credential_missing",
    }


def test_loader_signature_is_closed_and_has_no_hermes_default() -> None:
    import inspect

    params = inspect.signature(cc.load_connector_config).parameters
    assert list(params) == ["config_path", "credentials_dir", "environ"]
    assert params["config_path"].default is inspect.Parameter.empty
    assert params["credentials_dir"].kind is inspect.Parameter.KEYWORD_ONLY


def test_platform_without_nofollow_is_refused(
    setup: Setup, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delattr(os, "O_NOFOLLOW")
    refused(setup.load, "platform_unsupported")


# ------------------------------------------------------------------ ACL do LoadCredential (systemd 257)
# O systemd entrega CREDENTIALS_DIRECTORY como root com uma ACL POSIX de acesso (user:<serviço>); os bits
# de grupo do stat passam a ser a máscara da ACL. As ACLs abaixo são reais (xattr do kernel em tmp_path).

ACL_XATTR = "system.posix_acl_access"
ACL_USER_OBJ, ACL_USER, ACL_GROUP_OBJ, ACL_GROUP, ACL_MASK, ACL_OTHER = 0x01, 0x02, 0x04, 0x08, 0x10, 0x20
ACL_UNDEFINED = 0xFFFFFFFF
NOBODY = 65534


def acl(*entries: tuple[int, int, int]) -> bytes:
    return struct.pack("<I", 2) + b"".join(struct.pack("<HHI", *entry) for entry in entries)


def systemd_layout(
    owner: int, perm: int, *, named: tuple[int, ...] | None = None, group_obj: int = 0,
    groups: tuple[int, ...] = (), mask: int | None = None, other: int = 0,
) -> bytes:
    """Dono, ``user:<uid>`` (o serviço), ``group::---``, máscara e ``other::---``, na ordem do kernel."""
    users = (os.geteuid(),) if named is None else named
    return acl(
        (ACL_USER_OBJ, owner, ACL_UNDEFINED),
        *((ACL_USER, perm, uid) for uid in sorted(users)),
        (ACL_GROUP_OBJ, group_obj, ACL_UNDEFINED),
        *((ACL_GROUP, perm, gid) for gid in sorted(groups)),
        (ACL_MASK, perm if mask is None else mask, ACL_UNDEFINED),
        (ACL_OTHER, other, ACL_UNDEFINED),
    )


def set_acl(path: Path, value: bytes) -> None:
    try:
        os.setxattr(path, ACL_XATTR, value)
    except OSError as error:
        if error.errno in (errno.ENOTSUP, errno.EOPNOTSUPP):
            pytest.skip("sistema de arquivos sem ACL POSIX")
        raise


def deliver_like_systemd(setup: Setup) -> None:
    set_acl(setup.creds, systemd_layout(0o7, 0o5))
    for name in (CRED_CAPABILITY, CRED_HMAC):
        set_acl(setup.creds / name, systemd_layout(0o4, 0o4))


def test_systemd_load_credential_acl_layout_is_trusted(setup: Setup) -> None:
    deliver_like_systemd(setup)
    assert stat.S_IMODE(setup.creds.stat().st_mode) == 0o750  # bits de grupo = máscara r-x
    for name in (CRED_CAPABILITY, CRED_HMAC):
        assert stat.S_IMODE((setup.creds / name).stat().st_mode) == 0o440
    loaded = setup.load()
    assert loaded.client.capability == CAPABILITY
    assert loaded.client.hmac_key == HMAC_KEY


ACL_VARIANTS: dict[str, Callable[[int, int], bytes]] = {
    "other_named_user": lambda owner, perm: systemd_layout(owner, perm, named=(NOBODY,)),
    "second_named_user": lambda owner, perm: systemd_layout(owner, perm, named=(os.geteuid(), NOBODY)),
    "no_named_user": lambda owner, perm: systemd_layout(owner, perm, named=()),
    "group_obj_access": lambda owner, perm: systemd_layout(owner, perm, group_obj=0o4),
    "named_group": lambda owner, perm: systemd_layout(owner, perm, groups=(os.getegid(),)),
    "write_in_mask": lambda owner, perm: systemd_layout(owner, perm | 0o2),
    "other_access": lambda owner, perm: systemd_layout(owner, perm, other=0o4),
}


@pytest.mark.parametrize("variant", sorted(ACL_VARIANTS))
def test_credentials_dir_acl_open_to_anyone_else_is_refused(setup: Setup, variant: str) -> None:
    set_acl(setup.creds, ACL_VARIANTS[variant](0o7, 0o5))
    refused(setup.load, "credentials_dir_untrusted", "credentials_dir")


@pytest.mark.parametrize("variant", sorted(ACL_VARIANTS))
@pytest.mark.parametrize("name", [CRED_CAPABILITY, CRED_HMAC])
def test_credential_file_acl_open_to_anyone_else_is_refused(setup: Setup, variant: str, name: str) -> None:
    deliver_like_systemd(setup)
    set_acl(setup.creds / name, ACL_VARIANTS[variant](0o4, 0o4))
    refused(setup.load, "credential_untrusted", name)


def test_acl_does_not_excuse_special_bits_or_owner_execute(setup: Setup) -> None:
    deliver_like_systemd(setup)
    path = setup.creds / CRED_HMAC
    for mode in (0o4440, 0o540):
        os.chmod(path, mode)  # chmod reescreve só dono/máscara/outros; a ACL nomeada continua
        refused(setup.load, "credential_untrusted", CRED_HMAC)
    os.chmod(path, 0o440)
    setup.load()


@pytest.mark.parametrize(
    "value",
    [
        b"",
        struct.pack("<I", 2),
        struct.pack("<I", 1) + systemd_layout(0o7, 0o5)[4:],
        systemd_layout(0o7, 0o5)[:-3],
        systemd_layout(0o7, 0o5) + struct.pack("<HHI", 0x40, 0, 0),
        systemd_layout(0o7, 0o5) + struct.pack("<HHI", ACL_MASK, 0o5, ACL_UNDEFINED),
    ],
    ids=["empty", "header_only", "version", "truncated", "unknown_tag", "duplicate_mask"],
)
def test_malformed_or_unknown_acl_fails_closed(
    setup: Setup, monkeypatch: pytest.MonkeyPatch, value: bytes
) -> None:
    setup.creds.chmod(0o750)  # sem ACL real: só o xattr relatado decidiria
    monkeypatch.setattr(os, "getxattr", lambda *_args, **_kw: value)
    refused(setup.load, "credentials_dir_untrusted", "credentials_dir")


def test_group_bits_without_any_acl_stay_refused(setup: Setup, monkeypatch: pytest.MonkeyPatch) -> None:
    setup.creds.chmod(0o750)
    refused(setup.load, "credentials_dir_untrusted", "credentials_dir")
    monkeypatch.delattr(os, "getxattr")
    refused(setup.load, "credentials_dir_untrusted", "credentials_dir")
