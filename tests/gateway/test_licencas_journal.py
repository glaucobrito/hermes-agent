"""Diário técnico durável do conector de Licenças (U4), contra ARQUIVOS reais.

Diretórios, arquivos, modos, symlinks, FIFOs, links físicos, processos filhos e ``flock`` são reais
(``tmp_path``). O único dublê é a falha injetada em uma syscall (``fsync``/``write``/
``rename``/``unlink`` pelo ponto ``journal._SYSCALLS``) e o UID esperado (``journal._euid``): não há
como fazer o kernel falhar um ``fsync`` ou trocar o dono do arquivo sem root; cada uso leva o
comentário ``sweep-ok`` com a razão. Nenhum socket, rede, perfil Hermes ou segredo participa.
Requisito -> spec: docs/plans/licencas-connector-journal-bdd.md.
"""

from __future__ import annotations

import ast
import dataclasses
import fcntl
import json
import logging
import os
import stat
import subprocess
import sys
import textwrap
import threading
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import pytest

import gateway.licencas_journal as journal
from gateway.licencas_journal import (
    DeliveryAttempt,
    JournalConflictError,
    JournalError,
    LicencasJournal,
    TombstoneReason,
)

REPO = Path(__file__).resolve().parents[2]

ENVELOPE = "ab" * 32
OTHER_ENVELOPE = "cd" * 32
JOB = "0a0a0a0a-1111-4222-8333-444444444444"
ATTEMPT = "1b1b1b1b-2222-4333-8444-555555555555"
OTHER_ATTEMPT = "2c2c2c2c-3333-4444-9555-666666666666"
INTENT = "ef" * 32
NOW = datetime(2026, 11, 28, 12, 0, 0, tzinfo=UTC)
STAMP = "2026-11-28T11:00:00.000000Z"
SENTINEL = "SEGREDO-SINTETICO-NAO-VAZAR"


def _stamp(moment: datetime) -> str:
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def make_root(tmp_path: Path, name: str = "state") -> Path:
    root = tmp_path / name
    root.mkdir()
    root.chmod(0o700)
    return root


def attempt(**changes: object) -> DeliveryAttempt:
    base: dict[str, object] = {
        "job_id": JOB,
        "attempt_id": ATTEMPT,
        "fence": 3,
        "intent_hash": INTENT,
        "send_before": "2026-11-28T11:05:00.000000Z",
        "prepared_at": STAMP,
        "state": "pending",
    }
    base.update(changes)
    return DeliveryAttempt(**base)  # type: ignore[arg-type]  # sweep-ok: o teste injeta valores inválidos de propósito


def tombstone_path(root: Path, envelope: str = ENVELOPE) -> Path:
    return root / "tombstones" / f"{envelope}.json"


def attempt_path(root: Path, attempt_id: str = ATTEMPT) -> Path:
    return root / "attempts" / f"{attempt_id}.json"


def write_tombstone(
    j: LicencasJournal,
    envelope: str = ENVELOPE,
    reason: TombstoneReason = TombstoneReason.ACTOR_NOT_MEMBER,
    count: int = 1,
    at: str = STAMP,
) -> None:
    j.write_tombstone(envelope, reason, delivery_count=count, recorded_at=at)


def fail_on(monkeypatch: pytest.MonkeyPatch, name: str, *, nth: int = 1, kind: str = "any") -> list[int]:
    """Faz a ``nth`` chamada da syscall ``name`` levantar ``OSError(EIO)``.

    ``kind`` restringe ``fsync`` a ``file`` ou ``dir``. Devolve a lista de descritores vistos.
    """
    real = getattr(journal._SYSCALLS, name)
    seen: list[int] = []

    def wrapper(*args: object, **kwargs: object) -> object:
        if name == "fsync":
            fd = args[0]
            is_dir = stat.S_ISDIR(os.fstat(fd).st_mode)  # type: ignore[arg-type]  # sweep-ok: fd inteiro
            if kind == "any" or (kind == "dir") == is_dir:
                seen.append(fd)  # type: ignore[arg-type]  # sweep-ok: fd inteiro
                if len(seen) == nth:
                    raise OSError(5, "injected")
        else:
            seen.append(len(seen))
            if len(seen) == nth:
                raise OSError(5, "injected")
        return real(*args, **kwargs)

    patched = dataclasses.replace(journal._SYSCALLS, **{name: wrapper})
    monkeypatch.setattr(journal, "_SYSCALLS", patched)  # sweep-ok: o kernel não permite falhar syscall sob demanda
    return seen


# ---------------------------------------------------------------- import sem E/S


def test_import_performs_no_io_and_never_reads_hermes_home(tmp_path: Path) -> None:
    script = textwrap.dedent(
        f"""
        import sys
        sys.path.insert(0, {str(REPO)!r})
        import gateway.licencas_client, gateway.licencas_connector_config  # dependências já existentes
        opened = []
        sys.addaudithook(lambda e, a: opened.append((e, a[0])) if e in ("open", "os.mkdir", "socket.connect") else None)
        import gateway.licencas_journal
        bad = [x for x in opened if not str(x[1]).endswith((".py", ".pyc", ".so", ".pth"))]
        assert not bad, bad
        """
    )
    env = {"PATH": os.environ["PATH"], "HERMES_HOME": str(tmp_path / "nao-existe")}
    done = subprocess.run(
        [sys.executable, "-c", script], env=env, capture_output=True, text=True, cwd=tmp_path, timeout=60
    )
    assert done.returncode == 0, done.stderr
    assert not (tmp_path / "nao-existe").exists()


def test_module_has_no_profile_model_or_network_dependency() -> None:
    tree = ast.parse(Path(journal.__file__).read_text(encoding="utf-8"))
    used: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            used.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            used.add(node.module or "")
            used.update(alias.name for alias in node.names)
        elif isinstance(node, ast.Name):
            used.add(node.id)
        elif isinstance(node, ast.Attribute):
            used.add(node.attr)
        elif isinstance(node, ast.Constant) and isinstance(node.value, str) and node is not tree.body[0].value:  # type: ignore[attr-defined]  # sweep-ok: tree.body[0] é a docstring do módulo
            used.add(node.value)
    for forbidden in ("get_hermes_home", "HERMES_HOME", "hermes_constants", "dotenv", "httpx", "socket", "print", "environ", "getenv"):
        assert forbidden not in used, forbidden


# ---------------------------------------------------------------- raiz e subdiretórios (J06)


def test_constructor_creates_private_subdirectories_and_files_are_private(tmp_path: Path) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    for name in ("tombstones", "attempts"):
        info = (root / name).lstat()
        assert stat.S_ISDIR(info.st_mode)
        assert stat.S_IMODE(info.st_mode) == 0o700
        assert info.st_uid == os.geteuid()
    write_tombstone(j)
    j.record_attempt(attempt())
    for path in (tombstone_path(root), attempt_path(root)):
        assert stat.S_IMODE(path.lstat().st_mode) == 0o600
        assert path.lstat().st_nlink == 1


def test_constructor_accepts_existing_private_subdirectories(tmp_path: Path) -> None:
    root = make_root(tmp_path)
    LicencasJournal(root)
    LicencasJournal(root)  # segunda partida: nada a criar, nada a recusar


@pytest.mark.parametrize("bad", ["relative/dir", "", "/a/../b", "/"])
def test_constructor_refuses_relative_or_non_normalized_root(bad: str) -> None:
    with pytest.raises(JournalError) as raised:
        LicencasJournal(Path(bad))
    assert raised.value.reason == "root_invalid"


def test_constructor_refuses_non_path_root() -> None:
    with pytest.raises(JournalError) as raised:
        LicencasJournal("/tmp/x")  # type: ignore[arg-type]  # sweep-ok: o contrato exige Path
    assert raised.value.reason == "root_invalid"


def test_constructor_refuses_missing_root(tmp_path: Path) -> None:
    with pytest.raises(JournalError) as raised:
        LicencasJournal(tmp_path / "nao-existe")
    assert raised.value.reason == "root_missing"
    assert not (tmp_path / "nao-existe").exists()  # nunca cria a raiz


def test_constructor_refuses_symlink_root(tmp_path: Path) -> None:
    real = make_root(tmp_path, "real")
    link = tmp_path / "link"
    link.symlink_to(real)
    with pytest.raises(JournalError) as raised:
        LicencasJournal(link)
    assert raised.value.reason == "root_untrusted"
    assert not (real / "tombstones").exists()  # não seguiu o link nem criou nada


def test_constructor_refuses_symlink_in_an_ancestor_of_the_root(tmp_path: Path) -> None:
    real = make_root(tmp_path, "real")
    (real / "inner").mkdir(mode=0o700)
    link = tmp_path / "ancestor"
    link.symlink_to(real)
    with pytest.raises(JournalError) as raised:
        LicencasJournal(link / "inner")
    assert raised.value.reason == "root_untrusted"
    assert not (real / "inner" / "tombstones").exists()


@pytest.mark.parametrize("mode", [0o755, 0o750, 0o770, 0o701, 0o500, 0o600])
def test_constructor_refuses_root_with_wrong_mode(tmp_path: Path, mode: int) -> None:
    root = tmp_path / "state"
    root.mkdir()
    root.chmod(mode)
    try:
        with pytest.raises(JournalError) as raised:
            LicencasJournal(root)
        assert raised.value.reason == "root_untrusted"
    finally:
        root.chmod(0o700)


def test_constructor_refuses_root_that_is_a_regular_file(tmp_path: Path) -> None:
    path = tmp_path / "file"
    path.write_text("x")
    path.chmod(0o700)
    with pytest.raises(JournalError) as raised:
        LicencasJournal(path)
    assert raised.value.reason == "root_untrusted"


def test_constructor_refuses_root_owned_by_another_uid(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = make_root(tmp_path)
    # Sem root não há chown para outro UID; o UID esperado é a única entrada trocada.
    monkeypatch.setattr(journal, "_euid", lambda: os.geteuid() + 1)  # sweep-ok: UID alheio inalcançável sem root
    with pytest.raises(JournalError) as raised:
        LicencasJournal(root)
    assert raised.value.reason == "root_untrusted"
    assert not (root / "tombstones").exists()


def test_root_owned_by_root_is_not_trusted_unless_it_is_the_current_uid(tmp_path: Path) -> None:
    # A raiz de outro dono (inclusive root) é recusada pelo mesmo teste do UID esperado.
    assert journal._euid() == os.geteuid()
    source = Path(journal.__file__).read_text(encoding="utf-8")
    assert "st_uid in (" not in source


@pytest.mark.parametrize("name", ["tombstones", "attempts"])
def test_constructor_refuses_symlinked_subdirectory(tmp_path: Path, name: str) -> None:
    root = make_root(tmp_path)
    outside = make_root(tmp_path, "outside")
    (root / name).symlink_to(outside)
    with pytest.raises(JournalError) as raised:
        LicencasJournal(root)
    assert raised.value.reason == "subdir_untrusted"
    assert list(outside.iterdir()) == []


@pytest.mark.parametrize("name", ["tombstones", "attempts"])
@pytest.mark.parametrize("mode", [0o755, 0o770])
def test_constructor_refuses_subdirectory_with_wrong_mode(tmp_path: Path, name: str, mode: int) -> None:
    root = make_root(tmp_path)
    LicencasJournal(root)
    (root / name).chmod(mode)
    try:
        with pytest.raises(JournalError) as raised:
            LicencasJournal(root)
        assert raised.value.reason == "subdir_untrusted"
    finally:
        (root / name).chmod(0o700)


@pytest.mark.parametrize("name", ["tombstones", "attempts"])
def test_constructor_refuses_subdirectory_that_is_a_file(tmp_path: Path, name: str) -> None:
    root = make_root(tmp_path)
    (root / name).write_text("x")
    with pytest.raises(JournalError) as raised:
        LicencasJournal(root)
    assert raised.value.reason == "subdir_untrusted"


def test_subdirectory_replaced_by_symlink_after_start_is_refused_on_next_call(tmp_path: Path) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    outside = make_root(tmp_path, "outside")
    (root / "attempts").rename(tmp_path / "moved")
    (root / "attempts").symlink_to(outside)
    with pytest.raises(JournalError) as raised:
        j.record_attempt(attempt())
    assert raised.value.reason == "subdir_untrusted"
    assert list(outside.iterdir()) == []
    with pytest.raises(JournalError):
        j.pending_attempts()


def test_root_replaced_by_symlink_after_start_is_refused_on_next_call(tmp_path: Path) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    outside = make_root(tmp_path, "outside")
    root.rename(tmp_path / "moved")
    root.symlink_to(outside)
    with pytest.raises(JournalError) as raised:
        write_tombstone(j)
    assert raised.value.reason == "root_untrusted"
    assert list(outside.iterdir()) == []


# ---------------------------------------------------------------- tombstone (J01-J03)


def test_write_tombstone_persists_exactly_the_five_documented_keys(tmp_path: Path) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    write_tombstone(j, count=4, at="2026-11-28T10:00:00.123456Z", reason=TombstoneReason.PAYLOAD_TOO_LARGE)
    raw = tombstone_path(root).read_bytes()
    assert json.loads(raw) == {
        "schema": "hermes.licencas.tombstone.v1",
        "envelope_id": ENVELOPE,
        "reason": "payload_too_large",
        "recorded_at": "2026-11-28T10:00:00.123456Z",
        "delivery_count": 4,
    }
    assert list(json.loads(raw)) == ["schema", "envelope_id", "reason", "recorded_at", "delivery_count"]
    assert [p.name for p in (root / "tombstones").iterdir()] == [f"{ENVELOPE}.json"]  # sem temporário


def test_reason_enum_is_exactly_the_seven_documented_values() -> None:
    assert {r.value for r in TombstoneReason} == {
        "envelope_malformed",
        "envelope_integrity",
        "invalid_actor_jid",
        "invalid_message_id",
        "actor_not_member",
        "ingest_conflict",
        "payload_too_large",
    }


@pytest.mark.parametrize("reason", list(TombstoneReason))
def test_every_reason_roundtrips_through_a_new_instance(tmp_path: Path, reason: TombstoneReason) -> None:
    root = make_root(tmp_path)
    write_tombstone(LicencasJournal(root), reason=reason)
    assert LicencasJournal(root).has_tombstone(ENVELOPE) is True


def test_has_tombstone_is_false_when_absent_and_true_after_restart(tmp_path: Path) -> None:
    root = make_root(tmp_path)
    first = LicencasJournal(root)
    assert first.has_tombstone(ENVELOPE) is False
    write_tombstone(first)
    restarted = LicencasJournal(root)  # reinício: nova instância lendo só arquivos
    assert restarted.has_tombstone(ENVELOPE) is True
    assert restarted.has_tombstone(OTHER_ENVELOPE) is False


def test_tombstone_file_has_no_forbidden_content(tmp_path: Path) -> None:
    root = make_root(tmp_path)
    write_tombstone(LicencasJournal(root))
    raw = tombstone_path(root).read_text()
    for forbidden in ("@", "text", "token", "jid", "phone", "name", "destination", "message_id"):
        assert forbidden not in raw.replace("envelope_id", "").replace("delivery_count", ""), forbidden


def test_rewriting_an_identical_tombstone_is_idempotent_and_preserves_the_file(tmp_path: Path) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    write_tombstone(j)
    before = tombstone_path(root).read_bytes()
    inode = tombstone_path(root).stat().st_ino
    write_tombstone(j)
    assert tombstone_path(root).read_bytes() == before
    assert tombstone_path(root).stat().st_ino == inode  # nem regravou
    assert [p.name for p in (root / "tombstones").iterdir()] == [f"{ENVELOPE}.json"]


@pytest.mark.parametrize(
    "change",
    [
        {"reason": TombstoneReason.INGEST_CONFLICT},
        {"count": 2},
        {"at": "2026-11-28T11:00:00.000001Z"},
    ],
)
def test_conflicting_tombstone_fails_closed_and_keeps_the_original(tmp_path: Path, change: dict[str, object]) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    write_tombstone(j)
    before = tombstone_path(root).read_bytes()
    with pytest.raises(JournalConflictError) as raised:
        write_tombstone(j, **change)  # type: ignore[arg-type]  # sweep-ok: kwargs do teste são os do helper
    assert raised.value.reason == "conflict"
    assert tombstone_path(root).read_bytes() == before
    assert [p.name for p in (root / "tombstones").iterdir()] == [f"{ENVELOPE}.json"]


@pytest.mark.parametrize(
    "bad_envelope",
    ["", "AB" * 32, "ab" * 31, "ab" * 33, "../" + "a" * 61, "zz" * 32, ENVELOPE + "\n", None, 7],
)
def test_write_tombstone_rejects_invalid_envelope_id(tmp_path: Path, bad_envelope: object) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    with pytest.raises(JournalError) as raised:
        j.write_tombstone(bad_envelope, TombstoneReason.ACTOR_NOT_MEMBER, delivery_count=1, recorded_at=STAMP)  # type: ignore[arg-type]  # sweep-ok: entrada inválida de propósito
    assert raised.value.reason == "invalid_argument"
    assert list((root / "tombstones").iterdir()) == []
    with pytest.raises(JournalError):
        j.has_tombstone(bad_envelope)  # type: ignore[arg-type]  # sweep-ok: entrada inválida de propósito


@pytest.mark.parametrize("bad_reason", ["actor_not_member", "other", None, 1])
def test_write_tombstone_requires_the_enum_not_raw_text(tmp_path: Path, bad_reason: object) -> None:
    j = LicencasJournal(make_root(tmp_path))
    with pytest.raises(JournalError) as raised:
        j.write_tombstone(ENVELOPE, bad_reason, delivery_count=1, recorded_at=STAMP)  # type: ignore[arg-type]  # sweep-ok: entrada inválida de propósito
    assert raised.value.reason == "invalid_argument"


@pytest.mark.parametrize("bad_count", [True, False, 0, -1, 1.0, "1", None, 2**53])
def test_write_tombstone_rejects_bool_float_and_out_of_range_counts(tmp_path: Path, bad_count: object) -> None:
    j = LicencasJournal(make_root(tmp_path))
    with pytest.raises(JournalError) as raised:
        j.write_tombstone(ENVELOPE, TombstoneReason.ACTOR_NOT_MEMBER, delivery_count=bad_count, recorded_at=STAMP)  # type: ignore[arg-type]  # sweep-ok: entrada inválida de propósito
    assert raised.value.reason == "invalid_argument"


@pytest.mark.parametrize(
    "bad_at",
    [
        "2026-11-28T11:00:00Z",  # sem microssegundos
        "2026-11-28T11:00:00.000000+00:00",
        "2026-11-28T11:00:00.000000-03:00",
        "2026-11-28 11:00:00.000000Z",
        "2026-02-30T11:00:00.000000Z",  # data inexistente
        "2026-11-28T25:00:00.000000Z",
        "",
        None,
        1700000000,
    ],
)
def test_write_tombstone_requires_a_real_utc_instant(tmp_path: Path, bad_at: object) -> None:
    j = LicencasJournal(make_root(tmp_path))
    with pytest.raises(JournalError) as raised:
        j.write_tombstone(ENVELOPE, TombstoneReason.ACTOR_NOT_MEMBER, delivery_count=1, recorded_at=bad_at)  # type: ignore[arg-type]  # sweep-ok: entrada inválida de propósito
    assert raised.value.reason == "invalid_argument"


# ---------------------------------------------------------------- arquivo de tombstone inválido nunca vira "ausente"


def good_tombstone(**changes: object) -> dict[str, object]:
    base: dict[str, object] = {
        "schema": "hermes.licencas.tombstone.v1",
        "envelope_id": ENVELOPE,
        "reason": "actor_not_member",
        "recorded_at": STAMP,
        "delivery_count": 1,
    }
    base.update(changes)
    return base


def plant(path: Path, content: bytes, mode: int = 0o600) -> None:
    path.write_bytes(content)
    path.chmod(mode)


BAD_TOMBSTONES: list[tuple[str, bytes]] = [
    ("empty", b""),
    ("not_json", b"{nope"),
    ("array", b"[]"),
    ("null", b"null"),
    ("extra_key", json.dumps({**good_tombstone(), "text": SENTINEL}).encode()),
    ("missing_key", json.dumps({k: v for k, v in good_tombstone().items() if k != "reason"}).encode()),
    ("wrong_schema", json.dumps(good_tombstone(schema="hermes.licencas.tombstone.v2")).encode()),
    ("unknown_reason", json.dumps(good_tombstone(reason="other")).encode()),
    ("bool_count", json.dumps(good_tombstone(delivery_count=True)).encode()),
    ("float_count", json.dumps(good_tombstone(delivery_count=1.0)).encode()),
    ("zero_count", json.dumps(good_tombstone(delivery_count=0)).encode()),
    ("bad_instant", json.dumps(good_tombstone(recorded_at="ontem")).encode()),
    ("offset_instant", json.dumps(good_tombstone(recorded_at="2026-11-28T11:00:00.000000+00:00")).encode()),
    ("other_envelope", json.dumps(good_tombstone(envelope_id=OTHER_ENVELOPE)).encode()),
    ("bad_envelope", json.dumps(good_tombstone(envelope_id="x")).encode()),
    ("duplicate_key", b'{"schema":"hermes.licencas.tombstone.v1","schema":"hermes.licencas.tombstone.v1"}'),
    ("nan", b'{"delivery_count": NaN}'),
    ("trailing_garbage", json.dumps(good_tombstone()).encode() + b"\nlixo"),
    ("bom", b"\xef\xbb\xbf" + json.dumps(good_tombstone()).encode()),
    ("not_utf8", b"\xff\xfe"),
    ("too_large", b" " * 8192 + json.dumps(good_tombstone()).encode()),
]


@pytest.mark.parametrize(("label", "content"), BAD_TOMBSTONES, ids=[b[0] for b in BAD_TOMBSTONES])
def test_invalid_tombstone_file_is_an_error_never_absence(tmp_path: Path, label: str, content: bytes) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    plant(tombstone_path(root), content)
    with pytest.raises(JournalError) as raised:
        j.has_tombstone(ENVELOPE)
    assert raised.value.reason in {"entry_invalid", "entry_too_large"}
    assert SENTINEL not in str(raised.value)
    assert SENTINEL not in repr(raised.value)
    with pytest.raises(JournalError):
        write_tombstone(j)  # não sobrescreve arquivo inválido nem o trata como "ausente"
    assert tombstone_path(root).read_bytes() == content
    with pytest.raises(JournalError):
        LicencasJournal(root)  # partida falha fechada (J08 para tombstones)


@pytest.mark.parametrize("mode", [0o644, 0o640, 0o660, 0o400, 0o700, 0o666])
def test_tombstone_with_wrong_mode_is_refused(tmp_path: Path, mode: int) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    plant(tombstone_path(root), json.dumps(good_tombstone()).encode(), mode)
    with pytest.raises(JournalError) as raised:
        j.has_tombstone(ENVELOPE)
    assert raised.value.reason == "entry_untrusted"


def test_tombstone_symlink_is_refused_without_reading_the_target(tmp_path: Path) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    target = tmp_path / "target.json"
    plant(target, json.dumps(good_tombstone()).encode())
    tombstone_path(root).symlink_to(target)
    with pytest.raises(JournalError) as raised:
        j.has_tombstone(ENVELOPE)
    assert raised.value.reason == "entry_untrusted"
    with pytest.raises(JournalError):
        write_tombstone(j)
    assert target.read_bytes() == json.dumps(good_tombstone()).encode()


def test_dangling_symlink_is_refused_not_treated_as_absent(tmp_path: Path) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    tombstone_path(root).symlink_to(tmp_path / "nao-existe")
    with pytest.raises(JournalError) as raised:
        j.has_tombstone(ENVELOPE)
    assert raised.value.reason == "entry_untrusted"
    with pytest.raises(JournalError):
        write_tombstone(j)
    assert not (tmp_path / "nao-existe").exists()


def test_tombstone_fifo_is_refused_without_blocking(tmp_path: Path) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    os.mkfifo(tombstone_path(root), 0o600)
    with pytest.raises(JournalError) as raised:
        j.has_tombstone(ENVELOPE)
    assert raised.value.reason == "entry_untrusted"
    with pytest.raises(JournalError):
        write_tombstone(j)


def test_tombstone_directory_in_place_of_file_is_refused(tmp_path: Path) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    tombstone_path(root).mkdir(mode=0o700)
    with pytest.raises(JournalError) as raised:
        j.has_tombstone(ENVELOPE)
    assert raised.value.reason == "entry_untrusted"


def test_hard_linked_tombstone_is_refused(tmp_path: Path) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    plant(tombstone_path(root), json.dumps(good_tombstone()).encode())
    os.link(tombstone_path(root), tmp_path / "second-name")
    with pytest.raises(JournalError) as raised:
        j.has_tombstone(ENVELOPE)
    assert raised.value.reason == "entry_untrusted"


def test_tombstone_owned_by_another_uid_is_refused(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    write_tombstone(j)
    # Sem root não há chown; troca-se só o UID esperado depois da partida.
    monkeypatch.setattr(journal, "_euid", lambda: os.geteuid() + 1)  # sweep-ok: UID alheio inalcançável sem root
    with pytest.raises(JournalError) as raised:
        j.has_tombstone(ENVELOPE)
    assert raised.value.reason in {"root_untrusted", "subdir_untrusted", "entry_untrusted"}


@pytest.mark.parametrize("stray", ["notes.txt", "x.json", ("a" * 63) + ".json", ENVELOPE.upper() + ".json", ".hidden"])
def test_unexpected_entry_in_tombstones_fails_closed_at_start_and_on_purge(tmp_path: Path, stray: str) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    plant(root / "tombstones" / stray, b"{}")
    with pytest.raises(JournalError) as raised:
        LicencasJournal(root)
    assert raised.value.reason == "entry_unexpected"
    with pytest.raises(JournalError):
        j.purge(now=NOW)


# ---------------------------------------------------------------- falhas de escrita/fsync/rename (J02)


def residue(root: Path) -> list[str]:
    return sorted(p.name for sub in ("tombstones", "attempts") for p in (root / sub).iterdir())


def test_file_fsync_failure_raises_leaves_no_tombstone_and_no_temp(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    seen = fail_on(monkeypatch, "fsync", nth=1, kind="file")
    with pytest.raises(JournalError) as raised:
        write_tombstone(j)
    assert raised.value.reason == "write_failed"
    assert len(seen) == 1
    assert j.has_tombstone(ENVELOPE) is False
    assert residue(root) == []


def test_write_failure_raises_leaves_no_tombstone_and_no_temp(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    fail_on(monkeypatch, "write")
    with pytest.raises(JournalError) as raised:
        write_tombstone(j)
    assert raised.value.reason == "write_failed"
    assert j.has_tombstone(ENVELOPE) is False
    assert residue(root) == []


def test_publish_failure_raises_leaves_no_tombstone_and_no_temp(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    fail_on(monkeypatch, "rename")
    with pytest.raises(JournalError) as raised:
        write_tombstone(j)
    assert raised.value.reason == "write_failed"
    assert j.has_tombstone(ENVELOPE) is False
    assert residue(root) == []


def test_directory_fsync_failure_raises_and_the_retry_is_idempotent_and_durable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    seen = fail_on(monkeypatch, "fsync", nth=1, kind="dir")
    with pytest.raises(JournalError) as raised:
        write_tombstone(j)
    assert raised.value.reason == "write_failed"
    assert len(seen) == 1
    monkeypatch.undo()  # a segunda chamada usa o fsync real
    before = tombstone_path(root).read_bytes() if tombstone_path(root).exists() else None
    write_tombstone(j)  # mesma gravação: o conteúdo é o mesmo, então é idempotente
    assert j.has_tombstone(ENVELOPE) is True
    assert before in (None, tombstone_path(root).read_bytes())
    assert residue(root) == [f"{ENVELOPE}.json"]


def test_idempotent_rewrite_still_syncs_the_directory_before_reporting_success(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    write_tombstone(j)
    seen = fail_on(monkeypatch, "fsync", nth=1, kind="dir")
    with pytest.raises(JournalError):
        write_tombstone(j)  # existe, mas a durabilidade do nome não foi provada
    assert len(seen) == 1


def test_a_stale_temp_from_a_crash_never_counts_as_an_entry(tmp_path: Path) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    plant(root / "tombstones" / ".tmp-deadbeef", b'{"half":')
    plant(root / "attempts" / ".tmp-deadbeef", b'{"half":')
    assert j.has_tombstone(ENVELOPE) is False
    assert j.pending_attempts() == ()
    LicencasJournal(root)  # a partida tolera sobra de temporário


CRASH_SCRIPT = textwrap.dedent(
    """
    import os, sys, dataclasses
    from pathlib import Path
    sys.path.insert(0, {repo!r})
    import gateway.licencas_journal as journal
    step = {step!r}
    j = journal.LicencasJournal(Path({root!r}))  # a partida sincroniza a raiz: a falha entra só depois dela
    real = journal._SYSCALLS
    def die(*a, **k):
        os._exit(77)
    if step == "fsync_dir":
        import stat
        def die_on_dir(fd):
            if stat.S_ISDIR(os.fstat(fd).st_mode):
                os._exit(77)
            return real.fsync(fd)
        journal._SYSCALLS = dataclasses.replace(real, fsync=die_on_dir)
    else:
        journal._SYSCALLS = dataclasses.replace(real, **{{step: die}})
    {action}
    os._exit(0)
    """
)

TOMBSTONE_ACTION = (
    "j.write_tombstone({e!r}, journal.TombstoneReason.ACTOR_NOT_MEMBER, delivery_count=1, recorded_at={at!r})"
)


@pytest.mark.parametrize("step", ["fsync", "rename"])
def test_real_process_crash_during_tombstone_write_leaves_no_partial_tombstone(tmp_path: Path, step: str) -> None:
    root = make_root(tmp_path)
    LicencasJournal(root)
    script = CRASH_SCRIPT.format(
        repo=str(REPO), step=step, root=str(root), action=TOMBSTONE_ACTION.format(e=ENVELOPE, at=STAMP)
    )
    done = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, timeout=60)
    assert done.returncode == 77, done.stderr  # morreu no ponto injetado, sem limpar nada
    restarted = LicencasJournal(root)  # a nova partida lê só o que está em disco
    assert restarted.has_tombstone(ENVELOPE) is False
    write_tombstone(restarted)  # e o processo seguinte consegue gravar normalmente
    assert restarted.has_tombstone(ENVELOPE) is True


def test_real_process_crash_after_publish_before_directory_sync_leaves_a_complete_tombstone(tmp_path: Path) -> None:
    root = make_root(tmp_path)
    LicencasJournal(root)
    script = CRASH_SCRIPT.format(
        repo=str(REPO), step="fsync_dir", root=str(root), action=TOMBSTONE_ACTION.format(e=ENVELOPE, at=STAMP)
    )
    done = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, timeout=60)
    assert done.returncode == 77, done.stderr
    restarted = LicencasJournal(root)
    assert restarted.has_tombstone(ENVELOPE) is True  # o rename é atômico: o arquivo está inteiro ou ausente
    assert json.loads(tombstone_path(root).read_bytes())["envelope_id"] == ENVELOPE
    write_tombstone(restarted)  # a repetição é idempotente (e sincroniza o diretório)
    assert residue(root) == [f"{ENVELOPE}.json"]


# ---------------------------------------------------------------- tentativas (J04, J05, J08)


def good_attempt(**changes: object) -> dict[str, object]:
    base: dict[str, object] = {
        "schema": "hermes.licencas.delivery-attempt.v1",
        "job_id": JOB,
        "attempt_id": ATTEMPT,
        "fence": 3,
        "intent_hash": INTENT,
        "send_before": "2026-11-28T11:05:00.000000Z",
        "prepared_at": STAMP,
        "state": "pending",
    }
    base.update(changes)
    return base


def test_record_pending_clear_roundtrip_with_the_exact_documented_file(tmp_path: Path) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    assert j.pending_attempts() == ()
    j.record_attempt(attempt())
    assert json.loads(attempt_path(root).read_bytes()) == good_attempt()
    assert list(json.loads(attempt_path(root).read_bytes())) == list(good_attempt())
    assert j.pending_attempts() == (attempt(),)
    j.clear_attempt(ATTEMPT)
    assert not attempt_path(root).exists()
    assert j.pending_attempts() == ()
    assert residue(root) == []


def test_attempt_file_has_no_text_token_or_destination(tmp_path: Path) -> None:
    root = make_root(tmp_path)
    LicencasJournal(root).record_attempt(attempt())
    raw = attempt_path(root).read_text()
    for forbidden in ("@", "text", "token", "destination", "group", "phone", "recipient", SENTINEL):
        assert forbidden not in raw, forbidden
    assert set(json.loads(raw)) == set(good_attempt())


def test_pending_attempt_survives_restart_and_is_listed_by_a_new_instance(tmp_path: Path) -> None:
    root = make_root(tmp_path)
    LicencasJournal(root).record_attempt(attempt())
    LicencasJournal(root).record_attempt(attempt(attempt_id=OTHER_ATTEMPT, job_id=OTHER_ATTEMPT))
    restarted = LicencasJournal(root)
    assert {a.attempt_id for a in restarted.pending_attempts()} == {ATTEMPT, OTHER_ATTEMPT}
    assert restarted.pending_attempts() == tuple(sorted(restarted.pending_attempts(), key=lambda a: a.attempt_id))


def test_mark_needs_reconcile_keeps_the_entry_and_removes_it_from_pending(tmp_path: Path) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    j.record_attempt(attempt())
    j.mark_needs_reconcile(ATTEMPT)
    assert j.pending_attempts() == ()
    assert j.reconcile_attempts() == (attempt(state="needs_reconcile"),)
    assert json.loads(attempt_path(root).read_bytes()) == good_attempt(state="needs_reconcile")
    restarted = LicencasJournal(root)
    assert restarted.pending_attempts() == ()
    assert restarted.reconcile_attempts() == (attempt(state="needs_reconcile"),)
    assert stat.S_IMODE(attempt_path(root).lstat().st_mode) == 0o600
    assert residue(root) == [f"{ATTEMPT}.json"]


def test_mark_needs_reconcile_twice_is_idempotent(tmp_path: Path) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    j.record_attempt(attempt())
    j.mark_needs_reconcile(ATTEMPT)
    j.mark_needs_reconcile(ATTEMPT)
    assert j.reconcile_attempts() == (attempt(state="needs_reconcile"),)


def test_mark_needs_reconcile_on_unknown_attempt_is_not_found_and_creates_nothing(tmp_path: Path) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    with pytest.raises(JournalError) as raised:
        j.mark_needs_reconcile(ATTEMPT)
    assert raised.value.reason == "not_found"
    assert residue(root) == []


def test_record_needs_reconcile_state_directly_is_allowed_and_never_listed_as_pending(tmp_path: Path) -> None:
    j = LicencasJournal(make_root(tmp_path))
    j.record_attempt(attempt(state="needs_reconcile"))
    assert j.pending_attempts() == ()
    assert len(j.reconcile_attempts()) == 1


def test_identical_record_is_idempotent_and_does_not_rewrite(tmp_path: Path) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    j.record_attempt(attempt())
    inode = attempt_path(root).stat().st_ino
    j.record_attempt(attempt())
    assert attempt_path(root).stat().st_ino == inode
    assert len(j.pending_attempts()) == 1


@pytest.mark.parametrize(
    "change",
    [
        {"intent_hash": "12" * 32},
        {"fence": 4},
        {"job_id": OTHER_ATTEMPT},
        {"send_before": "2026-11-28T11:06:00.000000Z"},
        {"prepared_at": "2026-11-28T11:00:00.000001Z"},
    ],
)
def test_conflicting_record_fails_closed_and_keeps_the_original(tmp_path: Path, change: dict[str, object]) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    j.record_attempt(attempt())
    before = attempt_path(root).read_bytes()
    with pytest.raises(JournalConflictError):
        j.record_attempt(attempt(**change))
    assert attempt_path(root).read_bytes() == before


def test_record_cannot_downgrade_needs_reconcile_back_to_pending(tmp_path: Path) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    j.record_attempt(attempt())
    j.mark_needs_reconcile(ATTEMPT)
    with pytest.raises(JournalConflictError):
        j.record_attempt(attempt())  # reabriria reenvio automático
    assert j.pending_attempts() == ()
    assert json.loads(attempt_path(root).read_bytes())["state"] == "needs_reconcile"


@pytest.mark.parametrize(
    "change",
    [
        {"job_id": "not-a-uuid"},
        {"job_id": JOB.upper()},
        {"attempt_id": "../../etc/passwd"},
        {"attempt_id": ATTEMPT + "/x"},
        {"attempt_id": ""},
        {"fence": 0},
        {"fence": True},
        {"fence": 1.0},
        {"fence": "3"},
        {"fence": 2**53},
        {"intent_hash": "x"},
        {"intent_hash": INTENT.upper()},
        {"send_before": "2026-11-28T11:05:00Z"},
        {"send_before": "2026-11-28T11:05:00.000000+00:00"},
        {"prepared_at": "ontem"},
        {"prepared_at": None},
        {"state": "done"},
        {"state": "PENDING"},
        {"state": None},
    ],
)
def test_record_rejects_invalid_fields_without_touching_disk(tmp_path: Path, change: dict[str, object]) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    with pytest.raises(JournalError) as raised:
        j.record_attempt(attempt(**change))
    assert raised.value.reason == "invalid_argument"
    assert residue(root) == []


def test_record_rejects_a_non_dataclass_argument(tmp_path: Path) -> None:
    j = LicencasJournal(make_root(tmp_path))
    with pytest.raises(JournalError) as raised:
        j.record_attempt(good_attempt())  # type: ignore[arg-type]  # sweep-ok: entrada inválida de propósito
    assert raised.value.reason == "invalid_argument"


def test_delivery_attempt_is_frozen_and_slotted() -> None:
    value = attempt()
    with pytest.raises(dataclasses.FrozenInstanceError):
        value.fence = 9  # type: ignore[misc]  # sweep-ok: prova que o DTO é imutável
    assert not hasattr(value, "__dict__")


@pytest.mark.parametrize("bad_id", ["", "x", "../x", ATTEMPT.upper(), None, 5])
def test_mark_and_clear_reject_invalid_attempt_ids(tmp_path: Path, bad_id: object) -> None:
    j = LicencasJournal(make_root(tmp_path))
    with pytest.raises(JournalError) as raised:
        j.mark_needs_reconcile(bad_id)  # type: ignore[arg-type]  # sweep-ok: entrada inválida de propósito
    assert raised.value.reason == "invalid_argument"
    with pytest.raises(JournalError) as raised:
        j.clear_attempt(bad_id)  # type: ignore[arg-type]  # sweep-ok: entrada inválida de propósito
    assert raised.value.reason == "invalid_argument"


def test_clear_of_an_absent_attempt_is_idempotent(tmp_path: Path) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    j.clear_attempt(ATTEMPT)
    j.record_attempt(attempt())
    j.clear_attempt(ATTEMPT)
    j.clear_attempt(ATTEMPT)
    assert residue(root) == []


def test_clear_is_durable_directory_fsync_failure_is_reported(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    j.record_attempt(attempt())
    seen = fail_on(monkeypatch, "fsync", nth=1, kind="dir")
    with pytest.raises(JournalError) as raised:
        j.clear_attempt(ATTEMPT)
    assert raised.value.reason == "write_failed"
    assert len(seen) == 1  # a remoção só é sucesso depois do fsync do diretório
    monkeypatch.undo()
    j.clear_attempt(ATTEMPT)  # a repetição é idempotente e sincroniza de novo
    assert residue(root) == []


def test_clear_unlink_failure_keeps_the_entry_and_reports(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    j.record_attempt(attempt())
    fail_on(monkeypatch, "unlink")
    with pytest.raises(JournalError) as raised:
        j.clear_attempt(ATTEMPT)
    assert raised.value.reason == "write_failed"
    monkeypatch.undo()
    assert j.pending_attempts() == (attempt(),)


def test_clear_refuses_to_delete_a_corrupt_entry(tmp_path: Path) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    plant(attempt_path(root), b"{corrompido")
    with pytest.raises(JournalError):
        j.clear_attempt(ATTEMPT)
    assert attempt_path(root).read_bytes() == b"{corrompido"


@pytest.mark.parametrize("step", ["fsync", "write", "rename"])
def test_failed_replace_keeps_the_previous_attempt_intact(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, step: str
) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    j.record_attempt(attempt())
    before = attempt_path(root).read_bytes()
    fail_on(monkeypatch, step, nth=1, kind="file") if step == "fsync" else fail_on(monkeypatch, step)
    with pytest.raises(JournalError) as raised:
        j.mark_needs_reconcile(ATTEMPT)
    assert raised.value.reason == "write_failed"
    assert attempt_path(root).read_bytes() == before  # estado anterior preservado
    assert residue(root) == [f"{ATTEMPT}.json"]  # sem temporário
    monkeypatch.undo()
    assert j.pending_attempts() == (attempt(),)
    j.mark_needs_reconcile(ATTEMPT)
    assert j.reconcile_attempts() != ()


def test_directory_fsync_failure_after_replace_is_reported_and_state_is_one_of_the_two(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    j.record_attempt(attempt())
    fail_on(monkeypatch, "fsync", nth=1, kind="dir")
    with pytest.raises(JournalError):
        j.mark_needs_reconcile(ATTEMPT)
    monkeypatch.undo()
    state = json.loads(attempt_path(root).read_bytes())["state"]
    assert state in {"pending", "needs_reconcile"}  # nunca arquivo parcial
    j.mark_needs_reconcile(ATTEMPT)  # a repetição converge e sincroniza
    assert j.reconcile_attempts() == (attempt(state="needs_reconcile"),)


@pytest.mark.parametrize("step", ["fsync", "rename"])
def test_real_process_crash_during_replace_keeps_the_original_attempt(tmp_path: Path, step: str) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    j.record_attempt(attempt())
    before = attempt_path(root).read_bytes()
    script = CRASH_SCRIPT.format(
        repo=str(REPO), step=step, root=str(root), action=f"j.mark_needs_reconcile({ATTEMPT!r})"
    )
    done = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, timeout=60)
    assert done.returncode == 77, done.stderr
    assert attempt_path(root).read_bytes() == before
    restarted = LicencasJournal(root)
    assert restarted.pending_attempts() == (attempt(),)
    restarted.mark_needs_reconcile(ATTEMPT)
    assert restarted.reconcile_attempts() != ()


def test_real_process_crash_before_first_publish_leaves_no_attempt(tmp_path: Path) -> None:
    root = make_root(tmp_path)
    LicencasJournal(root)
    action = (
        "j.record_attempt(journal.DeliveryAttempt(job_id={j!r}, attempt_id={a!r}, fence=3, intent_hash={h!r},"
        " send_before={s!r}, prepared_at={p!r}, state='pending'))"
    ).format(j=JOB, a=ATTEMPT, h=INTENT, s="2026-11-28T11:05:00.000000Z", p=STAMP)
    script = CRASH_SCRIPT.format(repo=str(REPO), step="rename", root=str(root), action=action)
    done = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, timeout=60)
    assert done.returncode == 77, done.stderr
    assert LicencasJournal(root).pending_attempts() == ()


BAD_ATTEMPTS: list[tuple[str, bytes]] = [
    ("empty", b""),
    ("not_json", b"{nope"),
    ("extra_key", json.dumps({**good_attempt(), "text": SENTINEL}).encode()),
    ("missing_key", json.dumps({k: v for k, v in good_attempt().items() if k != "fence"}).encode()),
    ("wrong_schema", json.dumps(good_attempt(schema="hermes.licencas.delivery-attempt.v2")).encode()),
    ("bool_fence", json.dumps(good_attempt(fence=True)).encode()),
    ("float_fence", json.dumps(good_attempt(fence=3.0)).encode()),
    ("bad_state", json.dumps(good_attempt(state="sent")).encode()),
    ("bad_uuid", json.dumps(good_attempt(job_id="x")).encode()),
    ("bad_hash", json.dumps(good_attempt(intent_hash="x")).encode()),
    ("bad_instant", json.dumps(good_attempt(prepared_at="x")).encode()),
    ("other_attempt_id", json.dumps(good_attempt(attempt_id=OTHER_ATTEMPT)).encode()),
    ("duplicate_key", b'{"state":"pending","state":"pending"}'),
    ("too_large", b" " * 8192 + json.dumps(good_attempt()).encode()),
]


@pytest.mark.parametrize(("label", "content"), BAD_ATTEMPTS, ids=[b[0] for b in BAD_ATTEMPTS])
def test_corrupt_attempt_fails_closed_at_start_and_never_becomes_an_empty_list(
    tmp_path: Path, label: str, content: bytes
) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    plant(attempt_path(root), content)
    with pytest.raises(JournalError) as raised:
        LicencasJournal(root)  # J08: a integração não parte
    assert raised.value.reason in {"entry_invalid", "entry_too_large"}
    assert SENTINEL not in str(raised.value) + repr(raised.value)
    with pytest.raises(JournalError):
        j.pending_attempts()
    with pytest.raises(JournalError):
        j.reconcile_attempts()
    with pytest.raises(JournalError):
        j.record_attempt(attempt())
    with pytest.raises(JournalError):
        j.mark_needs_reconcile(ATTEMPT)
    with pytest.raises(JournalError):
        j.purge(now=NOW)
    assert attempt_path(root).read_bytes() == content


def test_one_corrupt_attempt_hides_no_valid_one_it_fails_the_whole_listing(tmp_path: Path) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    j.record_attempt(attempt())
    plant(attempt_path(root, OTHER_ATTEMPT), b"{corrompido")
    with pytest.raises(JournalError):
        j.pending_attempts()


@pytest.mark.parametrize("mode", [0o644, 0o640, 0o400, 0o700])
def test_attempt_with_wrong_mode_is_refused(tmp_path: Path, mode: int) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    plant(attempt_path(root), json.dumps(good_attempt()).encode(), mode)
    with pytest.raises(JournalError) as raised:
        j.pending_attempts()
    assert raised.value.reason == "entry_untrusted"


def test_attempt_symlink_fifo_hardlink_and_directory_are_refused(tmp_path: Path) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    target = tmp_path / "target.json"
    plant(target, json.dumps(good_attempt()).encode())
    path = attempt_path(root)
    path.symlink_to(target)
    with pytest.raises(JournalError) as raised:
        j.pending_attempts()
    assert raised.value.reason == "entry_untrusted"
    path.unlink()
    os.mkfifo(path, 0o600)
    with pytest.raises(JournalError) as raised:
        j.pending_attempts()
    assert raised.value.reason == "entry_untrusted"
    path.unlink()
    path.mkdir(mode=0o700)
    with pytest.raises(JournalError) as raised:
        j.pending_attempts()
    assert raised.value.reason == "entry_untrusted"
    path.rmdir()
    plant(path, json.dumps(good_attempt()).encode())
    os.link(path, tmp_path / "second-name")
    with pytest.raises(JournalError) as raised:
        j.pending_attempts()
    assert raised.value.reason == "entry_untrusted"


@pytest.mark.parametrize("stray", ["notes.txt", "x.json", "../x", ATTEMPT + ".txt", ".hidden", ATTEMPT.upper() + ".json"])
def test_unexpected_entry_in_attempts_fails_closed(tmp_path: Path, stray: str) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    name = stray.replace("/", "_")
    plant(root / "attempts" / name, b"{}")
    with pytest.raises(JournalError) as raised:
        LicencasJournal(root)
    assert raised.value.reason == "entry_unexpected"
    with pytest.raises(JournalError):
        j.pending_attempts()


# ---------------------------------------------------------------- purge (J07)


def test_purge_removes_only_tombstones_older_than_45_days(tmp_path: Path) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    young, old = "11" * 32, "22" * 32
    write_tombstone(j, young, at=_stamp(NOW - timedelta(days=44)))
    write_tombstone(j, old, at=_stamp(NOW - timedelta(days=46)))
    assert j.purge(now=NOW) == 1
    assert j.has_tombstone(young) is True
    assert j.has_tombstone(old) is False
    assert LicencasJournal(root).has_tombstone(old) is False  # a remoção é durável para a nova instância


def test_purge_boundary_exactly_45_days_is_kept_and_one_microsecond_more_is_removed(tmp_path: Path) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    exact, over = "11" * 32, "22" * 32
    write_tombstone(j, exact, at=_stamp(NOW - timedelta(days=45)))
    write_tombstone(j, over, at=_stamp(NOW - timedelta(days=45, microseconds=1)))
    assert j.purge(now=NOW) == 1
    assert j.has_tombstone(exact) is True
    assert j.has_tombstone(over) is False


def test_purge_never_removes_attempts_whatever_their_age(tmp_path: Path) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    j.record_attempt(attempt(prepared_at="2001-01-01T00:00:00.000000Z", send_before="2001-01-01T00:05:00.000000Z"))
    j.record_attempt(
        attempt(
            attempt_id=OTHER_ATTEMPT,
            state="needs_reconcile",
            prepared_at="2001-01-01T00:00:00.000000Z",
            send_before="2001-01-01T00:05:00.000000Z",
        )
    )
    assert j.purge(now=NOW + timedelta(days=3650)) == 0
    assert len(j.pending_attempts()) == 1
    assert len(j.reconcile_attempts()) == 1


def test_purge_is_idempotent_and_returns_an_int_count(tmp_path: Path) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    write_tombstone(j, at=_stamp(NOW - timedelta(days=90)))
    assert j.purge(now=NOW) == 1
    assert j.purge(now=NOW) == 0
    assert type(j.purge(now=NOW)) is int


def test_purge_accepts_an_aware_non_utc_now_and_compares_in_utc(tmp_path: Path) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    write_tombstone(j, at=_stamp(NOW - timedelta(days=45, hours=1)))
    assert j.purge(now=NOW.astimezone(timezone(timedelta(hours=-3)))) == 1


@pytest.mark.parametrize("bad_now", [datetime(2026, 11, 28), "2026-11-28", None, 1.0])
def test_purge_rejects_naive_or_non_datetime_now(tmp_path: Path, bad_now: object) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    write_tombstone(j, at=_stamp(NOW - timedelta(days=90)))
    with pytest.raises(JournalError) as raised:
        j.purge(now=bad_now)  # type: ignore[arg-type]  # sweep-ok: entrada inválida de propósito
    assert raised.value.reason == "invalid_argument"
    assert j.has_tombstone(ENVELOPE) is True


def test_purge_with_a_corrupt_tombstone_fails_before_deleting_anything(tmp_path: Path) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    old = "22" * 32
    write_tombstone(j, old, at=_stamp(NOW - timedelta(days=90)))
    plant(tombstone_path(root, OTHER_ENVELOPE), b"{corrompido")
    with pytest.raises(JournalError):
        j.purge(now=NOW)
    assert tombstone_path(root, old).exists()


def test_purge_removes_orphan_temporaries_without_touching_user_files_outside_the_journal(tmp_path: Path) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    bystander = root / "do-usuario.txt"  # fora de tombstones/ e attempts/: nunca tocado
    plant(bystander, b"meu arquivo")
    plant(root / "tombstones" / ".tmp-aa", b"x")
    plant(root / "attempts" / ".tmp-bb", b"x")
    assert j.purge(now=NOW) == 0
    assert residue(root) == []
    assert bystander.read_bytes() == b"meu arquivo"


def test_purge_refuses_a_temporary_that_is_a_symlink_and_leaves_the_target(tmp_path: Path) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    target = tmp_path / "alvo.txt"
    plant(target, b"nao apagar")
    (root / "tombstones" / ".tmp-aa").symlink_to(target)
    with pytest.raises(JournalError):
        j.purge(now=NOW)
    assert target.read_bytes() == b"nao apagar"


def test_purge_directory_fsync_failure_is_reported(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    write_tombstone(j, at=_stamp(NOW - timedelta(days=90)))
    fail_on(monkeypatch, "fsync", nth=1, kind="dir")
    with pytest.raises(JournalError) as raised:
        j.purge(now=NOW)
    assert raised.value.reason == "write_failed"
    monkeypatch.undo()
    assert j.purge(now=NOW) == 0  # já removido; a repetição só sincroniza


# ---------------------------------------------------------------- concorrência e segunda instância


def test_two_instances_recording_the_same_attempt_concurrently_converge_on_one_file(tmp_path: Path) -> None:
    root = make_root(tmp_path)
    first, second = LicencasJournal(root), LicencasJournal(root)
    barrier = threading.Barrier(2)
    outcomes: list[str] = []

    def run(j: LicencasJournal) -> None:
        barrier.wait()
        for _ in range(200):
            try:
                j.record_attempt(attempt())
            except JournalError as error:
                outcomes.append(error.reason)
                if error.reason != "busy":
                    return
            else:
                outcomes.append("ok")
                return

    threads = [threading.Thread(target=run, args=(j,)) for j in (first, second)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)
    assert outcomes.count("ok") == 2
    assert residue(root) == [f"{ATTEMPT}.json"]


def test_two_instances_with_conflicting_attempts_never_overwrite_silently(tmp_path: Path) -> None:
    root = make_root(tmp_path)
    first, second = LicencasJournal(root), LicencasJournal(root)
    barrier = threading.Barrier(2)
    results: dict[str, str] = {}

    def run(label: str, j: LicencasJournal, value: DeliveryAttempt) -> None:
        barrier.wait()
        for _ in range(200):
            try:
                j.record_attempt(value)
            except JournalConflictError:
                results[label] = "conflict"
                return
            except JournalError as error:
                if error.reason != "busy":
                    results[label] = error.reason
                    return
            else:
                results[label] = "ok"
                return

    a, b = attempt(), attempt(intent_hash="12" * 32)
    threads = [
        threading.Thread(target=run, args=("a", first, a)),
        threading.Thread(target=run, args=("b", second, b)),
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)
    assert sorted(results.values()) == ["conflict", "ok"]
    winner = a if results["a"] == "ok" else b
    assert LicencasJournal(root).pending_attempts() == (winner,)  # a verdade preservada é a do vencedor


def test_two_instances_conflicting_tombstones_keep_exactly_one_truth(tmp_path: Path) -> None:
    root = make_root(tmp_path)
    first, second = LicencasJournal(root), LicencasJournal(root)
    write_tombstone(first, reason=TombstoneReason.ACTOR_NOT_MEMBER)
    with pytest.raises(JournalConflictError):
        write_tombstone(second, reason=TombstoneReason.INGEST_CONFLICT)
    assert json.loads(tombstone_path(root).read_bytes())["reason"] == "actor_not_member"


def test_mutation_while_another_holder_has_the_lock_fails_fast_with_busy(tmp_path: Path) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    held = os.open(root / "attempts", os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(held, fcntl.LOCK_EX)
        with pytest.raises(JournalError) as raised:
            j.record_attempt(attempt())
        assert raised.value.reason == "busy"
        with pytest.raises(JournalError) as raised:
            j.clear_attempt(ATTEMPT)
        assert raised.value.reason == "busy"
        assert j.pending_attempts() == ()  # leitura não exige o lock
    finally:
        os.close(held)
    j.record_attempt(attempt())  # liberado
    assert len(j.pending_attempts()) == 1


# ---------------------------------------------------------------- nada vaza em erro, log, repr


def test_errors_logs_and_reprs_never_carry_content_paths_or_ids(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    root = make_root(tmp_path, "pasta-sensivel")
    j = LicencasJournal(root)
    plant(tombstone_path(root), json.dumps({**good_tombstone(), "text": SENTINEL}).encode())
    plant(attempt_path(root), json.dumps({**good_attempt(), "text": SENTINEL}).encode())
    texts: list[str] = [repr(j), str(j)]
    with caplog.at_level(logging.DEBUG):
        for call in (
            lambda: j.has_tombstone(ENVELOPE),
            lambda: j.pending_attempts(),
            lambda: j.mark_needs_reconcile(ATTEMPT),
            lambda: j.clear_attempt(ATTEMPT),
            lambda: j.purge(now=NOW),
            lambda: j.record_attempt(attempt()),
            lambda: LicencasJournal(root),
        ):
            with pytest.raises(JournalError) as raised:
                call()
            texts += [str(raised.value), repr(raised.value), str(raised.value.__cause__), str(raised.value.__context__)]
            assert raised.value.__cause__ is None
            assert raised.value.__context__ is None or raised.value.__suppress_context__
    texts += [r.getMessage() for r in caplog.records]
    for text in texts:
        for leaked in (SENTINEL, "pasta-sensivel", ENVELOPE, ATTEMPT, JOB, INTENT, str(tmp_path)):
            assert leaked not in text, (leaked, text)


def test_error_message_has_only_reason_and_field_and_rejects_unknown_reasons() -> None:
    error = JournalError("entry_invalid", "attempt.fence")
    assert str(error) == "licencas journal reason=entry_invalid field=attempt.fence"
    assert error.reason == "entry_invalid"
    with pytest.raises(ValueError):
        JournalError("outro_motivo", "x")
    assert issubclass(JournalConflictError, JournalError)


def test_journal_never_reads_hermes_home_even_when_it_is_set(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    home = tmp_path / "perfil"
    home.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    write_tombstone(j)
    j.record_attempt(attempt())
    assert list(home.iterdir()) == []  # o perfil não é lido nem escrito


# ---------------------------------------------------------------- P1 da revisão: recuperação precisa provar durabilidade


def fsync_spy(monkeypatch: pytest.MonkeyPatch, *, fail_inodes: tuple[int, ...] = ()) -> list[int]:
    """Registra o inode de cada diretório sincronizado; os de ``fail_inodes`` falham sempre com EIO."""
    real = journal._SYSCALLS.fsync
    synced: list[int] = []

    def wrapper(fd: int) -> None:
        info = os.fstat(fd)
        if stat.S_ISDIR(info.st_mode):
            synced.append(info.st_ino)
            if info.st_ino in fail_inodes:
                raise OSError(5, "injected")
        real(fd)

    patched = dataclasses.replace(journal._SYSCALLS, fsync=wrapper)
    monkeypatch.setattr(journal, "_SYSCALLS", patched)  # sweep-ok: o kernel não permite falhar fsync sob demanda
    return synced


def test_recovery_after_root_fsync_failure_syncs_the_root_before_reporting_success(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = make_root(tmp_path)
    fail_on(monkeypatch, "fsync", nth=4, kind="dir")  # tombstones, raiz, attempts, raiz: falha a 2ª sync da raiz
    with pytest.raises(JournalError) as raised:
        LicencasJournal(root)
    assert raised.value.reason == "write_failed"
    assert (root / "attempts").is_dir()  # o nome já está visível: só a durabilidade não foi provada
    monkeypatch.undo()
    synced = fsync_spy(monkeypatch)
    j = LicencasJournal(root)  # recuperação: os subdiretórios já existem
    j.record_attempt(attempt())
    assert root.stat().st_ino in synced


def test_persistent_root_fsync_failure_denies_the_journal_even_when_subdirs_exist(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = make_root(tmp_path)
    LicencasJournal(root)
    fsync_spy(monkeypatch, fail_inodes=(root.stat().st_ino,))
    with pytest.raises(JournalError) as raised:
        LicencasJournal(root)
    assert raised.value.reason == "write_failed"


def test_has_tombstone_after_directory_fsync_failure_syncs_before_answering_true(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    fail_on(monkeypatch, "fsync", nth=1, kind="dir")
    with pytest.raises(JournalError):
        write_tombstone(j)  # rename feito, nome visível, durabilidade não provada
    assert tombstone_path(root).exists()
    monkeypatch.undo()
    synced = fsync_spy(monkeypatch)
    assert LicencasJournal(root).has_tombstone(ENVELOPE) is True  # reinício de processo
    assert (root / "tombstones").stat().st_ino in synced
    synced.clear()
    assert j.has_tombstone(ENVELOPE) is True  # mesma instância
    assert (root / "tombstones").stat().st_ino in synced


def test_has_tombstone_never_answers_true_while_the_directory_fsync_keeps_failing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    fail_on(monkeypatch, "fsync", nth=1, kind="dir")
    with pytest.raises(JournalError):
        write_tombstone(j)
    monkeypatch.undo()
    fsync_spy(monkeypatch, fail_inodes=((root / "tombstones").stat().st_ino,))
    with pytest.raises(JournalError) as same:
        j.has_tombstone(ENVELOPE)
    assert same.value.reason == "write_failed"
    with pytest.raises(JournalError) as fresh:
        LicencasJournal(root).has_tombstone(ENVELOPE)
    assert fresh.value.reason == "write_failed"
    assert tombstone_path(root).exists()  # a incerteza não apaga o registro


def test_has_tombstone_absent_needs_no_directory_sync(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = make_root(tmp_path)
    j = LicencasJournal(root)
    synced = fsync_spy(monkeypatch, fail_inodes=((root / "tombstones").stat().st_ino,))
    assert j.has_tombstone(ENVELOPE) is False
    assert synced == []
