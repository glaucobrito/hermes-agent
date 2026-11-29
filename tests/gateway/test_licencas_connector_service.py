"""Entrada isolada, trava vitalícia, lifecycle e unit do conector de Licenças (U10).

#atende SPEC-LICENCAS-U10/A01 A02 A03 A05 A06 A10 (docs/plans/licencas-connector-deployment-bdd.md §11).

Reais: loader U2 sobre arquivos temporários, ``flock`` e inodes reais, subprocessos ``python -m`` com SIGTERM/SIGINT
reais, ``LicencasJournal`` real (fsync real), ``DurableBridge`` real e o produtor ``durable-inbox.js`` real num processo
Node em loopback com porta efêmera (harness de ``test_licencas_scope_evidence``). Dublê explícito: o provider WhatsApp do
harness. A fachada aponta para uma porta loopback fechada (recusa local imediata; nenhuma rede externa). Limitação
registrada: o runner tem um só UID; ``main`` recusa UID igual ao consumidor, então o ciclo ABERTO ponta a ponta é provado
em processo por ``run_service`` (UID do runner) e o subprocesso ``main`` prova o fail-closed com UID esperado diferente.
"""

from __future__ import annotations

import asyncio
import copy
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import time
from collections.abc import Callable
from pathlib import Path

import pytest

import gateway.licencas_client as lc
import gateway.licencas_connector as lcn
import gateway.licencas_connector_config as cc
import gateway.licencas_connector_main as main_mod
import gateway.licencas_journal as lj
import gateway.licencas_scope_evidence as se
from tests.gateway.test_licencas_bridge import GROUP, INSTANCE, NODE_ACCOUNT_HASH
from tests.gateway.test_licencas_connector_config import (
    CAPABILITY,
    CLIENT_SECTION,
    CRED_CAPABILITY,
    CRED_HMAC,
    HMAC_B64,
)
from tests.gateway.test_licencas_journal import ATTEMPT, attempt
from tests.gateway.test_licencas_scope_evidence import NEEDS_NODE, UID, NodeBridge

REPO = Path(__file__).resolve().parents[2]
UNIT = REPO / "deployment" / "systemd" / "hermes-licencas-connector.service"
FACADE = "https://127.0.0.1:1/functions/v1/licencas-api"


class Env:
    """Config pública + credenciais sintéticas + estado privado, tudo em ``tmp_path``."""

    def __init__(self, root: Path, port: int = 1, enabled: bool = True) -> None:
        self.root = root
        self.config = root / "connector.json"
        self.creds = root / "creds"
        self.state = root / "state"
        client = copy.deepcopy(CLIENT_SECTION)
        client.update(
            api_url=FACADE,
            instance_id=INSTANCE,
            group_jid=GROUP,
            account_binding_hash=NODE_ACCOUNT_HASH,
        )
        self.document: dict[str, object] = {
            "version": 1,
            "enabled": enabled,
            "client": client,
            "bridge": {"url": f"http://127.0.0.1:{port}"},
            "state_dir": str(self.state),
        }

    def write(self, *, creds: bool = True, state: bool = True) -> Env:
        self.config.write_text(json.dumps(self.document), encoding="utf-8")
        self.config.chmod(0o600)
        if creds:
            self.creds.mkdir(mode=0o700, exist_ok=True)
            for name, value in ((CRED_CAPABILITY, CAPABILITY), (CRED_HMAC, HMAC_B64)):
                path = self.creds / name
                path.write_text(value + "\n", encoding="utf-8")
                path.chmod(0o400)
        if state:
            self.state.mkdir(mode=0o700, exist_ok=True)
            self.state.chmod(0o700)
        return self

    def load(self) -> cc.ConnectorConfig:
        return cc.load_connector_config(
            self.config, credentials_dir=self.creds, environ={}
        )

    def child_env(self) -> dict[str, str]:
        return {
            "PATH": os.environ.get("PATH", "/usr/bin"),
            "HOME": str(self.root),
            "LANG": "C.UTF-8",
            "PYTHONPATH": str(REPO),
            "CREDENTIALS_DIRECTORY": str(self.creds),
            "PYTHONDONTWRITEBYTECODE": "1",
        }

    def spawn(self, owner_uid: int, *extra: str) -> subprocess.Popen[str]:
        return subprocess.Popen(
            [
                sys.executable,
                "-m",
                "gateway.licencas_connector_main",
                "--config",
                str(self.config),
                "--bridge-owner-uid",
                str(owner_uid),
                *extra,
            ],
            env=self.child_env(),
            cwd=self.root,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )


def call(env: Env, *args: str, timeout: float = 30) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "gateway.licencas_connector_main", *args],
        env=env.child_env(),
        cwd=env.root,
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )


@pytest.fixture
def env(tmp_path: Path) -> Env:
    return Env(tmp_path).write()


def wait_for(
    predicate: Callable[[], bool], timeout: float = 15.0, step: float = 0.05
) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(step)
    return predicate()


# ---------------------------------------------------------------- A02 entrada, ajuda e configuração


def test_help_is_offline_and_loads_no_model_profile_or_tool_modules(env: Env) -> None:
    out = call(env, "--help")
    assert (
        out.returncode == 0
        and "--config" in out.stdout
        and "--bridge-owner-uid" in out.stdout
    )
    probe = (
        "import sys; sys.path.insert(0, sys.argv[1]); import gateway.licencas_connector_main as m;"
        "bad = [n for n in ('run_agent','model_tools','toolsets','cli','hermes_state','gateway.run','gateway.platforms',"
        "'agent.providers','agent.memory','tools','trajectory_compressor') if n in sys.modules or any(k.startswith(n + '.') for k in sys.modules)];"
        "print(bad)"
    )
    imported = subprocess.run(
        [sys.executable, "-c", probe, str(REPO)],
        cwd=env.root,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert imported.returncode == 0 and imported.stdout.strip() == "[]", (
        imported.stdout + imported.stderr
    )


def test_usage_errors_are_fixed_text_and_never_echo_arguments(env: Env) -> None:
    for argv in (
        [],
        ["--config", str(env.config)],
        ["--config", "x", "--bridge-owner-uid", "SEGREDO-ARGV"],
        ["--bogus", "SEGREDO-ARGV"],
    ):
        out = call(env, *argv)
        assert out.returncode == main_mod.EXIT_USAGE, argv
        assert out.stderr.strip() == "licencas_connector: invalid arguments"
        assert "SEGREDO-ARGV" not in out.stdout + out.stderr
    same = call(
        env, "--config", str(env.config), "--bridge-owner-uid", str(os.geteuid())
    )
    assert same.returncode == main_mod.EXIT_USAGE and "must differ" in same.stderr
    assert (
        call(env, "--config", str(env.config), "--bridge-owner-uid", "-1").returncode
        == main_mod.EXIT_USAGE
    )


def test_invalid_configuration_fails_closed_sanitized_without_state_or_lock(
    env: Env,
) -> None:
    other = str(os.geteuid() + 1)
    bad_path = env.root / "SEGREDO-CAMINHO" / "missing.json"
    cases = {
        "missing_file": ["--config", str(bad_path)],
        "relative": ["--config", "relative.json"],
    }
    for name, argv in cases.items():
        out = call(env, *argv, "--bridge-owner-uid", other)
        assert out.returncode == main_mod.EXIT_CONFIG, name
        assert "SEGREDO-CAMINHO" not in out.stderr and CAPABILITY not in out.stderr
    env.config.write_text("{not json", encoding="utf-8")
    env.config.chmod(0o600)
    assert (
        call(env, "--config", str(env.config), "--bridge-owner-uid", other).returncode
        == main_mod.EXIT_CONFIG
    )
    shutil.rmtree(env.creds)
    env.write(creds=False)
    out = call(env, "--config", str(env.config), "--bridge-owner-uid", other)
    assert out.returncode == main_mod.EXIT_CONFIG and "credentials_dir" in out.stderr, (
        out.stderr
    )
    assert (
        not (env.state / main_mod.LOCK_NAME).exists()
        and not (env.state / main_mod.JOURNAL_DIR).exists()
    )
    secret_env = (
        {**env.child_env(), lc.LICENCAS_SECRET_ENV_NAMES[0]: "SEGREDO-ENV"}
        if lc.LICENCAS_SECRET_ENV_NAMES
        else env.child_env()
    )
    env.write()
    refused = subprocess.run(
        [
            sys.executable,
            "-m",
            "gateway.licencas_connector_main",
            "--config",
            str(env.config),
            "--bridge-owner-uid",
            other,
        ],
        env=secret_env,
        cwd=env.root,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert (
        refused.returncode == main_mod.EXIT_CONFIG
        and "SEGREDO-ENV" not in refused.stderr
    )


def test_disabled_valid_config_exits_zero_without_lock_state_cycle_or_network(
    tmp_path: Path,
) -> None:
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen(5)
    listener.settimeout(0.3)
    port = listener.getsockname()[1]
    env = Env(tmp_path, port=port, enabled=False).write(state=False)
    try:
        out = call(
            env,
            "--config",
            str(env.config),
            "--bridge-owner-uid",
            str(os.geteuid() + 1),
        )
        assert out.returncode == 0, out.stderr
        with pytest.raises(TimeoutError):
            listener.accept()
        assert not env.state.exists(), (
            "disabled never touches the state directory (no lock, no journal)"
        )
        env.write(creds=False)
        shutil.rmtree(env.creds, ignore_errors=True)
        missing = call(
            env,
            "--config",
            str(env.config),
            "--bridge-owner-uid",
            str(os.geteuid() + 1),
        )
        assert missing.returncode == main_mod.EXIT_CONFIG, (
            "the U2 loader still demands the credentials when disabled"
        )
    finally:
        listener.close()


# ---------------------------------------------------------------- A03 trava vitalícia


def test_lock_excludes_a_second_holder_until_release_and_the_file_is_never_removed(
    env: Env,
) -> None:
    lock_path = env.state / main_mod.LOCK_NAME
    with main_mod.ConsumerLock(env.state) as first:
        inode = lock_path.stat().st_ino
        assert oct(lock_path.stat().st_mode & 0o777) == "0o600" and first.still_held()
        with (
            pytest.raises(main_mod.ConsumerStateError) as busy,
            main_mod.ConsumerLock(env.state),
        ):
            raise AssertionError("second holder must not enter")
        assert busy.value.code == "lock_busy"
    assert lock_path.exists() and lock_path.stat().st_ino == inode, (
        "never unlinked or recreated"
    )
    with main_mod.ConsumerLock(env.state) as again:
        assert again.still_held() and lock_path.stat().st_ino == inode


def test_lock_is_held_across_processes_and_freed_by_sigkill_without_stale_stealing(
    env: Env,
) -> None:
    holder = subprocess.Popen(
        [
            sys.executable,
            "-c",
            "import sys, time; sys.path.insert(0, sys.argv[1]); import gateway.licencas_connector_main as m;"
            "l = m.ConsumerLock(sys.argv[2]); l.__enter__(); print('HELD', flush=True); time.sleep(120)",
            str(REPO),
            str(env.state),
        ],
        stdout=subprocess.PIPE,
        text=True,
        cwd=env.root,
    )
    try:
        assert holder.stdout is not None and holder.stdout.readline().strip() == "HELD"
        with (
            pytest.raises(main_mod.ConsumerStateError) as busy,
            main_mod.ConsumerLock(env.state),
        ):
            raise AssertionError("must not enter while the other process lives")
        assert busy.value.code == "lock_busy"
        holder.kill()
        holder.wait(timeout=10)
        with main_mod.ConsumerLock(env.state):
            pass
    finally:
        if holder.poll() is None:
            holder.kill()
        if holder.stdout:
            holder.stdout.close()


def test_lock_refuses_untrusted_files_and_directories(env: Env, tmp_path: Path) -> None:
    lock_path = env.state / main_mod.LOCK_NAME
    target = tmp_path / "elsewhere"
    target.write_text("", encoding="utf-8")
    lock_path.symlink_to(target)
    with (
        pytest.raises(main_mod.ConsumerStateError) as link,
        main_mod.ConsumerLock(env.state),
    ):
        raise AssertionError
    assert link.value.code == "lock_untrusted"
    lock_path.unlink()
    lock_path.write_text("", encoding="utf-8")
    lock_path.chmod(0o600)
    os.link(lock_path, tmp_path / "second-name")
    with (
        pytest.raises(main_mod.ConsumerStateError) as hard,
        main_mod.ConsumerLock(env.state),
    ):
        raise AssertionError
    assert hard.value.code == "lock_untrusted"
    (tmp_path / "second-name").unlink()
    lock_path.chmod(0o666)
    with (
        pytest.raises(main_mod.ConsumerStateError) as loose,
        main_mod.ConsumerLock(env.state),
    ):
        raise AssertionError
    assert loose.value.code == "lock_untrusted"
    lock_path.unlink()
    os.mkfifo(lock_path, 0o600)
    with pytest.raises(main_mod.ConsumerStateError), main_mod.ConsumerLock(env.state):
        raise AssertionError
    lock_path.unlink()
    env.state.chmod(0o755)
    with (
        pytest.raises(main_mod.ConsumerStateError) as open_dir,
        main_mod.ConsumerLock(env.state),
    ):
        raise AssertionError
    assert open_dir.value.code == "state_dir_untrusted"
    env.state.chmod(0o700)
    real = tmp_path / "real-state"
    real.mkdir(mode=0o700)
    link_dir = tmp_path / "state-link"
    link_dir.symlink_to(real)
    with (
        pytest.raises(main_mod.ConsumerStateError) as dir_link,
        main_mod.ConsumerLock(link_dir),
    ):
        raise AssertionError
    assert dir_link.value.code == "state_dir_untrusted"
    with (
        pytest.raises(main_mod.ConsumerStateError),
        main_mod.ConsumerLock(tmp_path / "absent"),
    ):
        raise AssertionError


def test_lock_detects_removal_or_replacement_of_its_inode(env: Env) -> None:
    lock_path = env.state / main_mod.LOCK_NAME
    with main_mod.ConsumerLock(env.state) as lock:
        assert lock.still_held()
        lock_path.unlink()
        assert lock.still_held() is False
        lock_path.write_text("", encoding="utf-8")
        assert lock.still_held() is False, (
            "a different inode at the same path is not the held lock"
        )


# ---------------------------------------------------------------- A01/A05/A06 montagem e lifecycle


def run_with_bridge(
    env: Env, item: NodeBridge, *, until: Callable[[], bool], stop_after: float = 30.0
) -> tuple[int, dict[str, int]]:
    config = env.load()

    async def go() -> int:
        stop = asyncio.Event()
        service = asyncio.ensure_future(
            main_mod.run_service(config, bridge_owner_uid=UID, stop=stop)
        )
        loop = asyncio.get_running_loop()
        deadline = loop.time() + stop_after
        while loop.time() < deadline and not service.done():
            if await loop.run_in_executor(None, until):
                break
            await asyncio.sleep(0.1)
        stop.set()
        return await asyncio.wait_for(service, 40)

    code = asyncio.run(go())
    return code, item.counts()


@NEEDS_NODE
def test_real_assembly_runs_the_cycle_over_the_real_producer_and_stops_cleanly(
    tmp_path: Path,
) -> None:
    (tmp_path / "bridge").mkdir()
    item = NodeBridge(tmp_path / "bridge")
    try:
        item.cmd(bind=True)
        env = Env(tmp_path / "svc", port=item.port)
        (tmp_path / "svc").mkdir()
        env.write()
        code, counts = run_with_bridge(
            env, item, until=lambda: item.counts().get("/durable/inbox/claim", 0) >= 1
        )
        assert code == 0
        assert (
            counts.get("/health", 0) >= 1
            and counts.get("/edit", 0) >= 2
            and counts["/durable/inbox/claim"] >= 1
        ), counts
        assert counts["/edit"] >= counts["/health"] + counts["/durable/inbox/claim"], (
            "a fresh probe before every operation"
        )
        assert not set(counts) - {
            "/health",
            "/edit",
            "/durable/inbox/claim",
            "/durable/send/receipt/lic-probe-00000000",
            "/chat/" + GROUP,
            "/durable/inbox/ack",
        }, counts
        assert oct((env.state / main_mod.JOURNAL_DIR).stat().st_mode & 0o777) == "0o700"
        with main_mod.ConsumerLock(env.state):
            pass
    finally:
        item.stop()


@NEEDS_NODE
def test_the_connector_is_built_on_the_scoped_bridge_and_the_real_cycle_class(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "bridge").mkdir()
    (tmp_path / "svc").mkdir()
    item = NodeBridge(tmp_path / "bridge")
    seen: dict[str, object] = {}
    original = lcn.LicencasConnector.__init__

    def spy(self: lcn.LicencasConnector, **kwargs: object) -> None:
        seen.update(kwargs)
        original(self, **kwargs)  # type: ignore[arg-type]  # o espião repassa os kwargs exatos da montagem

    monkeypatch.setattr(lcn.LicencasConnector, "__init__", spy)
    try:
        env = Env(tmp_path / "svc", port=item.port).write()
        run_with_bridge(env, item, until=lambda: "bridge" in seen)
        assert isinstance(seen["bridge"], se.ScopedDurableBridge)
        assert (
            isinstance(seen["evidence"], se.OwnerScopeEvidence)
            and seen["bridge"]._evidence is seen["evidence"]
        )  # type: ignore[attr-defined]  # inspeção deliberada do atributo privado _evidence do adaptador
        assert isinstance(seen["journal"], lj.LicencasJournal) and isinstance(
            seen["client"], lc.LicencasClient
        )
    finally:
        item.stop()


@NEEDS_NODE
def test_unstoppable_cycle_is_cancelled_after_the_grace_and_the_lock_is_released_last(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "bridge").mkdir()
    (tmp_path / "svc").mkdir()
    item = NodeBridge(tmp_path / "bridge")
    env = Env(tmp_path / "svc", port=item.port).write()
    state: dict[str, object] = {"cancelled": False}

    async def stubborn(self: lcn.LicencasConnector, stop: asyncio.Event) -> None:
        state["started"] = True
        try:
            await asyncio.sleep(3600)
        except asyncio.CancelledError:
            state["cancelled"] = True
            raise

    probes: list[str] = []
    original_close = se.ScopedDurableBridge.aclose

    async def observing_close(self: se.ScopedDurableBridge) -> None:
        try:
            with main_mod.ConsumerLock(env.state):
                probes.append("lock-free-too-early")
        except main_mod.ConsumerStateError as error:
            probes.append(error.code)
        await original_close(self)

    monkeypatch.setattr(lcn.LicencasConnector, "run", stubborn)
    monkeypatch.setattr(se.ScopedDurableBridge, "aclose", observing_close)
    monkeypatch.setattr(main_mod, "STOP_GRACE_S", 0.3)
    try:
        config = env.load()

        async def go() -> int:
            stop = asyncio.Event()
            service = asyncio.ensure_future(
                main_mod.run_service(config, bridge_owner_uid=UID, stop=stop)
            )
            while not state.get("started"):
                await asyncio.sleep(0.02)
            began = time.monotonic()
            stop.set()
            code = await asyncio.wait_for(service, 10)
            state["elapsed"] = time.monotonic() - began
            return code

        code = asyncio.run(go())
        assert state["cancelled"] is True and float(state["elapsed"]) < 5.0  # type: ignore[arg-type]  # valor guardado em dict[str, object]
        assert code == 0
        assert probes == ["lock_busy"], "resources close while the lock is still held"
        with main_mod.ConsumerLock(env.state):
            pass
    finally:
        item.stop()


@NEEDS_NODE
def test_state_refusals_return_the_state_code_before_any_bridge_contact(
    tmp_path: Path,
) -> None:
    (tmp_path / "bridge").mkdir()
    (tmp_path / "svc").mkdir()
    item = NodeBridge(tmp_path / "bridge")
    try:
        env = Env(tmp_path / "svc", port=item.port).write()
        env.state.chmod(0o755)
        code, counts = run_with_bridge(env, item, until=lambda: True, stop_after=1)
        assert code == main_mod.EXIT_STATE and counts == {}
        env.state.chmod(0o700)
        holder = main_mod.ConsumerLock(env.state)
        with holder:
            code, counts = run_with_bridge(env, item, until=lambda: True, stop_after=1)
        assert code == main_mod.EXIT_STATE and counts == {}, (
            "second copy refused before the journal, the cycle or any request"
        )
    finally:
        item.stop()


@NEEDS_NODE
def test_real_process_fails_closed_second_copy_is_refused_sigterm_stops_and_journal_is_untouched(
    tmp_path: Path,
) -> None:
    (tmp_path / "bridge").mkdir()
    (tmp_path / "svc").mkdir()
    item = NodeBridge(tmp_path / "bridge")
    env = Env(tmp_path / "svc", port=item.port).write()
    journal_root = env.state / main_mod.JOURNAL_DIR
    journal_root.mkdir(mode=0o700)
    lj.LicencasJournal(journal_root).record_attempt(attempt())
    attempt_file = journal_root / "attempts" / f"{ATTEMPT}.json"
    before = attempt_file.read_bytes()
    wrong_owner = os.geteuid() + 1
    first = env.spawn(wrong_owner)
    try:
        assert wait_for(
            lambda: (
                (env.state / main_mod.LOCK_NAME).exists() or first.poll() is not None
            )
        )
        assert first.poll() is None
        time.sleep(1.5)
        second = call(
            env,
            "--config",
            str(env.config),
            "--bridge-owner-uid",
            str(wrong_owner),
            timeout=30,
        )
        assert second.returncode == main_mod.EXIT_STATE, second.stderr
        assert "lock_busy" in second.stderr and str(env.state) not in second.stderr
        assert item.counts() == {}, (
            "wrong bridge owner: not one byte of any route reached the bridge"
        )
        first.send_signal(signal.SIGTERM)
        assert first.wait(timeout=30) == 0
    finally:
        if first.poll() is None:
            first.kill()
            first.wait(timeout=10)
        for stream in (first.stdout, first.stderr):
            if stream:
                stream.close()
        item.stop()
    assert attempt_file.read_bytes() == before, (
        "original attempt preserved (no rewrite, no new attempt_id)"
    )
    assert sorted(p.name for p in (journal_root / "attempts").iterdir()) == [
        f"{ATTEMPT}.json"
    ]
    with main_mod.ConsumerLock(env.state):
        pass


def test_sigint_also_requests_a_clean_stop(tmp_path: Path) -> None:
    env = Env(tmp_path, port=1).write()
    proc = env.spawn(os.geteuid() + 1)
    try:
        assert wait_for(
            lambda: (env.state / main_mod.LOCK_NAME).exists() or proc.poll() is not None
        )
        time.sleep(1.0)
        assert proc.poll() is None
        proc.send_signal(signal.SIGINT)
        assert proc.wait(timeout=30) == 0
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=10)
        for stream in (proc.stdout, proc.stderr):
            if stream:
                stream.close()


def test_source_has_no_secret_profile_env_debug_or_swallowed_errors() -> None:
    for name in ("licencas_connector_main.py", "licencas_scope_evidence.py"):
        source = (REPO / "gateway" / name).read_text(encoding="utf-8")
        for forbidden in (
            "print(",
            "TODO",
            "FIXME",
            "breakpoint(",
            "pdb",
            "except Exception: pass",
            "except: pass",
            "HERMES_HOME",
            ".hermes",
        ):
            assert forbidden not in source, (name, forbidden)
        assert "SPEC-LICENCAS-U10" in source or "SPEC-LICENCAS-U10" in (
            REPO / "docs/plans/licencas-connector-deployment-bdd.md"
        ).read_text(encoding="utf-8")
        assert "A01" in source and "A0" in source


# ---------------------------------------------------------------- A10 unit (artefato não instalado)


def unit() -> dict[str, list[str]]:
    text = UNIT.read_text(encoding="utf-8")
    values: dict[str, list[str]] = {}
    for line in text.splitlines():
        if "=" in line and not line.startswith(("#", "[")):
            key, value = line.split("=", 1)
            values.setdefault(key, []).append(value)
    return values


def test_unit_hardening_restart_stop_budget_and_credentials() -> None:
    values = unit()
    expected_single = {
        "NoNewPrivileges": "yes",
        "ProtectSystem": "strict",
        "ProtectHome": "yes",
        "UMask": "0077",
        "CapabilityBoundingSet": "",
        "PrivateTmp": "yes",
        "Restart": "on-failure",
        "RestartSec": "5s",
        "StartLimitIntervalSec": "60",
        "StartLimitBurst": "3",
        "TimeoutStopSec": "30s",
        "StateDirectoryMode": "0700",
        "User": "hermes-licencas",
        "StateDirectory": "hermes-licencas",
    }
    for key, value in expected_single.items():
        assert values.get(key) == [value], key
    assert sorted(v.split(":", 1)[0] for v in values["LoadCredential"]) == [
        CRED_CAPABILITY,
        CRED_HMAC,
    ]
    assert all(v.split(":", 1)[0] == v.split("/")[-1] for v in values["LoadCredential"])
    for forbidden in (
        "PrivateNetwork",
        "EnvironmentFile",
        "ProcSubset",
        "BindsTo",
        "Requires",
        "PartOf",
        "Conflicts",
        "RequiresMountsFor",
        "SupplementaryGroups",
        "AmbientCapabilities",
    ):
        assert forbidden not in values, forbidden


def test_unit_runs_the_real_entry_point_outside_root_home_and_carries_no_secret_or_production_id() -> (
    None
):
    values = unit()
    (exec_start,) = values["ExecStart"]
    assert (
        "-m gateway.licencas_connector_main" in exec_start
        and "--bridge-owner-uid" in exec_start
        and "--config" in exec_start
    )
    assert exec_start.startswith("/opt/") and "/root" not in UNIT.read_text(
        encoding="utf-8"
    ).replace("fora de /root", "").replace("FORA de /root", "")
    text = UNIT.read_text(encoding="utf-8")
    for needle in (
        CAPABILITY,
        HMAC_B64,
        "@g.us",
        "@s.whatsapp.net",
        "supabase",
        "https://",
        "SECRET",
        "TOKEN",
    ):
        assert needle not in text, needle
    for line in values.get("Environment", []):
        assert not any(
            w in line.upper() for w in ("KEY", "SECRET", "TOKEN", "CAPABILITY", "HMAC")
        ), line
    assert "NÃO INSTALADO" in text


@pytest.mark.skipif(
    shutil.which("systemd-analyze") is None, reason="systemd-analyze not available"
)
def test_unit_passes_systemd_syntax_verification_and_only_the_release_path_is_missing() -> (
    None
):
    out = subprocess.run(
        ["systemd-analyze", "verify", str(UNIT)],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    mine = [
        line for line in (out.stdout + out.stderr).splitlines() if UNIT.name in line
    ]
    assert all(
        "is not executable: No such file or directory" in line
        or "Failed to resolve" in line
        for line in mine
    ), mine


# ---------------------------------------------------------------- A03 P1: perda da trava durante o ciclo


def _swap_lock_file(state: Path) -> None:
    """Troca real: o arquivo da trava sai do caminho e um inode novo, vazio, ocupa o mesmo nome."""
    path = state / main_mod.LOCK_NAME
    path.rename(state / "consumer.lock.old")
    path.write_text("", encoding="utf-8")
    path.chmod(0o600)


class ActiveCycle:
    """Ciclo U9 substituído por um laço ativo que ignora ``stop`` (prova de continuidade por ``ticks``)."""

    def __init__(self) -> None:
        self.ticks = 0
        self.cancelled = False
        self.started = asyncio.Event()

    async def run(self, _stop: asyncio.Event) -> None:
        self.started.set()
        try:
            while True:
                self.ticks += 1
                await asyncio.sleep(0.01)
        except asyncio.CancelledError:
            self.cancelled = True
            raise


def _drive(
    env: Env,
    monkeypatch: pytest.MonkeyPatch,
    cycle: ActiveCycle,
    disturb: Callable[[], None],
    *,
    stop_first: bool = False,
    grace: float = 30.0,
) -> tuple[int, float, int]:
    async def as_method(_self: object, stop: asyncio.Event) -> None:
        await cycle.run(stop)

    monkeypatch.setattr(lcn.LicencasConnector, "run", as_method)
    monkeypatch.setattr(main_mod, "LOCK_CHECK_S", 0.05)
    monkeypatch.setattr(main_mod, "STOP_GRACE_S", grace)
    config = env.load()

    async def go() -> tuple[int, float, int]:
        stop = asyncio.Event()
        service = asyncio.ensure_future(
            main_mod.run_service(config, bridge_owner_uid=UID, stop=stop)
        )
        await asyncio.wait_for(cycle.started.wait(), 10)
        if stop_first:
            stop.set()
        began = time.monotonic()
        disturb()
        code = await asyncio.wait_for(service, 10)
        elapsed = time.monotonic() - began
        after = cycle.ticks
        await asyncio.sleep(0.2)
        assert cycle.ticks == after, "the first service kept processing after the loss"
        leaked = [t for t in asyncio.all_tasks() if t is not asyncio.current_task()]
        assert leaked == [], f"leaked tasks: {leaked}"
        return code, elapsed, after

    return asyncio.run(go())


def test_still_held_checks_the_canonical_state_dir_not_only_the_old_descriptor(
    env: Env, tmp_path: Path
) -> None:
    with main_mod.ConsumerLock(env.state) as lock:
        assert lock.still_held()
        env.state.rename(tmp_path / "state.moved")
        assert lock.still_held() is False, "state_dir moved away: the path is gone"
        env.state.mkdir(mode=0o700)
        (env.state / main_mod.LOCK_NAME).write_text("", encoding="utf-8")
        (env.state / main_mod.LOCK_NAME).chmod(0o600)
        assert lock.still_held() is False, (
            "recreated state_dir with a fresh lock file is a different directory/inode"
        )
        # o descritor antigo, sozinho, ainda "enxergaria" o arquivo original: não basta
        assert (tmp_path / "state.moved" / main_mod.LOCK_NAME).exists()


def test_lock_swapped_during_active_cycle_stops_the_first_service_nonzero_while_a_second_may_take_the_new_inode(
    env: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    cycle = ActiveCycle()
    second: list[main_mod.ConsumerLock] = []

    def disturb() -> None:
        _swap_lock_file(env.state)
        holder = main_mod.ConsumerLock(env.state)
        holder.__enter__()  # o segundo consumidor adquire o inode novo
        second.append(holder)

    try:
        code, elapsed, _ticks = _drive(env, monkeypatch, cycle, disturb)
    finally:
        for holder in second:
            holder.__exit__(None, None, None)
    assert code == main_mod.EXIT_STATE
    assert cycle.cancelled is True
    assert elapsed < 5.0


def test_state_dir_renamed_and_recreated_during_active_cycle_stops_the_first_service(
    env: Env, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    cycle = ActiveCycle()

    def disturb() -> None:
        env.state.rename(tmp_path / "state.moved")
        env.state.mkdir(mode=0o700)

    code, _elapsed, _ticks = _drive(env, monkeypatch, cycle, disturb)
    assert code == main_mod.EXIT_STATE and cycle.cancelled is True


def test_lock_loss_after_stop_was_requested_cancels_at_once_instead_of_waiting_the_grace(
    env: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    cycle = ActiveCycle()  # ignora stop: sem a perda, só o grace (30 s) o encerraria
    code, elapsed, _ticks = _drive(
        env,
        monkeypatch,
        cycle,
        lambda: _swap_lock_file(env.state),
        stop_first=True,
        grace=30.0,
    )
    assert code == main_mod.EXIT_STATE and cycle.cancelled is True
    assert elapsed < 5.0, "lock loss during the grace must not wait for the grace"


def test_lock_loss_is_detected_while_the_cycle_is_blocked_on_an_external_wait(
    env: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    state: dict[str, bool] = {"cancelled": False}
    started = asyncio.Event()

    async def blocked(_self: object, _stop: asyncio.Event) -> None:
        started.set()
        try:
            await asyncio.sleep(3600)  # bloqueio externo (rede) que ignora stop
        except asyncio.CancelledError:
            state["cancelled"] = True
            raise

    monkeypatch.setattr(lcn.LicencasConnector, "run", blocked)
    monkeypatch.setattr(main_mod, "LOCK_CHECK_S", 0.05)
    config = env.load()

    async def go() -> int:
        stop = asyncio.Event()
        service = asyncio.ensure_future(
            main_mod.run_service(config, bridge_owner_uid=UID, stop=stop)
        )
        await asyncio.wait_for(started.wait(), 10)
        _swap_lock_file(env.state)
        return await asyncio.wait_for(service, 10)

    assert asyncio.run(go()) == main_mod.EXIT_STATE and state["cancelled"] is True


def test_resources_close_before_the_lock_is_released_when_the_lock_is_lost(
    env: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    cycle = ActiveCycle()
    order: list[str] = []
    original_close = se.ScopedDurableBridge.aclose

    async def observing_close(self: se.ScopedDurableBridge) -> None:
        order.append("bridge_closed")
        await original_close(self)

    original_exit = main_mod.ConsumerLock.__exit__

    def observing_exit(self: main_mod.ConsumerLock, *exc: object) -> None:
        order.append("lock_released")
        original_exit(self, *exc)

    monkeypatch.setattr(se.ScopedDurableBridge, "aclose", observing_close)
    monkeypatch.setattr(main_mod.ConsumerLock, "__exit__", observing_exit)
    code, _e, _t = _drive(env, monkeypatch, cycle, lambda: _swap_lock_file(env.state))
    assert code == main_mod.EXIT_STATE
    assert order == ["bridge_closed", "lock_released"], order


def test_cycle_failure_is_not_masked_by_the_supervisor_and_a_healthy_lock_never_stops_it(
    env: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def failing(_self: object, _stop: asyncio.Event) -> None:
        await asyncio.sleep(0.2)
        raise RuntimeError("boom")

    monkeypatch.setattr(lcn.LicencasConnector, "run", failing)
    monkeypatch.setattr(main_mod, "LOCK_CHECK_S", 0.05)
    config = env.load()
    code = asyncio.run(
        main_mod.run_service(config, bridge_owner_uid=UID, stop=asyncio.Event())
    )
    assert code == main_mod.EXIT_RUNTIME


def test_disabled_config_starts_no_supervisor_and_takes_no_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    disabled = Env(tmp_path, enabled=False).write()
    called: list[str] = []
    monkeypatch.setattr(
        main_mod.ConsumerLock, "still_held", lambda _self: called.append("x") or True
    )
    code = asyncio.run(
        main_mod.run_service(
            disabled.load(), bridge_owner_uid=UID, stop=asyncio.Event()
        )
    )
    assert code == main_mod.EXIT_OK and called == []
    assert not (disabled.state / main_mod.LOCK_NAME).exists()


@NEEDS_NODE
def test_real_cycle_makes_no_bridge_request_after_the_lock_file_is_swapped(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "bridge").mkdir()
    (tmp_path / "svc").mkdir()
    item = NodeBridge(tmp_path / "bridge")
    try:
        item.cmd(bind=True)
        env = Env(tmp_path / "svc", port=item.port).write()
        monkeypatch.setattr(main_mod, "LOCK_CHECK_S", 0.05)
        config = env.load()
        seen: dict[str, dict[str, int]] = {}

        async def go() -> int:
            stop = asyncio.Event()
            service = asyncio.ensure_future(
                main_mod.run_service(config, bridge_owner_uid=UID, stop=stop)
            )
            loop = asyncio.get_running_loop()
            ready = loop.time() + 30
            while (
                loop.time() < ready and item.counts().get("/durable/inbox/claim", 0) < 1
            ):
                await asyncio.sleep(0.05)
            assert item.counts().get("/durable/inbox/claim", 0) >= 1
            _swap_lock_file(env.state)
            code = await asyncio.wait_for(service, 20)
            seen["at_exit"] = dict(item.counts())
            await asyncio.sleep(1.0)
            seen["later"] = dict(item.counts())
            return code

        code = asyncio.run(go())
        assert code == main_mod.EXIT_STATE
        assert seen["later"] == seen["at_exit"], "requests continued after the loss"
    finally:
        item.stop()


def test_still_held_rejects_the_same_lock_inode_inside_a_recreated_state_dir(
    env: Env, tmp_path: Path
) -> None:
    with main_mod.ConsumerLock(env.state) as lock:
        env.state.rename(tmp_path / "state.moved")
        env.state.mkdir(mode=0o700)
        (tmp_path / "state.moved" / main_mod.LOCK_NAME).rename(
            env.state / main_mod.LOCK_NAME
        )
        held = os.fstat(lock._fd)  # type: ignore[arg-type]  # inspeção deliberada do descritor privado
        on_disk = (env.state / main_mod.LOCK_NAME).stat()
        assert (held.st_dev, held.st_ino) == (on_disk.st_dev, on_disk.st_ino)
        assert lock.still_held() is False, (
            "same lock inode, but the canonical state_dir is not the directory that was locked"
        )


# ---------------------------------------------------------------- U10 --once (U10-ONE-SHOT-SPEC-v1)


def _report(code: str, selected: int = 1) -> lcn.OnceReport:
    return lcn.OnceReport(lcn.OnceCode[code], selected, None, None)


class OnceCycle:
    """Ciclo U9 substituído: ``run_once`` devolve o report dado, falha ou espera; ``run`` nunca deve ser chamado."""

    def __init__(
        self, report: lcn.OnceReport | None = None, error: Exception | None = None
    ) -> None:
        self.report = report
        self.error = error
        self.started = asyncio.Event()
        self.cancelled = False
        self.run_called = False

    async def run(self, _stop: asyncio.Event) -> None:
        self.run_called = True

    async def run_once(self, stop: asyncio.Event) -> lcn.OnceReport:
        self.started.set()
        if self.error is not None:
            raise self.error
        if self.report is None:
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                self.cancelled = True
                raise
        return self.report


def _supervise(env: Env, cycle: OnceCycle, *, stop_first: bool = False) -> int:
    async def go() -> int:
        stop = asyncio.Event()
        if stop_first:
            stop.set()
        with main_mod.ConsumerLock(env.state) as lock:
            code = await main_mod._run_until_stopped(  # noqa: SLF001
                cycle, stop, lock, once=True
            )
        leaked = [t for t in asyncio.all_tasks() if t is not asyncio.current_task()]
        assert leaked == [], leaked
        return code

    return asyncio.run(go())


@pytest.mark.parametrize(
    ("code", "exit_code"),
    [
        ("REPLY_CONFIRMED", 0),
        ("NO_MESSAGE", 5),
        ("SETTLED_NO_CONFIRMED_REPLY", 6),
        ("INCOMPLETE", 6),
        ("INCOMPLETE_CONFIRMED_UNACKED", 6),
        ("INCOMPLETE_TIMEOUT", 6),
        ("INTERRUPTED", 6),
        ("FAILED", 1),
    ],
)
def test_once_report_maps_to_the_exit_code_without_the_continuous_cycle(
    env: Env, code: str, exit_code: int
) -> None:
    cycle = OnceCycle(_report(code))
    assert _supervise(env, cycle) == exit_code and not cycle.run_called


def test_once_unexpected_exception_is_a_runtime_failure(env: Env) -> None:
    assert _supervise(env, OnceCycle(error=RuntimeError("x"))) == main_mod.EXIT_RUNTIME


def test_once_lock_loss_takes_precedence_over_a_success_report(
    env: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(main_mod, "LOCK_CHECK_S", 0.01)

    class Racing(OnceCycle):
        async def run_once(self, stop: asyncio.Event) -> lcn.OnceReport:
            _swap_lock_file(env.state)
            await asyncio.sleep(0.2)
            return _report("REPLY_CONFIRMED")

    assert _supervise(env, Racing()) == main_mod.EXIT_STATE


def test_once_stop_during_the_envelope_cancels_after_the_grace_and_exits_incomplete(
    env: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(main_mod, "STOP_GRACE_S", 0.05)
    cycle = OnceCycle()

    async def go() -> int:
        stop = asyncio.Event()
        with main_mod.ConsumerLock(env.state) as lock:
            service = asyncio.ensure_future(
                main_mod._run_until_stopped(cycle, stop, lock, once=True)  # noqa: SLF001
            )
            await asyncio.wait_for(cycle.started.wait(), 5)
            stop.set()
            return await asyncio.wait_for(service, 5)

    assert asyncio.run(go()) == main_mod.EXIT_ONCE_INCOMPLETE and cycle.cancelled


def test_once_flag_is_in_help_defaults_false_and_is_propagated_to_the_supervisor(
    env: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert "--once" in call(env, "--help").stdout
    seen: list[bool] = []

    async def fake_serve(
        _config: object, _uid: int, once: bool = False
    ) -> int:
        seen.append(once)
        return 0

    monkeypatch.setattr(main_mod, "_serve", fake_serve)
    argv = ["--config", str(env.config), "--bridge-owner-uid", str(os.geteuid() + 1)]
    loaded = env.load()
    monkeypatch.setattr(main_mod.cc, "load_connector_config", lambda _p: loaded)
    assert main_mod.main(argv) == 0 and main_mod.main([*argv, "--once"]) == 0
    assert seen == [False, True]


def test_once_is_forwarded_by_serve_and_run_service_to_the_supervisor(
    env: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen: list[bool] = []

    async def fake_service(_config: object, **kw: object) -> int:
        seen.append(bool(kw["once"]))
        return 0

    monkeypatch.setattr(main_mod, "run_service", fake_service)
    assert asyncio.run(main_mod._serve(env.load(), 1, once=True)) == 0  # noqa: SLF001
    assert asyncio.run(main_mod._serve(env.load(), 1)) == 0  # noqa: SLF001
    assert seen == [True, False]

    forwarded: list[bool] = []

    async def fake_supervisor(_c: object, _s: object, _l: object, once: bool = False) -> int:
        forwarded.append(once)
        return 0

    monkeypatch.undo()
    monkeypatch.setattr(main_mod, "_run_until_stopped", fake_supervisor)
    config = env.load()
    for flag in (True, False):
        asyncio.run(
            main_mod.run_service(
                config, bridge_owner_uid=1, stop=asyncio.Event(), once=flag
            )
        )
    assert forwarded == [True, False]


def test_once_with_disabled_config_takes_no_lock_state_or_network(
    tmp_path: Path,
) -> None:
    env = Env(tmp_path, enabled=False).write(state=False)
    out = call(
        env,
        "--config",
        str(env.config),
        "--bridge-owner-uid",
        str(os.geteuid() + 1),
        "--once",
    )
    assert out.returncode == 0 and not env.state.exists()
