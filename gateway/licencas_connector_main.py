"""Entrada isolada do conector de Licenças (unidade U10): ``python -m gateway.licencas_connector_main``.

Requisito -> spec (docs/plans/licencas-connector-deployment-bdd.md §11; SPEC-LICENCAS-U10):

* A01 monta peças reais U2/U3/U4/U9 (config, ``LicencasClient``, ``LicencasJournal``, ``DurableBridge`` atrás do
  adaptador de evidência, ``LicencasConnector``) e roda UMA ``LicencasConnector.run(stop)``. Sem modelo, perfil
  Hermes, memória, ferramentas genéricas nem listener conversacional: só importa módulos ``licencas_*``.
* A02 ``--help`` offline; configuração/credencial inválida = erro sanitizado e saída não zero; ``enabled=false``
  válido = saída normal sem trava, ciclo nem rede (o loader U2 ainda lê as credenciais).
* A03 trava vitalícia ``state_dir/consumer.lock`` (``flock`` exclusivo não bloqueante) tomada ANTES do diário, do
  ciclo e de qualquer E/S externa e solta por último, depois do cleanup. Arquivo regular, do dono, linkcount 1,
  ``O_NOFOLLOW|O_CLOEXEC``, inode estável; nunca é removido nem recriado.
* A05/A06 SIGTERM/SIGINT pedem parada cooperativa por até 20 s; depois cancela e aguarda. O diário (unknown,
  tentativa original) fica intacto para a reconciliação; nada encerra a bridge nem o gateway.
* A09 ``--bridge-owner-uid`` (técnico, de unit root-owned) identifica o dono esperado da bridge; igual ao UID do
  consumidor é recusado. Não protege contra root (G5-root universal segue gate aberto).

Logs só com código fixo; nenhuma mensagem leva caminho, segredo ou conteúdo.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import fcntl
import logging
import os
import random
import signal
import stat
import sys
import time
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Final, NoReturn

from gateway import licencas_bridge as lb
from gateway import licencas_client as lc
from gateway import licencas_connector as lcn
from gateway import licencas_connector_config as cc
from gateway import licencas_journal as lj
from gateway import licencas_scope_evidence as se

logger = logging.getLogger(__name__)

LOCK_NAME: Final = "consumer.lock"
JOURNAL_DIR: Final = "journal"
STOP_GRACE_S: Final = 20.0
LOCK_CHECK_S: Final = 0.25
EXIT_OK: Final = 0
EXIT_RUNTIME: Final = 1
EXIT_USAGE: Final = 2
EXIT_CONFIG: Final = 3
EXIT_STATE: Final = 4
EXIT_ONCE_NO_MESSAGE: Final = 5
EXIT_ONCE_INCOMPLETE: Final = 6
_ONCE_EXIT: Final = {
    lcn.OnceCode.REPLY_CONFIRMED: EXIT_OK,
    lcn.OnceCode.NO_MESSAGE: EXIT_ONCE_NO_MESSAGE,
    lcn.OnceCode.FAILED: EXIT_RUNTIME,
    lcn.OnceCode.SETTLED_NO_CONFIRMED_REPLY: EXIT_ONCE_INCOMPLETE,
    lcn.OnceCode.INCOMPLETE: EXIT_ONCE_INCOMPLETE,
    lcn.OnceCode.INCOMPLETE_CONFIRMED_UNACKED: EXIT_ONCE_INCOMPLETE,
    lcn.OnceCode.INCOMPLETE_TIMEOUT: EXIT_ONCE_INCOMPLETE,
    lcn.OnceCode.INTERRUPTED: EXIT_ONCE_INCOMPLETE,
}
_DIR_FLAGS: Final = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC


class ConsumerStateError(Exception):
    """Estado privado ou trava recusados. ``code`` é fixo; nunca caminho nem causa do SO."""

    def __init__(self, code: str) -> None:
        super().__init__(f"licencas consumer state code={code}")
        self.code = code


def _open_directory(path: str) -> int:
    """Abre ``path`` (absoluto) sem seguir nenhum link, componente a componente."""
    fd = os.open("/", os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        for part in Path(path).parts[1:]:
            try:
                nxt = os.open(part, _DIR_FLAGS, dir_fd=fd)
            except OSError:
                raise ConsumerStateError("state_dir_untrusted") from None
            os.close(fd)
            fd = nxt
        info = os.fstat(fd)
        if (
            not stat.S_ISDIR(info.st_mode)
            or info.st_uid != os.geteuid()
            or stat.S_IMODE(info.st_mode) & 0o077
        ):
            raise ConsumerStateError("state_dir_untrusted")
    except BaseException:
        os.close(fd)
        raise
    return fd


class ConsumerLock:
    """Exclusão vitalícia do consumidor: ``flock`` não bloqueante em ``state_dir/consumer.lock``.

    O descritor fica aberto até ``__exit__`` (a liberação é o fim do descritor/processo); o arquivo nunca é
    removido nem recriado, e o inode é conferido contra o caminho depois de travar.
    """

    def __init__(self, state_dir: str | os.PathLike[str]) -> None:
        self._state_dir = os.fspath(state_dir)
        self._dir_fd: int | None = None
        self._fd: int | None = None
        self._dir_id: tuple[int, int] | None = None

    def __enter__(self) -> ConsumerLock:
        dir_fd = _open_directory(self._state_dir)
        try:
            try:
                fd = os.open(
                    LOCK_NAME,
                    os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_CLOEXEC,
                    0o600,
                    dir_fd=dir_fd,
                )
            except OSError:
                raise ConsumerStateError("lock_untrusted") from None
            try:
                info = os.fstat(fd)
                if (
                    not stat.S_ISREG(info.st_mode)
                    or info.st_uid != os.geteuid()
                    or info.st_nlink != 1
                    or stat.S_IMODE(info.st_mode) & 0o077
                ):
                    raise ConsumerStateError("lock_untrusted")
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    raise ConsumerStateError("lock_busy") from None
                except OSError:
                    raise ConsumerStateError("lock_unavailable") from None
                try:
                    on_disk = os.stat(LOCK_NAME, dir_fd=dir_fd, follow_symlinks=False)
                except OSError:
                    raise ConsumerStateError("lock_replaced") from None
                if (on_disk.st_dev, on_disk.st_ino) != (info.st_dev, info.st_ino):
                    raise ConsumerStateError("lock_replaced")
            except BaseException:
                os.close(fd)
                raise
        except BaseException:
            os.close(dir_fd)
            raise
        dir_info = os.fstat(dir_fd)
        self._dir_fd, self._fd = dir_fd, fd
        self._dir_id = (dir_info.st_dev, dir_info.st_ino)
        return self

    def still_held(self) -> bool:
        """O descritor travado ainda é o arquivo do caminho CANÔNICO atual (SPEC-LICENCAS-U10/A03).

        Reabre ``state_dir`` pelo caminho, sem seguir links, e exige o mesmo diretório da aquisição e o mesmo inode
        travado em ``consumer.lock``; rename/recriação do diretório ou troca/remoção do arquivo = ``False``. Qualquer
        falha de E/S ou de confiança do estado também é ``False`` (fail closed).
        """
        if self._fd is None or self._dir_id is None:
            return False
        try:
            held = os.fstat(self._fd)
            current_fd = _open_directory(self._state_dir)
        except (OSError, ConsumerStateError):
            return False
        try:
            current = os.fstat(current_fd)
            on_disk = os.stat(LOCK_NAME, dir_fd=current_fd, follow_symlinks=False)
        except OSError:
            return False
        finally:
            os.close(current_fd)
        return (
            held.st_nlink == 1
            and (current.st_dev, current.st_ino) == self._dir_id
            and (held.st_dev, held.st_ino) == (on_disk.st_dev, on_disk.st_ino)
        )

    def __exit__(self, *_exc: object) -> None:
        fd, dir_fd = self._fd, self._dir_fd
        self._fd = self._dir_fd = self._dir_id = None
        if fd is not None:
            os.close(fd)
        if dir_fd is not None:
            os.close(dir_fd)


def _journal_root(state_dir: str) -> Path:
    """``state_dir/journal`` (criado 0700 se faltar; o diário exige a raiz existente e privada)."""
    dir_fd = _open_directory(state_dir)
    try:
        try:
            os.mkdir(JOURNAL_DIR, 0o700, dir_fd=dir_fd)
            os.fsync(dir_fd)
        except FileExistsError:
            # Diretório já existente é o caso normal (reinício); ``LicencasJournal`` o valida inteiro.
            pass
        except OSError:
            raise ConsumerStateError("journal_root") from None
    finally:
        os.close(dir_fd)
    return Path(state_dir) / JOURNAL_DIR


async def run_service(
    config: cc.ConnectorConfig,
    *,
    bridge_owner_uid: int,
    stop: asyncio.Event,
    once: bool = False,
) -> int:
    """Monta as peças reais e roda o ciclo até ``stop``. Devolve o código de saída do processo."""
    if not config.enabled:
        return EXIT_OK
    try:
        with contextlib.ExitStack() as locks:
            lock = locks.enter_context(ConsumerLock(config.state_dir))
            journal = lj.LicencasJournal(_journal_root(config.state_dir))
            async with contextlib.AsyncExitStack() as stack:
                client = lc.LicencasClient(config.client)
                stack.push_async_callback(client.aclose)
                evidence = se.OwnerScopeEvidence(
                    config, bridge_owner_uid=bridge_owner_uid, clock_mono=time.monotonic
                )
                bridge = se.ScopedDurableBridge(
                    lb.DurableBridge(config), evidence, guard=lock.still_held
                )
                stack.push_async_callback(bridge.aclose)
                connector = lcn.LicencasConnector(
                    client=client,
                    config=config.client,
                    bridge=bridge,  # type: ignore[arg-type]  # mesma superfície async da DurableBridge (U3)
                    journal=journal,
                    evidence=evidence,
                    clock=lambda: datetime.now(UTC),
                    jitter=random.random,
                )
                return await _run_until_stopped(connector, stop, lock, once=once)
    except ConsumerStateError as error:
        logger.error("licencas_connector event=state_refused code=%s", error.code)
        return EXIT_STATE
    except lj.JournalError as error:
        logger.error("licencas_connector event=journal_refused code=%s", error.reason)
        return EXIT_STATE


async def _watch_lock(lock: ConsumerLock) -> None:
    """Termina (sem erro) quando a trava deixa de valer; amostragem limitada a ``LOCK_CHECK_S``."""
    while lock.still_held():
        await asyncio.sleep(LOCK_CHECK_S)


async def _run_until_stopped(
    connector: lcn.LicencasConnector,
    stop: asyncio.Event,
    lock: ConsumerLock,
    *,
    once: bool = False,
) -> int:
    task = asyncio.ensure_future(
        connector.run_once(stop) if once else connector.run(stop)
    )
    waiter = asyncio.ensure_future(stop.wait())
    watcher = asyncio.ensure_future(_watch_lock(lock))
    try:
        await asyncio.wait({task, waiter, watcher}, return_when=asyncio.FIRST_COMPLETED)
        if not watcher.done() and stop.is_set():
            # Parada pedida: o ciclo tem a graça, mas a perda da trava ainda a encurta (sem exclusão a proteger).
            await asyncio.wait(
                {task, watcher},
                timeout=STOP_GRACE_S,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if not watcher.done() and not task.done():
                logger.warning(
                    "licencas_connector event=stop_grace_expired code=cancel"
                )
        if watcher.done():
            watcher.result()  # exceção inesperada do supervisor não é mascarada (o ``finally`` cancela o ciclo)
            logger.error("licencas_connector event=lock_lost code=lock_replaced")
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            return EXIT_STATE
        if once:
            return await _once_exit(task)
        if not stop.is_set():
            # O ciclo só termina com ``stop``; terminar antes é falha de runtime (a exceção vai ao log pelo tipo).
            error = task.exception() if task.done() else None
            logger.error(
                "licencas_connector event=cycle_ended code=%s",
                type(error).__name__ if error else "none",
            )
            return EXIT_RUNTIME
        if not task.done():
            task.cancel()
        results = await asyncio.gather(task, return_exceptions=True)
        failed = isinstance(results[0], Exception)
        return EXIT_RUNTIME if failed else EXIT_OK
    finally:
        for pending in (waiter, watcher):
            pending.cancel()
        await asyncio.gather(waiter, watcher, return_exceptions=True)
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)


async def _once_exit(task: asyncio.Future[lcn.OnceReport]) -> int:
    """Colhe o report do modo once (cancelando o que ainda corre depois da graça); só o código vai ao log."""
    if not task.done():
        task.cancel()
    outcome = (await asyncio.gather(task, return_exceptions=True))[0]
    if isinstance(outcome, lcn.OnceReport):
        logger.info(
            "licencas_connector event=once_report code=%s selected=%d",
            outcome.code.value,
            outcome.selected,
        )
        return _ONCE_EXIT[outcome.code]
    if isinstance(outcome, asyncio.CancelledError):
        logger.warning("licencas_connector event=once_report code=cancelled selected=1")
        return EXIT_ONCE_INCOMPLETE
    logger.error(
        "licencas_connector event=once_failed code=%s", type(outcome).__name__
    )
    return EXIT_RUNTIME


class _Parser(argparse.ArgumentParser):
    def error(self, message: str) -> NoReturn:
        # A mensagem do argparse ecoaria o argv (caminhos/valores): só um texto fixo sai.
        self.exit(EXIT_USAGE, "licencas_connector: invalid arguments\n")


def _build_parser() -> argparse.ArgumentParser:
    parser = _Parser(
        prog="python -m gateway.licencas_connector_main",
        description="Conector isolado de Licenças (sem modelo, perfil Hermes nem ferramentas).",
    )
    parser.add_argument(
        "--config",
        required=True,
        help="caminho ABSOLUTO da configuração própria do conector",
    )
    parser.add_argument(
        "--bridge-owner-uid",
        required=True,
        type=int,
        help="UID dono esperado da bridge (vem da unit root-owned; diferente do UID do consumidor)",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="técnico: UMA interação (no máximo um envelope) e sai; sem cobrança, reconciliação nem retomada",
    )
    return parser


async def _serve(
    config: cc.ConnectorConfig, bridge_owner_uid: int, once: bool = False
) -> int:
    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    for signum in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(signum, stop.set)
    try:
        return await run_service(
            config, bridge_owner_uid=bridge_owner_uid, stop=stop, once=once
        )
    finally:
        for signum in (signal.SIGTERM, signal.SIGINT):
            loop.remove_signal_handler(signum)


def main(argv: Sequence[str] | None = None) -> int:
    try:
        args = _build_parser().parse_args(argv)
    except SystemExit as done:
        return done.code if isinstance(done.code, int) else EXIT_USAGE
    if args.bridge_owner_uid < 0 or args.bridge_owner_uid == os.geteuid():
        sys.stderr.write(
            "licencas_connector: bridge owner uid must differ from the consumer uid\n"
        )
        return EXIT_USAGE
    logging.basicConfig(
        level=logging.INFO,
        stream=sys.stderr,
        format="%(levelname)s %(name)s %(message)s",
    )
    try:
        config = cc.load_connector_config(args.config)
    except lc.LicencasConfigError as error:
        sys.stderr.write(f"licencas_connector: configuration refused: {error}\n")
        return EXIT_CONFIG
    if not config.enabled:
        logger.info("licencas_connector event=disabled code=none")
        return EXIT_OK
    return asyncio.run(_serve(config, args.bridge_owner_uid, args.once))


if __name__ == "__main__":
    sys.exit(main())
