"""Exercise detached exec across independent websockets in one sandboxed local pod."""

from __future__ import annotations

import asyncio
import os
import shlex
import shutil
import signal
import stat
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import BinaryIO, final, override

import pytest
from kubernetes import client as k8s_client
from websocket import WebSocketConnectionClosedException, WebSocketTimeoutException

from harbor_kubernetes import environment as env_module
from harbor_kubernetes.environment import (
    KubernetesApis,
    KubernetesEnvironment,
    KubernetesPodGoneError,
)
from harbor_kubernetes.testing import FakeCluster, FakeExecStream, fake_environment
from harbor_kubernetes.transport import TIMEOUT_EXIT_CODE, TIMEOUT_KILL_AFTER_SEC

_PREPARE = "harbor-detach-prepare"
_START = "harbor-detach-start"
_STATUS = "harbor-detach-status"
_READ = "harbor-detach-read"
_CANCEL = "harbor-detach-cancel"
_CLEANUP = "harbor-detach-cleanup"
_ATTACHED = "attached"
_LONG_SEC = 121
_ATTEMPT_SEC = 1.0


@final
class _ShellStream(FakeExecStream):
    def __init__(
        self, argv: list[str], answer: Callable[[], tuple[int, bytes, bytes]]
    ) -> None:
        super().__init__(argv, lambda _: answer())
        self.closed = False

    @override
    def close(self) -> None:
        self.closed = True
        super().close()


@final
class _LocalPod(FakeCluster):
    """Run the provider's actual shell, with its absolute state directory remapped."""

    def __init__(self, scratch: Path) -> None:
        super().__init__()
        self.scratch = scratch
        self.stages: list[str] = []
        self.attempts: list[float | None] = []
        self.streams: list[_ShellStream] = []
        self.injected: list[str] = []
        self.faults: dict[str, Exception] = {}
        self.state: Path | None = None
        self.read_modes: list[int] = []
        self.allow_attached = False
        self.on_first_status: Callable[[], object] | None = None
        self.release: Callable[[], None] | None = None
        self.defer_stage: str | None = None
        self.deferred_argv: list[str] | None = None
        self.on_deferred: Callable[[], object] | None = None
        self.replace_after_prepare: str | None = None
        self.route_start_to_replacement = False
        self.replace_after_start: str | None = None
        self.identity_change: str | None = None

    @override
    def read_namespaced_pod(self, name: str, namespace: str) -> k8s_client.V1Pod:
        if self.identity_change == "missing":
            raise k8s_client.ApiException(status=404, reason="Not Found")
        pod = super().read_namespaced_pod(name, namespace)
        assert pod.metadata is not None and pod.status is not None
        if self.identity_change == "uid":
            pod.metadata.uid = "replacement-pod-uid"
        assert pod.status.container_statuses
        [main] = pod.status.container_statuses
        container_id = (
            "containerd://replacement"
            if self.identity_change == "container"
            else "containerd://original"
        )
        main.container_id = container_id
        return pod

    @override
    def open_exec_bounded(
        self,
        pod: str,
        namespace: str,
        command: list[str],
        stdin: bool,
        *,
        attempt_timeout_sec: float | None = None,
    ) -> FakeExecStream:
        assert pod in self.pods and not stdin
        if len(command) >= 5 and command[3].startswith("harbor-detach-"):
            stage = command[3]
            remote_dir = Path(command[4])
            assert remote_dir.parent == Path("/tmp") and remote_dir.name.startswith(
                "harbor-exec-"
            )
            state = self.scratch / remote_dir.name
            if self.state is None:
                self.state = state
            assert self.state == state, "all stages must address one command directory"
            if stage == _START and self.route_start_to_replacement:
                self.identity_change = "container"
                receiver = self.scratch / "replacement"
                receiver.mkdir()
                state = receiver / state.name
            argv = [*command[:4], str(state), *command[5:]]
        else:
            stage = _ATTACHED
            state = None
            argv = command
        self.stages.append(stage)
        self.attempts.append(attempt_timeout_sec)

        def fail(error: Exception) -> None:
            self.injected.append(stage)
            raise error

        def answer() -> tuple[int, bytes, bytes]:
            if stage == _ATTACHED and not self.allow_attached:
                # The negative control on the base loses its one attached stream.
                loss = self.faults.get(_STATUS)
                if loss is not None:
                    fail(loss)
                raise AssertionError("a long command opened an attached stream")
            fault = self.faults.pop(stage, None)
            if stage == self.defer_stage:
                self.deferred_argv = argv
                if self.on_deferred is not None:
                    self.on_deferred()
                fail(WebSocketConnectionClosedException(f"{stage} response was lost"))
            if stage == _STATUS and self.on_first_status is not None:
                ready, self.on_first_status = self.on_first_status, None
                ready()
            if fault is not None and stage != _START:
                fail(fault)
            if stage == _STATUS and self.release is not None:
                self.release()
            if stage == _READ:
                assert state is not None
                self.read_modes.append(stat.S_IMODE(state.stat().st_mode))
            done = subprocess.run(
                argv,
                stdin=subprocess.DEVNULL,
                capture_output=True,
                check=False,
                timeout=5,
            )
            if stage == _PREPARE:
                self.identity_change = self.replace_after_prepare
            if stage == _START:
                if self.replace_after_start is not None:
                    self.identity_change = self.replace_after_start
                if fault is not None:
                    fail(fault)
            return done.returncode, done.stdout, done.stderr

        stream = _ShellStream(argv, answer)
        self.streams.append(stream)
        return stream


@pytest.fixture
def detached(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> tuple[KubernetesEnvironment, _LocalPod]:
    monkeypatch.setattr(
        env_module, "DETACHED_ATTEMPT_TIMEOUT_SEC", _ATTEMPT_SEC, raising=False
    )
    monkeypatch.setattr(env_module, "DETACHED_POLL_INTERVAL_SEC", 0.02, raising=False)
    monkeypatch.setattr(env_module, "DETACHED_START_TIMEOUT_SEC", 1.5, raising=False)
    monkeypatch.setattr(env_module, "DETACHED_KILL_GRACE_SEC", 0.2, raising=False)
    pod = _LocalPod(tmp_path)
    environment = fake_environment(KubernetesEnvironment, tmp_path, pod)
    pod.create_namespaced_pod(environment.namespace, environment.pod_manifest())
    return environment, pod


def _wait_for_file(path: Path, seconds: float = 3) -> None:
    until = time.monotonic() + seconds
    while not path.is_file():
        assert time.monotonic() < until, f"command never created {path.name}"
        time.sleep(0.01)


def _assert_permit_removed(pod: _LocalPod) -> None:
    assert pod.state is not None
    assert not pod.state.with_suffix(".permit").exists()


def _assert_read_and_cleanup(pod: _LocalPod) -> None:
    assert pod.stages.count(_START) == 1
    assert pod.stages.count(_PREPARE) == 1
    assert pod.stages.index(_PREPARE) < pod.stages.index(_START)
    assert _ATTACHED not in pod.stages
    assert (
        pod.stages.index(_STATUS) < pod.stages.index(_READ) < pod.stages.index(_CLEANUP)
    )
    assert pod.read_modes and set(pod.read_modes) == {0o700}
    assert pod.state is not None and not pod.state.exists()
    _assert_permit_removed(pod)
    assert all(stream.closed for stream in pod.streams)


@pytest.mark.parametrize("timeout", [_LONG_SEC, None], ids=["over-120s", "unbounded"])
@pytest.mark.parametrize(
    "failure",
    [WebSocketConnectionClosedException, WebSocketTimeoutException],
    ids=["dropped-poll", "stalled-poll"],
)
async def test_detached_exec_retries_a_lost_poll_and_returns_the_command_result(
    detached: tuple[KubernetesEnvironment, _LocalPod],
    tmp_path: Path,
    timeout: int | None,
    failure: type[Exception],
) -> None:
    environment, pod = detached
    ready, release = tmp_path / "started-running", tmp_path / "allow-exit"
    pod.faults[_STATUS] = failure("injected websocket failure while the command runs")
    pod.on_first_status = lambda: _wait_for_file(ready)
    pod.release = release.touch
    command = (
        f"touch {shlex.quote(str(ready))}; "
        f"for i in {{1..100}}; do [ -f {shlex.quote(str(release))} ] && break; sleep 0.03; done; "
        f"[ -f {shlex.quote(str(release))} ] || exit 99; "
        r"printf 'out\000\377'; printf 'err\376' >&2; exit 23"
    )
    result = await asyncio.wait_for(environment.exec(command, timeout_sec=timeout), 8)

    assert (result.stdout, result.stderr, result.return_code) == (
        "out\0\ufffd",
        "err\ufffd",
        23,
    )
    assert pod.injected == [_STATUS]
    assert pod.stages.count(_STATUS) >= 2
    status_timeouts = [
        bound
        for stage, bound in zip(pod.stages, pod.attempts, strict=True)
        if stage == _STATUS
    ]
    assert all(
        bound is not None and 0 < bound <= _ATTEMPT_SEC for bound in status_timeouts
    )
    _assert_read_and_cleanup(pod)


async def test_detached_exec_lost_start_reply_does_not_start_twice(
    detached: tuple[KubernetesEnvironment, _LocalPod], tmp_path: Path
) -> None:
    environment, pod = detached
    marker = tmp_path / "start-count"
    pod.faults[_START] = WebSocketConnectionClosedException("start response was lost")
    # A failed read (rather than a poll) also has to retry without restarting.
    pod.faults[_READ] = WebSocketConnectionClosedException("output response was lost")
    result = await asyncio.wait_for(
        environment.exec(
            f"echo started >> {shlex.quote(str(marker))}; echo complete",
            timeout_sec=None,
        ),
        8,
    )
    assert (result.stdout, result.stderr, result.return_code) == ("complete\n", "", 0)
    assert marker.read_text(encoding="utf-8") == "started\n"
    assert pod.injected == [_START, _READ]
    assert pod.stages.count(_READ) >= 2
    _assert_read_and_cleanup(pod)


def _test_executable(path: Path, script: str) -> None:
    path.write_text(script, encoding="utf-8")
    path.chmod(0o755)


async def test_detached_exec_missing_start_mark_reports_supervisor_stderr(
    detached: tuple[KubernetesEnvironment, _LocalPod],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    environment, pod = detached
    monkeypatch.setattr(env_module, "DETACHED_START_TIMEOUT_SEC", 0.3, raising=False)
    setsid = shutil.which("setsid")
    assert setsid is not None
    _test_executable(
        tmp_path / "setsid",
        '#!/bin/sh\nif [ "$4" = harbor-detach-supervisor ]; then\n'
        + "echo 'supervisor cannot create session' >&2\nexit 19\nfi\n"
        + f'exec {shlex.quote(setsid)} "$@"\n',
    )
    monkeypatch.setenv("PATH", f"{tmp_path}{os.pathsep}{os.environ['PATH']}")
    with pytest.raises(RuntimeError, match="supervisor cannot create session"):
        await asyncio.wait_for(environment.exec("exit 0", timeout_sec=None), 3)
    assert pod.stages.count(_START) == 1 and _STATUS in pod.stages


@pytest.mark.parametrize(
    ("command", "status"), [("exit 124", 124), ('kill -KILL "$$"', 137)]
)
async def test_detached_exec_preserves_real_timeout_style_exit_codes(
    detached: tuple[KubernetesEnvironment, _LocalPod],
    command: str,
    status: int,
) -> None:
    environment, pod = detached
    result = await asyncio.wait_for(
        environment.exec(
            f"printf out; printf err >&2; {command}", timeout_sec=_LONG_SEC
        ),
        8,
    )
    assert result.return_code == status
    assert result.stdout == "out"
    assert (result.stderr or "").startswith("err")
    _assert_read_and_cleanup(pod)


@pytest.mark.parametrize("change", ["uid", "container", "missing"])
async def test_detached_exec_never_polls_or_signals_a_replaced_or_missing_pod(
    detached: tuple[KubernetesEnvironment, _LocalPod],
    change: str,
) -> None:
    environment, pod = detached
    pod.replace_after_start = change
    with pytest.raises(KubernetesPodGoneError):
        await asyncio.wait_for(environment.exec("exit 0", timeout_sec=None), 8)
    assert pod.stages == [_PREPARE, _START]


async def test_detached_exec_does_not_launch_if_prepare_identity_changed(
    detached: tuple[KubernetesEnvironment, _LocalPod], tmp_path: Path
) -> None:
    environment, pod = detached
    pod.replace_after_prepare = "uid"
    marker = tmp_path / "launched"
    with pytest.raises(KubernetesPodGoneError):
        await asyncio.wait_for(environment.exec(f"touch {shlex.quote(str(marker))}"), 5)
    assert pod.stages == [_PREPARE]
    assert not marker.exists()


async def test_detached_exec_refuses_start_routed_to_a_replacement_after_identity_get(
    detached: tuple[KubernetesEnvironment, _LocalPod], tmp_path: Path
) -> None:
    environment, pod = detached
    pod.route_start_to_replacement = True
    marker = tmp_path / "launched"
    with pytest.raises(KubernetesPodGoneError):
        await asyncio.wait_for(environment.exec(f"touch {shlex.quote(str(marker))}"), 5)
    assert pod.stages == [_PREPARE, _START]
    assert not marker.exists()
    assert not list((tmp_path / "replacement").iterdir())


async def test_detached_exec_late_start_cannot_launch_after_cancellation(
    detached: tuple[KubernetesEnvironment, _LocalPod], tmp_path: Path
) -> None:
    environment, pod = detached
    pod.defer_stage = _START
    first_poll = asyncio.Event()
    loop = asyncio.get_running_loop()
    pod.on_first_status = lambda: loop.call_soon_threadsafe(first_poll.set)
    marker = tmp_path / "launched"
    task = asyncio.create_task(environment.exec(f"touch {shlex.quote(str(marker))}"))
    try:
        await asyncio.wait_for(first_poll.wait(), 3)
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 5)
    assert pod.injected == [_START]
    assert pod.stages.count(_START) == 1
    assert pod.state is not None and not pod.state.exists()
    _assert_permit_removed(pod)
    assert pod.deferred_argv is not None
    late = await asyncio.to_thread(
        subprocess.run, pod.deferred_argv, capture_output=True, check=False, timeout=3
    )
    assert late.returncode != 0
    assert b"launch permit is missing or revoked" in late.stderr
    assert not marker.exists()
    assert not pod.state.exists()


async def test_detached_exec_late_prepare_expires_after_cancellation(
    detached: tuple[KubernetesEnvironment, _LocalPod], monkeypatch: pytest.MonkeyPatch
) -> None:
    environment, pod = detached
    monkeypatch.setattr(env_module, "_DETACHED_PERMIT_TTL_SEC", 0.5)
    pod.defer_stage = _PREPARE
    failure_ready = asyncio.Event()
    loop = asyncio.get_running_loop()
    # Cancel immediately after the worker reports a lost reply, before cleanup.
    task = asyncio.create_task(environment.exec("exit 99"))

    def cancel_prepare() -> None:
        task.cancel()
        failure_ready.set()

    pod.on_deferred = lambda: loop.call_soon_threadsafe(cancel_prepare)
    await asyncio.wait_for(failure_ready.wait(), 3)
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, 5)
    assert pod.stages == [_PREPARE, _CLEANUP]
    assert pod.deferred_argv is not None
    late = await asyncio.to_thread(
        subprocess.run, pod.deferred_argv, capture_output=True, check=False, timeout=3
    )
    assert late.returncode == 0, late.stderr
    assert pod.state is not None and not pod.state.exists()
    permit = pod.state.with_suffix(".permit")
    assert permit.exists()
    async with asyncio.timeout(3):
        while permit.exists():
            await asyncio.sleep(0.02)


async def test_detached_exec_failed_status_publication_ends_untimed_polling(
    detached: tuple[KubernetesEnvironment, _LocalPod],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    environment, pod = detached
    mv = shutil.which("mv")
    assert mv is not None
    _test_executable(
        tmp_path / "mv",
        '#!/bin/sh\nif [ "$3" = status.tmp ]; then\n'
        + "echo 'status rename failed: No space left on device' >&2\nexit 1\nfi\n"
        + f'exec {shlex.quote(mv)} "$@"\n',
    )
    monkeypatch.setenv("PATH", f"{tmp_path}{os.pathsep}{os.environ['PATH']}")
    # A process left in the command group must not keep the supervisor's lock.
    with pytest.raises(
        RuntimeError,
        match=r"(?s)supervisor exited without publishing status.*status rename failed",
    ):
        await asyncio.wait_for(environment.exec("sleep 6 & exit 0"), 4)
    assert pod.stages.count(_START) == 1
    assert _READ not in pod.stages
    assert pod.stages[-1] == _CLEANUP
    assert pod.state is not None and not pod.state.exists()
    _assert_permit_removed(pod)


async def test_detached_result_files_stay_open_until_cancelled_read_finishes(
    detached: tuple[KubernetesEnvironment, _LocalPod], monkeypatch: pytest.MonkeyPatch
) -> None:
    environment, pod = detached
    loop = asyncio.get_running_loop()
    loop_thread = threading.get_ident()
    started = asyncio.Event()
    release = threading.Event()
    files: list[BinaryIO] = []
    read = env_module._read_detached_output  # pyright: ignore[reportPrivateUsage]

    def blocked_read(stdout: BinaryIO, stderr: BinaryIO) -> tuple[str, str]:
        assert threading.get_ident() != loop_thread
        files.extend((stdout, stderr))
        loop.call_soon_threadsafe(started.set)
        assert release.wait(5)
        return read(stdout, stderr)

    monkeypatch.setattr(env_module, "_read_detached_output", blocked_read)
    task = asyncio.create_task(environment.exec("printf out; printf err >&2"))
    try:
        await asyncio.wait_for(started.wait(), 3)
        task.cancel()
        await asyncio.sleep(0)
        assert not task.done()
        assert len(files) == 2 and all(not file.closed for file in files)
    finally:
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 5)
    assert all(file.closed for file in files)
    assert pod.state is not None and not pod.state.exists()


_STUBBORN_CHILD = """
import os
import signal
import sys
import time
from pathlib import Path

ready, term = map(Path, sys.argv[1:])
signal.signal(signal.SIGTERM, lambda *_: term.touch())
pending = ready.with_suffix('.tmp')
pending.write_text(str(os.getpid()), encoding='ascii')
pending.rename(ready)
time.sleep(12)
"""


def _running(pid: int) -> bool:
    try:
        status = Path(f"/proc/{pid}/stat").read_text(encoding="ascii")
    except FileNotFoundError:
        return False
    return status.rpartition(") ")[2].split()[0] not in {"Z", "X"}


@pytest.fixture
def stubborn_child(tmp_path: Path) -> Iterator[tuple[str, Path, Path]]:
    ready, term = tmp_path / "child-pid", tmp_path / "child-saw-term"
    child = shlex.join([sys.executable, "-c", _STUBBORN_CHILD, str(ready), str(term)])
    try:
        yield f'{child} & wait "$!"', ready, term
    finally:
        if ready.exists():
            pid = int(ready.read_text(encoding="ascii"))
            if _running(pid):
                try:
                    os.kill(pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass


def _assert_child_terminated(ready: Path, term: Path, pod: _LocalPod) -> None:
    assert term.exists(), "the TERM-ignoring child did not receive SIGTERM"
    pid = int(ready.read_text(encoding="ascii"))
    until = time.monotonic() + 1
    while _running(pid) and time.monotonic() < until:
        time.sleep(0.01)
    assert not _running(pid), (
        "the TERM-ignoring child survived; SIGKILL did not reach it"
    )
    assert _CANCEL in pod.stages and _CLEANUP in pod.stages
    assert pod.state is not None and not pod.state.exists()


async def test_detached_exec_client_deadline_kills_group_and_cleans_up(
    detached: tuple[KubernetesEnvironment, _LocalPod],
    stubborn_child: tuple[str, Path, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    environment, pod = detached
    command, ready, term = stubborn_child
    # Keep the remote `timeout -k` at 121 s. Only the client's deadline becomes 2 s.
    monkeypatch.setattr(
        env_module,
        "DETACHED_CLIENT_SLACK_SEC",
        2 - _LONG_SEC - TIMEOUT_KILL_AFTER_SEC,
        raising=False,
    )
    result = await asyncio.wait_for(environment.exec(command, timeout_sec=_LONG_SEC), 8)
    assert (result.stdout, result.stderr, result.return_code) == (
        None,
        f"Command timed out after {_LONG_SEC} seconds",
        TIMEOUT_EXIT_CODE,
    )
    _assert_child_terminated(ready, term, pod)


async def test_detached_exec_cancellation_kills_group_and_cleans_up(
    detached: tuple[KubernetesEnvironment, _LocalPod],
    stubborn_child: tuple[str, Path, Path],
) -> None:
    environment, pod = detached
    command, ready, term = stubborn_child
    task = asyncio.create_task(environment.exec(command, timeout_sec=None))
    try:
        await asyncio.to_thread(_wait_for_file, ready)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 5)
    finally:
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    _assert_child_terminated(ready, term, pod)


async def test_detached_exec_at_120_seconds_uses_one_attached_exec(
    detached: tuple[KubernetesEnvironment, _LocalPod],
) -> None:
    environment, pod = detached
    pod.allow_attached = True
    result = await asyncio.wait_for(
        environment.exec("echo attached", timeout_sec=120), 8
    )
    assert (result.stdout, result.stderr, result.return_code) == ("attached\n", "", 0)
    assert pod.stages == [_ATTACHED]


async def test_detached_exec_requires_explicit_bounded_opener(
    detached: tuple[KubernetesEnvironment, _LocalPod], monkeypatch: pytest.MonkeyPatch
) -> None:
    environment, pod = detached
    pod.allow_attached = True

    def attached(
        pod_name: str, namespace: str, argv: list[str], stdin: bool
    ) -> FakeExecStream:
        return pod.open_exec(pod_name, namespace, argv, stdin)

    monkeypatch.setattr(
        environment, "_connected_apis", KubernetesApis(pod, pod, attached)
    )
    result = await environment.exec("echo attached", timeout_sec=120)
    assert (result.stdout, result.stderr, result.return_code) == ("attached\n", "", 0)
    with pytest.raises(
        RuntimeError, match=r"requires KubernetesApis\.open_exec_bounded"
    ):
        await environment.exec("exit 99")
    assert pod.stages == [_ATTACHED]


async def test_detached_exec_matches_attached_cwd_env_user_and_remote_timeout(
    detached: tuple[KubernetesEnvironment, _LocalPod],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    environment, pod = detached
    pod.allow_attached = True
    timeout = shutil.which("timeout")
    assert timeout is not None
    # Use real GNU timeout on both paths, changing only the detached duration
    # passed to it, so a regression need not take two minutes to observe.
    _test_executable(
        tmp_path / "timeout",
        "#!/bin/bash\n"
        + 'args=("$@"); for i in "${!args[@]}"; do '
        + f"if [[ ${{args[i]}} == {_LONG_SEC} ]]; then args[i]=1; fi; done\n"
        + f'exec {shlex.quote(timeout)} "${{args[@]}}"\n',
    )
    monkeypatch.setenv("PATH", f"{tmp_path}{os.pathsep}{os.environ['PATH']}")
    cwd = tmp_path / "working dir"
    cwd.mkdir()
    command = 'printf "%s|%s|%s" "$PWD" "$GREETING" "$(id -u)"; sleep 10'
    kwargs = {"GREETING": "spaces and '$'"}
    attached = await asyncio.wait_for(
        environment.exec(command, cwd=str(cwd), env=kwargs, user=0, timeout_sec=1), 8
    )
    background = await asyncio.wait_for(
        environment.exec(
            command, cwd=str(cwd), env=kwargs, user=0, timeout_sec=_LONG_SEC
        ),
        8,
    )
    expected = (f"{cwd}|{kwargs['GREETING']}|{os.getuid()}", "", 124)
    assert (attached.stdout, attached.stderr, attached.return_code) == expected
    assert (background.stdout, background.stderr, background.return_code) == expected
    assert pod.stages.pop(0) == _ATTACHED
    _assert_read_and_cleanup(pod)
