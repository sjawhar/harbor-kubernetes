"""The single-use launch protocol and runner for detached Kubernetes exec."""

from __future__ import annotations

import asyncio
import logging
import shlex
import tempfile
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import BinaryIO, Final, Protocol, final
from uuid import uuid4

from harbor.environments.base import ExecResult
from kubernetes import client as k8s_client
from urllib3.exceptions import HTTPError
from websocket import (
    WebSocketAddressException,
    WebSocketConnectionClosedException,
    WebSocketTimeoutException,
)

from harbor_kubernetes._async_work import shield_and_finish
from harbor_kubernetes.transport import (
    TIMEOUT_KILL_AFTER_SEC,
    KubernetesExecStreamClosedError,
    decode_output,
)

_PERMIT_LOST: Final = 46
_STATE_MISSING: Final = 47
_READ_BYTES: Final = 4 * 1024 * 1024
_STATE_ROOT: Final = "/run/harbor-kubernetes"
_LOG = logging.getLogger(__name__)

# Only prepare can create the shared root. No stage follows a symlink or walks
# through an ancestor writable by the task user. FakeCluster remaps these three
# assignments in its local shell, never in commands sent to Kubernetes.
_PATHS = (
    f"permit_lost={_PERMIT_LOST}\nstate_missing={_STATE_MISSING}\n"
    + r"""
system_root=/
runtime_root=/run
trusted_uid=0
state_root="$runtime_root/harbor-kubernetes"
directory=$1
permit="$directory.permit"
receiver="$directory.receiver"

present() { [ -L "$1" ] || [ -e "$1" ]; }
unsafe() { printf 'Unsafe detached exec state path: %s\n' "$1" >&2; exit 1; }
missing() { printf 'Detached exec requires %s in the task image\n' "$1" >&2; exit 1; }

ancestor() {
    [ ! -L "$1" ] && [ -d "$1" ] || unsafe "$1"
    owner_mode=$(stat -c '%u %a' -- "$1" 2>/dev/null) || missing 'stat -c'
    mode=${owner_mode#* }
    case "$mode" in ''|*[!0-7]*) missing 'stat -c' ;; esac
    [ "${owner_mode%% *}" = "$trusted_uid" ] && [ "$((0$mode & 022))" -eq 0 ] || unsafe "$1"
}

private_dir() {
    if [ ! -L "$1" ] && [ -d "$1" ] &&
        [ "$(stat -c '%u %a' -- "$1" 2>/dev/null)" = "$trusted_uid 700" ]; then
        return 0
    fi
    present "$1" && unsafe "$1"
    return "$state_missing"
}

require_state() {
    private_dir "$1" || {
        printf 'Detached exec state directory disappeared: %s\n' "$1" >&2
        exit "$state_missing"
    }
}

ancestor "$system_root"
ancestor "$runtime_root"
[ "${directory%/*}" = "$state_root" ] || unsafe "$directory"
case "${directory##*/}" in harbor-exec-*) ;; *) unsafe "$directory" ;; esac
"""
)
_EXISTING_ROOT = _PATHS + 'require_state "$state_root"\n'

_PROBE = r"""
missing() { printf 'Detached exec requires %s in the task image\n' "$1" >&2; exit 1; }
cd -- "$1" || exit
setsid -f --wait sh -c 'exit 23' >/dev/null 2>&1
[ "$?" -eq 23 ] || missing 'setsid --wait'
(
    flock -x -w 0 -E 42 8 || exit
    flock -x -w 0 -E 42 9
    [ "$?" -eq 42 ]
) 8>lock 9>lock 2>/dev/null || missing 'flock -E/-w'
printf 1234 > source || exit
[ "$(dd if=source bs=4 iflag=count_bytes count=2 status=none 2>/dev/null)" = 12 ] ||
    missing 'dd iflag=count_bytes'
[ "$(stat -c '%s' source 2>/dev/null)" = 4 ] || missing 'stat -c'
mkdir target-dir || exit
if mv -T -- source target-dir 2>/dev/null; then
    missing 'mv -T'
fi
mv -T -- source destination 2>/dev/null && [ -f destination ] || missing 'mv -T'
if [ "$2" = yes ]; then
    # Exercise option parsing and exit through help, without opening a PAM session.
    help=$(LC_ALL=C su --session-command=: --help 2>/dev/null) || missing 'su --session-command'
    case "$help" in
        *--session-command*) ;;
        *) missing 'su --session-command' ;;
    esac
fi
"""

_PREPARE = (
    _PATHS
    + r"""
umask 077
if ! present "$state_root"; then
    mkdir -m 700 -- "$state_root" 2>/dev/null || present "$state_root" || exit 1
fi
# Some filesystems propagate setgid even when mkdir requests ordinary mode bits.
# Normalize only a trusted, already-private directory in the reserved location.
if [ ! -L "$state_root" ] && [ -d "$state_root" ] &&
    [ "$(stat -c '%u %a' -- "$state_root" 2>/dev/null)" = "$trusted_uid 2700" ]; then
    chmod g-s -- "$state_root" || exit
fi
require_state "$state_root"
probe=$(mktemp -d -- "$state_root/.probe-XXXXXXXX") || exit
trap 'rm -rf -- "$probe"' 0
timeout "$4" sh -c "$5" harbor-detach-probe "$probe" "$3" || exit

# This session can create a permit even after an unobserved prepare call. It
# exits shortly after start consumes it or cleanup revokes it. It never removes
# anything but the permit it created.
setsid sh -c '
    staged=$(mktemp -d -- "${1%/*}/.permit-XXXXXXXX") || exit
    if ! chmod g-s -- "$staged" || ! mv -T -- "$staged" "$1"; then
        rmdir -- "$staged" 2>/dev/null || :
        exit 1
    fi
    timeout "$2" sh -c '\''while [ -d "$1" ]; do sleep 0.05; done'\'' sh "$1"
    rmdir -- "$1" 2>/dev/null || :
' harbor-detach-permit "$permit" "$2" </dev/null >/dev/null 2>&1 &
lease=$!
until private_dir "$permit"; do
    kill -0 "$lease" 2>/dev/null || { echo 'Could not prepare detached launch permit' >&2; exit 1; }
    sleep 0.01
done
"""
)

_START = (
    _EXISTING_ROOT
    + r"""
no_permit() {
    echo 'Detached exec launch permit is missing or revoked' >&2
    exit "$permit_lost"
}
private_dir "$permit" || no_permit
workdir=$PWD
mask=$(umask)
umask 077
mkdir -m 700 -- "$directory" && chmod g-s -- "$directory" || exit
require_state "$directory"
cd -- "$directory" || exit
(
    flock -x -w 1 9 || exit
    require_state "$directory"
    # Rename consumes the permit atomically against revocation. Keep the empty
    # directory as proof of the receiving container even if command state is lost.
    present "$receiver" && unsafe "$receiver"
    if ! mv -T -- "$permit" "$receiver" 2>/dev/null; then
        rm -rf -- "$directory"
        no_permit
    fi
    : > stdin || exit
    setsid sh -c "$2" harbor-detach-supervisor "$3" "$4" "$workdir" "$mask" \
        < stdin > supervisor.stderr 2>&1 9>&- &
) 9>>lock
"""
)

_SUPERVISOR = r"""
exec 8>alive
flock -x 8 || exit
setsid --wait sh -c "$1" harbor-detach-group "$2" "$3" "$4" 8>&-
code=$?
{
    printf '%s\n' "$code" &&
    stat -c '%s' stdout stderr
} > status.tmp && mv -T -- status.tmp status
"""

# The command may change the leader's executable name. Read the fields after
# the final ') ' in /proc/PID/stat and require the original session and group.
_GROUP_IDENTITY = r"""
valid_pgid() { case "$1" in ''|0*|1|*[!0-9]*) return 1 ;; esac; }
leader_start_time() {
    local pid="$1" line
    valid_pgid "$pid" || return 1
    IFS= read -r line < "/proc/$pid/stat" || return 1
    set -- ${line##*) }
    [ "$3" = "$pid" ] && [ "$4" = "$pid" ] && [ -n "${20}" ] || return 1
    printf '%s\n' "${20}"
}
"""

_GROUP = (
    _GROUP_IDENTITY
    + r"""
# Only the command's group can be signalled. It publishes under the same lock
# that cancel uses to revoke stdin before the task command can run.
(
    flock -x 9 || exit
    [ -f stdin ] || exit 1
    start_time=$(leader_start_time "$$") || exit
    : > stdout && : > stderr &&
        printf '%s %s\n' "$$" "$start_time" > started.tmp && mv -T -- started.tmp started
) 9>>lock || exit
exec < stdin > stdout 2> stderr
cd -- "$2" && umask "$3" && exec sh -c "$1"
"""
)

_STATUS = (
    _EXISTING_ROOT
    + r"""
require_state "$directory"
cd -- "$directory" || exit
if [ -f started ]; then
    cat -- started || exit
    if [ -f status ]; then
        cat -- status
    elif flock -s -n -E 42 8 8<alive; then
        # The supervisor may have published status after the first check.
        if [ -f status ]; then
            cat -- status
        else
            echo 'Detached exec supervisor exited without publishing status' >&2
            head -c 65536 -- supervisor.stderr >&2
            printf 'failed\n'
        fi
    else
        [ "$?" -eq 42 ] || exit 1
        printf 'running\n'
    fi
elif [ -f supervisor.stderr ]; then
    head -c 65536 -- supervisor.stderr >&2
fi
"""
)

_READ = (
    _EXISTING_ROOT
    + r"""
require_state "$directory"
cd -- "$directory" || exit
if [ "$4" -ne 0 ]; then
    dd if=stdout bs="$2" skip="$3" iflag=count_bytes count="$4" status=none || exit
fi
if [ "$5" -ne 0 ]; then
    dd if=stderr bs="$2" skip="$3" iflag=count_bytes count="$5" status=none >&2
fi
"""
)

_REVOKE = r"""
if private_dir "$permit"; then
    rmdir -- "$permit" 2>/dev/null || ! present "$permit" || exit 1
fi
"""

_CANCEL = (
    _EXISTING_ROOT
    + _GROUP_IDENTITY
    + _REVOKE
    + r"""
signal_group() {
    local sig="$1" pgid="$2" start_time="$3" require_leader="$4" live
    valid_pgid "$pgid" || exit 1
    case "$start_time" in ''|*[!0-9]*) exit 1 ;; esac
    live=$(leader_start_time "$pgid" 2>/dev/null) || live=
    if [ "$live" != "$start_time" ]; then
        # With no start mark on disk, do not signal without a live original
        # leader. With intact state, descendants can outlive that leader.
        [ "$require_leader" = no ] && [ ! -e "/proc/$pgid/stat" ] || return 0
    fi
    bash -c 'kill -s "$1" -- "-$2" 2>/dev/null || :' harbor-detach-signal "$sig" "$pgid"
}

if private_dir "$directory"; then
    cd -- "$directory" || exit
    umask 077
    (
        flock -x -w 1 9 && rm -f -- stdin || exit
        if [ -f started ] && private_dir "$receiver"; then
            read -r pgid start_time < started || exit
            [ -z "$3" ] || { [ "$pgid" = "$3" ] && [ "$start_time" = "$4" ]; } || exit 1
            signal_group "$2" "$pgid" "$start_time" no
        fi
    ) 9>>lock
elif [ -n "$3" ] && private_dir "$receiver"; then
    signal_group "$2" "$3" "$4" yes
fi
"""
)

_CLEANUP = (
    _EXISTING_ROOT
    + _REVOKE
    + r"""
if private_dir "$directory"; then
    cd -- "$directory" || exit
    umask 077
    (flock -x -w 1 9 && rm -rf -- "$directory") 9>>lock || exit
fi
if private_dir "$receiver"; then
    rmdir -- "$receiver" 2>/dev/null || ! present "$receiver" || exit 1
fi
"""
)


class KubernetesPodGoneError(RuntimeError):
    """Raised when the trial's pod or main container is gone or replaced."""


class _StateMissingError(RuntimeError):
    pass


class _PermitLostError(RuntimeError):
    pass


_ATTEMPT_ERRORS = (
    OSError,
    HTTPError,
    WebSocketAddressException,
    WebSocketConnectionClosedException,
    WebSocketTimeoutException,
    KubernetesExecStreamClosedError,
    k8s_client.ApiException,
)


def _is_transient(error: Exception) -> bool:
    if isinstance(error, k8s_client.ApiException):
        status = error.status
        return status in (0, 408, 429) or (status is not None and 500 <= status < 600)
    return isinstance(error, _ATTEMPT_ERRORS)


class RunExec(Protocol):
    async def __call__(
        self,
        argv: list[str],
        *,
        attempt_timeout_sec: float,
        stdout_sink: BinaryIO | None = None,
        stderr_sink: BinaryIO | None = None,
    ) -> tuple[int, bytes, bytes]: ...


type ContainerIdentity = tuple[str, str]
type _Response = tuple[bytes, bytes]
type _Completion = tuple[int, int, int]


@dataclass(frozen=True)
class DetachedTiming:
    attempt_sec: float
    start_sec: float
    poll_sec: float
    grace_sec: float
    permit_sec: float
    outage_sec: float
    backoff_sec: float
    max_backoff_sec: float


@dataclass(frozen=True)
class _Group:
    pgid: int
    start_time: int


def with_detached_timeout(script: str, timeout_sec: int | None) -> str:
    if timeout_sec is None:
        return script
    # GNU timeout becomes the existing group leader, so its timeout and
    # signals from a separate exec reach the same group.
    return (
        f"exec timeout -k {TIMEOUT_KILL_AFTER_SEC} {timeout_sec} "
        f"sh -c {shlex.quote(script)}"
    )


def _decode_files(stdout: BinaryIO, stderr: BinaryIO) -> tuple[str, str]:
    stdout.seek(0)
    stderr.seek(0)
    return decode_output(stdout.read()), decode_output(stderr.read())


@final
class DetachedExec:
    """One command. The caller supplies transport and reads the container identity."""

    def __init__(
        self,
        run: RunExec,
        read_identity: Callable[[float], Awaitable[ContainerIdentity]],
        timing: DetachedTiming,
    ) -> None:
        self._run = run
        self._read_identity = read_identity
        self._timing = timing
        self._identity: ContainerIdentity | None = None
        self._directory = f"{_STATE_ROOT}/harbor-exec-{uuid4().hex}"
        self._group: _Group | None = None

    def _attempt(self, deadline: float | None) -> float:
        if deadline is None:
            return self._timing.attempt_sec
        remaining = deadline - asyncio.get_running_loop().time()
        if remaining <= 0:
            raise TimeoutError
        return min(remaining, self._timing.attempt_sec)

    async def _verify_identity(self, deadline: float | None) -> None:
        if await self._read_identity(self._attempt(deadline)) != self._identity:
            raise KubernetesPodGoneError(
                "The detached exec pod or main container was replaced"
            )

    async def _exchange(
        self,
        deadline: float | None,
        stage: str,
        script: str,
        *args: str,
        stdout_sink: BinaryIO | None = None,
        stderr_sink: BinaryIO | None = None,
    ) -> _Response:
        code, stdout, stderr = await self._run(
            ["sh", "-c", script, f"harbor-detach-{stage}", self._directory, *args],
            stdout_sink=stdout_sink,
            stderr_sink=stderr_sink,
            attempt_timeout_sec=self._attempt(deadline),
        )
        if code == _STATE_MISSING:
            raise _StateMissingError(
                f"Detached exec state directory disappeared: {self._directory}"
            )
        if code:
            error = _PermitLostError if code == _PERMIT_LOST else RuntimeError
            raise error(
                f"Detached exec {stage} failed (exit {code}): {decode_output(stderr).strip()}"
            )
        return stdout, stderr

    async def _checked_exchange(
        self,
        deadline: float | None,
        stage: str,
        script: str,
        *args: str,
        stdout_sink: BinaryIO | None = None,
        stderr_sink: BinaryIO | None = None,
    ) -> _Response:
        await self._verify_identity(deadline)
        return await self._exchange(
            deadline,
            stage,
            script,
            *args,
            stdout_sink=stdout_sink,
            stderr_sink=stderr_sink,
        )

    def _record_status(self, stdout: bytes, stderr: bytes) -> _Completion | None:
        mark, _, status = stdout.partition(b"\n")
        pgid, start_time = map(int, mark.split())
        if pgid <= 1 or start_time < 0:
            raise RuntimeError("Detached exec published an invalid process group")
        group = _Group(pgid, start_time)
        if self._group is not None and self._group != group:
            raise RuntimeError("Detached exec process group changed")
        self._group = group
        if status == b"running\n":
            return None
        if status == b"failed\n":
            raise RuntimeError(
                f"Detached exec status failed: {decode_output(stderr).strip()}"
            )
        code, stdout_size, stderr_size = map(int, status.split())
        if min(stdout_size, stderr_size) < 0:
            raise RuntimeError("Detached exec published an invalid output size")
        return code, stdout_size, stderr_size

    async def _send_start(self, script: str, deadline: float) -> Exception | None:
        try:
            await self._exchange(deadline, "start", _START, _SUPERVISOR, _GROUP, script)
        except (_PermitLostError, _StateMissingError):
            # A pod can change between the GET and the exec. Start still needs
            # the permit in its actual receiver; refresh identity on rejection.
            await self._verify_identity(deadline)
            raise
        except Exception as error:
            if not _is_transient(error):
                raise
            return error
        return None

    async def _wait_started(
        self, start_end: float, attempt_end: float, start_error: Exception | None
    ) -> _Completion | None:
        diagnostic = b""
        last_error = start_error
        try:
            async with asyncio.timeout_at(start_end):
                while True:
                    try:
                        stdout, stderr = await self._checked_exchange(
                            attempt_end, "status", _STATUS
                        )
                    except _StateMissingError:
                        if start_error is None:
                            raise
                    except Exception as error:
                        if not _is_transient(error):
                            raise
                        if start_error is None:
                            last_error = error
                    else:
                        if stdout:
                            return self._record_status(stdout, stderr)
                        if stderr:
                            diagnostic = stderr
                    await asyncio.sleep(self._timing.poll_sec)
        except TimeoutError:
            detail = decode_output(diagnostic).strip() or "(no output)"
            raise RuntimeError(
                f"Detached exec did not publish its start mark; supervisor.stderr: {detail}"
            ) from last_error

    async def _retry(
        self,
        deadline: float | None,
        stage: str,
        script: str,
        *args: str,
        outage_sec: float | None = None,
        stdout_sink: BinaryIO | None = None,
        stderr_sink: BinaryIO | None = None,
    ) -> _Response:
        budget = self._timing.outage_sec if outage_sec is None else outage_sec
        loop = asyncio.get_running_loop()
        # Output streams have their own frame timeout. An outage limits when
        # we can retry a failed read, not how long a responsive one can run.
        outage_end = None if stage == "read" else loop.time() + budget
        attempt_end = deadline
        if outage_end is not None and (deadline is None or outage_end < deadline):
            attempt_end = outage_end
        pause = self._timing.backoff_sec
        sinks = [
            (sink, sink.tell())
            for sink in (stdout_sink, stderr_sink)
            if sink is not None
        ]
        last_error: Exception | None = None
        try:
            async with asyncio.timeout_at(outage_end):
                while True:
                    try:
                        return await self._checked_exchange(
                            attempt_end,
                            stage,
                            script,
                            *args,
                            stdout_sink=stdout_sink,
                            stderr_sink=stderr_sink,
                        )
                    except Exception as error:
                        if not _is_transient(error):
                            raise
                        last_error = error
                        for sink, offset in sinks:
                            sink.seek(offset)
                            sink.truncate()
                    if outage_end is None:
                        outage_end = loop.time() + budget
                    await asyncio.sleep(min(pause, max(0, outage_end - loop.time())))
                    if loop.time() >= outage_end:
                        raise TimeoutError
                    pause = min(2 * pause, self._timing.max_backoff_sec)
        except TimeoutError as error:
            raise RuntimeError(f"Lost detached exec {stage} during an outage") from (
                last_error or error
            )

    async def _wait_completed(self, deadline: float | None) -> _Completion:
        while True:
            await asyncio.sleep(self._timing.poll_sec)
            stdout, stderr = await self._retry(deadline, "status", _STATUS)
            if not stdout:
                raise RuntimeError("Detached exec lost its start mark")
            completion = self._record_status(stdout, stderr)
            if completion is not None:
                return completion

    async def _read_output(
        self, deadline: float | None, stdout_size: int, stderr_size: int
    ) -> tuple[str, str]:
        size = max(stdout_size, stderr_size)
        if not size:
            return "", ""
        with tempfile.TemporaryFile() as stdout, tempfile.TemporaryFile() as stderr:
            for offset in range(0, size, _READ_BYTES):
                await self._retry(
                    deadline,
                    "read",
                    _READ,
                    str(_READ_BYTES),
                    str(offset // _READ_BYTES),
                    str(max(0, min(_READ_BYTES, stdout_size - offset))),
                    str(max(0, min(_READ_BYTES, stderr_size - offset))),
                    stdout_sink=stdout,
                    stderr_sink=stderr,
                )
            if (stdout.tell(), stderr.tell()) != (stdout_size, stderr_size):
                raise RuntimeError(
                    "Detached exec output did not match its recorded size"
                )
            return await shield_and_finish(
                asyncio.to_thread(_decode_files, stdout, stderr)
            )

    async def _cleanup(self, *, cancel: bool) -> None:
        async def best_effort(stage: str, script: str, *args: str) -> None:
            # Use a fresh, short budget even when the caller's deadline expired.
            try:
                await self._retry(
                    None, stage, script, *args, outage_sec=2 * self._timing.attempt_sec
                )
            except KubernetesPodGoneError:
                raise
            except _StateMissingError:
                # If even the protected root is missing, neither the directory
                # nor the proof needed for a safe fallback signal remains.
                pass
            except (RuntimeError, *_ATTEMPT_ERRORS) as error:
                _LOG.warning(
                    "Could not %s detached exec %s: %s", stage, self._directory, error
                )

        try:
            if cancel:
                group = self._group
                proof = (str(group.pgid), str(group.start_time)) if group else ("", "")
                await best_effort("cancel", _CANCEL, "TERM", *proof)
                await asyncio.sleep(self._timing.grace_sec)
                await best_effort("cancel", _CANCEL, "KILL", *proof)
            await best_effort("cleanup", _CLEANUP)
        except KubernetesPodGoneError:
            # A replacement has none of this invocation's state. In particular,
            # losing the pod here must not discard an already complete result.
            pass

    async def run(
        self, script: str, *, needs_su: bool, deadline: asyncio.Timeout
    ) -> ExecResult:
        start_attempted = False
        complete = False
        loop = asyncio.get_running_loop()
        try:
            async with deadline:
                end = deadline.when()
                self._identity = await self._read_identity(self._attempt(end))
                await self._exchange(
                    end,
                    "prepare",
                    _PREPARE,
                    str(self._timing.permit_sec),
                    "yes" if needs_su else "no",
                    str(self._timing.attempt_sec),
                    _PROBE,
                )
                start_end = loop.time() + self._timing.start_sec
                start_bound = start_end if end is None else min(start_end, end)
                # A failed GET has not sent start. Never take it for a lost reply.
                await self._verify_identity(start_bound)
                start_attempted = True
                start_error = await self._send_start(script, start_bound)
                completion = await self._wait_started(
                    start_end, start_bound, start_error
                )
                if completion is None:
                    completion = await self._wait_completed(end)
                code, stdout_size, stderr_size = completion
                stdout, stderr = await self._read_output(end, stdout_size, stderr_size)
                complete = True
                return ExecResult(stdout=stdout, stderr=stderr, return_code=code)
        except KubernetesPodGoneError:
            self._identity = None
            raise
        finally:
            if self._identity is not None:
                await shield_and_finish(
                    self._cleanup(cancel=start_attempted and not complete)
                )
