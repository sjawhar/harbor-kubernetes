"""Run from a Kubernetes Job, not an admin kubeconfig.

Use ``uv run --no-sync pytest -q tests/e2e/test_detach_incluster.py --e2e-in-cluster``.
The Job must use the ``harbor-runner`` ServiceAccount by default, with permission
for pod create/get/delete and pod exec in its namespace. Set HARBOR_E2E_NAMESPACE
or HARBOR_E2E_SERVICE_ACCOUNT to override those defaults. HARBOR_E2E_IMAGE can
select another image with Bash, coreutils, util-linux and a nobody user.
"""

from __future__ import annotations

import asyncio
import base64
import json
import os
import shlex
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Protocol, cast
from uuid import uuid4

import pytest
from harbor.models.task.config import EnvironmentConfig
from harbor.models.trial.paths import TrialPaths
from kubernetes import client as k8s_client

from harbor_kubernetes import environment as env_module
from harbor_kubernetes.environment import KubernetesApis, KubernetesEnvironment
from harbor_kubernetes.transport import (
    TIMEOUT_EXIT_CODE,
    TIMEOUT_KILL_AFTER_SEC,
    ExecStream,
    collect_output,
    return_code,
)

pytestmark = pytest.mark.e2e_in_cluster

_PROJECTED_ACCOUNT = Path("/var/run/secrets/kubernetes.io/serviceaccount")
_LONG_SEC = 121
_SHORT_CLIENT_SEC = 10


class _BoundOpener(Protocol):
    def __call__(
        self,
        pod: str,
        namespace: str,
        command: list[str],
        stdin: bool,
        *,
        attempt_timeout_sec: float,
    ) -> ExecStream: ...


class _InClusterEnvironment(KubernetesEnvironment):
    def connect_from_pod(self) -> KubernetesApis:
        assert not self._uses_kubeconfig(), (
            "the cluster test must not use an admin kubeconfig"
        )
        return self._connect()


def _projected_subject() -> str:
    # Return only the identifier: never include the JWT in pytest assertions or errors.
    try:
        payload = (
            (_PROJECTED_ACCOUNT / "token").read_text(encoding="ascii").split(".")[1]
        )
        claims = json.loads(
            base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4))
        )
        subject = claims["sub"]
    except (OSError, UnicodeError, ValueError, IndexError, KeyError, TypeError):
        raise RuntimeError(
            "cannot read the current pod's projected service account identity"
        ) from None
    if not isinstance(subject, str):
        raise RuntimeError("projected service account identity lacks a subject")
    return subject


@pytest.fixture
def harbor_runner_pod(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Iterator[tuple[KubernetesEnvironment, KubernetesApis]]:
    runner_namespace = (
        (_PROJECTED_ACCOUNT / "namespace").read_text(encoding="ascii").strip()
    )
    service_account = os.environ.get("HARBOR_E2E_SERVICE_ACCOUNT", "harbor-runner")
    assert (
        _projected_subject()
        == f"system:serviceaccount:{runner_namespace}:{service_account}"
    )
    namespace = os.environ.get("HARBOR_E2E_NAMESPACE", runner_namespace)
    image = os.environ.get("HARBOR_E2E_IMAGE", "ubuntu:24.04")
    environment_dir = tmp_path / "environment"
    environment_dir.mkdir()
    environment = _InClusterEnvironment(
        environment_dir=environment_dir,
        environment_name="detached-e2e",
        session_id=f"harbor-detach-e2e-{uuid4().hex}",
        trial_paths=TrialPaths(trial_dir=tmp_path / "trial"),
        task_env_config=EnvironmentConfig(docker_image=image, cpus=1, memory_mb=256),
        namespace=namespace,
    )
    apis = environment.connect_from_pod()
    assert isinstance(apis.pods, k8s_client.CoreV1Api)
    core = apis.pods
    monkeypatch.setattr(environment, "_connected_apis", apis)
    # Create just this pod: no namespace, RBAC, policy, or other shared resource.
    core.create_namespaced_pod(namespace, environment.pod_manifest())
    try:
        deadline = time.monotonic() + 120
        while True:
            pod = core.read_namespaced_pod(environment.pod_name, namespace)
            status = pod.status
            if (
                status
                and status.phase == "Running"
                and any(
                    c.name == "main" and c.ready
                    for c in status.container_statuses or []
                )
            ):
                break
            if time.monotonic() >= deadline or (
                status and status.phase in {"Failed", "Succeeded"}
            ):
                pytest.fail(
                    f"isolated detached-exec test pod did not become ready with {image}"
                )
            time.sleep(1)
        yield environment, apis
    finally:
        try:
            core.delete_namespaced_pod(
                environment.pod_name,
                namespace,
                body=k8s_client.V1DeleteOptions(grace_period_seconds=0),
            )
        except k8s_client.ApiException as error:
            if error.status != 404:
                raise


def _real_exec(
    apis: KubernetesApis,
    pod: str,
    namespace: str,
    argv: list[str],
    attempt_timeout_sec: float | None,
) -> ExecStream:
    if attempt_timeout_sec is None:
        return apis.open_exec(pod, namespace, argv, False)
    bound = cast(_BoundOpener, apis.open_exec)
    return bound(pod, namespace, argv, False, attempt_timeout_sec=attempt_timeout_sec)


def _remote(
    apis: KubernetesApis, environment: KubernetesEnvironment, script: str
) -> str:
    stream = _real_exec(
        apis,
        environment.pod_name,
        environment.namespace,
        ["timeout", "-k", "1", "5", "sh", "-ec", script],
        6,
    )
    try:
        stdout, stderr = collect_output(stream)
        assert return_code(stream) == 0, stderr.decode("utf-8", errors="replace")
        return stdout.decode("utf-8")
    finally:
        stream.close()


_CHILD = """
pid=$1; release=$2; saw_term=$3
trap 'touch "$saw_term"' TERM
printf '%s' "$$" > "$pid.tmp"
mv "$pid.tmp" "$pid"
until [ -e "$release" ]; do sleep 0.05; done
"""

_CHILD_GONE = r"""
parent=$(cat "$1")
child=$(cat "$2")
live() {
    record=$(cat "/proc/$1/stat" 2>/dev/null) || return 1
    case "${record##*) }" in
        [ZX]\ *) return 1 ;;
        *) return 0 ;;
    esac
}
for i in $(seq 20); do
    if ! live "$parent" && ! live "$child"; then exit 0; fi
    sleep 0.05
done
echo "processes $parent and $child survived cleanup" >&2
exit 1
"""


def _command(prefix: str) -> str:
    child = shlex.join(
        [
            "bash",
            "-c",
            _CHILD,
            "stubborn-child",
            f"{prefix}.child",
            f"{prefix}.release",
            f"{prefix}.term",
        ]
    )
    return (
        f'printf "%s" "$$" > {prefix}.parent; {child} & wait "$!"; '
        'id -u; printf "completed\n"; printf "diagnostic\n" >&2; exit 23'
    )


async def test_detached_incluster_recovers_poll_and_kills_a_nonroot_group_at_deadline(
    harbor_runner_pod: tuple[KubernetesEnvironment, KubernetesApis],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    environment, apis = harbor_runner_pod
    complete = "/tmp/harbor-detach-finish"
    deadline = "/tmp/harbor-detach-timeout"
    status_attempts = 0
    interrupted = False
    released = False
    directories: list[str] = []

    def open_exec(
        pod: str,
        namespace: str,
        command: list[str],
        stdin: bool,
        *,
        attempt_timeout_sec: float | None = None,
    ) -> ExecStream:
        nonlocal interrupted, released, status_attempts
        assert not stdin
        stage = command[3] if len(command) >= 5 else ""
        if stage == "harbor-detach-start":
            directories.append(command[4])
        if stage == "harbor-detach-status":
            status_attempts += 1
            if len(directories) == 1 and not released:
                if not interrupted:
                    _remote(
                        apis,
                        environment,
                        f'while [ ! -s {complete}.child ]; do sleep 0.05; done; kill -0 "$(cat {complete}.child)"',
                    )
                    websocket = _real_exec(
                        apis, pod, namespace, command, attempt_timeout_sec
                    )
                    websocket.close()  # Close the actual Kubernetes websocket before its status is read.
                    interrupted = True
                    return websocket
                _remote(apis, environment, f"touch {complete}.release")
                released = True
        return _real_exec(apis, pod, namespace, command, attempt_timeout_sec)

    monkeypatch.setattr(
        environment,
        "_connected_apis",
        KubernetesApis(apis.pods, apis.cilium_policies, open_exec),
    )
    monkeypatch.setattr(env_module, "DETACHED_START_TIMEOUT_SEC", 15, raising=False)
    expected_uid = int(_remote(apis, environment, "id -u nobody"))
    assert expected_uid > 0
    first = await asyncio.wait_for(
        environment.exec(_command(complete), user="nobody"), 40
    )
    assert interrupted and released and status_attempts >= 2
    assert (first.stdout, first.stderr, first.return_code) == (
        f"{expected_uid}\ncompleted\n",
        "diagnostic\n",
        23,
    )
    assert len(directories) == 1
    _remote(apis, environment, f"test ! -e {shlex.quote(directories[0])}")

    # Do not shorten the timeout in the pod: the client must kill the group.
    monkeypatch.setattr(
        env_module,
        "DETACHED_CLIENT_SLACK_SEC",
        _SHORT_CLIENT_SEC - _LONG_SEC - TIMEOUT_KILL_AFTER_SEC,
        raising=False,
    )
    second = await asyncio.wait_for(
        environment.exec(_command(deadline), user="nobody", timeout_sec=_LONG_SEC), 40
    )
    assert (second.stdout, second.stderr, second.return_code) == (
        None,
        f"Command timed out after {_LONG_SEC} seconds",
        TIMEOUT_EXIT_CODE,
    )
    assert len(directories) == 2
    check_processes = shlex.join(
        [
            "sh",
            "-ec",
            _CHILD_GONE,
            "check-child",
            f"{deadline}.parent",
            f"{deadline}.child",
        ]
    )
    _remote(
        apis,
        environment,
        f"test -f {deadline}.term; {check_processes}; test ! -e {shlex.quote(directories[1])}",
    )


async def test_detached_incluster_matches_attached_nonroot_user_workdir_and_env(
    harbor_runner_pod: tuple[KubernetesEnvironment, KubernetesApis],
) -> None:
    environment, apis = harbor_runner_pod
    user = "nobody"
    expected_uid = int(_remote(apis, environment, "id -u nobody"))
    assert expected_uid > 0
    cwd = "/tmp/exec parity"
    value = "spaces and '$'"
    _remote(
        apis, environment, f"mkdir {shlex.quote(cwd)}; chmod 755 {shlex.quote(cwd)}"
    )
    command = (
        'printf "%s|%s|%s\n" "$PWD" "$GREETING" "$(id -u)"; printf "err\n" >&2; exit 19'
    )
    for timeout in (120, _LONG_SEC):
        result = await asyncio.wait_for(
            environment.exec(
                command,
                cwd=cwd,
                env={"GREETING": value},
                user=user,
                timeout_sec=timeout,
            ),
            30,
        )
        assert (result.stdout, result.stderr, result.return_code) == (
            f"{cwd}|{value}|{expected_uid}\n",
            "err\n",
            19,
        )
