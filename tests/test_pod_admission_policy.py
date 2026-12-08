"""The trial pod checked against a strict, closed pod admission policy, as data.

The rules port Hawk's final-pod admission policy, a ValidatingAdmissionPolicy that
denies a pod unless every annotation key is on an exact allowlist, every volume is a
namespaced configuration, scratch or claim volume, and every pod spec field is on a
recursive allowlist:
https://github.com/METR/hawk/blob/28e6f5b5cdc96fdc8a48b2c736f343f3a71bb15e/infra/hawk/pod_security.yaml
and its spec allowlist:
https://github.com/METR/hawk/blob/28e6f5b5cdc96fdc8a48b2c736f343f3a71bb15e/hawk/hawk_flags/pod_contract.py

The rules are written here as generic data: the policy's own annotation keys are left
out, so only the keys an operator names in ``annotations`` are admitted.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import cast

import pytest
from harbor.models.trial.config import ServiceVolumeConfig
from kubernetes import client as k8s_client

from harbor_kubernetes.environment import KubernetesEnvironment
from harbor_kubernetes.testing import FakeCluster, fake_environment


@dataclass(frozen=True)
class Values:
    """A field that admits only these literal values."""

    allowed: tuple[object, ...]

    def __init__(self, *allowed: object) -> None:
        object.__setattr__(self, "allowed", allowed)


@dataclass(frozen=True)
class MapOf:
    """A string-keyed map whose values all match one rule."""

    value: object


type Rule = dict[str, object]

_NODE_EXPRESSION: Rule = {
    "key": str,
    "operator": Values("In", "NotIn", "Exists", "DoesNotExist", "Gt", "Lt"),
    "values": [str],
}
_AFFINITY: Rule = {
    "nodeAffinity": {
        "requiredDuringSchedulingIgnoredDuringExecution": {
            "nodeSelectorTerms": [{"matchExpressions": [_NODE_EXPRESSION]}]
        }
    }
}
_OPTIONAL_REFERENCE: Rule = {"name": str, "optional": bool}
_KEY_REFERENCE: Rule = {"name": str, "optional": bool, "key": str}
_FIELD_REFERENCE: Rule = {"apiVersion": Values("v1"), "fieldPath": str}
_RESOURCE_REFERENCE: Rule = {"containerName": str, "resource": str, "divisor": str}
_ENV_VAR: Rule = {
    "name": str,
    "value": str,
    "valueFrom": {
        "fieldRef": _FIELD_REFERENCE,
        "resourceFieldRef": _RESOURCE_REFERENCE,
        "configMapKeyRef": _KEY_REFERENCE,
        "secretKeyRef": _KEY_REFERENCE,
    },
}
_ENV_FROM: Rule = {
    "prefix": str,
    "configMapRef": _OPTIONAL_REFERENCE,
    "secretRef": _OPTIONAL_REFERENCE,
}
_EXEC_ACTION: Rule = {"command": [str]}
_PROBE: Rule = {
    "exec": _EXEC_ACTION,
    "httpGet": {
        "path": str,
        "port": (int, str),
        "scheme": Values("HTTP", "HTTPS"),
        "httpHeaders": [{"name": str, "value": str}],
    },
    "tcpSocket": {"port": (int, str)},
    "grpc": {"port": int, "service": str},
    "initialDelaySeconds": int,
    "timeoutSeconds": int,
    "periodSeconds": int,
    "successThreshold": int,
    "failureThreshold": int,
    "terminationGracePeriodSeconds": int,
}
_RESOURCE_LIST: Rule = {
    "cpu": (str, int, float),
    "memory": (str, int),
    "ephemeral-storage": (str, int),
    "nvidia.com/gpu": (str, int),
}
_SECCOMP_PROFILE: Rule = {
    "type": Values("RuntimeDefault", "Localhost"),
    "localhostProfile": str,
}
_APP_ARMOR_PROFILE: Rule = {"type": Values("RuntimeDefault")}
_SECURITY_CONTEXT: Rule = {
    "allowPrivilegeEscalation": Values(False),
    "privileged": Values(False),
    "procMount": Values("Default"),
    "capabilities": {"add": [str], "drop": [str]},
    "readOnlyRootFilesystem": bool,
    "runAsUser": int,
    "runAsGroup": int,
    "runAsNonRoot": bool,
    "seccompProfile": _SECCOMP_PROFILE,
    "appArmorProfile": _APP_ARMOR_PROFILE,
}
_CONTAINER: Rule = {
    "name": str,
    "image": str,
    "imagePullPolicy": Values("Always", "IfNotPresent", "Never"),
    "command": [str],
    "args": [str],
    "workingDir": str,
    "env": [_ENV_VAR],
    "envFrom": [_ENV_FROM],
    "resources": {"requests": _RESOURCE_LIST, "limits": _RESOURCE_LIST},
    "ports": [
        {
            "name": str,
            "containerPort": int,
            "protocol": Values("TCP", "UDP", "SCTP"),
        }
    ],
    "volumeMounts": [
        {
            "name": str,
            "mountPath": str,
            "readOnly": bool,
            "subPath": str,
            "subPathExpr": str,
            "mountPropagation": Values("None"),
            "recursiveReadOnly": Values("Disabled", "IfPossible", "Enabled"),
        }
    ],
    "securityContext": _SECURITY_CONTEXT,
    "readinessProbe": _PROBE,
    "livenessProbe": _PROBE,
    "startupProbe": _PROBE,
    "lifecycle": {"postStart": {"exec": _EXEC_ACTION}},
    "terminationMessagePath": str,
    "terminationMessagePolicy": Values("File", "FallbackToLogsOnError"),
    "stdin": bool,
    "stdinOnce": bool,
    "tty": bool,
    "targetContainerName": str,
    "restartPolicy": Values("Always"),
}
_KEY_TO_PATH: Rule = {"key": str, "path": str, "mode": int}
_DOWNWARD_API: Rule = {
    "items": [
        {
            "path": str,
            "mode": int,
            "fieldRef": _FIELD_REFERENCE,
            "resourceFieldRef": _RESOURCE_REFERENCE,
        }
    ],
    "defaultMode": int,
}
_CONFIG_PROJECTION: Rule = {"name": str, "optional": bool, "items": [_KEY_TO_PATH]}
_VOLUME: Rule = {
    "name": str,
    "emptyDir": {"medium": Values("", "Memory"), "sizeLimit": (str, int)},
    "configMap": {
        "name": str,
        "optional": bool,
        "items": [_KEY_TO_PATH],
        "defaultMode": int,
    },
    "secret": {
        "secretName": str,
        "optional": bool,
        "items": [_KEY_TO_PATH],
        "defaultMode": int,
    },
    "persistentVolumeClaim": {"claimName": str, "readOnly": bool},
    "downwardAPI": _DOWNWARD_API,
    "projected": {
        "sources": [
            {
                "configMap": _CONFIG_PROJECTION,
                "secret": _CONFIG_PROJECTION,
                "downwardAPI": _DOWNWARD_API,
                "serviceAccountToken": {
                    "path": str,
                    "audience": str,
                    "expirationSeconds": int,
                },
            }
        ],
        "defaultMode": int,
    },
}
_POD_SPEC: Rule = {
    "containers": [_CONTAINER],
    "initContainers": [_CONTAINER],
    "ephemeralContainers": [_CONTAINER],
    "volumes": [_VOLUME],
    "securityContext": {
        "runAsUser": int,
        "runAsGroup": int,
        "runAsNonRoot": bool,
        "fsGroup": int,
        "fsGroupChangePolicy": Values("Always", "OnRootMismatch"),
        "supplementalGroups": [int],
        "supplementalGroupsPolicy": Values("Merge", "Strict"),
        "seccompProfile": _SECCOMP_PROFILE,
        "appArmorProfile": _APP_ARMOR_PROFILE,
    },
    "serviceAccountName": str,
    "serviceAccount": str,
    "automountServiceAccountToken": bool,
    "imagePullSecrets": [{"name": str}],
    "runtimeClassName": str,
    "nodeSelector": MapOf(str),
    "affinity": _AFFINITY,
    "tolerations": [
        {
            "key": str,
            "operator": Values("Equal", "Exists"),
            "value": str,
            "effect": Values("NoSchedule", "NoExecute"),
            "tolerationSeconds": int,
        }
    ],
    "schedulerName": Values("default-scheduler"),
    "nodeName": str,
    "overhead": _RESOURCE_LIST,
    "restartPolicy": Values("Always", "OnFailure", "Never"),
    "terminationGracePeriodSeconds": int,
    "activeDeadlineSeconds": int,
    "dnsPolicy": Values("ClusterFirst", "None"),
    "dnsConfig": {
        "nameservers": [str],
        "searches": [str],
        "options": [{"name": str, "value": str}],
    },
    "enableServiceLinks": bool,
    "hostname": str,
    "hostAliases": [{"ip": str, "hostnames": [str]}],
    "subdomain": str,
    "setHostnameAsFQDN": bool,
    "hostNetwork": Values(False),
    "hostPID": Values(False),
    "hostIPC": Values(False),
    "hostUsers": bool,
    "shareProcessNamespace": Values(False),
    "preemptionPolicy": Values("Never", "PreemptLowerPriority"),
    "priority": Values(0),
}
# Volume kinds that reach no node or remote filesystem and no CSI driver. The policy
# keeps secret volumes from a sandbox, which a trial pod is.
_SANDBOX_VOLUME_KINDS = frozenset(
    {"configMap", "downwardAPI", "emptyDir", "persistentVolumeClaim", "projected"}
)
_BASELINE_CAPABILITIES = frozenset({"NET_BIND_SERVICE"})


def _schema_violations(value: object, rule: object, path: str) -> list[str]:
    if isinstance(rule, Values):
        if not any(
            type(value) is type(allowed) and value == allowed
            for allowed in rule.allowed
        ):
            return [f"{path}: {value!r} is not one of {list(rule.allowed)}"]
        return []
    if isinstance(rule, MapOf):
        if not isinstance(value, dict):
            return [f"{path}: expected a map"]
        entries = cast(dict[str, object], value)
        return [
            violation
            for key, item in entries.items()
            for violation in _schema_violations(item, rule.value, f"{path}.{key}")
        ]
    if isinstance(rule, list):
        if not isinstance(value, list):
            return [f"{path}: expected a list"]
        items = cast(list[object], value)
        rules = cast(list[object], rule)
        return [
            violation
            for index, item in enumerate(items)
            for violation in _schema_violations(item, rules[0], f"{path}[{index}]")
        ]
    if isinstance(rule, dict):
        if not isinstance(value, dict):
            return [f"{path}: expected an object"]
        fields = cast(dict[str, object], value)
        allowed = cast(Rule, rule)
        violations: list[str] = []
        for key, item in fields.items():
            if key not in allowed:
                violations.append(f"{path}.{key}: field is not on the allowlist")
            else:
                violations.extend(
                    _schema_violations(item, allowed[key], f"{path}.{key}")
                )
        return violations
    types = cast(tuple[type, ...], rule if isinstance(rule, tuple) else (rule,))
    if isinstance(value, bool) and bool not in types:
        return [f"{path}: {value!r} has the wrong type"]
    if not isinstance(value, types):
        return [f"{path}: {value!r} has the wrong type"]
    return []


def policy_violations(
    pod: dict[str, object], allowed_annotations: set[str]
) -> list[str]:
    """Return each rule of the ported policy that *pod*, in API form, violates."""
    metadata = cast(dict[str, object], pod.get("metadata") or {})
    spec = cast(dict[str, object], pod["spec"])
    annotations = cast(dict[str, str], metadata.get("annotations") or {})
    containers = [
        cast(dict[str, object], container)
        for key in ("containers", "initContainers", "ephemeralContainers")
        for container in cast(list[object], spec.get(key) or [])
    ]
    volumes = [
        cast(dict[str, object], v)
        for v in cast(list[object], spec.get("volumes") or [])
    ]
    violations = [
        f"annotation {key!r} is not on the exact allowlist"
        for key in annotations
        if key not in allowed_annotations
    ]
    for volume in volumes:
        kinds = set(volume) - {"name"}
        if not kinds <= _SANDBOX_VOLUME_KINDS:
            violations.append(
                f"volume {volume['name']!r} is {sorted(kinds)}: only namespaced "
                + "configuration, scratch volumes and filesystem claims may be mounted"
            )
    for container in containers:
        context = cast(dict[str, object], container.get("securityContext") or {})
        if context.get("allowPrivilegeEscalation"):
            violations.append("allowPrivilegeEscalation must be false or unset")
        capabilities = cast(dict[str, list[str]], context.get("capabilities") or {})
        if not set(capabilities.get("add") or []) <= _BASELINE_CAPABILITIES:
            violations.append("only NET_BIND_SERVICE may be added")
        if any(
            "valueFrom" in cast(dict[str, object], env)
            for env in cast(list[object], container.get("env") or [])
        ) or container.get("envFrom"):
            violations.append("sandbox environment variables must be literal values")
        if container.get("volumeDevices"):
            violations.append("volumeDevices are forbidden")
    if spec.get("serviceAccountName", "default") != "default":
        violations.append("a sandbox must use the default service account")
    if spec.get("automountServiceAccountToken", True) is not False:
        violations.append("a sandbox must not mount a service-account token")
    if cast(int, spec.get("terminationGracePeriodSeconds", 30)) > 30:
        violations.append("sandbox termination grace must not exceed 30 seconds")
    if spec.get("schedulerName", "default-scheduler") != "default-scheduler":
        violations.append("pods must use the default scheduler")
    if spec.get("nodeName"):
        violations.append("nodeName must be unset when creating a pod")
    violations.extend(_schema_violations(spec, _POD_SPEC, "spec"))
    return violations


def _api_form(pod: k8s_client.V1Pod) -> dict[str, object]:
    return cast(
        dict[str, object], k8s_client.ApiClient().sanitize_for_serialization(pod)
    )


_IMAGE_MOUNT: ServiceVolumeConfig = {
    "type": "image",
    "source": "registry.example/cli:1",
    "target": "/opt/agent-cli",
    "read_only": True,
}
_OPERATOR_ANNOTATIONS = {"example.com/owner": "evaluation-team"}


def _trial_pod(tmp_path: Path, **kwargs: object) -> dict[str, object]:
    environment = fake_environment(
        KubernetesEnvironment,
        tmp_path,
        FakeCluster(),
        annotations=_OPERATOR_ANNOTATIONS,
        **kwargs,  # pyright: ignore[reportArgumentType]
    )
    return _api_form(environment.pod_manifest())


def test_a_trial_pod_configured_for_the_policy_is_admitted(tmp_path: Path) -> None:
    pod = _trial_pod(
        tmp_path,
        runtime_class_name="gvisor",
        pod_labels={"app.kubernetes.io/part-of": "harbor"},
        session_id_annotation=False,
        image_pull_secrets=["registry"],
        allow_image_mounts=False,
        ephemeral_storage_request="8Gi",
        ephemeral_storage_limit="16Gi",
    )

    assert policy_violations(pod, set(_OPERATOR_ANNOTATIONS)) == []


def test_the_default_trial_pod_annotates_a_key_outside_the_allowlist(
    tmp_path: Path,
) -> None:
    pod = _trial_pod(tmp_path)

    assert policy_violations(pod, set(_OPERATOR_ANNOTATIONS)) == [
        "annotation 'harbor-kubernetes/session-id' is not on the exact allowlist"
    ]


def test_an_image_mount_is_a_volume_outside_the_policy(tmp_path: Path) -> None:
    pod = _trial_pod(tmp_path, session_id_annotation=False, mounts=[_IMAGE_MOUNT])

    violations = policy_violations(pod, set(_OPERATOR_ANNOTATIONS))

    assert len(violations) == 2
    assert "is ['image']: only namespaced configuration" in violations[0]
    assert violations[1].endswith(".image: field is not on the allowlist")


@pytest.mark.parametrize(
    ("change", "violation"),
    [
        (
            {"hostNetwork": True},
            "spec.hostNetwork: True is not one of [False]",
        ),
        (
            {"volumes": [{"name": "host", "hostPath": {"path": "/"}}]},
            "volume 'host' is ['hostPath']",
        ),
        (
            {"automountServiceAccountToken": True},
            "a sandbox must not mount a service-account token",
        ),
        (
            {"priorityClassName": "high"},
            "spec.priorityClassName: field is not on the allowlist",
        ),
    ],
)
def test_the_ported_rules_deny_what_the_policy_denies(
    tmp_path: Path, change: dict[str, object], violation: str
) -> None:
    pod = _trial_pod(tmp_path, session_id_annotation=False)
    cast(dict[str, object], pod["spec"]).update(change)

    assert any(
        found.startswith(violation) for found in policy_violations(pod, set())
    ), policy_violations(pod, set())
