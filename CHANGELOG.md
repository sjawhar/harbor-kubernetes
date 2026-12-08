# Changelog

## Unreleased

- Adds `image_pull_secrets`, a list of Secret names the trial pod pulls its image with.
- Labels each trial pod `harbor-kubernetes/session-id-digest` with a digest of Harbor's session id. A new attempt at a trial replaces a same-named pod only if that label shows it was made for the same session, or, on a pod without the label (made by 0.1.0), the `harbor-kubernetes/session-id` annotation does; a pod that names no session is refused with an error that says so. The deletion carries the read pod's uid as a precondition, so a pod created again under the name in between is not deleted. `pod_labels` may not set the label, and `annotations` may no longer set the `harbor-kubernetes/session-id` annotation.
- Adds `session_id_annotation`, `true` by default. Set to `false`, the trial pod carries no `harbor-kubernetes/session-id` annotation, for a cluster that admits only allowlisted annotation keys.
- Adds `allow_image_mounts`, `true` by default. Set to `false`, a trial with an `image` mount is refused before its pod is created, for a cluster that admits no image volumes.
- The real-cluster tests take `--e2e-namespace-format` and `--e2e-environment-kwargs`, to run the trials under a cluster's pod admission policy.

## 0.1.0

- Adds `harbor_kubernetes:KubernetesEnvironment`, a Harbor environment selected with `environment.import_path`. It runs each trial as one Kubernetes pod from the task's prebuilt `docker_image` and carries Harbor's commands and file transfers over Kubernetes exec. It refuses Docker Compose tasks and tasks without a prebuilt image.
- Uses the kubeconfig context that `kube_context` names, also in a pod with an in-cluster service-account token. Without `kube_context`, it uses that token, or else the kubeconfig's current context. Harbor's preflight refuses a run that has neither credential.
- Creates no network-policy object for a public task; `allow_public_network: false` refuses public tasks instead. A `no-network` or `allowlist` phase gets one CiliumNetworkPolicy per trial, created before the pod, updated in place between phases and deleted after the pod is gone. A no-network trial starts only once TCP to the cluster DNS reads closed from the pod.
- Sends uploads in 64 KiB stdin frames, rejects short input, and stages file transfers on disk on the runner, so a large artifact needs neither one artifact-sized WebSocket frame nor its size in runner memory.
- Runs a command with no timeout, or a timeout over 120 seconds, detached in the main container. It survives a lost exec connection, is retried only when the runner can prove it did not start, and is signalled through its verified process group on cancellation or timeout.
- Checks that `timeout`, `dd` and `stat` are GNU coreutils, trying the `gnu`-prefixed names next. A timed-out command's whole process group is stopped; for a non-root command this needs `su --session-command`.
- Closes each exec stream on a thread of its own, so a slow close does not hold the event loop.
- Sets the pod's CPU and memory requests and limits from the task. Job kwargs set the namespace, runtime class, labels, annotations, image pull policy, pod-ready timeout, and ephemeral-storage request and limit.
- Provides extension points for host integrations (`pod_manifest`, `network_policy_manifest`, `remote_command`, `resolve_image_mount_reference`, `cluster_dns_probe_target` and the lifecycle hooks), and `harbor_kubernetes.testing`, a fake cluster for their tests.
- Ships a `py.typed` marker.
- Supports Harbor 0.23.0 through 0.28.x, installed beside Harbor or through the `harbor` extra, on Python 3.12 or newer with the Kubernetes Python client 30.1.0 or newer.
