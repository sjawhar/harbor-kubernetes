# Changelog

## Unreleased

- Adds `network_policy_backend`. `"cilium"`, the default, behaves as before. `"label"` is for clusters that run Cilium but do not serve the namespaced CiliumNetworkPolicy, such as GKE Dataplane V2: it creates no policy object and gives a `no-network` trial's pod the label `harbor-no-network: "true"`, which a NetworkPolicy the operator applies to the trial namespace must enforce. A no-network trial still starts only once TCP to the cluster DNS reads closed from the pod. The label backend refuses `allowlist` phases and network-mode changes after start.
- Refuses `pod_labels` that set `harbor-no-network`, under either backend.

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
