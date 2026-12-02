"""Exercise the generated exec request against a genuinely stalled TCP peer."""

from __future__ import annotations

import base64
import hashlib
import socket
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import cast, override

import pytest
from kubernetes import client as k8s_client
from kubernetes import config as k8s_config
from websocket import WebSocketTimeoutException

from harbor_kubernetes.environment import (
    BoundedExecOpener,
    KubernetesApis,
    KubernetesEnvironment,
)
from harbor_kubernetes.testing import FakeCluster, fake_environment
from harbor_kubernetes.transport import collect_output


class _SocketEnvironment(KubernetesEnvironment):
    @override
    def _uses_kubeconfig(self) -> bool:
        return True

    def connect(self) -> KubernetesApis:
        return self._connect()


def _stall_peer(listener: socket.socket, stall: str) -> bytes:
    peer, _ = listener.accept()
    with peer:
        peer.settimeout(5)
        with peer.makefile("rb") as wire:
            request = wire.readline()
            key = None
            for line in iter(wire.readline, b"\r\n"):
                assert line, "client closed before sending its upgrade request"
                name, _, value = line.partition(b":")
                if name.lower() == b"sec-websocket-key":
                    key = value.strip()
            assert key is not None
        if stall != "upgrade":
            accept = base64.b64encode(
                hashlib.sha1(key + b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11").digest()
            )
            peer.sendall(
                b"HTTP/1.1 101 Switching Protocols\r\n"
                + b"Upgrade: websocket\r\nConnection: Upgrade\r\n"
                + b"Sec-WebSocket-Protocol: v4.channel.k8s.io\r\n"
                + b"Sec-WebSocket-Accept: "
                + accept
                + b"\r\n\r\n"
            )
            if stall == "frame":
                # A 128-byte binary frame with only the stdout channel byte sent.
                peer.sendall(b"\x82\x7e\x00\x80\x01")
        assert peer.recv(1) == b"", (
            "the client did not close the stalled TCP connection"
        )
    return request


@pytest.mark.parametrize("stall", ["upgrade", "idle", "frame"])
def test_websocket_timeout_closes_the_stalled_socket(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, stall: str
) -> None:
    with socket.create_server(("127.0.0.1", 0)) as listener:
        listener.settimeout(5)
        host = f"http://127.0.0.1:{listener.getsockname()[1]}"

        def local_config(
            *, client_configuration: k8s_client.Configuration, **_kwargs: object
        ) -> None:
            client_configuration.host = host

        monkeypatch.setattr(k8s_config, "load_kube_config", local_config)
        monkeypatch.setenv("no_proxy", "127.0.0.1")
        monkeypatch.setenv("NO_PROXY", "127.0.0.1")
        environment = fake_environment(_SocketEnvironment, tmp_path, FakeCluster())
        assert isinstance(environment, _SocketEnvironment)
        open_exec = cast(BoundedExecOpener, environment.connect().open_exec)
        with ThreadPoolExecutor(max_workers=1) as executor:
            request = executor.submit(_stall_peer, listener, stall)
            began = time.monotonic()
            with pytest.raises(WebSocketTimeoutException):
                # Run the opener and read directly, not under an asyncio timeout.
                stream = open_exec(
                    "trial-pod", "example-ns", ["true"], False, attempt_timeout_sec=0.25
                )
                try:
                    assert stall != "upgrade", "the peer did not answer the upgrade"
                    collect_output(stream)
                finally:
                    stream.close()
            assert time.monotonic() - began < 2
            line = request.result(timeout=2)
            assert line.startswith(
                b"GET /api/v1/namespaces/example-ns/pods/trial-pod/exec?"
            )
            assert b"container=main" in line
