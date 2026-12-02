"""Kubernetes exec request adapters for an isolated ApiClient.request."""

from __future__ import annotations

import ssl
import time
from collections.abc import Mapping, Sequence
from typing import cast, override

import certifi
from kubernetes import client as k8s_client
from kubernetes.stream import ws_client
from websocket import (
    ABNF,
    WebSocket,
    WebSocketBadStatusException,
    WebSocketTimeoutException,
)


class _DeadlineSocket(WebSocket):
    """Keep a deadline even when a frame arrives in several socket reads."""

    def __init__(self, ssl_options: dict[str, object]) -> None:
        super().__init__(sslopt=ssl_options)  # pyright: ignore[reportUnknownMemberType]
        self.read_deadline: float = 0

    @override
    def _recv(self, bufsize: int) -> bytes:
        remaining = self.read_deadline - time.monotonic()
        if remaining <= 0:
            raise WebSocketTimeoutException("Kubernetes exec response timed out")
        self.settimeout(remaining)
        return super()._recv(bufsize)  # pyright: ignore[reportUnknownMemberType]


def _connect_socket(
    configuration: k8s_client.Configuration,
    url: str,
    headers: Mapping[str, str] | None,
    timeout: float,
) -> _DeadlineSocket:
    # Mirror Kubernetes create_websocket's auth, TLS and proxy options. It does
    # not pass a timeout to WebSocket.connect, even for _request_timeout calls.
    headers = headers or {}
    protocol = headers.get("sec-websocket-protocol", "v4.channel.k8s.io")
    header = [f"sec-websocket-protocol: {protocol}"]
    if "authorization" in headers:
        header.append(f"authorization: {headers['authorization']}")
    ssl_options: dict[str, object] = {"cert_reqs": ssl.CERT_NONE}
    if url.startswith("wss://") and configuration.verify_ssl:
        ssl_options["cert_reqs"] = ssl.CERT_REQUIRED
        ssl_options["ca_certs"] = configuration.ssl_ca_cert or certifi.where()
        if configuration.assert_hostname is not None:
            ssl_options["check_hostname"] = configuration.assert_hostname
    if configuration.cert_file:
        ssl_options["certfile"] = configuration.cert_file
    if configuration.key_file:
        ssl_options["keyfile"] = configuration.key_file
    if configuration.tls_server_name:
        ssl_options["server_hostname"] = configuration.tls_server_name
    options: dict[str, object] = {
        "header": header,
        "timeout": timeout,
        "http_proxy_timeout": timeout,
    }
    if configuration.proxy or configuration.proxy_headers:
        options = ws_client.websocket_proxycare(options, configuration, url, headers)
    socket = _DeadlineSocket(ssl_options)
    try:
        socket.connect(url, **options)  # pyright: ignore[reportUnknownMemberType]
    except WebSocketBadStatusException as error:
        raise k8s_client.ApiException(
            status=error.status_code, reason=str(error)
        ) from error
    socket.read_deadline = time.monotonic() + timeout
    return socket


class _BoundedWSClient(ws_client.WSClient):
    """Binary WSClient channels without its unbounded constructor or capture buffer."""

    def __init__(self, socket: _DeadlineSocket) -> None:
        self.sock: WebSocket = socket
        # WSClient.__init__ opens its own, unbounded socket. Its channel access,
        # stdin framing and exit status decoder can be used with our socket.
        self.binary: bool = True
        self.newline: bytes = b"\n"
        self._connected: bool = True
        self._channels: dict[int, bytes] = {}
        self._returncode: int | None = None

    @override
    def update(self, timeout: float | None = 0) -> None:
        # Nonblocking peeks only inspect the channels. The blocking read in
        # collect_output does not use select: TLS may already hold decrypted
        # bytes even when the underlying fd is not readable.
        if not self._connected or timeout == 0:
            return
        opcode, frame = cast(
            tuple[int, ABNF],
            self.sock.recv_data_frame(control_frame=True),  # pyright: ignore[reportUnknownMemberType]
        )
        if opcode == ABNF.OPCODE_CLOSE:
            self._connected = False
        elif opcode in (ABNF.OPCODE_BINARY, ABNF.OPCODE_TEXT):
            data = cast(bytes, frame.data)
            if len(data) > 1:
                channel, payload = data[0], data[1:]
                self._channels[channel] = self._channels.get(channel, b"") + payload

    @override
    def close(self) -> None:
        self._connected = False
        self.sock.abort()
        self.sock.shutdown()

    @override
    def read_all(self) -> bytes:
        raise TypeError("Tried to read_all() from a WSClient configured to not capture")


def bounded_websocket_call(
    configuration: k8s_client.Configuration,
    attempt_timeout_sec: float,
    _method: str,
    url: str,
    *,
    query_params: Sequence[tuple[str, object]] | None = None,
    headers: Mapping[str, str] | None = None,
    **_kwargs: object,
) -> ws_client.WSClient:
    """Open a binary exec stream with per-socket connect and receive bounds."""
    url = ws_client.get_websocket_url(url, query_params)
    return _BoundedWSClient(
        _connect_socket(configuration, url, headers, attempt_timeout_sec)
    )
