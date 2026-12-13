from __future__ import annotations

import argparse
import asyncio
import http.server
import io
import ssl
import threading
from concurrent.futures import Future
from typing import Any, Optional, Tuple, cast
from urllib.parse import urlparse

from rendezqueue import ws_server
from rendezqueue.impl import RendezqueueImpl
from rendezqueue.plyswap_wire import ROUTE
from rendezqueue.plyswap_cache import DEFAULT_TTL, PlySwapCache
from rendezqueue.plyswap_http import handle as handle_plyswap

MAX_HEAD = 64 * 1024


class RendezqueueServer(http.server.HTTPServer):
    def __init__(
        self,
        server_address: Tuple[str, int],
        RequestHandlerClass: Any,
        impl: RendezqueueImpl,
        http_path: str = ROUTE,
        tryswap_http_path: Optional[str] = None,
        plyswap_ttl: float = DEFAULT_TTL,
    ) -> None:
        paths = (
            (http_path,)
            if tryswap_http_path is None
            else (http_path, tryswap_http_path)
        )
        for path in paths:
            if (
                not path.startswith("/")
                or path.startswith("//")
                or any(char in path for char in "?#")
                or any(char.isspace() for char in path)
            ):
                raise ValueError("endpoint must be a full absolute HTTP path")
        if tryswap_http_path == http_path:
            raise ValueError("TrySwap and PlySwap paths must differ")
        self.impl = impl
        self.tryswap_http_path = tryswap_http_path
        self.http_path = http_path
        self.plyswap = PlySwapCache(plyswap_ttl)
        self.tls: Optional[ssl.SSLContext] = None
        self._stop: Future[None] = Future()
        self._closed = threading.Event()
        # WebSockets own their own close handshake; track the other transports.
        self.pending: set[asyncio.Transport] = set()
        super().__init__(server_address, RequestHandlerClass)

    def serve_forever(self, poll_interval: float = 0.5) -> None:
        try:
            asyncio.run(self._serve(poll_interval))
        finally:
            self._closed.set()

    def shutdown(self) -> None:
        if not self._stop.done():
            self._stop.set_result(None)
        self._closed.wait()

    async def _serve(self, interval: float) -> None:
        sockets = ws_server.upgrades(self.http_path, lambda: self.plyswap)
        listener = await asyncio.get_running_loop().create_server(
            lambda: _Incoming(self, sockets),
            sock=self.socket,
            ssl=self.tls,
            ssl_handshake_timeout=ws_server.IO_TIMEOUT if self.tls else None,
            start_serving=False,
        )
        sockets.wrap(listener)
        try:
            await listener.start_serving()
            stop = asyncio.wrap_future(self._stop)
            while not stop.done():
                await asyncio.wait([stop], timeout=interval)
                self.plyswap.sweep()
        finally:
            sockets.close()
            for transport in list(self.pending):
                transport.abort()
            await sockets.wait_closed()


class _Incoming(asyncio.Protocol):
    """Choose the protocol once, retaining any bytes read beyond the HTTP headers."""

    def __init__(self, server: RendezqueueServer, sockets: ws_server.Server):
        self.server = server
        self.sockets = sockets
        self.head = bytearray()

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        self.transport = cast(asyncio.Transport, transport)
        self.server.pending.add(self.transport)
        self.deadline = asyncio.get_running_loop().call_later(
            ws_server.IO_TIMEOUT, self.transport.abort
        )

    def connection_lost(self, exc: Optional[Exception]) -> None:
        self.deadline.cancel()
        self.server.pending.discard(self.transport)

    def data_received(self, data: bytes) -> None:
        start = max(0, len(self.head) - 3)
        self.head.extend(data)
        end = self.head.find(b"\r\n\r\n", start)
        if end < 0 and len(self.head) < MAX_HEAD:
            return
        if end < 0 or end + 4 > MAX_HEAD:
            self.transport.write(
                b"HTTP/1.1 431 Request Header Fields Too Large\r\nConnection: close\r\n\r\n"
            )
            self.transport.close()
            return
        self.deadline.cancel()
        raw = bytes(self.head)
        peer = self.transport.get_extra_info("peername")
        handler = cast(
            RendezqueueHandler,
            self.server.RequestHandlerClass(raw[: end + 4], peer, self.server),
        )
        protocol: asyncio.Protocol
        if handler.upgrade:
            # websockets validates the original handshake, including the raw
            # target (BaseHTTPRequestHandler normalizes leading slashes).
            self.server.pending.discard(self.transport)
            protocol = ws_server.connection(self.sockets)
            buffered = raw
        else:
            protocol = asyncio.StreamReaderProtocol(
                asyncio.StreamReader(), handler.respond
            )
            buffered = raw[end + 4 :]
        self.transport.set_protocol(protocol)
        protocol.connection_made(self.transport)
        if buffered:
            protocol.data_received(buffered)


class RendezqueueHandler(http.server.BaseHTTPRequestHandler):
    """Use the standard HTTP parser and response writer on one buffered head."""

    def __init__(self, head: bytes, peer: Any, server: RendezqueueServer):
        self.server = server
        self.client_address = peer
        self.rfile = io.BytesIO(head)
        self.response = io.BytesIO()
        self.wfile = self.response
        self.raw_requestline = self.rfile.readline()
        self.valid = self.parse_request()
        self.upgrade = (
            self.valid and self.command == "GET" and "Upgrade" in self.headers
        )

    async def respond(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        server = cast(RendezqueueServer, self.server)
        try:
            if self.valid:
                await self.dispatch(reader, server)
            writer.write(self.response.getvalue())
            await writer.drain()
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()
            server.pending.discard(writer.transport)

    async def dispatch(
        self, reader: asyncio.StreamReader, server: RendezqueueServer
    ) -> None:
        if self.path.partition("?")[0] == server.http_path:
            await handle_plyswap(self, reader, server.plyswap, server.http_path)
        elif self.command not in ("OPTIONS", "POST"):
            self.send_error(501, "Unsupported method")
        elif (
            server.tryswap_http_path is None
            or urlparse(self.path).path != server.tryswap_http_path
        ):
            self.send_error(404, "Not Found")
        elif self.command == "OPTIONS":
            self.options()
        else:
            await self.tryswap(reader)

    def options(self) -> None:
        self.send_response(204)
        if "Access-Control-Request-Headers" in self.headers:
            self.send_header(
                "Access-Control-Allow-Headers",
                self.headers["Access-Control-Request-Headers"],
            )
        if "Access-Control-Request-Method" in self.headers:
            self.send_header(
                "Access-Control-Allow-Methods",
                self.headers["Access-Control-Request-Method"],
            )
        if "Origin" in self.headers:
            self.send_header("Access-Control-Allow-Origin", self.headers["Origin"])
        self.end_headers()

    async def tryswap(self, reader: asyncio.StreamReader) -> None:
        server = cast(RendezqueueServer, self.server)
        content_type = self.headers.get("Content-Type", "")
        if content_type != "application/json":
            self.send_error(418, "I'm a teapot")
            return

        content_length = int(self.headers.get("Content-Length", 0))
        body = (await reader.readexactly(content_length)).decode("utf-8")

        result = server.impl.tryswap_string(body)

        self.send_response(result if isinstance(result, int) else 200)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        if isinstance(result, str):
            self.wfile.write(result.encode("utf-8"))


def run() -> None:
    parser = argparse.ArgumentParser(description="Rendezqueue Server")
    parser.add_argument("--http_host", default="127.0.0.1", help="Host to bind to")
    parser.add_argument(
        "--http_port", type=int, default=0, help="Port to bind to (0 for random)"
    )
    parser.add_argument(
        "--tryswap_http_path",
        help="Enable TrySwap at this full path",
    )
    parser.add_argument("--http_path", default=ROUTE, help="Full path for PlySwap RPC")
    parser.add_argument(
        "--plyswap_ttl",
        type=float,
        default=DEFAULT_TTL,
        help="PlySwap inactivity TTL in seconds",
    )
    parser.add_argument("--port_filepath", help="File to write the port number to")
    parser.add_argument("--ssl_cert", help="Path to SSL certificate")
    parser.add_argument("--ssl_key", help="Path to SSL key")

    args = parser.parse_args()

    impl = RendezqueueImpl()

    server = RendezqueueServer(
        (args.http_host, args.http_port),
        RendezqueueHandler,
        impl,
        tryswap_http_path=args.tryswap_http_path,
        http_path=args.http_path,
        plyswap_ttl=args.plyswap_ttl,
    )

    try:
        if args.ssl_cert:
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.load_cert_chain(certfile=args.ssl_cert, keyfile=args.ssl_key)
            server.tls = context

        host, port = server.server_address[:2]
        scheme = "https" if args.ssl_cert else "http"
        print(f"PlySwap at {scheme}://{host}:{port}{args.http_path}", flush=True)
        if args.tryswap_http_path is not None:
            print(f"TrySwap at {scheme}://{host}:{port}{args.tryswap_http_path}")

        if args.port_filepath:
            with open(args.port_filepath, "w") as f:
                f.write(str(port))

        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
    finally:
        server.server_close()


if __name__ == "__main__":
    run()
