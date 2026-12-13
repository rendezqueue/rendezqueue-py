"""Optional WebSocket listener over the same cache as the threaded HTTP server."""

import asyncio
import ssl
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import contextmanager
from http import HTTPStatus
from typing import Callable, Iterator, Optional

from websockets.asyncio.server import ServerConnection, serve
from websockets.exceptions import ConnectionClosed
from websockets.http11 import Request

from .plyswap import Message
from .plyswap_cache import PlySwapCache, Watch
from .plyswap_wire import REQUEST_LIMIT, decode_request, encode_request

IO_TIMEOUT = 10


class _Connection:
    def __init__(self, socket: ServerConnection, cache: PlySwapCache):
        self.socket = socket
        self.cache = cache
        self.room = b""
        self.ids: tuple[bytes, ...] = ()
        self.flags = 0
        self.watch: Optional[Watch] = None

    async def heartbeat(self) -> None:
        interval = min(600, max(0.001, self.cache.ttl / 2))
        loop = asyncio.get_running_loop()
        tick = loop.time() + interval
        while True:
            await asyncio.sleep(tick - loop.time())
            tick = loop.time() + interval
            pong = await asyncio.wait_for(self.socket.ping(b""), IO_TIMEOUT)
            await asyncio.wait_for(pong, interval)
            if self.ids and not self.cache.refresh(self.room, self.ids):
                return

    async def send(self, reply: Message) -> None:
        text = encode_request(reply, self.room, self.flags).decode("ascii")
        await asyncio.wait_for(self.socket.send(text), IO_TIMEOUT)

    async def publish(self, frame: str) -> bool:
        try:
            envelope = decode_request(frame.encode("utf-8"))
        except (ValueError, RecursionError):
            await self.socket.close(1007, "invalid PlySwap frame")
            return False
        if self.room and self.room != envelope.room:
            await self.socket.close(1008, "room changed")
            return False
        self.room = envelope.room
        request = envelope.message
        previous = self.watch
        result, self.watch = self.cache.subscribe(self.room, request, previous)
        if previous is not None and previous.reply is not None:
            await self.send(previous.reply)  # Still encoded for the old publication.
        if result is None:
            await self.socket.close(1008, "PlySwap request rejected")
            return False
        self.flags = envelope.b64
        self.ids = (request.self_xid,) + tuple(
            x for x in self.ids if x != request.self_xid
        )[:1]
        await self.send(result)
        return True

    async def run(self) -> None:
        heartbeat = asyncio.create_task(self.heartbeat())
        incoming = asyncio.create_task(self.socket.recv())
        try:
            while True:
                pending: set[asyncio.Future] = {incoming, heartbeat}
                if self.watch is not None:
                    pending.add(self.watch.ready)
                done, _ = await asyncio.wait(
                    pending,
                    timeout=None if self.room else IO_TIMEOUT,
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if not done:
                    await self.socket.close(1008, "first publication timed out")
                    return
                if heartbeat in done:
                    heartbeat.result()
                    return
                if self.watch is not None and self.watch.ready in done:
                    assert self.watch.reply is not None
                    await self.send(self.watch.reply)
                    self.watch = None
                if incoming in done:
                    frame = incoming.result()
                    if not isinstance(frame, str):
                        await self.socket.close(1003, "expected text")
                        return
                    if not await self.publish(frame):
                        return
                    incoming = asyncio.create_task(self.socket.recv())
        except (ConnectionClosed, asyncio.TimeoutError):
            pass
        finally:
            if self.watch is not None:
                self.cache.unsubscribe(self.room, self.watch)
            heartbeat.cancel()
            incoming.cancel()
            await asyncio.gather(heartbeat, incoming, return_exceptions=True)


@contextmanager
def listen(
    cache: PlySwapCache,
    host: str,
    port: int,
    path: str = "/",
    *,
    tls: Optional[ssl.SSLContext] = None,
) -> Iterator[int]:
    """Run a listener on a dedicated loop until context exit; yield its bound port."""
    started: Future[tuple[int, Callable[[], None]]] = Future()

    async def run() -> None:
        loop = asyncio.get_running_loop()
        stop = asyncio.Event()
        slots = asyncio.Semaphore(256)

        def shutdown() -> None:
            loop.call_soon_threadsafe(stop.set)

        def check_path(socket: ServerConnection, request: Request):
            if request.path != path:
                return socket.respond(HTTPStatus.NOT_FOUND, "unknown endpoint\n")
            return None

        async def handle(socket: ServerConnection) -> None:
            if slots.locked():
                await socket.close(1013, "too many connections")
                return
            async with slots:
                await _Connection(socket, cache).run()

        async with serve(
            handle,
            host,
            port,
            ssl=tls,
            process_request=check_path,
            compression=None,
            ping_interval=None,
            max_size=REQUEST_LIMIT,
            open_timeout=IO_TIMEOUT,
            close_timeout=1,
        ) as server:
            bound = next(iter(server.sockets)).getsockname()[1]
            started.set_result((bound, shutdown))
            await stop.wait()

    def worker() -> None:
        try:
            asyncio.run(run())
        except Exception as error:
            if started.done():
                raise
            started.set_exception(error)

    with ThreadPoolExecutor(max_workers=1, thread_name_prefix="plyswap-ws") as pool:
        task = pool.submit(worker)
        bound, stop = started.result()
        try:
            yield bound
        finally:
            stop()
            task.result()
