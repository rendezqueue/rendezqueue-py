"""One live socket at a time. Only the retained ClientState survives a cut."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Optional

from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed

from .plyswap import Message
from .plyswap_client import ClientState, Completion, Mode
from .plyswap_transport import publication
from .plyswap_wire import RESPONSE_LIMIT, decode_response

if TYPE_CHECKING:
    from .client import RendezqueueClient, _PollRun

IO_TIMEOUT = 10


class _PinnedConnect(connect):
    def process_redirect(self, exc: Exception) -> Exception:
        return exc


class Channel:
    """Schedule local writes without waiting between previous and current."""

    def __init__(self, core: ClientState):
        self.core = core
        self.mode: Optional[Mode] = "previous" if core.previous else "current"
        self.retry_at: Optional[float] = None

    def publish(self, now: float) -> Optional[Message]:
        if self.mode == "previous":
            self.mode = "current"
            return self.core.previous
        if (
            self.mode == "current"
            or self.core.input_ready
            or (self.retry_at is not None and now >= self.retry_at)
        ):
            self.mode = None
            self.retry_at = None
            return self.core.prepare_current()
        return None

    def receive(self, reply: Message, retry_at: float) -> Optional[Completion]:
        confirmed = self.core.peer_confirmed
        completion = self.core.observe(reply)
        if completion is not None:
            assert self.core.previous is not None
            self.mode = "current" if self.core.previous.values else "previous"
        elif not confirmed and self.core.peer_confirmed:
            self.mode = "current"
        elif (
            reply.self_xid == self.core.self_xid
            and reply.peer_xid
            and not self.core.peer_confirmed
            and self.core.batch is None
        ):
            # A stale OPEN consumed the one-shot watch. Pace rediscovery.
            self.retry_at = retry_at
        return completion


async def _exchange(
    client: RendezqueueClient,
    owner: _PollRun,
    socket: ClientConnection,
    wake: asyncio.Event,
) -> None:
    room = client.room.encode()
    core = client._core
    channel = Channel(core)
    loop = asyncio.get_running_loop()
    incoming = asyncio.create_task(socket.recv())
    changed = asyncio.create_task(wake.wait())
    try:
        while True:
            with client.lock:
                if client._run is not owner or (
                    client._finishing and core.can_handoff()
                ):
                    return
                message = channel.publish(loop.time())
            if message is not None:
                body = publication(message, room).decode("ascii")
                await asyncio.wait_for(socket.send(body), IO_TIMEOUT)
                continue

            until = channel.retry_at
            timeout = None if until is None else max(0.0, until - loop.time())
            done, _ = await asyncio.wait(
                (incoming, changed),
                timeout=timeout,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if changed in done:
                wake.clear()
                changed = asyncio.create_task(wake.wait())
            if incoming not in done:
                continue
            frame = incoming.result()
            if not isinstance(frame, str):
                raise ValueError("expected a text PlySwap frame")
            reply = decode_response(frame.encode())
            if reply.room != room:
                raise ValueError("unexpected PlySwap room")
            with client.lock:
                if client._run is not owner:
                    return
                completion = channel.receive(
                    reply.message, loop.time() + client.poll_interval_ms / 1000
                )
            if completion is not None:
                client._deliver(completion)
            incoming = asyncio.create_task(socket.recv())
    finally:
        incoming.cancel()
        changed.cancel()
        await asyncio.gather(incoming, changed, return_exceptions=True)


async def _session(client: RendezqueueClient, owner: _PollRun) -> None:
    loop = asyncio.get_running_loop()
    wake = asyncio.Event()

    def notify() -> None:
        loop.call_soon_threadsafe(wake.set)

    with client.lock:
        if client._run is not owner:
            return
        owner.wake_socket = notify
    try:
        async with _PinnedConnect(
            client.url,
            proxy=None,
            compression=None,
            ping_interval=None,
            max_size=RESPONSE_LIMIT,
            open_timeout=IO_TIMEOUT,
            close_timeout=1,
        ) as socket:
            await _exchange(client, owner, socket, wake)
    except ConnectionClosed as error:
        with client.lock:
            if (
                client._core.continuable
                and error.rcvd is not None
                and error.rcvd.code == 1008
            ):
                client._reject_continuation()
            if client._run is not owner:
                return
        raise ConnectionError("WebSocket closed; delivery uncertain") from error
    finally:
        with client.lock:
            owner.wake_socket = None


def drive(client: RendezqueueClient, owner: _PollRun) -> None:
    asyncio.run(_session(client, owner))
