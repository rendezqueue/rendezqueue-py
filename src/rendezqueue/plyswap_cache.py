"""Volatile per-ID inactivity policy, shared by HTTP and WebSocket publishers."""

import asyncio
import math
import threading
import time
from dataclasses import dataclass, field
from typing import Callable, Dict, Optional

from rendezqueue.plyswap import Message, PlySwap, PlySwapResponse

DEFAULT_TTL = 20.0


@dataclass(eq=False)
class Watch:
    """One notification, captured at admission rather than at socket write time."""

    self_xid: bytes
    peer_xid: bytes
    ready: asyncio.Future[None]
    reply: Optional[Message] = None


@dataclass
class _Room:
    core: PlySwap = field(default_factory=PlySwap)
    refreshed: Dict[bytes, float] = field(default_factory=dict)
    watches: set[Watch] = field(default_factory=set)

    def expire(self, now: float, ttl: float) -> None:
        for self_xid, refreshed in list(self.refreshed.items()):
            if now - refreshed >= ttl:
                del self.refreshed[self_xid]
                del self.core.rows[self_xid]

    def notify(self, publisher: bytes) -> None:
        for watch in tuple(self.watches):
            if watch.peer_xid and watch.peer_xid != publisher:
                continue
            if watch.self_xid not in self.core.rows:
                self.watches.remove(watch)
                continue
            reply = self.core.reply(watch.self_xid, watch.peer_xid)
            if reply.peer_xid or reply.next_xid:
                self.watches.remove(watch)
                watch.reply = reply
                watch.ready.get_loop().call_soon_threadsafe(
                    watch.ready.set_result, None
                )


class PlySwapCache:
    """Linearize expiry, publication, watch replacement and renewal under one lock.

    Socket reads, writes and serialization never hold this lock. Sweep and
    discovery are full scans, not hard latency or memory bounds.
    """

    def __init__(
        self, ttl: float = DEFAULT_TTL, clock: Callable[[], float] = time.monotonic
    ) -> None:
        if not math.isfinite(ttl) or ttl <= 0:
            raise ValueError("PlySwap TTL must be finite and positive")
        self.ttl = ttl
        self._clock = clock
        self._lock = threading.Lock()
        self._rooms: Dict[bytes, _Room] = {}

    @property
    def room_count(self) -> int:
        with self._lock:
            return len(self._rooms)

    def _publish(self, room: bytes, request: Message) -> Optional[Message]:
        now = self._clock()
        state = self._rooms.get(room) or _Room()
        state.expire(now, self.ttl)
        result = state.core.serve(request)
        if result is not None:
            state.refreshed[request.self_xid] = now
            self._rooms[room] = state
            state.notify(request.self_xid)
        elif not state.core.rows:
            self._rooms.pop(room, None)
        return result

    def serve(self, room: bytes, request: Message) -> Optional[PlySwapResponse]:
        with self._lock:
            result = self._publish(room, request)
        return (
            PlySwapResponse.from_message(room, result) if result is not None else None
        )

    def subscribe(
        self, room: bytes, request: Message, previous: Optional[Watch]
    ) -> tuple[Optional[Message], Optional[Watch]]:
        """Replace a watch. Any previous.reply is now final and must go first."""
        with self._lock:
            if previous is not None and room in self._rooms:
                self._rooms[room].watches.discard(previous)
            result = self._publish(room, request)
            if result is None or result.next_xid or result.peer_xid:
                return result, None
            state = self._rooms[room]
            peer = (
                state.core.rows[request.self_xid].peer_xid
                if request.is_reference()
                else request.peer_xid
            )
            watch = Watch(
                request.self_xid, peer, asyncio.get_running_loop().create_future()
            )
            state.watches.add(watch)
            return result, watch

    def unsubscribe(self, room: bytes, watch: Watch) -> None:
        with self._lock:
            if room in self._rooms:
                self._rooms[room].watches.discard(watch)

    def refresh(self, room: bytes, ids: tuple[bytes, ...]) -> bool:
        """A processed Pong renews the whole pair or neither; never resurrect IDs."""
        with self._lock:
            now = self._clock()
            state = self._rooms.get(room)
            if not state or any(
                now - state.refreshed.get(xid, -math.inf) >= self.ttl for xid in ids
            ):
                return False
            for xid in ids:
                state.refreshed[xid] = now
            return True

    def sweep(self) -> None:
        with self._lock:
            now = self._clock()
            for room, state in list(self._rooms.items()):
                state.expire(now, self.ttl)
                if not state.core.rows:
                    del self._rooms[room]
