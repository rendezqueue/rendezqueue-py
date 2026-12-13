"""WebSocket wire order, retained replay, and Python's process handoff."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
import socket
from pathlib import Path
from queue import Queue
import threading

import pytest
import sxpb
from websockets.exceptions import (
    ConnectionClosedError,
    ConnectionClosedOK,
    InvalidStatus,
)
from websockets.sync.client import connect
from websockets.sync.server import serve

from client_http_test import stub
from plyswap_http_test import PATH, post, server as server
from rendezqueue import RendezqueueClient
from rendezqueue.plyswap import Message
from rendezqueue.plyswap_cache import PlySwapCache
from rendezqueue.plyswap_client import ClientState
from rendezqueue.plyswap_wire import decode_request, encode_request
from rendezqueue.ws_client import Channel


@pytest.fixture
def endpoint(server):
    return f"ws://127.0.0.1:{server.server_port}{PATH}"


SCENARIOS = Path(__file__).parent / "plyswap" / "websocket"


@pytest.mark.parametrize("path", sorted(SCENARIOS.glob("*.sxpb")), ids=lambda p: p.stem)
def test_wire_scenario(server, endpoint, path):
    steps = sxpb.loads(path.read_text())
    assert isinstance(steps, list) and steps
    sockets = {}
    with ExitStack() as stack:
        for index, step in enumerate(steps, 1):
            if "chan" not in step:
                assert set(step) == {"req", "res"}
                status, _, body = post(server, json.dumps(step["req"]).encode())
                assert status == 200 and json.loads(body) == step["res"], index
                continue

            chan = step["chan"]
            assert isinstance(chan, str) and chan
            if "close" in step:
                assert set(step) == {"chan", "close"} and step["close"] is True
                sockets.pop(chan).close()
                continue

            assert {"chan"} < set(step) <= {"chan", "req", "res"}
            if "req" in step:
                if chan not in sockets:
                    sockets[chan] = stack.enter_context(connect(endpoint, proxy=None))
                sockets[chan].send(json.dumps(step["req"]))
            if "res" in step:
                frame = sockets[chan].recv(timeout=3)
                assert isinstance(frame, str)
                assert json.loads(frame) == step["res"], index


@pytest.mark.parametrize("server", ["/tryswap"], indirect=True)
def test_socket_is_pinned_to_the_exact_path_and_first_room(server, endpoint):
    for path in [PATH + "?room=a", "/" + PATH, "/tryswap"]:
        with pytest.raises(InvalidStatus) as invalid:
            connect(f"ws://127.0.0.1:{server.server_port}{path}", proxy=None)
        assert invalid.value.response.status_code == 404
    with connect(endpoint, proxy=None) as ws:
        ws.send('{"room":"a","self":"x"}')
        assert json.loads(ws.recv(timeout=3)) == {"room": "a", "self": "x"}
        ws.send('{"room":"b","self":"x"}')
        with pytest.raises(ConnectionClosedError) as closed:
            ws.recv(timeout=3)
        assert closed.value.rcvd and closed.value.rcvd.code == 1008


def test_shutdown_closes_sessions_even_with_an_incomplete_post(server, endpoint):
    with (
        socket.create_connection(server.server_address, timeout=3) as slow,
        connect(endpoint, proxy=None) as ws,
    ):
        slow.sendall(
            f"POST {PATH} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: 32\r\n\r\n{{".encode()
        )
        ws.send('{"room":"a","self":"x"}')
        assert json.loads(ws.recv(timeout=3)) == {"room": "a", "self": "x"}
        stopped = threading.Thread(target=server.shutdown)
        stopped.start()
        stopped.join(3)
        assert not stopped.is_alive()
        with pytest.raises(ConnectionClosedOK):
            ws.recv(timeout=3)
        assert ws.close_code == 1001


def test_redirect_cannot_move_the_channel(endpoint, server):
    errors = Queue()
    with stub(lambda: (302, [("Location", endpoint)], b"")) as (origin, requests):
        client = RendezqueueClient(
            origin.replace("http:", "ws:"),
            "room",
            "a",
            on_error=errors.put,
            poll_interval_ms=60_000,
        )
        client.start()
        try:
            error = errors.get(timeout=3)
            assert (
                isinstance(error, InvalidStatus) and error.response.status_code == 302
            )
            assert requests == ["GET"] and server.plyswap.room_count == 0
        finally:
            client.stop()


def test_native_pong_renews_only_the_last_two_distinct_publications(server, endpoint):
    renewed = threading.Event()
    now = 0

    class Cache(PlySwapCache):
        def refresh(self, room, ids):
            ok = super().refresh(room, ids)
            if ok and ids == (b"c", b"b") and now == 0.5:
                renewed.set()
            return ok

    server.plyswap = cache = Cache(ttl=1, clock=lambda: now)
    with connect(endpoint, proxy=None) as ws:
        for xid in (b"a", b"b", b"c", b"c"):
            message = Message(xid, b"p", xid + b"1", (xid,))
            ws.send(encode_request(message, b"r").decode())
            assert json.loads(ws.recv(timeout=3)) == {"room": "r", "self": xid.decode()}
        now = 0.5
        assert renewed.wait(3)
        now = 1
        for key in (b"a", b"b", b"c"):
            result = cache.serve(b"r", Message(key, next_xid=key + b"1"))
            assert (result is not None) == (key != b"a")


def publication(channel: Channel, now: float) -> Message:
    message = channel.publish(now)
    assert message is not None
    return message


@pytest.mark.parametrize("cut", [False, True])
def test_reconnect_after_crossed_push_then_after_delivery(cut):
    # Hand each socket to the test so cuts fall at exact protocol boundaries.
    connections = Queue()
    closing = threading.Event()

    def accept(socket):
        connections.put(socket)
        closing.wait()

    def read(socket):
        return decode_request(socket.recv(timeout=3).encode()).message

    def send(socket, message):
        socket.send(encode_request(message, b"room", 7).decode())

    received, errors = [], []
    with ThreadPoolExecutor(1) as worker, serve(accept, "127.0.0.1", 0) as listener:
        worker.submit(listener.serve_forever)
        port = listener.socket.getsockname()[1]
        client = RendezqueueClient(
            f"ws://127.0.0.1:{port}/",
            "room",
            "a",
            received.append,
            errors.append,
            continuable=True,
            self_xid=b"a0",
            peer_xid=b"b0",
            poll_interval_ms=1,
        )
        push = Message(b"a0", next_xid=b"b1", values=(b"in",))
        client.start()
        try:
            first = connections.get(timeout=3)
            assert read(first) == Message(b"a0", b"b0")
            client.send(b"out")
            full = read(first)
            assert full.values == (b"out",)
            send(first, push)
            if cut:
                first.close()
                current = connections.get(timeout=3)
                assert read(current) == full
            else:
                current = first
            # No response to the replacement or replay is needed to advance.
            opening = Message(full.next_xid)
            assert read(current) == opening and received == [[b"in"]]
            current.close()

            third = connections.get(timeout=3)
            assert read(third) == full
            send(third, push)  # Replay for the old generation.
            assert read(third) == opening
            send(third, opening)
            send(third, Message(full.next_xid, b"b1"))
            assert read(third) == Message(full.next_xid, b"b1")
            assert client.finish(3).peer_xid == b"b1"
            assert received == [[b"in"]]
            assert len(errors) == (2 if cut else 1)
            assert all(isinstance(e, ConnectionError) for e in errors)
        finally:
            client.stop()
            closing.set()


@pytest.mark.parametrize("queued", [False, True])
def test_idle_completion_seals_empty_and_only_exact_open_can_confirm_progress(queued):
    core = ClientState(b"a", continuable=True, self_xid=b"a0", peer_xid=b"b0")
    channel = Channel(core)
    channel.publish(0)
    channel.receive(Message(b"a0", next_xid=b"b1", values=(b"v",)), 1)
    assert publication(channel, 0) == Message(b"a0", b"b0", core.self_xid)
    opening = Message(core.self_xid)
    assert publication(channel, 0) == opening
    channel.receive(opening, 1)
    channel.receive(Message(core.self_xid, b"stale"), 1)
    assert not core.can_handoff() and channel.publish(0) is None
    assert publication(channel, 1) == opening
    channel.receive(opening, 2)
    assert not core.can_handoff()
    if queued:
        core.enqueue(b"more")
        full = publication(channel, 1)
        assert full.values == (b"more",)
    channel.receive(Message(core.self_xid, b"b1"), 2)
    if queued:
        channel.receive(opening, 2)  # Late bare response for OPEN.
        assert not core.can_handoff() and not core.peer_confirmed
        assert core.previous is not None and core.batch == (b"more",)
        event = channel.receive(Message(core.self_xid, next_xid=b"b2"), 2)
        assert event is not None and not event.values
    else:
        assert core.can_handoff()


def test_two_commands_finish_then_resume_with_fresh_clients(endpoint):
    cursors = [(b"", b""), (b"", b"")]
    for first, second in [(b"\xff\x00", b""), (b"left", b"right")]:
        a, b = [], []
        errors = []
        clients = [
            RendezqueueClient(
                endpoint,
                "room",
                name,
                received.append,
                errors.append,
                continuable=True,
                poll_interval_ms=60_000,
                self_xid=cursor[0],
                peer_xid=cursor[1],
            )
            for name, received, cursor in zip(("a", "b"), (a, b), cursors)
        ]
        try:
            for client, data in zip(clients, (first, second)):
                client.send(data)
                client.start()
            with ThreadPoolExecutor(2) as workers:
                results = workers.map(lambda c: c.finish(3), clients)
                cursors = [(c.self_xid, c.peer_xid) for c in results]
            assert not errors and a == [[second]] and b == [[first]]
            assert cursors[0] == cursors[1][::-1]
        finally:
            for client in clients:
                client.stop()


def test_callback_restart_keeps_ownership_and_replays_without_redelivery(
    server, endpoint
):
    server.plyswap.serve(b"room", Message(b"b", b"a", b"b1", (b"in",)))
    server.plyswap.serve(b"room", Message(b"b1"))
    restarted, release = threading.Event(), threading.Event()
    received, errors, completed = [], [], []

    def receive(values):
        received.append(values)
        client.stop()
        client.start()
        with pytest.raises(RuntimeError, match="polling callback"):
            client.finish()
        restarted.set()
        assert release.wait(3)
        raise RuntimeError("observer failed")

    client = RendezqueueClient(
        endpoint,
        "room",
        "a",
        receive,
        errors.append,
        poll_interval_ms=60_000,
        on_complete=lambda: completed.append(True),
        continuable=True,
        self_xid=b"a",
        peer_xid=b"b",
    )
    client.send(b"out")
    client.start()
    try:
        assert restarted.wait(3)
        release.set()
        assert client.finish(3).peer_xid == b"b1"
        assert received == [[b"in"]] and completed == [True]
        assert [str(error) for error in errors] == ["observer failed"]
    finally:
        release.set()
        client.stop()


def test_used_continuation_policy_close_is_terminal(server, endpoint):
    server.plyswap.serve(b"room", Message(b"a", b"b", b"a1", (b"old",)))
    client = RendezqueueClient(
        endpoint, "room", "a", continuable=True, self_xid=b"a", peer_xid=b"b"
    )
    client.send(b"conflict")
    client.start()
    with pytest.raises(RuntimeError, match="rejected"):
        client.finish(3)
    assert client.failure is not None and client.outgoing_queue == [b"conflict"]
