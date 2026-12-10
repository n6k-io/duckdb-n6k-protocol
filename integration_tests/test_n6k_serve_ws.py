"""`n6k_serve_ws` on a host-accepted socket, and the host callbacks shared with `n6k_serve_http`.

uv run pytest integration_tests/test_n6k_serve_ws.py -v
"""

from __future__ import annotations

import asyncio
import io
import json
import os
import socket
import threading
import time
import uuid
from typing import Any, Callable, Dict, List, Optional

import duckdb
import pyarrow.ipc as ipc
import pytest
import websockets
from duckdb.sqltypes import UUID, VARCHAR

from n6k_protocol.engine import pack_frame, unpack_frame
from n6k_protocol.protocol import (
    FT_CANCEL,
    FT_PUSH,
    FT_ERR,
    FT_HELLO,
    FT_HELLO_ACK,
    FT_HELLO_ERR,
    FT_OPEN_ACK,
    FT_REQ,
    FT_RESP_CHUNK,
    FT_RESP_END,
    FT_RESP_SCHEMA,
    N6K_PROTOCOL_VERSION,
    OP_CATALOG_LIST,
    OP_EXEC,
    OP_QUERY,
)

from _paths import REPO_ROOT
from _targets import hello, open_session

SERVER_EXT = os.path.join(REPO_ROOT, "build", "release", "extension", "n6k_server", "n6k_server.duckdb_extension")

pytestmark = pytest.mark.skipif(not os.path.exists(SERVER_EXT), reason=f"not built: {SERVER_EXT} (run `make release`)")

AUTH_ARGS = [UUID, VARCHAR, duckdb.list_type(VARCHAR), VARCHAR]
TIMEOUT = 10


def _read_request(conn: socket.socket) -> Dict[str, Any]:
    raw = b""
    while not raw.endswith(b"\r\n\r\n"):
        b = conn.recv(1)
        assert b, "peer closed during the upgrade request"
        raw += b
    lines = raw.decode("latin-1").split("\r\n")
    method, uri, version = lines[0].split(" ", 2)
    headers = {}
    for line in lines[1:]:
        if line:
            k, v = line.split(":", 1)
            headers[k.strip()] = v.strip()
    return {"method": method, "uri": uri, "version": version, "headers": headers}


def _server_con() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(config={"allow_unsigned_extensions": "true"})
    con.load_extension(SERVER_EXT)
    con.execute("ATTACH ':memory:' AS db")
    con.execute("CREATE TABLE db.users (id INTEGER, name VARCHAR)")
    con.execute("INSERT INTO db.users VALUES (1, 'Alice'), (2, 'Bob'), (3, 'Charlie')")
    return con


def _register_auth(con: duckdb.DuckDBPyConnection, name: str, fn: Callable[..., str]) -> None:
    con.create_function(name, fn, AUTH_ARGS, VARCHAR, null_handling="special", side_effects=True)


class WsServed:
    """One `n6k_serve_ws` CALL on a thread, serving the first connection to `port`."""

    def __init__(self, con: duckdb.DuckDBPyConnection, args: str = "'db'") -> None:
        self.con = con
        self.args = args
        self.listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen(1)
        self.port = int(self.listener.getsockname()[1])
        self.row: Optional[tuple[Any, ...]] = None
        self.error: Optional[BaseException] = None
        self.thread = threading.Thread(target=self._serve, daemon=True)
        self.thread.start()

    def _serve(self) -> None:
        try:
            conn, _ = self.listener.accept()
            request = _read_request(conn)
            fd = conn.detach()
            session_id = self.con.execute("SELECT session_id FROM n6k_serve_create_session(?)", [fd]).fetchone()[0]
            self.row = self.con.execute(
                f"CALL n6k_serve_ws(?, ?, {self.args})", [session_id, json.dumps(request)]
            ).fetchone()
        except BaseException as e:
            self.error = e

    def url(self, path: str = "/") -> str:
        return f"ws://127.0.0.1:{self.port}{path}"

    def finish(self) -> tuple[Any, ...]:
        self.thread.join(TIMEOUT)
        self.listener.close()
        assert not self.thread.is_alive(), "n6k_serve_ws did not return after the peer closed"
        assert self.error is None, self.error
        assert self.row is not None
        return self.row


async def _recv(ws: Any) -> tuple[Dict[str, Any], bytes]:
    raw = await asyncio.wait_for(ws.recv(), timeout=TIMEOUT)
    assert not isinstance(raw, str), f"expected binary frame, got text: {raw!r}"
    header, body = unpack_frame(raw)
    return dict(header), bytes(body)


async def _query(ws: Any, sql: str, req_id: int = 1) -> Any:
    await ws.send(pack_frame({"t": FT_REQ, "id": req_id, "op": OP_QUERY, "sql": sql, "ns": 1}))
    parts = []
    while True:
        header, body = await _recv(ws)
        assert header.get("id") == req_id, header
        if header["t"] in (FT_RESP_SCHEMA, FT_RESP_CHUNK):
            parts.append(body)
        elif header["t"] == FT_RESP_END:
            return ipc.open_stream(io.BytesIO(b"".join(parts))).read_all()
        else:
            assert header["t"] != FT_ERR, f"server error: {header.get('exception_message')!r}"
            raise AssertionError(f"unexpected frame type {header['t']}")


async def _wait_closed(ws: Any) -> int:
    await asyncio.wait_for(ws.wait_closed(), timeout=TIMEOUT)
    return int(ws.close_code)


def test_serves_query_and_returns_on_close() -> None:
    served = WsServed(_server_con())

    async def client() -> None:
        async with websockets.connect(served.url()) as ws:
            assert (await hello(ws))["t"] == FT_HELLO_ACK
            assert (await open_session(ws, 1, "db"))["t"] == FT_OPEN_ACK
            table = await _query(ws, "SELECT id, name FROM db.users ORDER BY id")
            assert table.to_pydict() == {"id": [1, 2, 3], "name": ["Alice", "Bob", "Charlie"]}

    asyncio.run(asyncio.wait_for(client(), TIMEOUT))
    connected, requests, frames_in, bytes_in, frames_out, bytes_out, duration_ms, authenticate_ms = served.finish()
    assert connected is True
    assert requests == 1
    assert frames_in >= 2 and bytes_in > 0
    assert frames_out >= 4 and bytes_out > 0
    assert duration_ms >= 0 and authenticate_ms == 0


def test_authenticate_reject_sends_hello_err_and_close_code() -> None:
    con = _server_con()
    _register_auth(
        con, "auth_reject", lambda session_id, token, caps, request: json.dumps({"reject": "not you", "code": 4403})
    )
    served = WsServed(con, "'db', authenticate => 'auth_reject'")

    async def client() -> int:
        async with websockets.connect(served.url()) as ws:
            ack = await hello(ws)
            assert ack["t"] == FT_HELLO_ERR, ack
            assert ack["exception_type"] == "PermissionException"
            assert "not you" in ack["exception_message"]
            return await _wait_closed(ws)

    assert asyncio.run(asyncio.wait_for(client(), TIMEOUT)) == 4403
    served.finish()


def test_authenticate_bad_result_is_an_internal_error_not_a_permission_error() -> None:
    con = _server_con()
    _register_auth(con, "auth_garbage", lambda session_id, token, caps, request: "not json")
    served = WsServed(con, "'db', authenticate => 'auth_garbage'")

    async def client() -> int:
        async with websockets.connect(served.url()) as ws:
            ack = await hello(ws)
            assert ack["t"] == FT_HELLO_ERR, ack
            assert ack["exception_type"] == "InvalidInputException"
            assert ack["exception_message"] == "internal error"
            return await _wait_closed(ws)

    assert asyncio.run(asyncio.wait_for(client(), TIMEOUT)) == 1011
    served.finish()


def test_authenticate_sees_upgrade_request() -> None:
    seen: List[Dict[str, Any]] = []

    def auth(session_id: uuid.UUID, token: str, caps: List[str], request: str) -> str:
        seen.append(json.loads(request))
        return json.dumps({"catalogs": ["db"]})

    con = _server_con()
    _register_auth(con, "auth_record", auth)
    served = WsServed(con, "'db', authenticate => 'auth_record'")

    async def client() -> None:
        async with websockets.connect(served.url("/app?x=1"), additional_headers={"X-Test": "1"}) as ws:
            assert (await hello(ws))["t"] == FT_HELLO_ACK

    asyncio.run(asyncio.wait_for(client(), TIMEOUT))
    served.finish()
    assert len(seen) == 1
    assert seen[0]["uri"] == "/app?x=1"
    headers = {k.lower(): v for k, v in seen[0]["headers"].items()}
    assert headers.get("x-test") == "1", headers


def test_on_text_echo() -> None:
    con = _server_con()
    _register_auth(
        con,
        "auth_rpc",
        lambda session_id, token, caps, request: json.dumps({"catalogs": ["db"], "app_capabilities": ["jsonrpc"]}),
    )
    con.create_function(
        "echo_text", lambda session_id, text: text, [UUID, VARCHAR], VARCHAR, null_handling="special", side_effects=True
    )
    served = WsServed(con, "'db', authenticate => 'auth_rpc', on_text => 'echo_text'")

    async def client() -> None:
        async with websockets.connect(served.url()) as ws:
            await ws.send(
                pack_frame(
                    {"t": FT_HELLO, "token": "", "protocol_version": N6K_PROTOCOL_VERSION, "capabilities": ["jsonrpc"]}
                )
            )
            ack, _ = await _recv(ws)
            assert ack["t"] == FT_HELLO_ACK, ack
            assert "jsonrpc" in ack["capabilities"]
            await ws.send('{"jsonrpc":"2.0","id":1,"method":"ping"}')
            assert await asyncio.wait_for(ws.recv(), TIMEOUT) == '{"jsonrpc":"2.0","id":1,"method":"ping"}'

    asyncio.run(asyncio.wait_for(client(), TIMEOUT))
    served.finish()


def _served_with_request_log(extra: str = "") -> tuple[WsServed, List[Dict[str, Any]]]:
    con = _server_con()
    events: List[Dict[str, Any]] = []

    def on_request(session_id: Any, event: str) -> None:
        events.append(json.loads(event))

    con.create_function("log_request", on_request, [UUID, VARCHAR], VARCHAR, null_handling="special", side_effects=True)
    return WsServed(con, f"'db', on_request => 'log_request'{extra}"), events


async def _until_end(ws: Any, req_id: int) -> Dict[str, Any]:
    while True:
        header, _ = await _recv(ws)
        if header.get("id") == req_id and header["t"] in (FT_RESP_END, FT_ERR):
            return header


def test_on_request_logs_every_request() -> None:
    served, events = _served_with_request_log()

    async def client() -> None:
        async with websockets.connect(served.url()) as ws:
            assert (await hello(ws))["t"] == FT_HELLO_ACK
            assert (await open_session(ws, 1, "db"))["t"] == FT_OPEN_ACK
            await _query(ws, "SELECT id, name FROM db.users ORDER BY id", req_id=1)
            await ws.send(
                pack_frame({"t": FT_REQ, "id": 2, "op": OP_EXEC, "sql": "UPDATE db.users SET id = id", "ns": 1})
            )
            assert (await _until_end(ws, 2))["t"] == FT_RESP_END
            await ws.send(pack_frame({"t": FT_REQ, "id": 3, "op": OP_QUERY, "sql": "SELECT * FROM nope", "ns": 1}))
            assert (await _until_end(ws, 3))["t"] == FT_ERR
            await ws.send(pack_frame({"t": FT_REQ, "id": 4, "op": OP_CATALOG_LIST}))
            assert (await _until_end(ws, 4))["t"] == FT_RESP_END
            await ws.send(pack_frame({"t": FT_REQ, "id": 5, "op": OP_QUERY, "sql": "SELECT 1", "ns": 9}))
            assert (await _until_end(ws, 5))["t"] == FT_ERR

    asyncio.run(asyncio.wait_for(client(), TIMEOUT))
    served.finish()
    by_id = {e["req_id"]: e for e in events}
    assert sorted(by_id) == [1, 2, 3, 4, 5], events

    query = by_id[1]
    assert query["op"] == "QUERY" and query["catalog"] == "db" and query["ns"] == 1
    assert query["kind"] == "request" and "sql" not in query and query["target"] is None
    assert query["outcome"] == "ok" and query["ended_by"] == "self" and query["forwarded"] is False
    assert query["rows"] == 3 and query["frames"] >= 3 and query["bytes"] > 0
    assert query["queue_ms"] is not None and query["duration_ms"] >= query["queue_ms"]
    assert query["error_type"] is None and query["start_ts"] > 0

    assert by_id[2]["op"] == "EXEC" and by_id[2]["rows"] == 3 and by_id[2]["outcome"] == "ok"

    assert by_id[3]["outcome"] == "error" and by_id[3]["ended_by"] == "self"
    assert by_id[3]["error_type"] == "CatalogException" and "nope" in by_id[3]["error_msg"]

    assert by_id[4]["op"] == "CATALOG_LIST" and by_id[4]["outcome"] == "ok" and by_id[4]["ended_by"] == "inline"
    assert by_id[4]["frames"] == 2 and by_id[4]["queue_ms"] is None

    assert by_id[5]["outcome"] == "error" and by_id[5]["ended_by"] == "inline"
    assert "unknown session" in by_id[5]["error_msg"]


async def _start_parked_stream(ws: Any, req_id: int) -> None:
    """A stream of one-row frames that parks once its default credits are spent; returns after its first chunk."""
    await ws.send(
        pack_frame(
            {"t": FT_REQ, "id": req_id, "op": OP_QUERY, "sql": "SELECT * FROM range(100000)", "_batch_rows": 1, "ns": 1}
        )
    )
    header, _ = await _recv(ws)
    assert header["t"] == FT_RESP_SCHEMA, header
    header, _ = await _recv(ws)
    assert header["t"] == FT_RESP_CHUNK, header


def test_on_request_logs_client_cancel() -> None:
    served, events = _served_with_request_log()

    async def client() -> None:
        async with websockets.connect(served.url()) as ws:
            assert (await hello(ws))["t"] == FT_HELLO_ACK
            assert (await open_session(ws, 1, "db"))["t"] == FT_OPEN_ACK
            await _start_parked_stream(ws, 1)
            await ws.send(pack_frame({"t": FT_CANCEL, "id": 1, "ns": 1}))
            end = await _until_end(ws, 1)
            assert end["t"] == FT_RESP_END and end.get("cancelled") is True, end

    asyncio.run(asyncio.wait_for(client(), TIMEOUT))
    served.finish()
    assert len(events) == 1, events
    assert events[0]["outcome"] == "cancelled" and events[0]["ended_by"] == "client"
    assert events[0]["rows"] is not None and events[0]["rows"] > 0


def test_on_request_logs_idle_stream_timeout() -> None:
    served, events = _served_with_request_log(", idle_stream_timeout_ms => 200")

    async def client() -> None:
        async with websockets.connect(served.url()) as ws:
            assert (await hello(ws))["t"] == FT_HELLO_ACK
            assert (await open_session(ws, 1, "db"))["t"] == FT_OPEN_ACK
            await _start_parked_stream(ws, 1)
            assert (await _until_end(ws, 1))["t"] == FT_ERR

    asyncio.run(asyncio.wait_for(client(), TIMEOUT))
    served.finish()
    assert len(events) == 1, events
    assert events[0]["outcome"] == "error" and events[0]["ended_by"] == "idle"
    assert events[0]["error_type"] == "IOException" and events[0]["parked_ms"] > 0


def test_on_request_that_raises_does_not_break_serving() -> None:
    con = _server_con()
    calls: List[str] = []

    def on_request(session_id: Any, event: str) -> None:
        calls.append(event)
        raise RuntimeError("logger is down")

    con.create_function("bad_log", on_request, [UUID, VARCHAR], VARCHAR, null_handling="special", side_effects=True)
    served = WsServed(con, "'db', on_request => 'bad_log'")

    async def client() -> None:
        async with websockets.connect(served.url()) as ws:
            assert (await hello(ws))["t"] == FT_HELLO_ACK
            assert (await open_session(ws, 1, "db"))["t"] == FT_OPEN_ACK
            for req_id in (1, 2):
                table = await _query(ws, "SELECT id FROM db.users ORDER BY id", req_id=req_id)
                assert table.to_pydict() == {"id": [1, 2, 3]}

    asyncio.run(asyncio.wait_for(client(), TIMEOUT))
    served.finish()
    assert len(calls) == 2


def test_serve_close_ends_connection_with_code() -> None:
    session_ids: List[uuid.UUID] = []

    def auth(session_id: uuid.UUID, token: str, caps: List[str], request: str) -> str:
        session_ids.append(session_id)
        return json.dumps({"catalogs": ["db"]})

    con = _server_con()
    _register_auth(con, "auth_fd", auth)
    served = WsServed(con, "'db', authenticate => 'auth_fd'")

    async def client() -> int:
        async with websockets.connect(served.url()) as ws:
            assert (await hello(ws))["t"] == FT_HELLO_ACK
            con.cursor().execute("CALL n6k_serve_close(?, 4000, 'bye')", [session_ids[0]])
            return await _wait_closed(ws)

    assert asyncio.run(asyncio.wait_for(client(), TIMEOUT)) == 4000
    served.finish()


def _free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = int(s.getsockname()[1])
    s.close()
    return port


def _port_open(port: int) -> bool:
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=0.5):
            return True
    except OSError:
        return False


def test_serve_http_add_catalog_after_authenticate() -> None:
    session_ids: List[uuid.UUID] = []

    def auth(session_id: uuid.UUID, token: str, caps: List[str], request: str) -> str:
        session_ids.append(session_id)
        return json.dumps({"catalogs": []})

    con = _server_con()
    _register_auth(con, "auth_http", auth)
    port = _free_port()
    errors: List[BaseException] = []

    def serve() -> None:
        try:
            con.execute(f"CALL n6k_serve_http('127.0.0.1', {port}, authenticate => 'auth_http')").fetchall()
        except BaseException as e:
            errors.append(e)

    t = threading.Thread(target=serve, daemon=True)
    t.start()
    try:
        deadline = time.time() + TIMEOUT
        while not _port_open(port):
            assert t.is_alive(), errors
            assert time.time() < deadline, "n6k_serve_http never started listening"
            time.sleep(0.05)

        async def client() -> None:
            async with websockets.connect(f"ws://127.0.0.1:{port}/") as ws:
                assert (await hello(ws))["t"] == FT_HELLO_ACK
                con.cursor().execute("CALL n6k_serve_add_catalog(?, 'db')", [session_ids[0]])
                pushed, _ = await _recv(ws)
                assert pushed["t"] == FT_PUSH and list(pushed["catalogs"]) == ["db"], pushed
                opened = await open_session(ws, 1, "db")
                assert opened["t"] == FT_OPEN_ACK, opened

        asyncio.run(asyncio.wait_for(client(), TIMEOUT))
    finally:
        con.interrupt()
        t.join(TIMEOUT)
    assert not t.is_alive(), "n6k_serve_http did not end on interrupt"
