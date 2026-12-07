"""A remote join streamed into a local GROUP BY under a scalar-subquery cross product.

With the join in a CTE the aggregate stays local, so the server streams every joined
row back while the client plans a cross product with the scalar subquery. Past ~20k
rows the query never finishes: the client waits for frames and the server's reactor
waits for the client. Without the CTE the aggregate runs remotely and it completes.

Both sides run in subprocesses so a hang is a timeout, not a stuck test run.

Run:
    uv run pytest integration_tests/test_cte_cross_product_stream.py -v
"""

import os
import socket
import subprocess
import sys
import time
from collections.abc import Iterator

import pytest

from _paths import EXT_PATH, REPO_ROOT

SERVER_EXT = os.path.join(REPO_ROOT, "build", "release", "extension", "n6k_server", "n6k_server.duckdb_extension")

pytestmark = [
    pytest.mark.skipif(not os.path.exists(SERVER_EXT), reason=f"Extension not built: {SERVER_EXT}"),
    pytest.mark.skipif(not os.path.exists(EXT_PATH), reason=f"Extension not built: {EXT_PATH}"),
]

ROWS = 100_000
QUERY_TIMEOUT_S = 20

_SERVE = """
import sys, duckdb
server_ext, port, rows = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
con = duckdb.connect(config={"allow_unsigned_extensions": "true"})
con.load_extension(server_ext)
con.execute("ATTACH ':memory:' AS b")
con.execute(f"CREATE TABLE b.t AS SELECT i AS k, i % 10 AS g FROM range({rows}) r(i)")
con.execute("CREATE TABLE b.one AS SELECT 1 AS x, 42 AS v")
con.execute(f"CALL n6k_serve_http('127.0.0.1', {port}, 'b')")
"""

_QUERY = """
import sys, duckdb
client_ext, port, sql = sys.argv[1], int(sys.argv[2]), sys.argv[3]
con = duckdb.connect(config={"allow_unsigned_extensions": "true"})
con.load_extension("httpfs")
con.load_extension(client_ext)
con.execute(f"ATTACH 'n6k://127.0.0.1:{port}' AS r (TYPE n6k, CATALOG 'b')")
print(sorted(con.execute(sql).fetchall()))
"""

EXPECTED = str([(g, ROWS // 10, 42) for g in range(10)])


@pytest.fixture(scope="module")
def port() -> Iterator[int]:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        p = s.getsockname()[1]
    server = subprocess.Popen(
        [sys.executable, "-c", _SERVE, SERVER_EXT, str(p), str(ROWS)],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    deadline = time.time() + 30
    while True:
        try:
            socket.create_connection(("127.0.0.1", p), timeout=0.5).close()
            break
        except OSError:
            assert server.poll() is None, "the server exited before it listened"
            assert time.time() < deadline, "the server never listened"
            time.sleep(0.05)
    yield p
    server.kill()
    server.wait()


def _run(port: int, sql: str) -> str:
    try:
        out = subprocess.run(
            [sys.executable, "-c", _QUERY, EXT_PATH, str(port), sql],
            capture_output=True,
            text=True,
            timeout=QUERY_TIMEOUT_S,
        )
    except subprocess.TimeoutExpired:
        pytest.fail(f"query did not finish in {QUERY_TIMEOUT_S}s:\n{sql}")
    assert out.returncode == 0, out.stderr
    return out.stdout.strip()


def test_join_in_cte_with_constant_scalar_subquery(port: int) -> None:
    sql = """
        WITH o AS (SELECT x.g FROM r.t x JOIN r.t y ON x.k = y.k)
        SELECT g, count(*), (SELECT 1) * 42 FROM o GROUP BY g
    """
    assert _run(port, sql) == EXPECTED


def test_join_in_cte_with_remote_scalar_subquery(port: int) -> None:
    sql = """
        WITH o AS (SELECT x.g FROM r.t x JOIN r.t y ON x.k = y.k)
        SELECT g, count(*), (SELECT v FROM r.one WHERE x = 1) FROM o GROUP BY g
    """
    assert _run(port, sql) == EXPECTED


def test_join_without_cte_with_constant_scalar_subquery(port: int) -> None:
    sql = """
        SELECT x.g, count(*), (SELECT 1) * 42 FROM r.t x JOIN r.t y ON x.k = y.k GROUP BY x.g
    """
    assert _run(port, sql) == EXPECTED
