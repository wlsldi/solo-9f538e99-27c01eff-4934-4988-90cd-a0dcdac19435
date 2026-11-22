"""连接池与连接复用相关的端到端测试。

覆盖需求：

* 连续上传复用同一条到源站的 HTTP/1.1 连接（响应头 ``X-Connection-Id`` 相同）；
* 空闲池最多保留两条连接，多还的连接直接关闭；
* 并发上传各借各的连接（池空直接新拨，互不排队）；
* 借来的空闲连接在许可前断开：非空包在原有许可时限内新建连接重试一次；
* 许可后断线（/drop）：不重试、不伪造响应，本次上传以连接异常结束；
* 空包不享受断线重试；许可时限耗尽仍回 504。
"""

from __future__ import annotations

import asyncio
import contextlib
import sys
from pathlib import Path

import h11
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.rawclient import upload_once  # noqa: E402
from tests.harness import Harness  # noqa: E402


@pytest.fixture
def harness():
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    h = loop.run_until_complete(
        Harness(permission_timeout=2.0, reject_after_bytes=4096).start()
    )
    yield h
    loop.run_until_complete(h.stop())
    loop.close()
    asyncio.set_event_loop(None)


def _conn_id(result) -> str | None:
    for name, value in result.response_headers:
        if name.lower() == "x-connection-id":
            return value
    return None


def _run(coro):
    return asyncio.get_event_loop().run_until_complete(coro)


# ------------------------------------------------- 连续上传复用同一条源站连接
def test_sequential_uploads_reuse_origin_connection(harness):
    host, port = harness.gateway_addr

    async def scenario():
        await harness.stats.reset()
        r1 = await upload_once(host, port, "/accept", 1234)
        r2 = await upload_once(host, port, "/accept", 4321)
        return r1, r2, harness.pool.snapshot()

    r1, r2, snap = _run(scenario())

    assert r1.status_code == r2.status_code == 200
    cid1, cid2 = _conn_id(r1), _conn_id(r2)
    assert cid1 is not None and cid1 == cid2, (cid1, cid2)
    # 网关侧只拨过一次号，第二次是从空闲池借的；结束后池里仍保留一条空闲连接
    assert snap["dialed"] == 1
    assert snap["borrowed_idle"] == 1
    assert snap["idle"] == 1


# -------------------------------------------------------- 空闲池上限为两条
def test_pool_keeps_at_most_two_idle_connections(harness):
    host, port = harness.gateway_addr

    async def scenario():
        # 四个并发上传：池空 → 拨四条；回收时只留两条空闲
        results = await asyncio.gather(*[
            upload_once(host, port, "/accept", 1000) for _ in range(4)
        ])
        await asyncio.sleep(0.1)
        return results, harness.pool.snapshot()

    results, snap = _run(scenario())

    assert all(r.status_code == 200 for r in results)
    assert snap["dialed"] == 4
    assert snap["idle"] == 2
    assert snap["closed_excess"] == 2
    # 再连续两次上传都应命中空闲池，不再新拨号
    before = snap["dialed"]

    async def scenario2():
        r3 = await upload_once(host, port, "/accept", 10)
        r4 = await upload_once(host, port, "/accept", 10)
        return r3, r4, harness.pool.snapshot()

    r3, r4, snap2 = _run(scenario2())
    assert r3.status_code == r4.status_code == 200
    assert snap2["dialed"] == before
    assert snap2["borrowed_idle"] >= 2


# ----------------------------------------------------- 并发上传各用各的连接
def test_concurrent_uploads_use_distinct_connections(harness):
    host, port = harness.gateway_addr

    async def scenario():
        results = await asyncio.gather(*[
            upload_once(host, port, "/accept", 5000) for _ in range(3)
        ])
        return results, harness.pool.snapshot()

    results, snap = _run(scenario())
    conn_ids = {_conn_id(r) for r in results}

    assert all(r.status_code == 200 for r in results)
    # 三条并发连接对应源站三个不同的连接编号
    assert len(conn_ids) == 3
    assert snap["dialed"] == 3


# ------------------------------------------- 许可前空闲连接失效 → 自动重试一次
def test_stale_idle_connection_retried_once_within_timeout(harness):
    host, port = harness.gateway_addr

    async def scenario():
        first = await upload_once(host, port, "/accept", 100)
        assert first.status_code == 200
        first_cid = _conn_id(first)
        # 模拟空闲期连接被断开：直接关掉池里那条连接的 socket
        stale = harness.pool._idle[0]
        stale.writer.close()
        await stale.writer.wait_closed()
        second = await upload_once(host, port, "/accept", 200)
        return first_cid, second, harness.pool.snapshot()

    first_cid, second, snap = _run(scenario())

    assert second.status_code == 200
    assert second.error is None
    # 重试新建了一条源站连接，源站连接编号与失效的那条不同
    assert _conn_id(second) != first_cid
    assert snap["dialed"] == 2
    # 重试只发生一次：新连接成功后被正常归还
    assert snap["idle"] == 1


# --------------------------------------------- 重试仍占用原有许可时限（504）
def test_retry_respects_original_permission_budget(harness):
    host, port = harness.gateway_addr
    # 起一个接受连接后保持沉默的“黑洞口”源站：借到它必然等许可超时
    async def silent_handler(reader, writer):
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            pass
        finally:
            with contextlib.suppress(Exception):
                writer.close()
                await writer.wait_closed()

    async def scenario():
        server = await asyncio.start_server(silent_handler, "127.0.0.1", 0)
        silent_port = server.sockets[0].getsockname()[1]

        # 手工构造一条连向黑洞口的“空闲连接”注入网关池
        reader, writer = await asyncio.open_connection("127.0.0.1", silent_port)
        from app.pool import OriginConn
        fake = OriginConn(conn=h11.Connection(our_role=h11.CLIENT),
                          reader=reader, writer=writer, seq=999)
        harness.pool._idle.append(fake)

        t0 = asyncio.get_event_loop().time()
        result = await upload_once(host, port, "/accept", 100,
                                   permission_timeout=5)
        elapsed = asyncio.get_event_loop().time() - t0
        server.close()
        await server.wait_closed()
        writer.close()
        return result, elapsed

    result, elapsed = _run(scenario())
    # 黑洞口不会断开、只沉默：第一次尝试就吃满许可超时，回 504，不重试
    assert result.status_code == 504
    assert result.body_bytes_sent == 0
    assert elapsed < 4.0


# ------------------------------------------- 空包遇上失效连接：不重试，502
def test_empty_body_does_not_retry_dead_connection(harness):
    host, port = harness.gateway_addr

    async def scenario():
        # 先正常上传一次，让网关池里持有一条到源站的空闲连接
        first = await upload_once(host, port, "/accept", 100)
        assert first.status_code == 200
        pooled = harness.pool._idle[0]
        # 模拟对端（源站/中间设备）单方面 RST：只关传输的底层 socket，
        # 不经过 writer.close()，因此网关 acquire 预检的 is_closing() 仍为假
        pooled.writer.transport._sock.close()
        await asyncio.sleep(0.1)
        # Content-Length: 0 的空包：按需求不享受断线重试，直接 502
        result = await upload_once(host, port, "/accept", 0,
                                   permission_timeout=5)
        return result

    result = _run(scenario())
    assert result.status_code == 502
    assert result.got_100 is False


# ------------------------------------------------- 许可后断线：不重试，结束
def test_drop_after_permission_ends_upload_without_retry(harness):
    host, port = harness.gateway_addr

    async def scenario():
        t0 = asyncio.get_event_loop().time()
        result = await upload_once(host, port, "/drop", 50_000,
                                   permission_timeout=5)
        elapsed = asyncio.get_event_loop().time() - t0
        return result, elapsed, harness.pool.snapshot()

    result, elapsed, snap = _run(scenario())
    # 已收到 100；随后源站断开，网关不伪造最终响应、不重试
    assert result.got_100 is True
    assert result.status_code is None
    assert result.error is not None or "server_closed_connection" in [
        i["event"] for i in result.timeline
    ]
    # 失效连接不会回到池里
    assert snap["idle"] == 0
    assert elapsed < 5


# ------------------------------------- 许可前拒收的连接不会被归还复用
def test_rejected_connection_is_not_pooled(harness):
    host, port = harness.gateway_addr

    async def scenario():
        r = await upload_once(host, port, "/reject", 1000)
        return r, harness.pool.snapshot()

    result, snap = _run(scenario())
    assert result.status_code == 403
    assert snap["returned_idle"] == 0
    assert snap["idle"] == 0
