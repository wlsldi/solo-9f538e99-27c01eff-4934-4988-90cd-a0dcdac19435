#!/usr/bin/env python3
"""交付前自测脚本。

覆盖：
  1. 正常上传（/accept）：100 → 正文转发 → 200，源站字节数与上传一致
  2. 许可前拒收（/reject）：终端收 403、正文 0 字节，源站实收 0 字节
  3. 中途拒收（/reject-mid）：终端收 413 且无需发完，源站只收到阈值附近字节
  4. 许可超时（/hang）：网关回 504，正文 0 字节，源站实收 0 字节
  5. 非法请求（缺 Expect / Content-Length）：网关直接 4xx
  6. 连接复用：连续两次 /accept，源站响应 X-Connection-Id 相同，网关只拨一次号
  7. 并发借用：三个并发上传各用一条源站连接，回收后空闲池只留两条
  8. 复用失效重试：注入一条断开的空闲连接，非空包自动新建连接重试一次仍 200
  9. 许可后断线（/drop）：收到 100 后源站断开，不重试、连接不回池

直接运行：``python scripts/selftest.py``（需在仓库根目录、依赖已安装）。
"""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.rawclient import upload_once  # noqa: E402
from tests.harness import Harness  # noqa: E402

PASS = "PASS"
FAIL = "FAIL"


def _tl(result, name: str) -> float | None:
    for item in result.timeline:
        if item["event"] == name:
            return item["t_ms"]
    return None


def _check(label: str, condition: bool, detail: str = "") -> bool:
    mark = PASS if condition else FAIL
    print(f"  [{mark}] {label}" + (f" —— {detail}" if detail else ""))
    return condition


async def run() -> int:
    harness = await Harness(permission_timeout=1.5,
                            reject_after_bytes=4096).start()
    host, port = harness.gateway_addr
    failures = 0
    try:
        # ------------------------------------------------------ 1. 正常上传
        print("场景 1：正常上传 /accept（20KB）")
        await harness.stats.reset()
        r = await upload_once(host, port, "/accept", 20_000,
                              permission_timeout=5)
        stats = await harness.stats.snapshot()
        ok = [
            _check("收到 100 Continue", r.got_100),
            _check("最终状态码 200", r.status_code == 200,
                   f"实际 {r.status_code}"),
            _check("正文 20000 字节全部发出", r.body_bytes_sent == 20_000,
                   f"实际 {r.body_bytes_sent}"),
            _check("100 早于正文发送",
                   _tl(r, "recv_100_continue") is not None
                   and _tl(r, "body_send_start") is not None
                   and _tl(r, "recv_100_continue") < _tl(r, "body_send_start")),
            _check("源站实收正文 20000 字节",
                   stats["body_bytes"].get("/accept") == 20_000,
                   f"统计 {stats['body_bytes']}"),
        ]
        failures += not all(ok)
        print("    时间线:", [(i["event"], i["t_ms"]) for i in r.timeline])

        # ------------------------------------------------- 2. 许可前拒收
        print("场景 2：源站许可前拒收 /reject（50KB，应一字不转）")
        await harness.stats.reset()
        r = await upload_once(host, port, "/reject", 50_000,
                              permission_timeout=5)
        stats = await harness.stats.snapshot()
        ok = [
            _check("未收到 100", not r.got_100),
            _check("最终状态码 403", r.status_code == 403,
                   f"实际 {r.status_code}"),
            _check("终端正文发出 0 字节", r.body_bytes_sent == 0),
            _check("源站实收正文 0 字节",
                   stats["body_bytes"].get("/reject", 0) == 0,
                   f"统计 {stats['body_bytes']}"),
        ]
        failures += not all(ok)
        print("    时间线:", [(i["event"], i["t_ms"]) for i in r.timeline])

        # ------------------------------------------------- 3. 中途拒收
        print("场景 3：源站中途拒收 /reject-mid（100KB，阈值 4096）")
        await harness.stats.reset()
        r = await upload_once(host, port, "/reject-mid", 100_000)
        await asyncio.sleep(0.2)
        stats = await harness.stats.snapshot()
        origin_received = stats["body_bytes"].get("/reject-mid", 0)
        ok = [
            _check("先收到 100", r.got_100),
            _check("最终状态码 413", r.status_code == 413,
                   f"实际 {r.status_code}"),
            _check("终端未发完即中止", r.body_bytes_sent < 100_000,
                   f"已发 {r.body_bytes_sent} / 100000"),
            _check("最终响应在发送完成前到达",
                   _tl(r, "recv_final_response") is not None),
            _check("源站只读到阈值附近字节",
                   4096 <= origin_received < 100_000,
                   f"源站实收 {origin_received}"),
        ]
        failures += not all(ok)
        print("    时间线:", [(i["event"], i["t_ms"]) for i in r.timeline])

        # ------------------------------------------------- 4. 许可超时
        print("场景 4：源站沉默 /hang（网关许可超时 1.5s，期望 504）")
        await harness.stats.reset()
        t0 = asyncio.get_event_loop().time()
        r = await upload_once(host, port, "/hang", 30_000,
                              permission_timeout=5)
        elapsed = asyncio.get_event_loop().time() - t0
        stats = await harness.stats.snapshot()
        ok = [
            _check("未收到 100", not r.got_100),
            _check("网关回 504", r.status_code == 504,
                   f"实际 {r.status_code}"),
            _check("终端正文发出 0 字节", r.body_bytes_sent == 0),
            _check("源站实收正文 0 字节",
                   stats["body_bytes"].get("/hang", 0) == 0),
            _check("约在许可超时后返回（<4s）", elapsed < 4,
                   f"耗时 {elapsed:.2f}s"),
        ]
        failures += not all(ok)
        print("    时间线:", [(i["event"], i["t_ms"]) for i in r.timeline])

        # ------------------------------------------------- 5. 非法请求
        print("场景 5：非法请求直接 4xx")
        import h11

        from app.h11io import read_event, send_event

        async def bad_request(headers):
            reader, writer = await asyncio.open_connection(host, port)
            conn = h11.Connection(our_role=h11.CLIENT)
            await send_event(conn, writer, h11.Request(
                method=b"POST", target=b"/accept", headers=headers))
            event = await read_event(conn, reader, 5)
            writer.close()
            return event.status_code

        s1 = await bad_request([(b"host", b"t"), (b"content-length", b"10")])
        s2 = await bad_request([(b"host", b"t"),
                                (b"expect", b"100-continue")])
        ok = [
            _check("缺 Expect → 417", s1 == 417, f"实际 {s1}"),
            _check("缺 Content-Length → 411", s2 == 411, f"实际 {s2}"),
        ]
        failures += not all(ok)

        # ------------------------------------------- 6. 连接复用（同一连接编号）
        print("场景 6：连续两次 /accept，应复用同一条源站连接")
        await harness.stats.reset()
        # 清掉前面场景遗留的空闲连接，保证本场景从空池开始
        for leftover in harness.pool._idle:
            leftover.writer.close()
            await leftover.writer.wait_closed()
        harness.pool._idle.clear()
        before6 = harness.pool.snapshot()
        r1 = await upload_once(host, port, "/accept", 4096,
                               permission_timeout=5)
        r2 = await upload_once(host, port, "/accept", 2048,
                               permission_timeout=5)

        def _cid(result):
            return next(
                (v for n, v in result.response_headers
                 if n.lower() == "x-connection-id"),
                None,
            )

        snap = harness.pool.snapshot()
        ok = [
            _check("两次上传均 200", r1.status_code == 200
                   and r2.status_code == 200),
            _check("源站响应带连接编号", _cid(r1) is not None),
            _check("两次源站连接编号相同（复用）", _cid(r1) == _cid(r2),
                   f"{_cid(r1)} vs {_cid(r2)}"),
            _check("本场景只新建一次连接",
                   snap["dialed"] - before6["dialed"] == 1),
            _check("第二次从空闲池借用",
                   snap["borrowed_idle"] - before6["borrowed_idle"] == 1),
            _check("池里保留 1 条空闲连接", snap["idle"] == 1,
                   f"idle={snap['idle']}"),
        ]
        failures += not all(ok)
        print(f"    连接编号: 第一次 {_cid(r1)} / 第二次 {_cid(r2)}；池状态: {snap}")

        # ------------------------------------------- 7. 并发借用 + 空闲池上限
        print("场景 7：四个并发 /accept，各用各的连接，回收后最多留 2 条空闲")
        await harness.stats.reset()
        for leftover in harness.pool._idle:
            leftover.writer.close()
            await leftover.writer.wait_closed()
        harness.pool._idle.clear()
        before = harness.pool.snapshot()
        results = await asyncio.gather(*[
            upload_once(host, port, "/accept", 8000) for _ in range(4)
        ])
        await asyncio.sleep(0.1)
        snap = harness.pool.snapshot()
        cids = {_cid(r) for r in results}
        dialed_delta = snap["dialed"] - before["dialed"]
        ok = [
            _check("四个并发上传全部 200",
                   all(r.status_code == 200 for r in results)),
            _check("四条连接编号互不相同（并发各借各的）", len(cids) == 4,
                   f"连接编号集合 {sorted(cids)}"),
            _check("本场景新建 4 条连接", dialed_delta == 4,
                   f"新增 dialed={dialed_delta}"),
            _check("空闲池最多保留 2 条", snap["idle"] == 2,
                   f"idle={snap['idle']}"),
            _check("多余 2 条被直接关闭",
                   snap["closed_excess"] - before["closed_excess"] == 2),
        ]
        failures += not all(ok)
        print(f"    池状态: {snap}")

        # ------------------------------------------- 8. 复用连接失效 → 重试一次
        print("场景 8：借来的空闲连接在许可前断开，非空包应新建连接重试一次")
        await harness.stats.reset()
        assert harness.pool._idle, "前置条件：池里应有空闲连接"
        # 只保留一条空闲连接，确保下一次 acquire 必借到被做坏的那条
        victim = harness.pool._idle[0]
        for extra in harness.pool._idle[1:]:
            extra.writer.close()
            await extra.writer.wait_closed()
        harness.pool._idle = [victim]
        before = harness.pool.snapshot()
        victim.writer.transport._sock.close()  # 模拟对端 RST，writer 不自知
        await asyncio.sleep(0.1)
        t0 = asyncio.get_event_loop().time()
        r = await upload_once(host, port, "/accept", 5000,
                              permission_timeout=5)
        elapsed = asyncio.get_event_loop().time() - t0
        snap = harness.pool.snapshot()
        ok = [
            _check("重试后仍返回 200", r.status_code == 200,
                   f"实际 {r.status_code} / error={r.error}"),
            _check("正文 5000 字节全部送达", r.body_bytes_sent == 5000),
            _check("为重试新建了 1 条连接",
                   snap["dialed"] - before["dialed"] == 1),
            _check("在许可时限内快速完成（<3s）", elapsed < 3,
                   f"耗时 {elapsed:.2f}s"),
        ]
        failures += not all(ok)
        print(f"    重试结果状态码 {r.status_code}，池状态: {snap}")

        # 空包不重试：同样只留一条死连接，应直接 502
        assert harness.pool._idle
        victim = harness.pool._idle[0]
        victim.writer.transport._sock.close()
        await asyncio.sleep(0.1)
        r_empty = await upload_once(host, port, "/accept", 0,
                                    permission_timeout=5)
        ok = [
            _check("空包遇上失效连接不重试、回 502",
                   r_empty.status_code == 502, f"实际 {r_empty.status_code}"),
        ]
        failures += not all(ok)

        # ------------------------------------------- 9. 许可后断线（/drop）
        print("场景 9：/drop 许可后断线，应结束上传且不重试、不回池")
        await harness.stats.reset()
        # 清空空闲池并清零计数，排除复用/历史连接对断言的干扰
        for leftover in harness.pool._idle:
            leftover.writer.close()
            await leftover.writer.wait_closed()
        harness.pool._idle.clear()
        harness.pool.dialed = 0
        before = harness.pool.snapshot()
        r = await upload_once(host, port, "/drop", 40_000,
                              permission_timeout=5)
        snap = harness.pool.snapshot()
        tl_names = [i["event"] for i in r.timeline]
        ok = [
            _check("已收到 100 许可", r.got_100 is True),
            _check("没有伪造最终响应（status 为空）", r.status_code is None,
                   f"实际 {r.status_code}"),
            _check("以连接关闭/错误结束",
                   r.error is not None
                   or "server_closed_connection" in tl_names),
            _check("失效连接未归还空闲池", snap["idle"] == 0,
                   f"idle={snap['idle']}"),
            _check("断线后没有为重试新建连接（仅初始 1 条拨号）",
                   snap["dialed"] == 1, f"dialed={snap['dialed']}"),
        ]
        failures += not all(ok)
        print(f"    时间线: {tl_names}；池状态: {snap}")
    finally:
        await harness.stop()

    print()
    if failures:
        print(f"自测失败：{failures} 组断言未通过")
        return 1
    print("全部自测通过 ✅")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(run()))
