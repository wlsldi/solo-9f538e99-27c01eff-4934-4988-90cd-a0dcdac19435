"""网关到源站的 HTTP/1.1 连接池。

约定（对应需求）：

* 终端每次上传都优先从池里借一条**空闲的、协议状态可复用**的源站连接，
  池空时直接新建一条（“池空时直接新拨”），不排队等待；
* 并发上传各借各的连接，同一条空闲连接同一时刻只会被一个请求持有；
* 池里最多保留 ``max_idle`` 条空闲连接（默认 2 条），多还的连接直接关闭；
* 只有“上游请求与响应都完整结束、且源站允许保持连接”的连接才能归还，
  其余一律关闭丢弃；
* 借出的连接在许可阶段（收到源站 100 或最终响应之前）被对端断开时，
  调用方可在原有许可时限内新建连接重试一次；池本身只负责借还与关闭。
"""

from __future__ import annotations

import asyncio
import contextlib
import itertools
import logging
from dataclasses import dataclass

import h11

log = logging.getLogger("gateway.pool")


@dataclass
class OriginConn:
    """一条网关↔源站连接及其 h11 客户端状态机。"""

    conn: h11.Connection
    reader: asyncio.StreamReader
    writer: asyncio.StreamWriter
    seq: int
    borrowed: bool = False
    from_pool: bool = False

    @property
    def closed(self) -> bool:
        return self.writer.is_closing()

    async def aclose(self) -> None:
        with contextlib.suppress(Exception):
            self.writer.close()
            await self.writer.wait_closed()


class OriginPool:
    def __init__(self, settings, *, max_idle: int | None = None):
        self._settings = settings
        # 最多保留两条空闲连接；允许通过配置覆盖
        self.max_idle = settings.pool_max_idle if max_idle is None else max_idle
        self._idle: list[OriginConn] = []
        self._lock = asyncio.Lock()
        self._seq = itertools.count(1)
        # 观测计数（便于自测/演示核对复用情况）
        self.dialed = 0          # 累计新建（拨号）连接数
        self.borrowed_idle = 0   # 累计从空闲池借出的次数
        self.returned_idle = 0   # 累计归还入池的次数
        self.closed_excess = 0   # 因池满被直接关闭的连接数

    # ------------------------------------------------------------- 拨号/借用
    async def _dial(self) -> OriginConn:
        """新建一条到源站的连接（池空或重试时使用）。"""
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(
                    self._settings.origin_host, self._settings.origin_port
                ),
                timeout=self._settings.idle_timeout,
            )
        except (OSError, asyncio.TimeoutError) as exc:
            raise OSError(f"无法连接源站: {exc}") from exc
        conn = h11.Connection(our_role=h11.CLIENT)
        item = OriginConn(conn=conn, reader=reader, writer=writer,
                          seq=next(self._seq))
        self.dialed += 1
        log.info("新建源站连接 #%d（%s:%s）", item.seq,
                 self._settings.origin_host, self._settings.origin_port)
        return item

    async def acquire(self) -> OriginConn:
        """借一条连接：优先复用空闲连接，池空/空闲连接不可用时直接新拨。

        返回的 :class:`OriginConn` 的 ``from_pool`` 标记它是否来自空闲池
        （网关据此判断断线是否属于“借来的连接失效、可重试一次”的情形）。
        """
        async with self._lock:
            while self._idle:
                item = self._idle.pop()
                if item.closed:
                    # 对端已半关闭但事件循环还没来得及处理，丢弃后继续找
                    log.info("空闲连接 #%d 已关闭，丢弃", item.seq)
                    continue
                item.borrowed = True
                item.from_pool = True
                self.borrowed_idle += 1
                log.info("复用空闲源站连接 #%d", item.seq)
                return item
        item = await self._dial()
        item.from_pool = False
        return item

    # ------------------------------------------------------------- 归还/丢弃
    async def release(self, item: OriginConn, *, reusable: bool) -> None:
        """归还连接。

        ``reusable`` 为 True 表示请求/响应均完整结束、h11 状态机已通过
        ``start_next_cycle`` 重置且源站允许 keep-alive；否则直接关闭。
        """
        item.borrowed = False
        if not reusable:
            log.info("源站连接 #%d 不可复用，关闭丢弃", item.seq)
            await item.aclose()
            return
        async with self._lock:
            if item.closed:
                log.info("源站连接 #%d 归还时已关闭，丢弃", item.seq)
                await item.aclose()
                return
            if len(self._idle) >= self.max_idle:
                self.closed_excess += 1
                log.info("空闲池已满（%d 条），关闭多余连接 #%d",
                         self.max_idle, item.seq)
                await item.aclose()
                return
            self._idle.append(item)
            self.returned_idle += 1
            log.info("源站连接 #%d 归还空闲池（当前空闲 %d 条）",
                     item.seq, len(self._idle))

    async def aclose(self) -> None:
        """关闭池内全部空闲连接（服务关停时调用）。"""
        async with self._lock:
            idle, self._idle = self._idle, []
        for item in idle:
            await item.aclose()

    def snapshot(self) -> dict:
        """返回当前池状态（观测/自测用）。"""
        return {
            "idle": len(self._idle),
            "max_idle": self.max_idle,
            "dialed": self.dialed,
            "borrowed_idle": self.borrowed_idle,
            "returned_idle": self.returned_idle,
            "closed_excess": self.closed_excess,
            "idle_seqs": [item.seq for item in self._idle],
        }
