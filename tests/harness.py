"""自测/测试共用的进程内服务脚手架：在随机端口上启动源站与网关。"""

from __future__ import annotations

import asyncio

from app import gateway, origin
from app.config import Settings
from app.origin import OriginStats
from app.pool import OriginPool


class Harness:
    def __init__(self, *, permission_timeout: float = 2.0,
                 reject_after_bytes: int = 4096,
                 pool_max_idle: int = 2):
        self.settings = Settings(
            gateway_host="127.0.0.1",
            gateway_port=0,
            origin_host="127.0.0.1",
            origin_port=0,
            permission_timeout=permission_timeout,
            idle_timeout=10.0,
            reject_after_bytes=reject_after_bytes,
            pool_max_idle=pool_max_idle,
        )
        self.stats = OriginStats()
        self.pool = OriginPool(self.settings)
        self._origin_server: asyncio.AbstractServer | None = None
        self._gateway_server: asyncio.AbstractServer | None = None
        self._origin_tasks: set[asyncio.Task] = set()

    async def start(self) -> "Harness":
        s = self.settings

        def _spawn_origin(reader, writer):
            task = asyncio.create_task(
                origin._handle_connection(reader, writer, s, self.stats)
            )
            self._origin_tasks.add(task)
            task.add_done_callback(self._origin_tasks.discard)

        self._origin_server = await asyncio.start_server(
            _spawn_origin, host="127.0.0.1", port=0,
        )
        s.origin_port = self._origin_server.sockets[0].getsockname()[1]
        self._gateway_server = await asyncio.start_server(
            lambda r, w: gateway.handle_terminal(r, w, s, self.pool),
            host="127.0.0.1", port=0,
        )
        s.gateway_port = self._gateway_server.sockets[0].getsockname()[1]
        return self

    async def stop(self) -> None:
        for server in (self._gateway_server, self._origin_server):
            if server is not None:
                server.close()
                await server.wait_closed()
        for task in self._origin_tasks:
            task.cancel()
        if self._origin_tasks:
            await asyncio.gather(*self._origin_tasks, return_exceptions=True)
        await self.pool.aclose()

    @property
    def gateway_addr(self) -> tuple[str, int]:
        return "127.0.0.1", self.settings.gateway_port
