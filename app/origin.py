"""本地样例源站（h11 + asyncio）。

提供的路径：

* ``POST /accept``      —— 正常放行：先回 100，读完整个 body 再回 200
* ``POST /reject``      —— 看了请求头直接拒收（回 403），**不发 100、不读 body**
* ``POST /reject-mid``  —— 先回 100，读够 ``REJECT_AFTER_BYTES`` 字节后中途回 413，
                           不再读取剩余正文
* ``POST /drop``        —— 先回 100，随后**直接断开 TCP**，用于模拟许可后断线
* ``POST /hang``        —— 收到请求头后保持沉默，用来制造许可超时（网关回 504）
* ``GET  /stats``       —— 返回各路径累计实收的正文字节数
* ``POST /stats/reset`` —— 清零计数器

连接策略：

* 每条 TCP 连接可以连续处理多个请求（HTTP/1.1 keep-alive），
  成功响应带 ``X-Connection-Id`` 头，连续两次上传即可核对网关是否复用了同一条连接；
* 客户端显式带 ``Connection: close``、或源站判定需要断开（如 ``/hang``、
  中途拒收后请求体未读完）时，响应带 ``Connection: close`` 并在发完后关闭连接。
"""

from __future__ import annotations

import asyncio
import contextlib
import itertools
import json
import logging
from dataclasses import dataclass, field

import h11

from .config import Settings
from .h11io import (
    PausedError,
    read_event,
    send_event,
)

log = logging.getLogger("origin")

_CONN_SEQ = itertools.count(1)


@dataclass
class OriginStats:
    """线程/任务安全的源站计数器。"""

    requests: dict[str, int] = field(default_factory=dict)
    body_bytes: dict[str, int] = field(default_factory=dict)
    _lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    async def record(self, path: str, nbytes: int) -> None:
        async with self._lock:
            self.requests[path] = self.requests.get(path, 0) + 1
            self.body_bytes[path] = self.body_bytes.get(path, 0) + nbytes

    async def snapshot(self) -> dict:
        async with self._lock:
            return {
                "requests": dict(sorted(self.requests.items())),
                "body_bytes": dict(sorted(self.body_bytes.items())),
                "total_body_bytes": sum(self.body_bytes.values()),
            }

    async def reset(self) -> None:
        async with self._lock:
            self.requests.clear()
            self.body_bytes.clear()


def _wants_close(request: h11.Request | None) -> bool:
    """客户端是否在请求头里要求关闭连接。"""
    if request is None:
        return True
    for name, value in request.headers:
        if name.lower() == b"connection" and b"close" in value.lower():
            return True
    return False


def _json_events(
    status: int,
    payload: dict,
    *,
    keep_alive: bool,
    connection_id: int | None = None,
) -> tuple[h11.Response, h11.Data, h11.EndOfMessage]:
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    headers = [
        (b"content-type", b"application/json; charset=utf-8"),
        (b"content-length", str(len(body)).encode("ascii")),
        (b"connection", b"keep-alive" if keep_alive else b"close"),
    ]
    # 成功响应带上连接编号，便于从 /docs 连续试传核对复用
    if connection_id is not None and 200 <= status < 300:
        headers.append((b"x-connection-id", str(connection_id).encode("ascii")))
    response = h11.Response(status_code=status, headers=headers)
    return response, h11.Data(data=body), h11.EndOfMessage()


async def _send_json(
    conn,
    writer,
    status: int,
    payload: dict,
    *,
    keep_alive: bool,
    connection_id: int | None = None,
) -> None:
    for event in _json_events(
        status, payload, keep_alive=keep_alive, connection_id=connection_id
    ):
        await send_event(conn, writer, event)


async def _drain_body_until(
    conn: h11.Connection,
    reader: asyncio.StreamReader,
    limit: int | None,
    idle_timeout: float,
) -> int:
    """读取请求正文；``limit`` 为 None 时读完整条 body，否则读到该字节数即停。

    返回实际读取的正文字节数。
    """
    received = 0
    while True:
        event = await read_event(conn, reader, idle_timeout)
        if isinstance(event, h11.Data):
            received += len(event.data)
            if limit is not None and received >= limit:
                return received
        elif isinstance(event, h11.EndOfMessage):
            return received
        elif isinstance(event, h11.ConnectionClosed):
            return received


async def _handle_connection(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    settings: Settings,
    stats: OriginStats,
) -> None:
    """一条 TCP 连接上的 keep-alive 处理循环。"""
    conn = h11.Connection(our_role=h11.SERVER)
    peer = writer.get_extra_info("peername")
    connection_id = next(_CONN_SEQ)
    log.info("源站接受连接 #%d 来自 %s", connection_id, peer)
    try:
        while True:
            # ------------------------------------------------ 读请求头
            try:
                event = await read_event(conn, reader, settings.idle_timeout)
            except (asyncio.TimeoutError, PausedError):
                return
            if isinstance(event, h11.ConnectionClosed):
                return
            if not isinstance(event, h11.Request):
                with contextlib.suppress(Exception):
                    await _send_json(conn, writer, 400, {"error": "expected request"},
                                     keep_alive=False)
                return

            request: h11.Request = event
            target = request.target.decode("latin-1").split("?", 1)[0]
            client_close = _wants_close(request)
            log.info("源站连接 #%d 收到 %s %s", connection_id,
                     request.method.decode(), target)

            # ------------------------------------------- 管理类接口
            if request.method == b"GET" and target == "/stats":
                await _send_json(conn, writer, 200, await stats.snapshot(),
                                 keep_alive=not client_close,
                                 connection_id=connection_id)
            elif request.method == b"POST" and target == "/stats/reset":
                await stats.reset()
                await _send_json(conn, writer, 200, {"reset": True},
                                 keep_alive=not client_close,
                                 connection_id=connection_id)
            elif request.method != b"POST":
                await _send_json(conn, writer, 405, {"error": "POST only"},
                                 keep_alive=not client_close)
            elif target == "/reject":
                # 许可阶段直接拒收：不发 100、不读任何正文。
                # 请求体尚未消费、h11 状态机无法进入下一循环，本连接用后即关。
                await stats.record(target, 0)
                await _send_json(
                    conn, writer, 403,
                    {"error": "rejected by origin before body", "path": target},
                    keep_alive=False,
                )
                log.info("源站连接 #%d 拒收 %s（正文未读，连接关闭）",
                         connection_id, target)
                return

            elif target == "/hang":
                # 保持沉默直到对端断开，用来触发网关的许可超时
                await stats.record(target, 0)
                log.info("源站连接 #%d 对 %s 保持沉默，等待对端关闭……",
                         connection_id, target)
                try:
                    await read_event(conn, reader, settings.idle_timeout * 6)
                except (asyncio.TimeoutError, ConnectionError, PausedError,
                        h11.RemoteProtocolError):
                    pass
                return

            elif target not in ("/accept", "/reject-mid", "/drop"):
                # 未知路径：请求体还在连接上，为安全起见用后即关
                await _send_json(conn, writer, 404,
                                 {"error": f"unknown path {target}"},
                                 keep_alive=False)
                return

            else:
                # /accept、/reject-mid、/drop 都先放行（100 Continue）
                await send_event(
                    conn, writer,
                    h11.InformationalResponse(status_code=100, headers=[]),
                )

                if target == "/drop":
                    # 许可后立刻断开：模拟“网关收到 100 之后源站断线”
                    await stats.record(target, 0)
                    log.info("源站连接 #%d 在许可后主动断开（/drop）",
                             connection_id)
                    return

                if target == "/accept":
                    received = await _drain_body_until(
                        conn, reader, None, settings.idle_timeout
                    )
                    await stats.record(target, received)
                    keep_alive = not client_close
                    await _send_json(
                        conn, writer, 200,
                        {
                            "ok": True,
                            "path": target,
                            "received_bytes": received,
                            "connection_id": connection_id,
                        },
                        keep_alive=keep_alive,
                        connection_id=connection_id,
                    )
                    log.info("源站连接 #%d 收完 %s，正文 %d 字节，回 200（%s）",
                             connection_id, target, received,
                             "保持连接" if keep_alive else "连接关闭")

                else:  # /reject-mid
                    # 读够阈值后立刻拒收，剩余正文不再读，连接无法继续复用
                    received = await _drain_body_until(
                        conn, reader, settings.reject_after_bytes,
                        settings.idle_timeout,
                    )
                    await stats.record(target, received)
                    await _send_json(
                        conn, writer, 413,
                        {
                            "error": "payload too large: rejected mid-stream",
                            "path": target,
                            "received_before_reject": received,
                        },
                        keep_alive=False,
                    )
                    log.info("源站连接 #%d 中途拒收 %s，拒收前已读 %d 字节，连接关闭",
                             connection_id, target, received)
                    return

            # 正常结束一条消息：尝试让 h11 进入下一循环，继续复用连接
            try:
                conn.start_next_cycle()
            except h11.LocalProtocolError:
                return
            if conn.our_state is h11.MUST_CLOSE or conn.their_state is h11.MUST_CLOSE:
                return
    except (ConnectionError, BrokenPipeError, h11.RemoteProtocolError,
            asyncio.TimeoutError, PausedError) as exc:
        log.info("源站连接 #%d 异常: %s", connection_id, exc)
    except Exception:  # pragma: no cover
        log.exception("源站连接 #%d 处理失败", connection_id)
    finally:
        with contextlib.suppress(Exception):
            writer.close()
            await writer.wait_closed()
        log.info("源站连接 #%d 关闭", connection_id)


async def serve(settings: Settings, stats: OriginStats | None = None) -> None:
    stats = stats or OriginStats()
    tasks: set[asyncio.Task] = set()

    def _spawn(reader, writer):
        task = asyncio.create_task(
            _handle_connection(reader, writer, settings, stats)
        )
        tasks.add(task)
        task.add_done_callback(tasks.discard)

    server = await asyncio.start_server(
        _spawn, host="0.0.0.0", port=settings.origin_port,
    )
    log.info("样例源站监听 0.0.0.0:%s（中途拒收阈值 %d 字节，支持 keep-alive）",
             settings.origin_port, settings.reject_after_bytes)
    try:
        async with server:
            await server.serve_forever()
    finally:
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)


def main() -> None:  # pragma: no cover
    from .config import env_settings

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    asyncio.run(serve(env_settings()))


if __name__ == "__main__":  # pragma: no cover
    main()
