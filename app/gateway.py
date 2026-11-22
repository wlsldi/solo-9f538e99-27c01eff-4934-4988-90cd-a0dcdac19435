"""HTTP/1.1 上传网关（h11 + asyncio）。

约定（对应需求）：

* **终端侧**：每条 TCP 连接只处理一次带 ``Content-Length`` 与
  ``Expect: 100-continue`` 的 POST，处理完即关；非法请求直接回 4xx；
* **源站侧连接池**：网关优先复用池中空闲的 HTTP/1.1 连接，池中最多保留
  两条空闲连接；并发上传各借各的连接，池空时直接新拨，不排队；
* 网关先把请求头转发给源站，**在收到源站 ``100 Continue`` 之前绝不转发正文**，
  也不向终端回 100；
* 源站回 100 后，网关向终端回 100，随后边收边转请求正文；
* **归还条件**：只有上游请求与响应都完整结束、h11 状态机可进入下一循环且
  源站允许 keep-alive 的连接才归还池中，其余一律关闭丢弃；
* **断线重试**：上传非空包时，若借来的连接在网关收到源站 100 或最终响应之前
  断开，就在本次**原有许可时限的剩余预算内**新建连接重试一次；预算耗尽仍回
  504；许可（100）之后断线则结束本次上传，由终端决定是否重传；
* 源站在许可阶段直接回最终响应（拒收）：原样转回终端，不转发正文；
* 等许可超时：网关自己回 ``504 Gateway Timeout``，不转发正文。
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time

import h11

from .config import Settings
from .h11io import (
    PausedError,
    PeerClosed,
    filter_forward_headers,
    read_event,
    send_event,
    send_simple_response,
    status_phrase,
)
from .pool import OriginConn, OriginPool

log = logging.getLogger("gateway")


class GatewayError(Exception):
    def __init__(self, status: int, message: str):
        super().__init__(message)
        self.status = status
        self.message = message


class OriginDropped(Exception):
    """源站在许可阶段（收到 100/最终响应之前）断开了连接。"""


def _header(headers, name: bytes) -> bytes | None:
    for key, value in headers:
        if key.lower() == name:
            return value
    return None


def _validate_request(request: h11.Request) -> int:
    """返回需要上传的正文长度；不合法时抛 GatewayError。"""
    if request.method != b"POST":
        raise GatewayError(405, "网关只接受 POST 请求")
    expect = _header(request.headers, b"expect")
    if expect is None or b"100-continue" not in expect.lower():
        raise GatewayError(417, "请求必须带 Expect: 100-continue")
    if _header(request.headers, b"transfer-encoding") is not None:
        raise GatewayError(400, "网关仅支持 Content-Length，不支持 Transfer-Encoding")
    length_value = _header(request.headers, b"content-length")
    if length_value is None:
        raise GatewayError(411, "请求必须带 Content-Length")
    try:
        length = int(length_value)
    except ValueError:
        raise GatewayError(400, "Content-Length 不是合法整数")
    if length < 0:
        raise GatewayError(400, "Content-Length 不能为负数")
    return length


def _origin_headers(request: h11.Request, settings: Settings):
    """构造发往源站的请求头：过滤逐跳头、重写 Host，并显式请求 keep-alive。"""
    headers = filter_forward_headers(
        request.headers,
        host_value=f"{settings.origin_host}:{settings.origin_port}",
    )
    headers.append((b"connection", b"keep-alive"))
    return headers


# ----------------------------------------------------------- 许可阶段的一次尝试
async def _read_permission_event(
    item: OriginConn, settings: Settings, timeout: float
):
    """读源站对请求头的第一个响应事件，把断线统一翻译成 OriginDropped。"""
    try:
        return await read_event(item.conn, item.reader, timeout)
    except (PeerClosed, ConnectionError, BrokenPipeError,
            h11.RemoteProtocolError, asyncio.IncompleteReadError) as exc:
        raise OriginDropped(f"源站连接 #%s 在许可前断开: {exc}" % item.seq) from exc


async def _permission_phase(
    item: OriginConn, settings: Settings, deadline: float
) -> h11.Response:
    """在一条源站连接上发请求头并等许可。

    * 收到 100 → 返回该 ``InformationalResponse``；
    * 收到最终响应（许可前拒收）→ 返回该 ``Response``；
    * 到 ``deadline`` 仍无响应 → 抛 :class:`asyncio.TimeoutError`；
    * 连接在响应到达前断开 → 抛 :class:`OriginDropped`。
    """
    timeout = max(0.0, deadline - time.monotonic())
    event = await _read_permission_event(item, settings, timeout)
    if isinstance(event, h11.InformationalResponse) and event.status_code == 100:
        return event
    if isinstance(event, h11.ConnectionClosed):
        raise OriginDropped(f"源站连接 #{item.seq} 在许可前关闭")
    if not isinstance(event, h11.Response):
        raise GatewayError(502, "源站返回了无法识别的响应")
    if 100 <= event.status_code < 200:
        raise GatewayError(502, f"源站返回了不支持的 1xx 响应: {event.status_code}")
    return event  # 最终响应：调用方据此判断“许可前拒收”


async def _forward_origin_final_response(
    terminal: h11.Connection,
    terminal_writer: asyncio.StreamWriter,
    item: OriginConn,
    settings: Settings,
    first_event: h11.Response | None = None,
) -> h11.Response:
    """把源站的最终响应（含 body）完整转发给终端，返回源站最终响应事件。"""
    event = first_event
    response: h11.Response | None = None
    while True:
        if event is None:
            event = await read_event(
                item.conn, item.reader, settings.idle_timeout
            )
        if isinstance(event, h11.ConnectionClosed):
            raise PeerClosed("源站在响应结束前关闭连接")
        if isinstance(event, h11.Response):
            response = event
            headers = filter_forward_headers(event.headers)
            forwarded = h11.Response(
                status_code=event.status_code,
                headers=headers,
                reason=event.reason or status_phrase(event.status_code),
            )
            await send_event(terminal, terminal_writer, forwarded)
        elif isinstance(event, h11.Data):
            await send_event(terminal, terminal_writer, event)
        elif isinstance(event, h11.EndOfMessage):
            await send_event(
                terminal, terminal_writer, h11.EndOfMessage(headers=event.headers)
            )
            assert response is not None
            return response
        event = None


async def _pump_body_to_origin(
    terminal: h11.Connection,
    terminal_reader: asyncio.StreamReader,
    item: OriginConn,
    total_length: int,
    settings: Settings,
) -> None:
    """许可通过后：边收终端正文边转发源站，直到整条 body 发完。"""
    remaining = total_length
    while remaining > 0:
        event = await read_event(terminal, terminal_reader, settings.idle_timeout)
        if isinstance(event, h11.Data):
            chunk = event.data
            if len(chunk) > remaining:
                raise GatewayError(400, "请求正文超过 Content-Length 声明的长度")
            await send_event(item.conn, item.writer, h11.Data(data=chunk))
            remaining -= len(chunk)
        elif isinstance(event, h11.EndOfMessage):
            if remaining != 0:
                raise GatewayError(400, "请求正文短于 Content-Length 声明的长度")
            await send_event(item.conn, item.writer, h11.EndOfMessage())
            return
        else:
            raise GatewayError(400, "读取请求正文时收到了意外事件")
    # body 恰好读完，再等终端的 EndOfMessage
    event = await read_event(terminal, terminal_reader, settings.idle_timeout)
    if not isinstance(event, h11.EndOfMessage):
        raise GatewayError(400, "Content-Length 已读完但未收到消息结束标记")
    await send_event(item.conn, item.writer, h11.EndOfMessage())


def _is_reusable(item: OriginConn) -> bool:
    """完整往返后判断连接能否归还：h11 双方均 DONE 且可重置到 IDLE。"""
    if item.closed:
        return False
    if item.conn.our_state is not h11.DONE or item.conn.their_state is not h11.DONE:
        return False
    try:
        item.conn.start_next_cycle()
    except h11.LocalProtocolError:
        return False
    return item.conn.our_state is h11.IDLE and item.conn.their_state is h11.IDLE


async def handle_terminal(
    terminal_reader: asyncio.StreamReader,
    terminal_writer: asyncio.StreamWriter,
    settings: Settings,
    pool: OriginPool,
) -> None:
    peer = terminal_writer.get_extra_info("peername")
    started = time.monotonic()
    terminal = h11.Connection(our_role=h11.SERVER)
    item: OriginConn | None = None
    # 连接是否由“断线重试”新建（用于决定重试次数）
    retried = False
    # 仅当请求与响应都完整结束、协议状态可复用时才为 True
    reusable = False
    try:
        # ---- 阶段 1：读取并校验终端请求头 ---------------------------------
        try:
            event = await read_event(terminal, terminal_reader, settings.idle_timeout)
        except (asyncio.TimeoutError, PeerClosed):
            log.info("终端 %s 在发送请求头前断开/超时", peer)
            return
        if not isinstance(event, h11.Request):
            await send_simple_response(terminal, terminal_writer, 400,
                                       b"expected an HTTP request\n")
            return
        request: h11.Request = event
        try:
            total_length = _validate_request(request)
        except GatewayError as exc:
            log.info("终端 %s 请求被拒: %s %s", peer, exc.status, exc.message)
            await send_simple_response(
                terminal, terminal_writer, exc.status,
                f"{exc.message}\n".encode("utf-8"),
            )
            return

        forwarded_headers = _origin_headers(request, settings)
        # 原有许可时限：从第一次借连接开始算，重试只吃剩余预算
        deadline = time.monotonic() + settings.permission_timeout

        # ---- 阶段 2：借连接、发请求头、等许可（含一次断线重试）-------------
        while True:
            item = await pool.acquire()
            try:
                try:
                    await send_event(
                        item.conn, item.writer,
                        h11.Request(method=request.method, target=request.target,
                                    headers=forwarded_headers),
                    )
                except (ConnectionError, BrokenPipeError) as exc:
                    # 借来的空闲连接可能已被对端 RST，写请求头时才暴露
                    raise OriginDropped(
                        f"源站连接 #{item.seq} 发送请求头时断开: {exc}"
                    ) from exc
                permission = await _permission_phase(item, settings, deadline)
            except OriginDropped as exc:
                # 仅“借来的空闲连接 + 非空包 + 尚未重试过 + 许可预算仍有剩余”
                # 才新建连接重试一次
                log.warning("终端 %s %s", peer, exc)
                await pool.release(item, reusable=False)
                was_pooled = item.from_pool
                item = None
                if time.monotonic() >= deadline:
                    log.warning("终端 %s 许可时限已耗尽，回 504", peer)
                    await send_simple_response(
                        terminal, terminal_writer, 504,
                        b"origin permission timeout exhausted\n",
                    )
                    return
                if not was_pooled or total_length == 0 or retried:
                    # 新拨号即断、空包、或已重试过：不再重试
                    raise GatewayError(502, "源站在许可前断开连接")
                retried = True
                log.info("终端 %s 在原有许可时限内新建连接重试一次", peer)
                continue
            except asyncio.TimeoutError:
                log.warning("终端 %s 等待源站许可超时，回 504", peer)
                await pool.release(item, reusable=False)
                item = None
                await send_simple_response(
                    terminal, terminal_writer, 504,
                    b"origin did not grant 100-continue permission in time\n",
                )
                return
            except OSError as exc:
                # 新拨号失败等
                if item is not None:
                    await pool.release(item, reusable=False)
                    item = None
                raise GatewayError(502, f"无法连接源站: {exc}")
            break

        if permission.status_code != 100:
            # 源站许可阶段直接拒收：转回完整最终响应，正文一字不转。
            # 请求体未被源站消费，该连接不可复用。
            log.info("终端 %s 源站许可阶段拒收 %s（正文不转发）",
                     peer, permission.status_code)
            try:
                await _forward_origin_final_response(
                    terminal, terminal_writer, item, settings,
                    first_event=permission,
                )
            finally:
                await pool.release(item, reusable=False)
                item = None
            return

        # 源站许可到达 → 先把 100 转给终端，终端随后才会发正文
        await send_event(
            terminal, terminal_writer,
            h11.InformationalResponse(status_code=100, headers=[]),
        )

        # ---- 阶段 3：边收边转正文，同时监听源站的中途拒收 ------------------
        pump_task = asyncio.create_task(
            _pump_body_to_origin(
                terminal, terminal_reader, item, total_length, settings,
            )
        )
        relay_task = asyncio.create_task(
            _forward_origin_final_response(
                terminal, terminal_writer, item, settings,
            )
        )

        reusable = False
        try:
            done, pending = await asyncio.wait(
                {pump_task, relay_task}, return_when=asyncio.FIRST_COMPLETED,
            )
        except asyncio.CancelledError:
            pump_task.cancel()
            relay_task.cancel()
            raise
        if relay_task in done:
            # 源站中途拒收（或在 body 转发完前后很快回了响应）：
            # 立即停止转发，终端无需发完正文
            pump_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await pump_task
            exc = relay_task.exception()
            if exc is not None:
                raise exc
            log.info("终端 %s 源站最终响应已转回，停止正文转发", peer)
        else:
            # 正文已全部转发且 pump 正常结束：等 relay 把源站最终响应转完
            exc = pump_task.exception()
            if exc is not None:
                relay_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await relay_task
                raise exc
            await relay_task

        # 走到这里说明请求与响应都完整结束，再按协议状态判断能否复用
        reusable = _is_reusable(item)
        log.info("终端 %s 源站连接 #%d 交换完成，%s",
                 peer, item.seq,
                 "可归还复用" if reusable else "源站要求关闭/状态不可复用")

    except GatewayError as exc:
        log.info("终端 %s 网关错误: %s %s", peer, exc.status, exc.message)
        with contextlib.suppress(Exception):
            await send_simple_response(
                terminal, terminal_writer, exc.status,
                f"{exc.message}\n".encode("utf-8"),
            )
    except PausedError as exc:
        log.warning("终端 %s 协议暂停: %s", peer, exc)
        with contextlib.suppress(Exception):
            await send_simple_response(terminal, terminal_writer, 400,
                                       b"unsupported connection state\n")
    except (PeerClosed, ConnectionError, BrokenPipeError, h11.RemoteProtocolError) as exc:
        # 许可后断线：不伪造最终响应，结束本次上传，由终端决定是否重传
        log.info("终端 %s 连接异常（许可后断线由终端决定重传）: %s", peer, exc)
    except asyncio.TimeoutError:
        log.warning("终端 %s 读写超时", peer)
        with contextlib.suppress(Exception):
            await send_simple_response(terminal, terminal_writer, 504,
                                       b"gateway I/O timeout\n")
    except Exception:  # pragma: no cover - 兜底，避免单连接异常拖垮服务
        log.exception("终端 %s 处理失败", peer)
        with contextlib.suppress(Exception):
            await send_simple_response(terminal, terminal_writer, 502,
                                       b"gateway internal error\n")
    finally:
        if item is not None:
            # reusable 仅在请求/响应完整结束且 h11 已重置为 IDLE/IDLE 时为 True；
            # 任何异常中断路径上状态机都不会是 IDLE，连接会被关闭丢弃。
            await pool.release(item, reusable=reusable)
        with contextlib.suppress(Exception):
            terminal_writer.close()
            await terminal_writer.wait_closed()
        log.info("终端 %s 连接结束，耗时 %.1f ms",
                 peer, (time.monotonic() - started) * 1000)


async def serve(settings: Settings) -> None:
    pool = OriginPool(settings)
    server = await asyncio.start_server(
        lambda r, w: handle_terminal(r, w, settings, pool),
        host=settings.gateway_host, port=settings.gateway_port,
    )
    log.info("上传网关监听 %s:%s（源站 %s:%s，许可超时 %.1fs，空闲池上限 %d）",
             settings.gateway_host, settings.gateway_port,
             settings.origin_host, settings.origin_port,
             settings.permission_timeout, settings.pool_max_idle)
    try:
        async with server:
            await server.serve_forever()
    finally:
        await pool.aclose()


def main() -> None:  # pragma: no cover
    from .config import env_settings

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    asyncio.run(serve(env_settings()))


if __name__ == "__main__":  # pragma: no cover
    main()
