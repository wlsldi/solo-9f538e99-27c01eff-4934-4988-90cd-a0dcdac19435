# 100-continue HTTP/1.1 上传网关（Python + h11，带源站连接池）

站点终端连续上传小诊断包时，先等源站许可再走正文，避免慢链路上白传；网关到
源站方向复用 HTTP/1.1 keep-alive 连接并维护一个最多两条空闲连接的连接池。
本项目用 [h11](https://h11.readthedocs.io/) 状态机 + asyncio 实现，附带本地
样例源站与 FastAPI 演示面板。

## 行为约定

**终端侧**：每条 TCP 连接只处理一次带 `Content-Length` 与
`Expect: 100-continue` 的 POST：

```
终端                     网关                      源站
 │  POST + Expect 头      │                        │
 │───────────────────────>│  转发请求头（无正文）   │
 │                        │───────────────────────>│
 │                        │   ① 100 Continue        │
 │                        │<───────────────────────│
 │  100 Continue（许可）   │                        │
 │<───────────────────────│                        │
 │  正文分块               │  边收边转正文           │
 │───────────────────────>│───────────────────────>│
 │                        │   最终响应 200/...      │
 │  最终响应               │<───────────────────────│
 │<───────────────────────│                        │
```

* **源站放行（100）**：网关把 100 转给终端，随后边收边转正文，再转回最终响应。
* **源站许可前直接拒收（最终响应）**：网关原样转回最终响应，**正文一字不转**。
* **等许可超时**：网关自己回 `504 Gateway Timeout`，**正文一字不转**。
* **源站中途拒收**：网关立即停止读/转正文并把最终响应转给终端，
  终端无需发完 body 就能收到最终响应。
* 终端侧连接处理完即关，不做 keep-alive；非法请求（非 POST、缺 Expect、
  缺/错 Content-Length、用 Transfer-Encoding）直接回 4xx。

### 源站侧连接池（本次新增）

* 网关优先复用池中空闲的 HTTP/1.1 连接，**最多保留两条空闲连接**，多还的直接关闭；
* 并发上传各借各的连接，**池空时直接新拨**，不排队等待；
* 只有**上游请求与响应都完整结束、且源站允许 keep-alive**（h11 状态机可重置到
  IDLE/IDLE）的连接才归还池中；许可前拒收、中途拒收等请求体未完整消费的连接
  一律关闭丢弃；
* **断线重试**：上传非空包时，若借来的连接在网关收到源站 100 或最终响应之前
  断开，就在**本次原有许可时限的剩余预算内**新建连接重试一次；时限耗尽仍回
  `504`；空包不重试（直接 `502`）；
* 许可（100）之后断线：不伪造响应、不重试，结束本次上传，由终端决定是否重传。

### 样例源站连接编号

样例源站在每条 TCP 连接上可连续处理多个请求（keep-alive），并在 **2xx 成功
响应**里带 `X-Connection-Id` 头与 JSON 字段 `connection_id`。在 `/docs` 连续
试传两次（或调 `POST /demo/reuse-check`），两次编号相同即说明网关复用了同一
条源站连接。

## 目录结构

| 路径 | 说明 |
| --- | --- |
| `app/h11io.py` | h11 与 asyncio 流的粘合层：事件收发、逐跳头过滤、简单响应 |
| `app/pool.py` | 源站连接池 `OriginPool`：借还、空闲上限 2、观测计数 |
| `app/gateway.py` | 上传网关核心：请求校验、许可等待、池化借还、一次性断线重试、正文边收边转 |
| `app/origin.py` | 样例源站（支持 keep-alive）：`/accept` `/reject` `/reject-mid` `/drop` `/hang` + 字节统计 `/stats` |
| `app/rawclient.py` | h11 试传客户端：严格“先许可后正文”，记录毫秒级事件时间线 |
| `app/demo.py` | FastAPI 面板（`/docs`），单传、连续复用核对 `/demo/reuse-check`、源站计数 |
| `app/config.py` | 环境变量配置 |
| `tests/` | pytest 端到端测试（15 个用例，含连接池/复用/重试/并发） |
| `scripts/selftest.py` | 交付前自测脚本（9 个场景） |
| `Dockerfile` / `docker-compose.yml` | 容器化，compose 一键起三个服务 |

## 快速开始

### docker compose（推荐）

```bash
docker compose up --build
```

| 服务 | 地址 | 用途 |
| --- | --- | --- |
| origin（样例源站） | `:8081` | 接收/拒收上传，统计实收字节 |
| gateway（上传网关） | `:8080` | 终端实际连接的网关 |
| demo（FastAPI） | `:8000` | 浏览器打开 <http://localhost:8000/docs> |

在 `/docs` 里调 `POST /demo/upload`，`mode` 可选：

* `accept` —— 正常放行；
* `reject` —— 源站看头后直接 403（许可前拒收）；
* `reject-mid` —— 源站收 4096 字节后回 413（中途拒收，默认 body 512KB，
  可观察到终端未发完即中止）；
* `drop` —— 源站先发 100，随即断开 TCP（验证“许可后断线不重试”）；
* `hang` —— 源站沉默，网关许可超时（compose 中为 3s）后回 504。

响应中 `result.timeline` 是事件时间线（请求头发送 → 100 → 正文开始/中止 →
最终响应），`stats_after.body_bytes` 是源站实际收到的正文字节数。

想直接核对连接复用，调 `POST /demo/reuse-check`，它会连续试传两次并返回
`first_connection_id` / `second_connection_id` 与 `reused` 布尔值。

### 本地直接运行

```bash
python -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/python -m app.origin      # :8081
.venv/bin/python -m app.gateway     # :8080
.venv/bin/python -m app.demo        # :8000，然后开 /docs
```

也可以用原生 curl 验证（curl 原生支持 Expect 100-continue）。连续两次请求
返回相同的 `x-connection-id` 即说明复用了同一条源站连接：

```bash
for i in 1 2; do
  head -c 100000 /dev/zero | tr '\0' a | \
    curl -i -X POST --data-binary @- -H "Expect: 100-continue" \
      http://localhost:8080/accept | grep -i x-connection-id
done
```

## 自测

```bash
.venv/bin/pip install -r requirements-dev.txt
.venv/bin/python -m pytest tests/ -q      # 15 个端到端用例
.venv/bin/python scripts/selftest.py      # 9 个场景化自测，输出每条断言
```

## 关键配置（环境变量）

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `GATEWAY_HOST/PORT` | `0.0.0.0:8080` | 网关监听 |
| `ORIGIN_HOST/PORT` | `127.0.0.1:8081` | 源站地址 |
| `DEMO_HOST/PORT` | `0.0.0.0:8000` | FastAPI 面板 |
| `PERMISSION_TIMEOUT` | `10` | 等源站 100 许可的秒数，超时回 504；断线重试只吃该时限的剩余预算 |
| `IDLE_TIMEOUT` | `30` | 连接读空闲超时 |
| `REJECT_AFTER_BYTES` | `4096` | 样例源站 `/reject-mid` 读多少字节后拒收 |
| `POOL_MAX_IDLE` | `2` | 网关到源站连接池最多保留的空闲连接数 |

## 边界与限制

* 仅支持 `Content-Length` 请求，不支持 `Transfer-Encoding: chunked`；
* **终端侧**每条连接只处理一个请求（响应带 `Connection: close`）；
  **源站侧**走连接池做 HTTP/1.1 keep-alive 复用，最多保留两条空闲连接；
* 断线重试只针对“非空包 + 借来的空闲连接 + 许可到达前断开”，且整个上传
  生命周期内最多重试一次；
* 样例源站为演示用途，生产使用时把 `ORIGIN_HOST/PORT` 指向真实源站即可，
  网关协议逻辑无需改动（真实源站需支持 HTTP/1.1 keep-alive 才能复用）。
