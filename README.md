# 包裹轨迹查询 · FastAPI 灰度网关（含 ETag 快照接口）

一个用于新版包裹轨迹服务灰度发布的网关示例：值班员在网页上开启试跑、注入延迟或报错、
发起并发查件，观察切流状态和每一笔答复的实际版本。

针对网点程序“反复查询同一单号、只希望轨迹快照改变时才下载正文”的场景，网关新增
`GET /snapshot` 快照接口：支持单个 `If-None-Match` 标签，快照未变回 `304`（无正文），
变化才发完整正文与新 `ETag`。两版样例服务各自提供**可更新的稳定轨迹**与**条件查询**，
上游标签允许跨版本、跨单号重号；网关用带命名空间的自描述标签消除歧义，且不缓存快照正文，
网关重启后仍能凭客户端旧标签正确判定 304。

## 架构

```
值班员浏览器 / 网点程序 (http://localhost:8000/)
        │  /snapshot + If-None-Match
        ▼
┌────────────────────┐    首选/回落     ┌──────────────────────┐
│  gateway (FastAPI) │ ───────────────▶ │ v1 旧版轨迹服务 :8001 │
│ 灰度状态机 + 快照   │ ───────────────▶ │ v2 新版轨迹服务 :8002 │
│ ETag 命名空间编解码 │                  │ 稳定轨迹存储 + 条件查询 │
└────────────────────┘                  └──────────────────────┘
```

- `gateway/`：灰度网关。统一查件入口 `/track`；**快照条件入口 `/snapshot`**
  （编解码见 `gateway/snapshot_codec.py`）；试跑控制 `/api/trial/*`；
  故障注入代理 `/api/simulate*`；样例轨迹更新代理 `/api/snapshot/*`；状态查询 `/api/status`。
- `services/track_store.py`：两版服务共用的稳定轨迹存储与 ETag 工具（纯标准库）。
- `services/v1`：旧版样例服务，固定成功，无故障注入；轨迹可更新、支持条件查询。
- `services/v2`：新版样例服务，支持 `normal / error / slow / flaky` 四种模拟模式；
  轨迹同样可更新、支持条件查询（故障注入优先于条件判断）。
- `web/index.html`：值班员控制台（原生 HTML/JS，无构建步骤），新增「④ 快照查件」卡片。
- `tests/e2e_test.py`：灰度规则三服务端到端自测（40 项断言）。
- `tests/snapshot_test.py`：快照接口端到端自测（103 项断言），覆盖标签重号、
  回落登记、网关重启查件等场景。

## 灰度规则（实现于 `gateway/state.py`，快照接口同样走这套规则）

1. 每轮试跑最多把 **20 笔**查询交给新版（`TRIAL_QUOTA`）。试跑期间进来的第 21 笔及以后
   **直接走旧版，不必等待**试跑结束。
2. 新版成功（**包括新版条件查询回 304**）→ 用新版答复；新版报错或网关侧超时
   （默认 2s，`GATEWAY_V2_TIMEOUT`）→ **回落旧版答复，该笔仍计一次失败**。
   即使回落时旧版凭客户端标签回了 **304**（客户端没收到正文），这笔仍按新版失败登记。
3. 累计 **2 次失败立即停止分流**（`FAILURE_LIMIT`），后续查询全部走旧版。
4. **收齐 20 笔试跑结果且失败不足 2 次** → 自动全量切换到新版。
5. 停止（含自动停止和手动撤回）后可马上重开新一轮；每轮有独立 `round_id`，
   **旧轮迟到的结果只记日志、不计入新轮**。

## 快照接口协议（`GET /snapshot`）

### 请求与响应

```bash
# 第一次查询：无标签 -> 200 完整正文 + ETag
curl -i 'http://localhost:8000/snapshot?tracking_no=PKG-1'
#   HTTP/1.1 200 OK
#   ETag: "gw-eyJ2IjoidjEiLCJuIjoiUEtHLTEi..."
#   X-Target: v1
#   X-Answered-By: v1
#   X-Fallback: false
#   X-Upstream-Status: 200
#   X-Attempts: [{"version":"v1","status":200,"conditional":false,...}]

# 反复查询同一单号：带上次标签 -> 未变化则 304（无正文）
curl -i -H 'If-None-Match: "gw-eyJ2IjoidjEi..."' \
     'http://localhost:8000/snapshot?tracking_no=PKG-1'
#   HTTP/1.1 304 Not Modified
#   ETag: "gw-eyJ2IjoidjEi..."   （回显同一标签）
#   X-Upstream-Status: 304
```

200 正文（含需求要求的三要素）：

```json
{
  "tracking_no": "PKG-1",
  "answered_by": "v1",
  "etag": "\"gw-...\"",
  "status": "in_transit",
  "events": [ {"time": "...", "location": "...", "desc": "..."} ],
  "trajectory": { "tracking_no": "PKG-1", "service_version": "v1",
                  "status": "in_transit", "events": [ ... ], "revision": 1 }
}
```

304 没有响应体；上下游状态、答复版本、尝试链都在 `X-*` 响应头里
（`X-Attempts` 是 JSON 数组，逐项给出 `version / status / conditional`）。

### ETag 为什么不会被“重号”标签骗到

- **上游标签**由轨迹内容（`{status, events}` 的规范化 JSON）的 SHA-256 派生：
  `"tr-<hash前24位>"`。同一资源正文不变标签不变，正文一变标签就变；
  标签只覆盖轨迹内容，**不含版本/单号**，所以 v1 的 `COL-A` 与 v2 的 `COL-B`
  只要轨迹内容相同，上游 ETag 就完全相同（样例自测会显式构造这种重号）。
- **网关标签**是自描述的命名空间令牌：

  ```
  ETag: "gw-" + base64url({"v": "v1|v2", "n": 单号, "e": 上游原始ETag})
  ```

  网关签发标签时把上游标签限定在 `(实际答复版本, 单号)` 命名空间内，
  因此即使两个上游标签字符串重号，网关标签也互不相同。
- 收到 `If-None-Match` 后，网关解码标签，并且**只有当命名空间与本次灰度所选
  （或回落）的上游版本及单号完全一致时**，才把其中的上游标签透传给该上游做条件查询；
  版本或单号对不上就**无条件拉取完整正文**，再按实际答复版本重签网关 ETag。
  这保证：灰度从旧版切到新版、或新版失败回落旧版导致“实际答复版本”变化时，
  客户端旧标签不会被错误地用来命中另一个命名空间的资源。
- **网关不缓存快照正文，也不保存标签映射表**。标签本身携带了还原上游条件请求所需的
  全部信息，所以网关进程刚重启（内存灰度状态也清空）后，客户端拿着旧的
  `"gw-..."` 标签复查，网关仍能解码并向上游发起条件查询，正确返回 304。
  （`tests/snapshot_test.py` 场景 E 会真实杀掉并重启网关进程验证。）
- 按需求只支持**单个** `If-None-Match` 标签；多标签列表与 `*` 按无条件查询处理。

### 灰度计数与 304 的关系

| 本次首选 | 上游结果 | 客户端收到 | 灰度登记 |
| --- | --- | --- | --- |
| v1（空闲/停止/超额） | v1 200 | 200 完整正文 | 直接旧版，不参与试跑计数 |
| v1 | v1 304 | 304 | 直接旧版 |
| v2（试跑/全量） | v2 200 | 200（v2 正文+新标签） | 新版成功 |
| v2 | **v2 304** | **304** | **新版成功（收结果 +1）** |
| v2 | v2 报错/超时 | 回落 v1 200 | 回落，**失败 +1** |
| v2 | v2 报错/超时，**v1 条件 304** | **304** | 回落，**仍计新版失败 +1** |

## 样例轨迹更新与条件查询（两版服务各自提供）

每个单号在服务进程内保存一份稳定轨迹：首次查询播种**固定时间戳**的初始事件，
之后只有显式更新才变化，重复 GET 的响应字节与 ETag 都稳定。

两版服务直连接口（8001/8002，容器内 8000）：

```bash
# 追加一条轨迹（time 可省略，省略时取更新时刻；location/status 可选）
curl -X POST http://localhost:8001/control/track/update \
  -H 'Content-Type: application/json' \
  -d '{"tracking_no":"PKG-1","desc":"到达新分拣口","location":"杭州分拣中心"}'

# 用完整事件列表替换（自测用来对齐两版内容、制造标签重号；time 需显式给出）
curl -X POST http://localhost:8002/control/track/update \
  -H 'Content-Type: application/json' \
  -d '{"tracking_no":"COL","events":[{"time":"2026-12-02T10:00:00+08:00",
        "location":"公共中转场","desc":"相同内容"}]}'

# 重置为初始稳定样例
curl -X POST http://localhost:8001/control/track/reset \
  -H 'Content-Type: application/json' -d '{"tracking_no":"PKG-1"}'
```

网关为网页提供等价代理（默认同时写两版，保证灰度选到任一版本都能观察到变化）：

```bash
POST /api/snapshot/update   {"tracking_no":"PKG-1","desc":"...","target":"both|v1|v2"}
POST /api/snapshot/reset    {"tracking_no":"PKG-1","target":"both|v1|v2"}
```

## 用 Docker Compose 启动

```bash
docker compose up --build
# 网关/控制台   http://localhost:8000/
# v1 直连      http://localhost:8001/
# v2 直连      http://localhost:8002/
```

停止：`docker compose down`。

> 镜像基于 `python:3.11-slim`，仅依赖 `requirements.txt` 中的
> fastapi / uvicorn / httpx；新增的 `services/track_store.py` 是纯标准库模块，
> 已包含在 Dockerfile 的 `COPY services /app/services` 中，无需改 Compose。

## 不用 Docker 的本地启动方式

```bash
pip install -r requirements.txt
PYTHONPATH=. uvicorn services.v1.app:app --port 8001
PYTHONPATH=. uvicorn services.v2.app:app --port 8002
V1_BASE=http://127.0.0.1:8001 V2_BASE=http://127.0.0.1:8002 \
PYTHONPATH=. uvicorn gateway.app:app --port 8000
```

## 控制台操作流程

1. 打开 http://localhost:8000/ ，在「① 试跑控制」点击「开启试跑（新轮）」。
2. 在「② 新版故障注入」选择模式并应用（`error` 演练报错回落；`slow` 填 3s 演练超时；
   `flaky` 按概率报错演练累计失败自动停止）。
3. 「③ 并发查件」保留原有灰度批次演练。
4. **「④ 快照查件」**模拟网点程序：
   - 输入单号（默认 `SNAP-WEB-001`），点「查询快照（自动带标签）」：首次拿 200 正文与
     网关 ETag，标签与上次正文缓存在浏览器 localStorage（按单号隔离）；
   - 再点一次（或勾选「携上次标签」）：未更新轨迹时看到 **304**、上游尝试
     `v1→304 条件` 或 `v2→304 条件`，页面沿用上次正文不重新下载；
   - 在「新轨迹描述」里填写内容，点「更新样例轨迹并查件」（默认双写 v1+v2）：
     页面先调 `/api/snapshot/update`，再携旧标签查件，轨迹已变 → **200 新正文 + 新 ETag**；
   - 「重置轨迹」把两版该单号恢复初始样例并清除本机标签；
   - 卡片下半部的历史表与「⑤ 切流状态与逐笔答复版本」表会显示下行状态（200/304）、
     各上游尝试状态、实际答复版本与回落标记；304 的快照记录在总表里标记
     `快照304` 与 `kind=snapshot`。
5. 页面每 2 秒刷新切流状态与逐笔查询表、事件流。
6. 「停止 / 撤回」可随时把流量切回全量旧版，之后可立即开启下一轮。

## 主要 HTTP 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/snapshot?tracking_no=...` | **快照接口**，支持单个 `If-None-Match`；相符回 304，否则 200 正文 + `ETag` 与 `X-*` 诊断头 |
| POST | `/api/snapshot/update` | 代理更新样例轨迹（`target=both/v1/v2`，默认 both） |
| POST | `/api/snapshot/reset` | 代理重置样例轨迹 |
| GET | `/track?tracking_no=...` | 原有统一查件入口（响应含 `target` / `answered_by` / `fallback` / `round_id`），上游同样已支持 ETag |
| GET | `/api/status` | 灰度状态、当前轮计数、最近 50 笔查询（含快照记录的 `http_status/upstream_status/conditional/etag_hit/kind`）、事件流 |
| POST | `/api/trial/start` | 开启新一轮试跑 |
| POST | `/api/trial/stop` | 停止试跑 / 从全量新版撤回 |
| GET/POST | `/api/simulate` | 查看/设置 v2 故障注入（代理到 v2 的 `/control/simulate`） |
| POST | `/api/simulate/reset` | v2 恢复正常 |
| POST | `/control/track/update`、`/control/track/reset`（v1:8001 / v2:8002 直连） | 各版服务自己的轨迹更新/重置 |
| GET | `/docs` | 网关 OpenAPI 文档 |

## 自测

```bash
pip install -r requirements.txt
python tests/e2e_test.py       # 灰度规则回归：40 项断言
python tests/snapshot_test.py  # 快照专项：103 项断言
```

两个脚本都会自动在本机拉起真实 uvicorn 进程（快照专项默认
19000/19001/19002，可用 `SNAP_PORT_GW / SNAP_PORT_V1 / SNAP_PORT_V2` 覆盖；
灰度脚本默认 18000/18001/18002），全部断言通过退出码为 0。

`snapshot_test.py` 覆盖：

- **A 基础**：首查 200+ETag、携标签 304 无正文、垃圾标签按无条件处理、
  轨迹更新后旧标签得 200 新正文/新标签、新标签再查 304、重复查询标签与字节稳定；
- **B 标签重号**：同单号跨版本、跨单号跨版本构造相同轨迹内容，断言上游 ETag 相等、
  网关复合标签按命名空间不同；版本/单号错配时不发送映射标签，绝不被重号骗出错误 304；
- **C 新版 304 计成功**：试跑中 v2 条件 304 后轮次 `successes=2/failures=0`，
  登记表含 `http_status=304/outcome=success/etag_hit=true`；
- **D 回落登记**：v2 注入 error，客户端持 v1 命名空间标签查 `FB-304-1`，
  尝试链为 `v2→500(无条件)` + `v1→304(条件)`，客户端收 304 且回显原标签，
  轮次 `failures=1`、记录为 `fallback`；第二笔失败后触发 `failure_limit_reached` 自动停止；
- **E 重启查件**：SIGTERM 杀掉网关并在同端口重启（新进程、灰度状态归零 idle），
  旧 v1 标签仍得 304；重启前的 v2 标签在 idle（选 v1）下因命名空间错配正确得到 200；
  重启后开轮分流仍正常，新轮 `round_id` 从 1 开始；
- **F 网页代理**：`/api/snapshot/update` 双写/单写与 `/api/snapshot/reset` 行为；
- **G 编解码**：网关 ETag 往返、非法标签、多标签/`*` 拒绝；
- **H 回归**：旧 `/track` 入口与更新后的上游兼容，控制台首页含快照卡片。

## 设计说明与限制

- 灰度状态保存在网关进程内存中，使用 `asyncio.Lock` 保证并发下计数原子；
  Compose 中网关只适合单副本，多副本需替换为 Redis 等共享存储。
- **网关对快照正文无缓存、无标签登记表**：网关 ETag 是自描述令牌，条件判定下沉到
  上游条件请求，因此网关重启不影响 304 正确性。各样例服务的轨迹存储同样在进程内存，
  但初始轨迹使用固定时间戳的确定性种子：仅重启网关时上游轨迹与标签保留；
  若 `docker compose down` 后整体重建，被更新过的样例轨迹会回到种子内容（ETag 也回到
  种子值），这是样例服务的预期行为。
- 网关对 v2 的调用超时为 2s；超时/5xx/连接错误都会回落 v1 并计失败，
  客户端在 `/track` 下始终拿到 HTTP 200 的可用答复（v1 也不可用时 502）；
  `/snapshot` 下客户端可能收到 304（条件命中）或 200（完整正文），
  上游整体不可用时返回 502。
- 在途请求跨越“停止 + 重开”时，返回按携带的旧 `round_id` 识别为迟到结果，
  在查询表标记 `stale_round_ignored`，不影响新轮计数。
- 快照接口按需求只处理单个 `If-None-Match` 标签；浏览器端标签缓存位于
  localStorage，仅用于模拟网点程序的本地快照，不属于网关缓存。
