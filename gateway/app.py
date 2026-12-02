"""灰度网关 FastAPI 应用。

职责：
- 对外暴露统一的 /track 查询入口，按灰度状态决定走新版还是旧版；
- 新增 /snapshot 快照入口：支持单个 If-None-Match，网关 ETag 为
  带 (版本, 单号, 上游标签) 命名空间的自描述标签，不缓存正文、重启可判 304；
- 新版报错/超时（含新版条件查询失败后旧版回 304）回落旧版答复，并把该笔记为一次失败；
- 向值班员页面提供试跑开关、故障注入代理、样例轨迹更新代理、状态与逐笔答复版本查询。
"""
from __future__ import annotations

import json
import os
import time
from contextlib import asynccontextmanager
from typing import Any, Optional

import httpx
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import FileResponse, JSONResponse, Response
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from .snapshot_codec import (
    decode_gw_etag,
    encode_gw_etag,
    parse_single_etag_header,
)
from .state import state

V1_BASE = os.getenv("V1_BASE", "http://v1:8000")
V2_BASE = os.getenv("V2_BASE", "http://v2:8000")
V2_TIMEOUT = float(os.getenv("GATEWAY_V2_TIMEOUT", "2.0"))
# 控制面/旧版调用使用较宽松超时；V2_TIMEOUT 只约束试跑中的新版调用
CONTROL_TIMEOUT = 10.0

WEB_DIR = os.path.join(os.path.dirname(os.path.dirname(__file__)), "web")


@asynccontextmanager
async def lifespan(app: FastAPI):
    # 用于试跑分流调用新版：严格超时，超时即回落
    app.state.v2_client = httpx.AsyncClient(timeout=V2_TIMEOUT)
    # 用于旧版回落与故障注入控制面
    app.state.default_client = httpx.AsyncClient(timeout=CONTROL_TIMEOUT)
    yield
    await app.state.v2_client.aclose()
    await app.state.default_client.aclose()


app = FastAPI(title="parcel-gray-gateway", version="1.0.0", lifespan=lifespan)


class SimConfig(BaseModel):
    mode: str = Field(default="normal", pattern="^(normal|error|slow|flaky)$")
    delay: float = Field(default=0.0, ge=0.0, le=60.0)
    error_rate: float = Field(default=1.0, ge=0.0, le=1.0)


async def _call_service(client: httpx.AsyncClient, base: str, tracking_no: str) -> dict:
    resp = await client.get(f"{base}/track", params={"tracking_no": tracking_no})
    resp.raise_for_status()
    return resp.json()


@app.get("/health")
async def health() -> dict:
    return {"status": "ok", "service": "gateway", "v2_timeout_s": V2_TIMEOUT}


@app.get("/track")
async def track(tracking_no: str = Query(..., description="包裹单号")) -> dict[str, Any]:
    """统一查件入口。答复中带 answered_by 标明实际答复版本。"""
    started = time.perf_counter()
    round_id, target = await state.reserve()

    if target == "v1":
        try:
            payload = await _call_service(app.state.default_client, V1_BASE, tracking_no)
        except httpx.HTTPError as exc:  # 旧版本身不可用属于基础设施故障，直接 502
            raise HTTPException(status_code=502, detail=f"v1 service error: {exc}") from exc
        elapsed = int((time.perf_counter() - started) * 1000)
        await state.record_outcome(
            round_id, tracking_no, "v1", "v1", False, 200, elapsed, "direct_v1"
        )
        return {
            "tracking_no": tracking_no,
            "round_id": round_id,
            "target": "v1",
            "answered_by": "v1",
            "fallback": False,
            "elapsed_ms": elapsed,
            "data": payload,
        }

    # target == v2：试跑分流或全量切换后的查询
    v2_client: httpx.AsyncClient = app.state.v2_client
    fallback = False
    detail = "v2_ok"
    http_status = 200
    try:
        payload = await _call_service(v2_client, V2_BASE, tracking_no)
        answered_by = "v2"
    except httpx.TimeoutException:
        fallback = True
        detail = f"v2_timeout(>{V2_TIMEOUT}s)->fallback_v1"
        payload = await _fallback_v1(app.state.default_client, tracking_no)
        answered_by = "v1"
        http_status = 200  # 客户端仍拿到成功答复，只是来自旧版
    except httpx.HTTPStatusError as exc:
        fallback = True
        detail = f"v2_http_{exc.response.status_code}->fallback_v1"
        payload = await _fallback_v1(app.state.default_client, tracking_no)
        answered_by = "v1"
    except httpx.HTTPError as exc:
        fallback = True
        detail = f"v2_error:{type(exc).__name__}->fallback_v1"
        payload = await _fallback_v1(app.state.default_client, tracking_no)
        answered_by = "v1"

    elapsed = int((time.perf_counter() - started) * 1000)
    await state.record_outcome(
        round_id, tracking_no, "v2", answered_by, fallback, http_status, elapsed, detail
    )
    return {
        "tracking_no": tracking_no,
        "round_id": round_id,
        "target": "v2",
        "answered_by": answered_by,
        "fallback": fallback,
        "elapsed_ms": elapsed,
        "data": payload,
    }


async def _fallback_v1(client: httpx.AsyncClient, tracking_no: str) -> dict:
    try:
        return await _call_service(client, V1_BASE, tracking_no)
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=502, detail=f"fallback v1 also failed: {exc}") from exc


# ---------------- 快照接口（ETag / If-None-Match） ----------------
#
# 网关不缓存快照正文：网关 ETag 是自描述的命名空间标签
# （见 gateway/snapshot_codec.py），条件判断通过向上游发条件请求完成，
# 因此网关刚重启也能凭客户端旧标签得到正确的 304。

SNAPSHOT_CACHE_CONTROL = "private, max-age=0, must-revalidate"


def _attempt_record(
    version: str, status: int, conditional: bool, etag: Optional[str]
) -> dict[str, Any]:
    rec: dict[str, Any] = {"version": version, "status": status, "conditional": conditional}
    if etag:
        rec["etag"] = etag
    return rec


def _snapshot_headers(
    *,
    etag: str,
    target: str,
    answered_by: str,
    fallback: bool,
    round_id: Optional[int],
    elapsed_ms: int,
    upstream_status: int,
    upstream_etag: Optional[str],
    attempts: list[dict[str, Any]],
) -> dict[str, str]:
    """快照响应的诊断头：页面与自测据此显示上下游响应状态。"""
    return {
        "ETag": etag,
        "Cache-Control": SNAPSHOT_CACHE_CONTROL,
        "X-Target": target,
        "X-Answered-By": answered_by,
        "X-Fallback": "true" if fallback else "false",
        "X-Round-Id": "" if round_id is None else str(round_id),
        "X-Elapsed-Ms": str(elapsed_ms),
        "X-Upstream-Status": str(upstream_status),
        "X-Upstream-Etag": upstream_etag or "",
        "X-Attempts": json.dumps(attempts, separators=(",", ":")),
    }


def _snapshot_full_response(
    *,
    tracking_no: str,
    answered_by: str,
    payload: dict[str, Any],
    gw_etag: str,
    headers: dict[str, str],
) -> JSONResponse:
    # 正文三要素：单号 tracking_no、轨迹 events/status（同时保留完整上游文档
    # trajectory）、实际答复版本 answered_by。
    body = {
        "tracking_no": tracking_no,
        "answered_by": answered_by,
        "etag": gw_etag,
        "status": payload.get("status"),
        "events": payload.get("events", []),
        "trajectory": payload,
    }
    return JSONResponse(status_code=200, content=body, headers=headers)


def _snapshot_304_response(client_tag: str, headers: dict[str, str]) -> Response:
    # 304 无正文；当前网关标签即客户端携带且仍有效的那个标签
    headers = dict(headers)
    headers["ETag"] = client_tag
    return Response(status_code=304, headers=headers)


@app.get("/snapshot")
async def snapshot(
    request: Request,
    tracking_no: str = Query(..., description="包裹单号"),
) -> Response:
    """快照查件入口，支持单个 ``If-None-Match`` 标签。

    流程：
    1. 仍按灰度规则 ``state.reserve()`` 决定本次首选 v1/v2；
    2. 解码客户端网关标签，只有当标签命名空间 ``(版本, 单号)`` 与本次
       实际发起的上游一致时，才把其中的上游标签用于条件查询；
       版本或单号对不上（含上游标签重号）时无条件拉正文并重新签发 ETag；
    3. 上游 304 -> 网关 304（省正文）；上游 200 -> 完整快照正文 + 新 ETag；
    4. 首选 v2 失败回落 v1 时同样做命名空间匹配的条件查询；
       v1 回 304 客户端收 304，但灰度登记仍算新版一次失败。
    """
    started = time.perf_counter()
    client_tag = parse_single_etag_header(request.headers.get("if-none-match"))
    mapping = decode_gw_etag(client_tag) if client_tag else None

    round_id, target = await state.reserve()
    attempts: list[dict[str, Any]] = []

    async def upstream_attempt(
        version: str, client: httpx.AsyncClient, base: str
    ) -> httpx.Response:
        """调用一次上游 /track；命名空间相符才携带映射到的上游标签。"""
        cond_etag: Optional[str] = None
        if mapping is not None and mapping["v"] == version and mapping["n"] == tracking_no:
            cond_etag = mapping["e"]  # 上游原始 ETag（含外层引号）
        resp = await client.get(
            f"{base}/track",
            params={"tracking_no": tracking_no},
            headers={"If-None-Match": cond_etag} if cond_etag else None,
        )
        attempts.append(
            _attempt_record(
                version,
                resp.status_code,
                cond_etag is not None,
                resp.headers.get("etag"),
            )
        )
        return resp

    def elapsed_ms() -> int:
        return int((time.perf_counter() - started) * 1000)

    def was_conditional(version: str) -> bool:
        return any(a["version"] == version and a["conditional"] for a in attempts)

    # ---------------- 首选旧版 ----------------
    if target == "v1":
        try:
            resp = await upstream_attempt("v1", app.state.default_client, V1_BASE)
        except httpx.HTTPError as exc:  # 旧版本身不可用属于基础设施故障
            raise HTTPException(status_code=502, detail=f"v1 service error: {exc}") from exc

        ms = elapsed_ms()
        if resp.status_code == 304:
            await state.record_outcome(
                round_id, tracking_no, "v1", "v1", False, 304, ms,
                "snapshot_v1_304",
                kind="snapshot", upstream_status=304, conditional=True, etag_hit=True,
            )
            headers = _snapshot_headers(
                etag=client_tag or "", target="v1", answered_by="v1", fallback=False,
                round_id=round_id, elapsed_ms=ms, upstream_status=304,
                upstream_etag=resp.headers.get("etag"), attempts=attempts,
            )
            return _snapshot_304_response(client_tag or "", headers)

        resp.raise_for_status()
        payload = resp.json()
        up_etag = resp.headers.get("etag")
        if not up_etag:
            raise HTTPException(status_code=502, detail="v1 response missing ETag")
        gw_etag = encode_gw_etag("v1", tracking_no, up_etag)
        await state.record_outcome(
            round_id, tracking_no, "v1", "v1", False, 200, ms,
            "snapshot_v1_full",
            kind="snapshot", upstream_status=200, conditional=was_conditional("v1"),
        )
        headers = _snapshot_headers(
            etag=gw_etag, target="v1", answered_by="v1", fallback=False,
            round_id=round_id, elapsed_ms=ms, upstream_status=200,
            upstream_etag=up_etag, attempts=attempts,
        )
        return _snapshot_full_response(
            tracking_no=tracking_no, answered_by="v1", payload=payload,
            gw_etag=gw_etag, headers=headers,
        )

    # ---------------- 首选新版（试跑配额 / 全量切换） ----------------
    v2_client: httpx.AsyncClient = app.state.v2_client
    detail = "snapshot_v2_ok"
    try:
        resp = await upstream_attempt("v2", v2_client, V2_BASE)
        if resp.status_code == 304:
            # 新版条件查询命中：省了新版正文，仍记一次试跑成功
            ms = elapsed_ms()
            await state.record_outcome(
                round_id, tracking_no, "v2", "v2", False, 304, ms,
                "snapshot_v2_304",
                kind="snapshot", upstream_status=304, conditional=True, etag_hit=True,
            )
            headers = _snapshot_headers(
                etag=client_tag or "", target="v2", answered_by="v2", fallback=False,
                round_id=round_id, elapsed_ms=ms, upstream_status=304,
                upstream_etag=resp.headers.get("etag"), attempts=attempts,
            )
            return _snapshot_304_response(client_tag or "", headers)

        resp.raise_for_status()  # 5xx 在此抛 HTTPStatusError -> 回落
        payload = resp.json()
        up_etag = resp.headers.get("etag")
        if not up_etag:
            raise HTTPException(status_code=502, detail="v2 response missing ETag")
        gw_etag = encode_gw_etag("v2", tracking_no, up_etag)
        ms = elapsed_ms()
        await state.record_outcome(
            round_id, tracking_no, "v2", "v2", False, 200, ms,
            "snapshot_v2_full",
            kind="snapshot", upstream_status=200, conditional=was_conditional("v2"),
        )
        headers = _snapshot_headers(
            etag=gw_etag, target="v2", answered_by="v2", fallback=False,
            round_id=round_id, elapsed_ms=ms, upstream_status=200,
            upstream_etag=up_etag, attempts=attempts,
        )
        return _snapshot_full_response(
            tracking_no=tracking_no, answered_by="v2", payload=payload,
            gw_etag=gw_etag, headers=headers,
        )
    except httpx.TimeoutException:
        detail = f"snapshot_v2_timeout(>{V2_TIMEOUT}s)->fallback_v1"
    except httpx.HTTPStatusError as exc:
        detail = f"snapshot_v2_http_{exc.response.status_code}->fallback_v1"
    except httpx.HTTPError as exc:
        detail = f"snapshot_v2_error:{type(exc).__name__}->fallback_v1"

    # ---------------- 新版失败 -> 回落旧版（旧版同样支持条件查询） ----------------
    try:
        fb_resp = await upstream_attempt("v1", app.state.default_client, V1_BASE)
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=502, detail=f"fallback v1 also failed: {exc}") from exc

    ms = elapsed_ms()
    if fb_resp.status_code == 304:
        # 客户端标签正好对应 (v1, 单号) 的上游标签且旧版轨迹未变：
        # 客户端快照与上次一致 -> 304；但首选 v2 失败，灰度仍计一次失败。
        await state.record_outcome(
            round_id, tracking_no, "v2", "v1", True, 304, ms,
            detail + "|v1_304",
            kind="snapshot", upstream_status=304, conditional=True, etag_hit=True,
        )
        headers = _snapshot_headers(
            etag=client_tag or "", target="v2", answered_by="v1", fallback=True,
            round_id=round_id, elapsed_ms=ms, upstream_status=304,
            upstream_etag=fb_resp.headers.get("etag"), attempts=attempts,
        )
        return _snapshot_304_response(client_tag or "", headers)

    fb_resp.raise_for_status()
    payload = fb_resp.json()
    up_etag = fb_resp.headers.get("etag")
    if not up_etag:
        raise HTTPException(status_code=502, detail="fallback v1 response missing ETag")
    gw_etag = encode_gw_etag("v1", tracking_no, up_etag)
    await state.record_outcome(
        round_id, tracking_no, "v2", "v1", True, 200, ms,
        detail + "|v1_full",
        kind="snapshot", upstream_status=200, conditional=was_conditional("v1"),
    )
    headers = _snapshot_headers(
        etag=gw_etag, target="v2", answered_by="v1", fallback=True,
        round_id=round_id, elapsed_ms=ms, upstream_status=200,
        upstream_etag=up_etag, attempts=attempts,
    )
    return _snapshot_full_response(
        tracking_no=tracking_no, answered_by="v1", payload=payload,
        gw_etag=gw_etag, headers=headers,
    )


# ---------------- 灰度控制 ----------------
@app.get("/api/status")
async def get_status() -> dict:
    snap = state.snapshot()
    snap["v2_timeout_s"] = V2_TIMEOUT
    return snap


@app.post("/api/trial/start")
async def start_trial() -> dict:
    r = await state.start_trial()
    return {"ok": True, "round_id": r.round_id, "mode": r.mode.value}


@app.post("/api/trial/stop")
async def stop_trial() -> dict:
    r = await state.stop_trial()
    if r is None:
        raise HTTPException(status_code=409, detail="没有进行中的试跑")
    return {
        "ok": True,
        "round_id": r.round_id,
        "mode": r.mode.value,
        "reason": r.end_reason,
        "changed": r.end_reason in ("manual_stop",),  # 已停止时重复调用为幂等 no-op
    }


@app.get("/api/simulate")
async def get_simulate() -> dict:
    resp = await app.state.default_client.get(f"{V2_BASE}/control/simulate")
    resp.raise_for_status()
    return resp.json()


@app.post("/api/simulate")
async def set_simulate(cfg: SimConfig) -> dict:
    resp = await app.state.default_client.post(
        f"{V2_BASE}/control/simulate", json=cfg.model_dump()
    )
    resp.raise_for_status()
    return resp.json()


@app.post("/api/simulate/reset")
async def reset_simulate() -> dict:
    resp = await app.state.default_client.post(f"{V2_BASE}/control/reset")
    resp.raise_for_status()
    return resp.json()


# ---------------- 样例轨迹更新代理（值班员快照页面用） ----------------
class SnapshotTrackUpdate(BaseModel):
    tracking_no: str = Field(..., min_length=1)
    desc: Optional[str] = None
    location: Optional[str] = None
    time: Optional[str] = None
    status: Optional[str] = None
    events: Optional[list[dict[str, Any]]] = None
    target: str = Field(default="both", pattern="^(both|v1|v2)$")


class SnapshotTrackReset(BaseModel):
    tracking_no: str = Field(..., min_length=1)
    target: str = Field(default="both", pattern="^(both|v1|v2)$")


def _upstream_targets(target: str) -> list[tuple[str, str]]:
    if target == "v1":
        return [("v1", V1_BASE)]
    if target == "v2":
        return [("v2", V2_BASE)]
    return [("v1", V1_BASE), ("v2", V2_BASE)]


@app.post("/api/snapshot/update")
async def snapshot_update(cfg: SnapshotTrackUpdate) -> dict:
    """把轨迹更新转发给所选版本样例服务。

    默认 ``target=both`` 同时更新两版同一单号，这样无论灰度把快照查询
    选到哪一版，携旧标签复查都能观察到正文变化。
    """
    payload = cfg.model_dump(exclude={"target"})
    results: dict[str, Any] = {}
    for version, base in _upstream_targets(cfg.target):
        resp = await app.state.default_client.post(
            f"{base}/control/track/update", json=payload
        )
        resp.raise_for_status()
        results[version] = resp.json()
    return {"ok": True, "target": cfg.target, "results": results}


@app.post("/api/snapshot/reset")
async def snapshot_reset(cfg: SnapshotTrackReset) -> dict:
    """把所选版本（默认两版）的单号轨迹重置为初始稳定样例。"""
    payload = {"tracking_no": cfg.tracking_no}
    results: dict[str, Any] = {}
    for version, base in _upstream_targets(cfg.target):
        resp = await app.state.default_client.post(
            f"{base}/control/track/reset", json=payload
        )
        resp.raise_for_status()
        results[version] = resp.json()
    return {"ok": True, "target": cfg.target, "results": results}


# ---------------- 值班员页面 ----------------
@app.get("/")
async def index() -> FileResponse:
    return FileResponse(os.path.join(WEB_DIR, "index.html"))


app.mount("/static", StaticFiles(directory=WEB_DIR), name="static")
