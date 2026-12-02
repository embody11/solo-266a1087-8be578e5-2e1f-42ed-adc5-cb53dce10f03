"""新版 (v2) 包裹轨迹样例服务。

支持故障注入，便于灰度试跑演练：
  normal : 正常返回
  error  : 直接返回 HTTP 500
  slow   : 延迟指定秒数后正常返回（可用来触发网关侧超时）
  flaky  : 按概率返回 500，否则正常返回

快照能力（与 v1 对齐）：
- 轨迹按单号保存在进程内，内容稳定，可通过 ``POST /control/track/update``
  追加/替换，或 ``POST /control/track/reset`` 重置；
- ``GET /track`` 支持单个 ``If-None-Match``：轨迹未变回 304 + ETag，
  轨迹变化或未带标签回 200 完整正文 + 新 ETag；
- 故障注入优先于条件判断生效：注入 error/slow/flaky 时，即使标签匹配
  也会先报错/延迟，用于演练“新版失败 -> 回落旧版（旧版可能回 304）”。

控制方式：POST /control/simulate，GET /control/simulate，POST /control/reset；
轨迹控制：POST /control/track/update，POST /control/track/reset。
"""
from __future__ import annotations

import asyncio
import os
import random
from datetime import datetime, timezone
from typing import Any, Literal, Optional

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse, Response
from pydantic import BaseModel, Field

from services.track_store import (
    Flavor,
    TrackStore,
    if_none_match_matches,
)

SERVICE_VERSION = "v2"

SimMode = Literal["normal", "error", "slow", "flaky"]


class SimConfig(BaseModel):
    mode: SimMode = "normal"
    delay: float = Field(default=0.0, ge=0.0, le=60.0, description="slow 模式下的延迟秒数")
    error_rate: float = Field(default=1.0, ge=0.0, le=1.0, description="flaky 模式报错概率 0~1")


class TrackEventIn(BaseModel):
    time: Optional[str] = None
    location: Optional[str] = None
    desc: str = Field(..., min_length=1)


class TrackUpdate(BaseModel):
    tracking_no: str = Field(..., min_length=1)
    desc: Optional[str] = Field(default=None, min_length=1)
    location: Optional[str] = None
    time: Optional[str] = None
    status: Optional[str] = None
    # 全量替换事件列表（用于对齐两版轨迹、制造上游标签重号）
    events: Optional[list[TrackEventIn]] = None


class TrackReset(BaseModel):
    tracking_no: str = Field(..., min_length=1)


app = FastAPI(title="parcel-tracking-v2", version="2.1.0")

STARTED_AT = datetime.now(timezone.utc).isoformat()
HOSTNAME = os.getenv("HOSTNAME", "local")

# 单进程内的故障注入状态
_state: SimConfig = SimConfig()

store = TrackStore(
    Flavor(
        version=SERVICE_VERSION,
        hub_location="新版-杭州智慧转运中心",
        station_location="新版-上海派送站",
        first_desc="包裹已发出（新版轨迹）",
        second_desc="运输中（实时位置已更新）",
    )
)


@app.get("/health")
def health() -> dict:
    return {
        "status": "ok",
        "service": SERVICE_VERSION,
        "started_at": STARTED_AT,
        "simulation": _state.model_dump(),
    }


@app.get("/control/simulate")
def get_simulation() -> dict:
    return _state.model_dump()


@app.post("/control/simulate")
def set_simulation(cfg: SimConfig) -> dict:
    global _state
    _state = cfg
    return {"applied": True, "simulation": _state.model_dump()}


@app.post("/control/reset")
def reset_simulation() -> dict:
    global _state
    _state = SimConfig()
    return {"applied": True, "simulation": _state.model_dump()}


def _control_payload(tracking_no: str) -> dict[str, Any]:
    snap = store.get(tracking_no)
    etag = store.etag(snap)
    body = store.track_body(tracking_no, HOSTNAME)
    body["etag"] = etag
    return {
        "applied": True,
        "tracking_no": tracking_no,
        "service_version": SERVICE_VERSION,
        "revision": snap.revision,
        "etag": etag,
        "track": body,
    }


@app.post("/control/track/update")
def update_track(cfg: TrackUpdate) -> dict:
    """更新某单号的稳定轨迹：追加一条事件，或用 events 全量替换。"""
    if cfg.events is not None:
        store.replace_events(
            cfg.tracking_no,
            [event.model_dump(exclude_none=True) for event in cfg.events],
            status=cfg.status,
        )
    else:
        if not cfg.desc:
            raise HTTPException(
                status_code=422, detail="desc 与 events 至少需要提供一个"
            )
        store.append_event(
            cfg.tracking_no,
            desc=cfg.desc,
            location=cfg.location,
            at=cfg.time,
            status=cfg.status,
        )
    return _control_payload(cfg.tracking_no)


@app.post("/control/track/reset")
def reset_track(cfg: TrackReset) -> dict:
    """把某单号的轨迹恢复为初始稳定样例。"""
    store.reset(cfg.tracking_no)
    return _control_payload(cfg.tracking_no)


@app.get("/track")
async def track(
    request: Request,
    tracking_no: str = Query(..., description="包裹单号"),
) -> JSONResponse:
    # 故障注入优先：保证灰度演练中 error/slow/flaky 对条件请求同样生效
    if _state.mode == "slow" and _state.delay > 0:
        await asyncio.sleep(_state.delay)

    if _state.mode == "error":
        raise HTTPException(status_code=500, detail="v2 injected error")

    if _state.mode == "flaky" and random.random() < _state.error_rate:
        raise HTTPException(status_code=500, detail="v2 injected flaky error")

    snap = store.get(tracking_no)
    etag = store.etag(snap)

    if if_none_match_matches(request.headers.get("if-none-match"), etag):
        return Response(
            status_code=304,
            headers={"ETag": etag, "X-Track-Service": SERVICE_VERSION},
        )

    body = store.track_body(tracking_no, HOSTNAME)
    body["etag"] = etag
    return JSONResponse(
        content=body,
        status_code=200,
        headers={"ETag": etag, "X-Track-Service": SERVICE_VERSION},
    )
