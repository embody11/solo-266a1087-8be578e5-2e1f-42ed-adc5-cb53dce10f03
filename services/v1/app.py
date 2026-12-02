"""旧版 (v1) 包裹轨迹样例服务。

行为固定：总是成功返回旧版格式的轨迹数据，不接受故障注入。

快照能力（与 v2 对齐）：
- 轨迹按单号保存在进程内，内容稳定，可通过 ``POST /control/track/update``
  追加/替换，或 ``POST /control/track/reset`` 重置；
- ``GET /track`` 支持单个 ``If-None-Match``：轨迹未变回 304（无正文）+ ETag，
  轨迹变化或未带标签回 200 完整正文 + 新 ETag。
"""
from __future__ import annotations

import os
from datetime import datetime, timezone
from typing import Any, Optional

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse, Response
from pydantic import BaseModel, Field

from services.track_store import (
    Flavor,
    TrackStore,
    if_none_match_matches,
)

SERVICE_VERSION = "v1"

app = FastAPI(title="parcel-tracking-v1", version="1.1.0")

STARTED_AT = datetime.now(timezone.utc).isoformat()
HOSTNAME = os.getenv("HOSTNAME", "local")

store = TrackStore(
    Flavor(
        version=SERVICE_VERSION,
        hub_location="旧版-杭州转运中心",
        station_location="旧版-上海派送站",
        first_desc="包裹已发出",
        second_desc="运输中",
    )
)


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


@app.get("/health")
def health() -> dict:
    return {"status": "ok", "service": SERVICE_VERSION, "started_at": STARTED_AT}


def _track_response(tracking_no: str, request: Request) -> JSONResponse:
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


@app.get("/track")
def track(request: Request, tracking_no: str = Query(..., description="包裹单号")) -> JSONResponse:
    """旧版轨迹查询；支持 ETag 条件查询。"""
    return _track_response(tracking_no, request)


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
