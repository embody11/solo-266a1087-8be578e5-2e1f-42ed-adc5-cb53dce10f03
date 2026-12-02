"""两版样例服务共用的稳定轨迹快照存储与条件标签工具。

设计约定（对应快照接口需求）：

1. 每个 ``tracking_no`` 在进程内保存一份“轨迹快照”（status + events），
   只有调用 ``/control/track/update`` 才会改变；重复查询返回逐字节稳定的正文，
   因此同一资源正文未变时 ETag 不变，正文改变时 ETag 必变。
2. ETag 由“轨迹内容”（status + events 的规范化 JSON）的 SHA-256 派生，
   刻意不包含 service_version / tracking_no：不同版本或不同单号只要持有
   相同轨迹内容，上游 ETag 字符串就可能重号。网关侧通过带
   ``(version, tracking_no)`` 命名空间的复合 ETag 消除歧义，
   不会把 A 资源的标签发给 B 资源。
3. 条件查询只支持单个精确 ``If-None-Match`` 标签；多标签列表与 ``*``
   一律按不匹配处理（回 200 完整正文）。
"""
from __future__ import annotations

import hashlib
import json
import threading
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Optional


def now_iso() -> str:
    """更新轨迹时使用的当前时间（仅在内容变化时写入一次）。"""
    return datetime.now(timezone.utc).isoformat()


def canonical_trajectory_bytes(status: str, events: list[dict[str, Any]]) -> bytes:
    """轨迹内容的规范化字节：键排序、无空白、UTF-8，保证同源内容哈希稳定。"""
    doc = {"status": status, "events": events}
    return json.dumps(
        doc, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")


def trajectory_etag(status: str, events: list[dict[str, Any]]) -> str:
    """返回带引号的强 ETag，例如 ``"tr-9f86d081884c7d65"``。"""
    digest = hashlib.sha256(
        canonical_trajectory_bytes(status, events)
    ).hexdigest()
    return f'"tr-{digest[:24]}"'


def parse_single_etag_header(header_value: Optional[str]) -> Optional[str]:
    """从 ``If-None-Match`` 头中取出唯一一个带引号的标签。

    不支持多标签（逗号分隔）与 ``*``；无法识别时返回 None，
    调用方按“无条件查询”处理。
    """
    if not header_value:
        return None
    value = header_value.strip()
    if not value or value == "*" or "," in value:
        return None
    if len(value) < 2 or value[0] != '"' or value[-1] != '"':
        return None
    return value


def if_none_match_matches(header_value: Optional[str], etag: str) -> bool:
    """单个标签与当前 ETag 精确相等才视为命中。"""
    tag = parse_single_etag_header(header_value)
    return tag is not None and tag == etag


@dataclass(frozen=True)
class Flavor:
    """各版本样例服务的文案风味（保留 v1/v2 既有区别）。"""

    version: str
    hub_location: str
    station_location: str
    first_desc: str
    second_desc: str

    def seed_events(self) -> list[dict[str, str]]:
        # 固定时间戳的初始轨迹：懒加载 / 服务重启后重新播种都得到同一正文与 ETag。
        return [
            {
                "time": "2026-11-20T08:30:00+08:00",
                "location": self.hub_location,
                "desc": self.first_desc,
            },
            {
                "time": "2026-11-20T14:05:00+08:00",
                "location": self.station_location,
                "desc": self.second_desc,
            },
        ]


@dataclass
class TrackSnapshot:
    tracking_no: str
    status: str = "in_transit"
    events: list[dict[str, Any]] = field(default_factory=list)
    revision: int = 0


class TrackStore:
    """线程安全的单号 -> 轨迹快照存储（单进程样例服务）。"""

    def __init__(self, flavor: Flavor) -> None:
        self.flavor = flavor
        self._lock = threading.RLock()
        self._items: dict[str, TrackSnapshot] = {}

    def _seed_locked(self, tracking_no: str) -> TrackSnapshot:
        snap = TrackSnapshot(
            tracking_no=tracking_no,
            events=self.flavor.seed_events(),
            revision=0,
        )
        self._items[tracking_no] = snap
        return snap

    def get(self, tracking_no: str) -> TrackSnapshot:
        """获取快照；单号首次出现时播种稳定的初始轨迹。"""
        with self._lock:
            snap = self._items.get(tracking_no)
            if snap is None:
                snap = self._seed_locked(tracking_no)
            return snap

    def etag(self, snap: TrackSnapshot) -> str:
        return trajectory_etag(snap.status, snap.events)

    def track_body(self, tracking_no: str, hostname: str) -> dict[str, Any]:
        """构造既有 /track 响应形状（保持老测试与页面兼容）。"""
        snap = self.get(tracking_no)
        return {
            "tracking_no": tracking_no,
            "service_version": self.flavor.version,
            "status": snap.status,
            "events": [dict(event) for event in snap.events],
            "served_by": f"{self.flavor.version}-{hostname}",
            "revision": snap.revision,
        }

    def append_event(
        self,
        tracking_no: str,
        desc: str,
        location: Optional[str] = None,
        at: Optional[str] = None,
        status: Optional[str] = None,
    ) -> TrackSnapshot:
        """追加一条轨迹（网页“更新样例轨迹”走这里）。"""
        with self._lock:
            snap = self.get(tracking_no)
            snap.events.append(
                {
                    "time": at or now_iso(),
                    "location": location or self.flavor.station_location,
                    "desc": desc,
                }
            )
            if status:
                snap.status = status
            snap.revision += 1
            return snap

    def replace_events(
        self,
        tracking_no: str,
        events: list[dict[str, Any]],
        status: Optional[str] = None,
    ) -> TrackSnapshot:
        """全量替换轨迹事件（自测对齐两版内容、制造标签重号时使用）。"""
        with self._lock:
            snap = self.get(tracking_no)
            snap.events = [
                {
                    "time": str(event["time"]),
                    "location": str(event["location"]),
                    "desc": str(event["desc"]),
                }
                for event in events
            ]
            if status:
                snap.status = status
            snap.revision += 1
            return snap

    def reset(self, tracking_no: str) -> TrackSnapshot:
        """删除该单号的更新结果并重新播种初始轨迹。"""
        with self._lock:
            self._items.pop(tracking_no, None)
            return self._seed_locked(tracking_no)
