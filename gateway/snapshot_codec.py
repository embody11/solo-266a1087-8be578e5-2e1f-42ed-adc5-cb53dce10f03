"""网关快照 ETag 编解码（无状态、重启安全）。

网关对快照接口的承诺是“不缓存快照正文”，也不维护需要持久化的
“客户端标签 -> 上游标签”登记表。因此网关下发给网点的 ETag 本身就是
一个自描述、可还原的命名空间标签：

    ETag: "gw-<base64url(json)>"
    json = {"v": "v1|v2", "n": 单号, "e": 上游原始 ETag（含引号）}

这样做解决三个问题：

1. **标签重号**：两版服务、不同单号的上游 ETag 可能是相同字符串
   （内容哈希只覆盖轨迹内容）。网关标签把上游标签限定在
   ``(version, tracking_no)`` 命名空间内，相同的 ``e`` 在不同命名空间下
   产生不同的网关 ETag；转发条件请求前也会校验命名空间与本次灰度所选
   版本及单号一致，绝不会把 A 资源的标签发给 B 资源。
2. **重启判 304**：网关重启后内存状态清空，但客户端仍持有旧的
   ``"gw-..."`` 标签；网关解码出上游标签后直接向上游做条件查询，
   上游轨迹未变即回 304，网关据此回 304，无需任何正文或映射缓存。
3. **正文变更即标签变更**：网关标签是 ``(实际答复版本, 单号, 上游标签)``
   的确定性编码；上游轨迹变化 -> 上游 ETag 变化；灰度切换或回落导致
   实际答复版本变化 -> ``v`` 变化。任一变化都会产生新的网关 ETag。

注意：客户端回传的 ``If-None-Match`` 按 RFC 是带引号的单个 ETag；
本模块只处理单个标签，多标签列表与 ``*`` 由调用方按无条件查询处理。
"""
from __future__ import annotations

import base64
import json
from typing import Any, Optional

GW_TAG_PREFIX = "gw-"
SUPPORTED_VERSIONS = ("v1", "v2")


def encode_gw_etag(answered_by: str, tracking_no: str, upstream_etag: str) -> str:
    """把命名空间三元组编码为网关 ETag 头值（含外层双引号）。"""
    if answered_by not in SUPPORTED_VERSIONS:
        raise ValueError(f"unsupported answered_by: {answered_by!r}")
    if not tracking_no:
        raise ValueError("tracking_no must not be empty")
    if not upstream_etag:
        raise ValueError("upstream_etag must not be empty")
    payload = {"v": answered_by, "n": tracking_no, "e": upstream_etag}
    raw = json.dumps(
        payload, ensure_ascii=False, separators=(",", ":")
    ).encode("utf-8")
    token = base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")
    return f'"{GW_TAG_PREFIX}{token}"'


def parse_single_etag_header(header_value: Optional[str]) -> Optional[str]:
    """取出 ``If-None-Match`` 头中唯一一个带引号标签的原始值。

    不支持多标签（逗号分隔）与 ``*``；无法识别时返回 None。
    """
    if not header_value:
        return None
    value = header_value.strip()
    if not value or value == "*" or "," in value:
        return None
    if len(value) < 2 or value[0] != '"' or value[-1] != '"':
        return None
    return value


def decode_gw_etag(tag: Optional[str]) -> Optional[dict[str, str]]:
    """解码网关 ETag；不是本网关签发或内容非法时返回 None。

    返回 ``{"v": 版本, "n": 单号, "e": 上游原始 ETag（含引号）}``。
    """
    if not tag:
        return None
    value = tag.strip()
    if len(value) < 2 or value[0] != '"' or value[-1] != '"':
        return None
    inner = value[1:-1]
    if not inner.startswith(GW_TAG_PREFIX):
        return None
    token = inner[len(GW_TAG_PREFIX):]
    if not token:
        return None
    try:
        padded = token + "=" * (-len(token) % 4)
        raw = base64.urlsafe_b64decode(padded.encode("ascii"))
        data: Any = json.loads(raw.decode("utf-8"))
    except (ValueError, UnicodeDecodeError, json.JSONDecodeError):
        return None
    if not isinstance(data, dict):
        return None
    version = data.get("v")
    tracking_no = data.get("n")
    upstream_etag = data.get("e")
    if version not in SUPPORTED_VERSIONS:
        return None
    if not isinstance(tracking_no, str) or not tracking_no:
        return None
    if not isinstance(upstream_etag, str) or not upstream_etag:
        return None
    return {"v": version, "n": tracking_no, "e": upstream_etag}
