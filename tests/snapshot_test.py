"""快照接口端到端自测：ETag 条件查询 + 标签重号 + 回落登记 + 网关重启。

用法：
  python tests/snapshot_test.py
脚本会在本机自动拉起 v1 / v2 / gateway 三个 uvicorn 进程
（默认 19001/19002/19000 端口，可用 SNAP_PORT_* 环境变量覆盖），
全部断言通过后退出码为 0。

覆盖场景：
  A. 基础快照：首次 200+ETag，携标签 304；轨迹更新后旧标签 -> 200 新正文；
     重复查询标签与正文稳定；非法标签按无条件处理。
  B. 标签重号：v1/v2 不同版本、不同单号持有相同轨迹内容时上游 ETag 相同；
     网关复合标签按 (版本,单号) 命名空间区分，错配命名空间绝不转发旧标签，
     不会被重号标签骗出错误的 304。
  C. 灰度计数：试跑中新版条件查询回 304 -> 记一次试跑成功。
  D. 回落登记：新版 500 失败后，旧版凭客户端标签条件查询回 304，
     客户端收 304，但该笔仍计新版一次失败并推进失败计数。
  E. 重启查件：杀掉并重启网关（内存状态清空、不缓存正文），
     客户端持旧网关标签仍能得到 304；跨版本旧标签在重启后不会误判 304。
  F. 网页使用的轨迹更新/重置代理（可双写两版、可只写一版）。
  G. 网关 ETag 编解码单元检查。
  H. 旧 /track 入口在新上游下仍正常。
"""
from __future__ import annotations

import asyncio
import os
import signal
import socket
import subprocess
import sys
import time

import httpx

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from gateway.snapshot_codec import (  # noqa: E402
    decode_gw_etag,
    encode_gw_etag,
    parse_single_etag_header,
)

PORT_V1 = int(os.getenv("SNAP_PORT_V1", "19001"))
PORT_V2 = int(os.getenv("SNAP_PORT_V2", "19002"))
PORT_GW = int(os.getenv("SNAP_PORT_GW", "19000"))

V1_URL = f"http://127.0.0.1:{PORT_V1}"
V2_URL = f"http://127.0.0.1:{PORT_V2}"
GW_URL = f"http://127.0.0.1:{PORT_GW}"

PASS = "PASS"
FAIL = "FAIL"
results: list[tuple[str, str, str]] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    results.append((PASS if cond else FAIL, name, detail))
    print(f"  [{PASS if cond else FAIL}] {name} {detail}")
    if not cond:
        raise AssertionError(name + " " + detail)


def wait_port(port: int, timeout: float = 20.0, want_open: bool = True) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.settimeout(0.5)
            opened = s.connect_ex(("127.0.0.1", port)) == 0
        if opened == want_open:
            return
        time.sleep(0.2)
    raise RuntimeError(
        f"port {port} {'not ready' if want_open else 'still open'} in {timeout}s"
    )


async def wait_health(client: httpx.AsyncClient, url: str) -> None:
    for _ in range(60):
        try:
            r = await client.get(url + "/health")
            if r.status_code == 200:
                return
        except httpx.HTTPError:
            pass
        await asyncio.sleep(0.3)
    raise RuntimeError(f"{url} health check failed")


def spawn(module: str, port: int, env_extra: dict[str, str] | None = None) -> subprocess.Popen:
    env = dict(os.environ, PYTHONPATH=ROOT)
    if env_extra:
        env.update(env_extra)
    log = open(f"/tmp/snap_{port}.log", "ab")
    return subprocess.Popen(
        [
            sys.executable, "-m", "uvicorn", module,
            "--host", "127.0.0.1", "--port", str(port),
        ],
        cwd=ROOT,
        env=env,
        stdout=log,
        stderr=subprocess.STDOUT,
    )


def spawn_gateway() -> subprocess.Popen:
    return spawn(
        "gateway.app:app",
        PORT_GW,
        env_extra={
            "V1_BASE": V1_URL,
            "V2_BASE": V2_URL,
            "GATEWAY_V2_TIMEOUT": "2.0",
        },
    )


async def snap(
    client: httpx.AsyncClient,
    tn: str,
    tag: str | None = None,
) -> httpx.Response:
    headers = {"If-None-Match": tag} if tag else None
    return await client.get(GW_URL + "/snapshot", params={"tracking_no": tn}, headers=headers)


async def direct_track(
    client: httpx.AsyncClient, base: str, tn: str, tag: str | None = None
) -> httpx.Response:
    headers = {"If-None-Match": tag} if tag else None
    return await client.get(base + "/track", params={"tracking_no": tn}, headers=headers)


async def update_track_direct(
    client: httpx.AsyncClient, base: str, payload: dict
) -> dict:
    r = await client.post(base + "/control/track/update", json=payload)
    r.raise_for_status()
    return r.json()


def attempts_of(r: httpx.Response) -> list[dict]:
    import json

    try:
        return json.loads(r.headers.get("x-attempts") or "[]")
    except json.JSONDecodeError:
        return []


def attempt_for(r: httpx.Response, version: str) -> dict | None:
    for a in attempts_of(r):
        if a.get("version") == version:
            return a
    return None


SHARED_EVENTS = [
    {
        "time": "2026-12-02T10:00:00+08:00",
        "location": "公共中转场",
        "desc": "完全相同的轨迹内容",
    }
]


async def main() -> int:
    v1_proc = spawn("services.v1.app:app", PORT_V1)
    v2_proc = spawn("services.v2.app:app", PORT_V2)
    gw_proc = spawn_gateway()
    try:
        for p in (PORT_V1, PORT_V2, PORT_GW):
            wait_port(p)
        async with httpx.AsyncClient(timeout=15.0) as client:
            await wait_health(client, V1_URL)
            await wait_health(client, V2_URL)
            await wait_health(client, GW_URL)
            print("== 三服务已就绪 ==")

            # ---- 场景 G：编解码单元检查（先跑，不依赖业务状态） ----
            print("[场景G] 网关 ETag 编解码与重号命名空间")
            g1 = encode_gw_etag("v1", "单号-X", '"tr-abc123"')
            g2 = encode_gw_etag("v2", "单号-X", '"tr-abc123"')
            g3 = encode_gw_etag("v1", "单号-Y", '"tr-abc123"')
            check("相同上游标签在不同版本命名空间 -> 网关标签不同", g1 != g2)
            check("相同上游标签在不同单号命名空间 -> 网关标签不同", g1 != g3)
            check("同三元组编码确定性一致", encode_gw_etag("v1", "单号-X", '"tr-abc123"') == g1)
            dec = decode_gw_etag(g1)
            check("网关标签可还原三元组",
                  dec == {"v": "v1", "n": "单号-X", "e": '"tr-abc123"'}, str(dec))
            check("非本网关标签解码为 None", decode_gw_etag('"tr-abc123"') is None)
            check("垃圾标签解码为 None", decode_gw_etag('"zzz"') is None)
            check("* 不支持单个标签解析", parse_single_etag_header("*") is None)
            check("多标签列表不支持", parse_single_etag_header('"a", "b"') is None)
            check("单个引号标签可解析",
                  parse_single_etag_header(f" {g1} ") == g1)

            # ---- 场景 A：基础 200 -> 304 -> 更新 -> 200 -> 304 ----
            print("[场景A] 基础快照条件查询与正文更新")
            await client.post(V2_URL + "/control/reset")
            r = await snap(client, "SNAP-BASIC-1")
            check("首次快照 200", r.status_code == 200, str(r.status_code))
            body = r.json()
            check("正文含单号", body.get("tracking_no") == "SNAP-BASIC-1")
            check("正文含实际答复版本（空闲全旧版）", body.get("answered_by") == "v1",
                  str(body.get("answered_by")))
            check("正文含轨迹 events",
                  isinstance(body.get("trajectory"), dict)
                  and len(body["trajectory"].get("events", [])) == 2)
            check("正文顶层也直接携带轨迹 events/status",
                  len(body.get("events", [])) == 2 and body.get("status") == "in_transit")
            gw_tag = r.headers.get("etag")
            check("响应下发网关 ETag", bool(gw_tag) and gw_tag.startswith('"gw-'), gw_tag or "")
            check("body.etag 与 ETag 头一致", body.get("etag") == gw_tag)
            check("诊断头 X-Answered-By=v1", r.headers.get("x-answered-by") == "v1")

            r304 = await snap(client, "SNAP-BASIC-1", gw_tag)
            check("携上次标签回 304", r304.status_code == 304, str(r304.status_code))
            check("304 无正文", r304.content == b"", repr(r304.content[:40]))
            check("304 回显同一网关标签", r304.headers.get("etag") == gw_tag)
            check("304 上游状态 304", r304.headers.get("x-upstream-status") == "304")
            a_v1 = attempt_for(r304, "v1")
            check("304 尝试记录为 v1 条件命中",
                  a_v1 is not None and a_v1["status"] == 304 and a_v1["conditional"] is True,
                  str(attempts_of(r304)))

            r_garbage = await snap(client, "SNAP-BASIC-1", '"not-a-gw-tag"')
            check("无法识别的标签按无条件查询 -> 200", r_garbage.status_code == 200)
            check("内容未变时重签的网关标签仍相同",
                  r_garbage.headers.get("etag") == gw_tag,
                  f"{r_garbage.headers.get('etag')} vs {gw_tag}")

            upd = await update_track_direct(client, V1_URL, {
                "tracking_no": "SNAP-BASIC-1",
                "desc": "测试追加轨迹",
                "location": "测试地点",
                "time": "2026-12-02T09:00:00+08:00",
            })
            old_up_etag = decode_gw_etag(gw_tag)["e"]
            check("更新接口返回新上游 ETag", upd["etag"] != old_up_etag,
                  f"{upd['etag']} vs {old_up_etag}")

            r_chg = await snap(client, "SNAP-BASIC-1", gw_tag)
            check("轨迹更新后携旧标签 -> 200", r_chg.status_code == 200, str(r_chg.status_code))
            check("更新后网关标签改变", r_chg.headers.get("etag") != gw_tag)
            new_body = r_chg.json()
            descs = [e["desc"] for e in new_body["trajectory"]["events"]]
            check("新正文包含追加轨迹", "测试追加轨迹" in descs, str(descs))
            check("更新后上游状态 200", r_chg.headers.get("x-upstream-status") == "200")
            a_v1 = attempt_for(r_chg, "v1")
            check("更新后那次 v1 是条件请求且上游 200",
                  a_v1 is not None and a_v1["conditional"] is True and a_v1["status"] == 200,
                  str(attempts_of(r_chg)))
            gw_tag2 = r_chg.headers["etag"]

            r_again = await snap(client, "SNAP-BASIC-1", gw_tag2)
            check("新标签再查 -> 304", r_again.status_code == 304)

            # 稳定性：上游重复无条件查询正文/标签逐次一致
            u1 = await direct_track(client, V1_URL, "SNAP-BASIC-1")
            u2 = await direct_track(client, V1_URL, "SNAP-BASIC-1")
            check("同一资源正文未变上游标签不变", u1.headers.get("etag") == u2.headers.get("etag"))
            check("同一资源正文未变响应字节一致", u1.text == u2.text)
            g1a = (await snap(client, "SNAP-BASIC-1")).headers.get("etag")
            g1b = (await snap(client, "SNAP-BASIC-1")).headers.get("etag")
            check("网关重复查询标签稳定", g1a == g1b == gw_tag2)

            # ---- 场景 B：上游标签重号 + 网关命名空间隔离 ----
            print("[场景B] 标签重号：跨版本/跨单号同标签不串用")
            await update_track_direct(client, V1_URL,
                                      {"tracking_no": "COL-SAME", "status": "in_transit",
                                       "events": SHARED_EVENTS})
            await update_track_direct(client, V2_URL,
                                      {"tracking_no": "COL-SAME", "status": "in_transit",
                                       "events": SHARED_EVENTS})
            u_v1 = await direct_track(client, V1_URL, "COL-SAME")
            u_v2 = await direct_track(client, V2_URL, "COL-SAME")
            e_collide = u_v1.headers.get("etag")
            check("同单号跨版本轨迹内容相同 -> 上游 ETag 重号",
                  e_collide == u_v2.headers.get("etag"),
                  f"{e_collide} vs {u_v2.headers.get('etag')}")

            await update_track_direct(client, V1_URL,
                                      {"tracking_no": "COL-A", "events": SHARED_EVENTS})
            await update_track_direct(client, V2_URL,
                                      {"tracking_no": "COL-B", "events": SHARED_EVENTS})
            ea = (await direct_track(client, V1_URL, "COL-A")).headers.get("etag")
            eb = (await direct_track(client, V2_URL, "COL-B")).headers.get("etag")
            check("跨单号（且跨版本）内容相同 -> 上游 ETag 同样重号",
                  ea == eb == e_collide, f"{ea} {eb} {e_collide}")

            # 空闲态网关标签是 v1 命名空间
            r = await snap(client, "COL-SAME")
            g_v1_same = r.headers["etag"]
            check("空闲网关答复来自 v1", r.json()["answered_by"] == "v1")
            check("网关标签解码绑定 v1/COL-SAME/重号上游标签",
                  decode_gw_etag(g_v1_same) == {"v": "v1", "n": "COL-SAME", "e": e_collide})

            s = (await client.post(GW_URL + "/api/trial/start")).json()
            rid_b = s["round_id"]
            check("场景B 开启试跑", rid_b > 0, str(rid_b))

            # 携 v1 命名空间标签查同一单号；本次首选 v2。
            # 即使 v2 的上游标签恰好也是 e_collide，命名空间不匹配也不得发条件标签，
            # 否则 v2 会回 304，网关就会错误地沿用“answered_by=v1”的旧正文。
            r = await snap(client, "COL-SAME", g_v1_same)
            check("命名空间版本错配 -> 200 完整新版正文（不被重号标签骗成 304）",
                  r.status_code == 200, str(r.status_code))
            b = r.json()
            check("错配后实际答复版本为 v2",
                  b["answered_by"] == "v2" and r.headers.get("x-target") == "v2",
                  f"body={b.get('answered_by')} header-target={r.headers.get('x-target')}")
            check("错配后网关签发 v2 命名空间新标签",
                  r.headers.get("etag") != g_v1_same
                  and decode_gw_etag(r.headers["etag"]) == {"v": "v2", "n": "COL-SAME", "e": e_collide})
            a_v2 = attempt_for(r, "v2")
            check("错配时 v2 是无条件请求且 200",
                  a_v2 is not None and a_v2["conditional"] is False and a_v2["status"] == 200,
                  str(attempts_of(r)))
            g_v2_same = r.headers["etag"]

            r = await snap(client, "COL-SAME", g_v2_same)
            check("携 v2 命名空间标签复查 -> v2 条件 304 -> 网关 304",
                  r.status_code == 304, str(r.status_code))
            check("v2 304 回显 v2 网关标签", r.headers.get("etag") == g_v2_same)
            a_v2 = attempt_for(r, "v2")
            check("v2 尝试为条件命中",
                  a_v2 is not None and a_v2["conditional"] is True and a_v2["status"] == 304)

            # 跨单号：拿 COL-A 的 v1 标签去查 COL-B
            await client.post(GW_URL + "/api/trial/stop")
            r = await snap(client, "COL-A")
            g_v1_a = r.headers["etag"]
            check("撤回后 COL-A 由 v1 答复并签发标签",
                  r.status_code == 200 and r.json()["answered_by"] == "v1",
                  str(r.status_code))
            s = (await client.post(GW_URL + "/api/trial/start")).json()
            rid_b2 = s["round_id"]
            check("场景B 撤回后重开轮次递增", rid_b2 == rid_b + 1, f"{rid_b} -> {rid_b2}")
            r = await snap(client, "COL-B", g_v1_a)
            check("单号命名空间错配（COL-A 标签查 COL-B）-> 200 而非 304",
                  r.status_code == 200, str(r.status_code))
            check("COL-B 实际由 v2 答复", r.json().get("answered_by") == "v2")
            check("COL-B 新标签绑定 COL-B/v2",
                  decode_gw_etag(r.headers["etag"]) == {"v": "v2", "n": "COL-B", "e": e_collide})
            a_v2 = attempt_for(r, "v2")
            check("跨单号错配未发送条件标签",
                  a_v2 is not None and a_v2["conditional"] is False)

            # 同单号但版本错配（v1 标签 + 本次试跑首选 v2）
            r = await snap(client, "COL-A", g_v1_a)
            check("同单号版本错配 -> 200（v2 自己的轨迹正文）",
                  r.status_code == 200 and r.json()["answered_by"] == "v2",
                  f"{r.status_code} {r.text[:120]}")

            # ---- 场景 C：新版回 304 算试跑成功 ----
            print("[场景C] 新版条件 304 计入试跑成功")
            await client.post(GW_URL + "/api/trial/stop")
            await client.post(V2_URL + "/control/reset")
            s = (await client.post(GW_URL + "/api/trial/start")).json()
            rid_c = s["round_id"]
            r = await snap(client, "COUNT-304-1")
            check("C 首次 v2 200", r.status_code == 200 and r.json()["answered_by"] == "v2")
            g_c1 = r.headers["etag"]
            r304 = await snap(client, "COUNT-304-1", g_c1)
            check("C 携标签 v2 回 304", r304.status_code == 304)
            snap_status = (await client.get(GW_URL + "/api/status")).json()
            rd = snap_status["round"]
            check("C 轮次正确", rd["round_id"] == rid_c, f"{rd['round_id']} != {rid_c}")
            check("C 收齐 2 笔", rd["collected"] == 2, str(rd["collected"]))
            check("C 成功 2 笔（304 算成功）", rd["successes"] == 2, str(rd["successes"]))
            check("C 失败 0 笔", rd["failures"] == 0, str(rd["failures"]))
            check("C 仍在试跑中", snap_status["mode"] == "trial_running", snap_status["mode"])
            recs = [q for q in snap_status["recent_queries"] if q["tracking_no"] == "COUNT-304-1"]
            hit = next((q for q in recs if q["http_status"] == 304), None)
            check("登记了 snapshot 304 记录",
                  hit is not None and hit["kind"] == "snapshot"
                  and hit["outcome"] == "success" and hit["answered_by"] == "v2"
                  and hit["upstream_status"] == 304 and hit["conditional"] is True
                  and hit["etag_hit"] is True,
                  str(hit))

            # ---- 场景 D：新版失败后旧版 304 仍计新版失败 ----
            print("[场景D] v2 失败 -> v1 条件 304，回落仍登记失败")
            await client.post(GW_URL + "/api/trial/stop")
            tn_d = "FB-304-1"
            r = await snap(client, tn_d)  # 空闲 -> v1 建立标签与稳定快照
            check("D 预备：v1 200", r.status_code == 200 and r.json()["answered_by"] == "v1")
            g_d = r.headers["etag"]
            d_map = decode_gw_etag(g_d)
            sanity = await direct_track(client, V1_URL, tn_d, d_map["e"])
            check("D 预备：v1 上游标签可条件命中 304", sanity.status_code == 304,
                  str(sanity.status_code))

            await client.post(V2_URL + "/control/simulate", json={"mode": "error"})
            s = (await client.post(GW_URL + "/api/trial/start")).json()
            rid_d = s["round_id"]

            r = await snap(client, tn_d, g_d)
            check("D 关键：客户端最终收到 304", r.status_code == 304, str(r.status_code))
            check("D 304 回显客户端原 v1 网关标签", r.headers.get("etag") == g_d)
            check("D 诊断：首选 v2 / 实际答复 v1 / 回落",
                  r.headers.get("x-target") == "v2"
                  and r.headers.get("x-answered-by") == "v1"
                  and r.headers.get("x-fallback") == "true",
                  f"{r.headers.get('x-target')}/{r.headers.get('x-answered-by')}/"
                  f"{r.headers.get('x-fallback')}")
            check("D 最终上游状态 304", r.headers.get("x-upstream-status") == "304")
            a_v2 = attempt_for(r, "v2")
            a_v1 = attempt_for(r, "v1")
            check("D 尝试链含 v2=500 无条件",
                  a_v2 is not None and a_v2["status"] == 500 and a_v2["conditional"] is False,
                  str(attempts_of(r)))
            check("D 尝试链含 v1=304 条件",
                  a_v1 is not None and a_v1["status"] == 304 and a_v1["conditional"] is True,
                  str(attempts_of(r)))

            snap_status = (await client.get(GW_URL + "/api/status")).json()
            rd = snap_status["round"]
            check("D 轮次正确", rd["round_id"] == rid_d)
            check("D 304 回落计 1 次失败", rd["failures"] == 1, str(rd["failures"]))
            check("D 收 1 笔、成功 0", rd["collected"] == 1 and rd["successes"] == 0,
                  f"collected={rd['collected']} successes={rd['successes']}")
            check("D 首次失败后仍在试跑", snap_status["mode"] == "trial_running",
                  snap_status["mode"])
            rec = next((q for q in snap_status["recent_queries"]
                        if q["tracking_no"] == tn_d and q["round_id"] == rid_d), None)
            check("D 登记为 fallback 且下游 304/上游 304",
                  rec is not None and rec["outcome"] == "fallback" and rec["fallback"] is True
                  and rec["target"] == "v2" and rec["answered_by"] == "v1"
                  and rec["http_status"] == 304 and rec["upstream_status"] == 304
                  and rec["conditional"] is True and rec["etag_hit"] is True
                  and "v2_http_500" in rec["detail"] and "v1_304" in rec["detail"],
                  str(rec))
            fail_events = [e for e in snap_status["events"]
                           if e["kind"] == "failure" and f"第 {rid_d} 轮" in e["message"]
                           and tn_d in e["message"]]
            check("D 事件流登记该次失败", len(fail_events) >= 1,
                  str([e["message"] for e in snap_status["events"][:5]]))

            # 第二笔失败（无映射 -> v1 完整 200），验证 304 回落的失败同样推进停止阈值
            r = await snap(client, "FB-304-2")
            check("D2 第二笔 v2 失败回落 v1 200",
                  r.status_code == 200 and r.json()["answered_by"] == "v1"
                  and r.headers.get("x-fallback") == "true",
                  f"{r.status_code}")
            snap_status = (await client.get(GW_URL + "/api/status")).json()
            check("D2 累计 2 次失败立即停止", snap_status["mode"] == "stopped",
                  snap_status["mode"])
            check("D2 结束原因 failure_limit_reached",
                  snap_status["round"]["end_reason"] == "failure_limit_reached")
            check("D2 失败计数为 2", snap_status["round"]["failures"] == 2)
            await client.post(V2_URL + "/control/reset")

            # ---- 场景 E：网关重启后凭旧标签正确判 304 ----
            print("[场景E] 网关重启（无正文缓存）后标签查件")
            tn_e = "RESTART-304"
            r = await snap(client, tn_e)
            g_e = r.headers["etag"]
            check("E 重启前 v1 200", r.status_code == 200 and r.json()["answered_by"] == "v1")
            r = await snap(client, tn_e, g_e)
            check("E 重启前标签复查 304", r.status_code == 304)

            gw_proc.terminate()
            gw_proc.wait(timeout=10)
            if gw_proc.poll() is None:
                gw_proc.kill()
            wait_port(PORT_GW, timeout=10, want_open=False)
            gw_proc = spawn_gateway()
            wait_port(PORT_GW)
            async with httpx.AsyncClient(timeout=15.0) as client2:
                await wait_health(client2, GW_URL)
                r = await snap(client2, tn_e, g_e)
                check("E 重启后持旧标签仍得 304", r.status_code == 304, str(r.status_code))
                check("E 重启后 304 回显同一标签", r.headers.get("etag") == g_e)
                check("E 重启后诊断仍为 v1/上游304",
                      r.headers.get("x-answered-by") == "v1"
                      and r.headers.get("x-upstream-status") == "304",
                      f"{r.headers.get('x-answered-by')}/{r.headers.get('x-upstream-status')}")

                st = (await client2.get(GW_URL + "/api/status")).json()
                check("E 重启后灰度内存状态归零（idle）", st["mode"] == "idle", st["mode"])

                # 重启前签发的 v2 标签：重启后 idle 选 v1，命名空间版本错配 -> 必须 200
                r = await snap(client2, "COUNT-304-1", g_c1)
                check("E 重启后跨版本旧标签不误判 304（-> v1 完整正文 200）",
                      r.status_code == 200 and r.json()["answered_by"] == "v1",
                      f"{r.status_code} {r.text[:160]}")
                dec_e = decode_gw_etag(r.headers["etag"])
                check("E 跨版本后签发 v1/同单号命名空间新标签",
                      dec_e is not None and dec_e["v"] == "v1" and dec_e["n"] == "COUNT-304-1",
                      str(dec_e))

                # 重启后灰度状态机仍可正常开轮、分流
                s = (await client2.post(GW_URL + "/api/trial/start")).json()
                check("E 重启后新进程轮次从 1 开始", s["round_id"] == 1, str(s["round_id"]))
                r = await snap(client2, "RESTART-TRIAL-1")
                check("E 重启后试跑查询走 v2",
                      r.status_code == 200 and r.json()["answered_by"] == "v2",
                      f"{r.status_code}")
                await client2.post(GW_URL + "/api/trial/stop")

                # ---- 场景 F：网页轨迹更新/重置代理（重启后用新连接） ----
                print("[场景F] 网关轨迹更新代理（网页用）")
                r = await client2.post(GW_URL + "/api/snapshot/update", json={
                    "tracking_no": "WEB-UPD-1",
                    "desc": "网页追加轨迹",
                    "location": "网页测试站",
                    "target": "both",
                })
                check("F 双写更新代理 200", r.status_code == 200, r.text[:200])
                fj = r.json()
                check("F 两版都应用", set(fj["results"].keys()) == {"v1", "v2"}
                      and all(x["applied"] for x in fj["results"].values()))
                u1 = await direct_track(client2, V1_URL, "WEB-UPD-1")
                u2 = await direct_track(client2, V2_URL, "WEB-UPD-1")
                check("F v1 轨迹含网页追加",
                      any(e["desc"] == "网页追加轨迹" for e in u1.json()["events"]))
                check("F v2 轨迹含网页追加",
                      any(e["desc"] == "网页追加轨迹" for e in u2.json()["events"]))
                r = await snap(client2, "WEB-UPD-1")
                check("F 网关快照（stopped->v1）可见更新",
                      r.status_code == 200
                      and any(e["desc"] == "网页追加轨迹"
                              for e in r.json()["trajectory"]["events"]))

                r = await client2.post(GW_URL + "/api/snapshot/update", json={
                    "tracking_no": "WEB-UPD-2", "desc": "仅新版可见", "target": "v2",
                })
                check("F 单版更新代理 200",
                      r.status_code == 200 and r.json()["target"] == "v2")
                u1 = await direct_track(client2, V1_URL, "WEB-UPD-2")
                u2 = await direct_track(client2, V2_URL, "WEB-UPD-2")
                check("F target=v2 时 v1 未被更新",
                      not any(e["desc"] == "仅新版可见" for e in u1.json()["events"]))
                check("F target=v2 时 v2 已更新",
                      any(e["desc"] == "仅新版可见" for e in u2.json()["events"]))

                r = await client2.post(GW_URL + "/api/snapshot/reset", json={
                    "tracking_no": "WEB-UPD-1", "target": "both",
                })
                check("F 重置代理 200", r.status_code == 200)
                u1 = await direct_track(client2, V1_URL, "WEB-UPD-1")
                check("F 重置后追加轨迹消失、回到初始样例",
                      not any(e["desc"] == "网页追加轨迹" for e in u1.json()["events"])
                      and u1.json()["events"][-1]["desc"] == "运输中",
                      str([e["desc"] for e in u1.json()["events"]]))

                # ---- 场景 H：旧 /track 入口回归 ----
                print("[场景H] 旧 /track 入口与新上游兼容")
                r = await client2.get(GW_URL + "/track", params={"tracking_no": "LEGACY-1"})
                check("H /track 仍 200", r.status_code == 200)
                hj = r.json()
                check("H /track 空闲答复 v1 且 data 为上游轨迹",
                      hj["answered_by"] == "v1" and hj["data"]["service_version"] == "v1"
                      and len(hj["data"]["events"]) == 2)

                # ---- 控制台页面仍可访问且包含快照卡片 ----
                r = await client2.get(GW_URL + "/")
                check("控制台首页 200",
                      r.status_code == 200 and "text/html" in r.headers.get("content-type", ""))
                check("首页包含快照卡片", "/snapshot" in r.text and "If-None-Match" in r.text)

        print("\n== 快照自测全部断言通过 ==")
        return 0
    except AssertionError as exc:
        print(f"\n== 快照自测失败: {exc} ==", file=sys.stderr)
        return 1
    finally:
        for p in (v1_proc, v2_proc, gw_proc):
            if p is None:
                continue
            p.send_signal(signal.SIGTERM)
        await asyncio.sleep(0.3)
        for p in (v1_proc, v2_proc, gw_proc):
            if p is not None and p.poll() is None:
                p.kill()


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
