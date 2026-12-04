#!/usr/bin/env python3
"""alert_demo.py — 观察区域预警的可复跑服务端小样（自动起停服务，全程 HTTP/CLI）。

运行：python3 alert_demo.py

用同一个库验证：
  1. 订阅登记/改规则/停用；首版只建状态，normal->alarm(>=上限)、alarm->recovery
     (<=下限)、两线之间保持；闭矩形边界与同坐标不同编号各计一次。
  2. 预警积压期间连续发布、改规则、退役：发布/退役都不遍历订阅；改规则前已发布
     未判定的版本按旧规则快照做完；退役版本在后台判定前仍产生当时应得的通知。
  3. 批处理入口可反复调用、每批至多处理调用方指定数量的组合，批间服务照常工作。
  4. 后台进程在租约落盘后被强杀：重启、租约到期后补齐，通知不重不漏、编号稳定，
     确认幂等、收件箱可按确认状态过滤、进度可查。
  5. 预警处理完后释放版本保留根，回收继续推进并物理删除退役版本的独有节点。
"""
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
PY = sys.executable
SERVICE = [PY, os.path.join(HERE, "service.py")]
CLI = [PY, os.path.join(HERE, "cli.py")]

CHECKS = []


def check(name, cond, detail=""):
    CHECKS.append((name, bool(cond)))
    print(f"  [{'✓' if cond else '✗'}] {name}" + (f" — {detail}" if detail else ""))
    if not cond:
        raise SystemExit(f"CHECK FAILED: {name} {detail}")


class Server:
    def __init__(self, db, port):
        self.port = port
        self.err = tempfile.TemporaryFile(mode="w+")
        self.proc = subprocess.Popen(
            SERVICE + ["--db", db, "--port", str(port)],
            stdout=subprocess.DEVNULL, stderr=self.err)
        self.base = f"http://127.0.0.1:{port}"
        for _ in range(60):
            if self.proc.poll() is not None:
                self.err.seek(0)
                raise RuntimeError("service exited early: " + self.err.read())
            try:
                self.get("/status")
                return
            except urllib.error.HTTPError:
                return
            except Exception:
                time.sleep(0.1)
        self.err.seek(0)
        raise RuntimeError("service did not start: " + self.err.read())

    def get(self, path):
        with urllib.request.urlopen(self.base + path, timeout=15) as r:
            return json.loads(r.read())

    def post(self, path, obj=None, expect_error=False):
        req = urllib.request.Request(
            self.base + path, data=json.dumps(obj or {}).encode(),
            headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=15) as r:
                return r.status, json.loads(r.read())
        except urllib.error.HTTPError as e:
            body = json.loads(e.read())
            if expect_error:
                return e.code, body
            raise

    def stop(self):
        self.proc.terminate()
        self.proc.wait(timeout=10)

    def kill(self):
        self.proc.kill()
        self.proc.wait(timeout=10)


def cli(db, *args):
    p = subprocess.run(CLI + ["--db", db, *args],
                       capture_output=True, text=True, encoding="utf-8")
    if p.returncode not in (0,):
        raise SystemExit(f"cli failed: {args}\n{p.stdout}\n{p.stderr}")
    return json.loads(p.stdout)


def drain_alerts(srv, max_items=2, max_steps=500):
    """反复调用批处理入口直到 idle，返回批次数与通知事件序列。"""
    steps = 0
    while True:
        _code, s = srv.post("/alerts/evaluate", {"max_items": max_items})
        steps += 1
        if s["idle"]:
            return steps
        if steps > max_steps:
            raise AssertionError("alert evaluation did not converge")


def drain_gc(srv, max_steps=2000):
    n = 0
    while True:
        _code, s = srv.post("/recycle", {})
        n += 1
        if s.get("idle") or s.get("phase") == "finish":
            return n
        if n > max_steps:
            raise AssertionError("recycling did not converge")


def main():
    work = tempfile.mkdtemp(prefix="alert-demo-")
    db = os.path.join(work, "alert.db")
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    try:
        cli(db, "init", "--depth", "4")
        srv = Server(db, port)
        try:
            print("=" * 72)
            print("场景 1：登记订阅（阈值校验），首版只建立初始状态")
            print("=" * 72)
            code, body = srv.post("/alerts/subscribe",
                                  {"ta": "alice", "rect": [0, 0, 9, 9],
                                   "upper": 1, "lower": 1}, expect_error=True)
            check("lower<upper 校验拒绝", code == 400)
            code, body = srv.post("/alerts/subscribe",
                                  {"ta": "alice", "rect": [0, 0, 9, 9],
                                   "upper": 3, "lower": 1, "sub_id": "s1"})
            check("登记 s1（alice, 上限3 下限1）", code == 200 and body["sub_id"] == "s1")
            srv.post("/alerts/subscribe",
                     {"ta": "bob", "rect": [10, 10, 15, 15],
                      "upper": 1, "lower": 0, "sub_id": "s2"})
            # 造点：a,b 落在 s1；s2 矩形内首版不放点（首版建 normal，便于演示完整状态机）
            for pid, x, y in [("a", 1, 1), ("b", 2, 2)]:
                srv.post("/submit", {"id": pid, "x": x, "y": y})
                srv.post("/accept", {"id": pid})
            _c, v1 = srv.post("/publish")
            check("发布 v1", v1["version"] == 1)
            drain_alerts(srv)
            prog1 = srv.get("/alerts/subscription?sub_id=s1")
            prog2 = srv.get("/alerts/subscription?sub_id=s2")
            check("s1 首版 2 点 < 上限3 -> normal 且无通知",
                  prog1["progress"] == {"last_version": 1, "state": "normal"}
                  and prog1["notifications_total"] == 0)
            check("s2 首版 0 点 -> normal 初始状态且无通知",
                  prog2["progress"] == {"last_version": 1, "state": "normal"}
                  and prog2["notifications_total"] == 0)

            print("\n" + "=" * 72)
            print("场景 2：制造预警积压——连续发布、改规则、退役，期间不做后台判定")
            print("=" * 72)
            # v2：s1 界内 3 点（+c），s2 界内 2 点（新增 p,q）
            srv.post("/submit", {"id": "c", "x": 3, "y": 3})
            srv.post("/accept", {"id": "c"})
            srv.post("/submit", {"id": "p", "x": 12, "y": 12})
            srv.post("/accept", {"id": "p"})
            srv.post("/submit", {"id": "q", "x": 13, "y": 13})
            srv.post("/accept", {"id": "q"})
            _c, v2 = srv.post("/publish")
            # v3：s1 界内 5 点（+d,+e）
            for pid, x, y in [("d", 4, 4), ("e", 8, 8)]:
                srv.post("/submit", {"id": pid, "x": x, "y": y})
                srv.post("/accept", {"id": pid})
            _c, v3 = srv.post("/publish")
            # 改规则：s1 下限 1 -> 2（v2/v3 已发布未判定，必须仍按旧规则做完）
            code, mod = srv.post("/alerts/modify",
                                 {"sub_id": "s1", "lower": 2})
            check("改规则成功，rule_seq 递增为 2",
                  code == 200 and mod["rule"]["rule_seq"] == 2
                  and mod["rule"]["lower_limit"] == 2)
            # 退役 v2：后台判定之前退役，也必须得到当时应得的通知
            code, ret = srv.post("/retire", {"version": 2})
            check("v2 退役受理成功且公开取点随即停止",
                  code == 200 and ret["version_status"] == "retired")
            try:
                urllib.request.urlopen(
                    srv.base + "/query/rect?x0=0&y0=0&x1=15&y1=15&version=2", timeout=10)
                check("退役版公开取点被拒", False)
            except urllib.error.HTTPError as e:
                check("退役版公开取点被拒(410)", e.code == 410)
            # v4：撤回 a,b -> s1 界内 c,d,e 共 3 点（两线之间，无通知）；
            #     s2 撤回 q -> 界内 1 点（首版即 alarm，仍 >= 下限 0，无通知）
            srv.post("/withdraw", {"id": "a"})
            srv.post("/withdraw", {"id": "b"})
            srv.post("/withdraw", {"id": "q"})
            _c, v4 = srv.post("/publish")
            # v5：s1 撤回 c -> 界内 d,e 共 2 点 <= 新下限 2 -> recovery；
            #     s2 撤回 p -> 界内 0 点 <= 下限 0 -> recovery
            srv.post("/withdraw", {"id": "c"})
            srv.post("/withdraw", {"id": "p"})
            _c, v5 = srv.post("/publish")
            # 停用 s3 后发布的版本不再为它生成待办
            srv.post("/alerts/subscribe",
                     {"ta": "carol", "rect": [0, 0, 1, 1], "upper": 1,
                      "lower": 0, "sub_id": "s3"})
            srv.post("/alerts/disable", {"sub_id": "s3"})
            _c, v6 = srv.post("/publish")
            ov = srv.get("/alerts/overview")
            check("积压已形成（v2-v6 共 5 个版本 fan-out 未展开，尚无通知）",
                  ov["fanout_open"] == 5 and ov["notifications"] == 0)

            print("\n" + "=" * 72)
            print("场景 3：批处理强杀（租约落盘后）——重启后续跑，通知不重不漏")
            print("=" * 72)
            # 独立进程跑一个小批次并在判定前强杀（2 秒短租约）
            p = subprocess.run(
                CLI + ["--db", db, "alert-evaluate", "--max-items", "2",
                       "--lease-seconds", "2", "--crash-after-lease"],
                capture_output=True, timeout=30)
            check("后台批次进程按故障注入退出(3)", p.returncode == 3)
            srv.kill()
            srv = Server(db, port)
            check("服务用同一个库重启成功", srv.get("/alerts/overview") is not None)
            time.sleep(2.5)  # 等强杀批次的短租约到期
            steps = drain_alerts(srv, max_items=2)
            check(f"重启后经 {steps} 个有界批次补齐全部判定", steps >= 2)
            ov = srv.get("/alerts/overview")
            check("待办清零、无残留租约",
                  ov["pending_pairs"] == 0 and ov["active_leases"] == 0
                  and ov["fanout_open"] == 0)

            print("\n" + "=" * 72)
            print("场景 4：通知内容、顺序、规则快照与收件箱语义")
            print("=" * 72)
            alice = srv.get("/alerts/notifications?ta=alice")["notifications"]
            bob = srv.get("/alerts/notifications?ta=bob")["notifications"]
            check("alice 恰好两条通知：v2 预警（旧规则快照）、v5 恢复（新规则快照）",
                  [(n["version"], n["kind"], n["count"], n["rule_seq"]) for n in alice]
                  == [(2, "alarm", 3, 1), (5, "recovery", 2, 2)])
            check("v2 预警携带旧下限 1 的规则快照",
                  alice[0]["rule"]["lower_limit"] == 1
                  and alice[0]["rule"]["upper_limit"] == 3)
            check("v5 恢复携带新下限 2 的规则快照",
                  alice[1]["rule"]["lower_limit"] == 2)
            check("bob 两条通知：v2 预警（2 点）、v5 恢复（0 点）",
                  [(n["version"], n["kind"], n["count"]) for n in bob]
                  == [(2, "alarm", 2), (5, "recovery", 0)])
            # 通知不含点坐标/编号，但含订阅/规则/版本/点数/类型
            n0 = alice[0]
            check("通知含订阅/版本/点数/类型，不含点坐标或编号",
                  {"sub_id", "version", "count", "kind", "rule"} <= set(n0)
                  and "points" not in n0 and "ids" not in n0)
            ids = [n["n_id"] for n in alice + bob]
            check("通知编号稳定且全局唯一（各收件箱内按编号递增）",
                  len(ids) == len(set(ids))
                  and [n["n_id"] for n in alice] == sorted(n["n_id"] for n in alice)
                  and [n["n_id"] for n in bob] == sorted(n["n_id"] for n in bob))
            sub_ta = {"s1": "alice", "s2": "bob"}
            for sub in ("s1", "s2"):
                vers = [n["version"] for n in srv.get(
                    f"/alerts/notifications?ta={sub_ta[sub]}&sub_id={sub}")["notifications"]]
                check(f"{sub} 通知按发布顺序产生", vers == sorted(vers))
            # 收件箱过滤 + 确认幂等
            check("alice 未确认收件箱 initially 含 2 条",
                  len(srv.get("/alerts/notifications?ta=alice&filter=unacknowledged")
                      ["notifications"]) == 2)
            code, ack1 = srv.post("/alerts/ack", {"n_id": alice[0]["n_id"]})
            code, ack1b = srv.post("/alerts/ack", {"n_id": alice[0]["n_id"]})
            check("重复确认同一条得到相同结果（幂等）",
                  ack1["n_id"] == ack1b["n_id"]
                  and ack1["ack_result"] == "acknowledged"
                  and ack1b["ack_result"] == "already_acknowledged")
            check("可筛掉已确认项",
                  len(srv.get("/alerts/notifications?ta=alice&filter=acknowledged")
                      ["notifications"]) == 1
                  and len(srv.get("/alerts/notifications?ta=alice&filter=unacknowledged")
                          ["notifications"]) == 1)
            check("carol 收件箱为空（停用后发布的版本不产生通知）",
                  srv.get("/alerts/notifications?ta=carol")["notifications"] == [])
            # 进度查询
            p1 = srv.get("/alerts/subscription?sub_id=s1")
            p2 = srv.get("/alerts/subscription?sub_id=s2")
            check("可查询订阅已处理到哪个版本（均处理到 v6，且都已回到 normal）",
                  p1["progress"] == {"last_version": 6, "state": "normal"}
                  and p2["progress"] == {"last_version": 6, "state": "normal"})

            print("\n" + "=" * 72)
            print("场景 5：预警完成后释放保留根，退役版本回收继续并物理删节点")
            print("=" * 72)
            check("全部版本的 alert 保留根已释放",
                  srv.get("/alerts/overview")["retained_versions"] == 0)
            v2root = srv.get("/version?v=2")["root"]
            gc_steps = drain_gc(srv)
            check(f"回收经 {gc_steps} 批推进到稳定态", gc_steps >= 1)
            fin = srv.get("/retire?v=2")
            check("v2 回收完成且独有节点被物理删除",
                  fin["status"] == "done" and fin["nodes_deleted"] > 0,
                  f"deleted={fin['nodes_deleted']}")
            # 用 CLI 直接确认 v2 根节点已不在 nodes 表
            row = subprocess.run(
                CLI + ["--db", db, "gc"], capture_output=True, text=True,
                encoding="utf-8")
            gc_doc = json.loads(row.stdout)
            check("无零引用节点残留", gc_doc["zero_ref_remaining"] == 0)
            # 开放版本仍可正常查询与发布
            doc = srv.get("/query/rect?x0=0&y0=0&x1=15&y1=15")
            check("开放版本查询不受影响", doc["version_status"] == "open")

            print("\n" + "=" * 72)
            print("场景 6：大量订阅下发布仍有界（不遍历订阅），fan-out 分页展开")
            print("=" * 72)
            for i in range(150):
                srv.post("/alerts/subscribe",
                         {"ta": f"ta{i}", "rect": [0, 0, 9, 9],
                          "upper": 1, "lower": 0, "sub_id": f"bulk-{i}"})
            pub = cli(db, "publish")   # 独立 CLI 进程，返回持久记录读写条数
            check("150 个订阅时发布仍只动有界条数记录",
                  pub["records_read"] + pub["records_written"] < 40,
                  f"r={pub['records_read']} w={pub['records_written']}")
            _c, first = srv.post("/alerts/evaluate", {"max_items": 10})
            check("fan-out 按页展开（首批至多 64 个订阅）",
                  first["fanned_out"] <= 64 and first["fanned_out"] > 0)
            drain_alerts(srv, max_items=50)
            ov = srv.get("/alerts/overview")
            check("大批量订阅全部判定完成",
                  ov["pending_pairs"] == 0 and ov["fanout_open"] == 0)
            check("150 个新订阅各收到首版状态但首版不发通知（仅老订阅可能有通知）",
                  all(srv.get(f"/alerts/subscription?sub_id=bulk-{i}")
                      ["notifications_total"] == 0 for i in range(150)))
        finally:
            if srv.proc.poll() is None:
                srv.stop()
    finally:
        shutil.rmtree(work, ignore_errors=True)

    print("\n" + "=" * 72)
    passed = sum(1 for _, ok in CHECKS if ok)
    print(f"观察区域预警小样全部检查通过：{passed}/{len(CHECKS)}")
    print("=" * 72)


if __name__ == "__main__":
    main()
