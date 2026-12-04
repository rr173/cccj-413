#!/usr/bin/env python3
"""retire_demo.py — 在线退役与分批回收的可复跑服务端小样（自动起停服务/工作进程）。

运行：python3 retire_demo.py

展示三条主线（全程走 HTTP JSON API，服务与工作进程都是独立进程）：
  1. 两个版本共享部分 Merkle 节点时的回收：退役 v1 后，v1 独有节点被真正物理删除，
     与 v2 共享的节点保留；版本根值与状态永久可查，版本号不复用。
  2. 退役后已接实验单仍可做完：普通查询与新单被拒，但持有效凭据的工作进程仍能
     读取退役版本的窗口点、完成计算与结算；过期/作废/已结算凭据取点被拒。
  3. 回收中断后重启继续：在回收批次中途杀掉服务进程，用同一个库重新拉起后
     从 gc_walk/gc_work 状态继续，最终收敛且没有节点被提前删除。

每个回收批次的读+改持久记录条数都在响应里带回，断言不超过 512。
"""
import json
import os
import shutil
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
WORKER = [PY, os.path.join(HERE, "worker.py")]
CLI = [PY, os.path.join(HERE, "cli.py")]

CHECKS = []


def check(name, cond, detail=""):
    CHECKS.append((name, bool(cond)))
    print(f"  [{'✓' if cond else '✗'}] {name}" + (f" — {detail}" if detail else ""))
    if not cond:
        raise SystemExit(f"CHECK FAILED: {name} {detail}")


class Server:
    def __init__(self, db, lease_seconds, port):
        self.port = port
        self.err = tempfile.TemporaryFile(mode="w+")
        self.proc = subprocess.Popen(
            SERVICE + ["--db", db, "--port", str(port),
                       "--lease-seconds", str(lease_seconds)],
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
                # 服务已在监听（未初始化库时 /status 返回业务错误也是有效响应）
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


def drain(srv, max_steps=2000):
    """反复推进回收直到 idle/finish，返回 (步数, 单批最大持久记录条数)。"""
    mx, n = 0, 0
    while True:
        _code, step = srv.post("/recycle")
        mx = max(mx, step.get("records_total", 0))
        n += 1
        if step.get("idle") or step.get("phase") == "finish":
            return n, mx
        if n > max_steps:
            raise AssertionError("recycling did not converge")


def main():
    work = tempfile.mkdtemp(prefix="retire-demo-")
    db = os.path.join(work, "retire.db")
    import socket
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    try:
        subprocess.run(CLI + ["--db", db, "init", "--depth", "4"],
                       check=True, capture_output=True)
        srv = Server(db, lease_seconds=5.0, port=port)
        try:
            print("=" * 72)
            print("准备：depth=4 空间，发布 v1，改动后发布共享大部分节点的 v2")
            print("=" * 72)
            for pid, x, y in [("a", 1, 1), ("b", 2, 2), ("c", 10, 10),
                              ("d", 11, 11), ("e", 3, 3)]:
                srv.post("/submit", {"id": pid, "x": x, "y": y})
                srv.post("/accept", {"id": pid})
            _c, v1 = srv.post("/publish")
            srv.post("/withdraw", {"id": "a"})
            _c, v2 = srv.post("/publish")
            check("发布 v1/v2，版本号递增不复用", v1["version"] == 1 and v2["version"] == 2)
            srv.post("/lab/groups", {"group": "G", "quota": 20})
            # 退役前接一张 v1 实验单（退役后必须仍能做完）
            srv.post("/lab/submit", {"group": "G", "sheet_id": "s1", "version": 1,
                                     "rects": [[0, 0, 15, 15]]})

            print("\n" + "=" * 72)
            print("场景 1：受理退役 v1 —— 公开取点/新单被拒，进度可查，受理有界")
            print("=" * 72)
            code, ret = srv.post("/retire", {"version": 1})
            check("退役受理成功", code == 200 and ret["version_status"] == "retired")
            check("受理退役读+改持久记录 ≤512",
                  ret["records_read"] + ret["records_written"] <= 512,
                  f"r={ret['records_read']} w={ret['records_written']}")
            code, again = srv.post("/retire", {"version": 1})
            check("重复退役返回当前进度而非重复入队",
                  code == 200 and again["version"] == 1 and again["batches"] == ret["batches"])
            import urllib.request as _u
            try:
                _u.urlopen(srv.base + "/query/rect?x0=0&y0=0&x1=15&y1=15&version=1", timeout=10)
                check("退役版普通区间查询被拒", False)
            except urllib.error.HTTPError as e:
                check("退役版普通区间查询被拒(410)", e.code == 410)
            code, body = srv.post("/lab/submit",
                                  {"group": "G", "sheet_id": "new", "version": 1,
                                   "rects": [[0, 0, 1, 1]]}, expect_error=True)
            check("退役版新实验单被拒", code == 410)
            # 省略版本号 -> 最近开放版 v2
            doc = srv.get("/query/rect?x0=0&y0=0&x1=15&y1=15")
            check("无版本号查询落到最近开放版 v2", doc["version"] == 2)
            # 根值与状态仍可查
            info = srv.get("/version?v=1")
            check("退役版原根值与状态永久可查",
                  info["root"] == v1["root"] and info["status"] == "retired")

            print("\n" + "=" * 72)
            print("场景 2：回收分批推进 —— 共享节点保留，每批 ≤512，等待作业护住 v1")
            print("=" * 72)
            n, mx = drain(srv)
            check(f"回收在 {n} 个批次内推进到稳定态，单批 ≤512", mx <= 512,
                  f"max={mx}")
            gc = srv.get("/gc")
            check("无零引用/负引用节点残留，工作队列排空",
                  gc["zero_ref_remaining"] == 0 and gc["work_remaining"] == 0)
            # v1 仍被等待作业保留：根还在；v2 开放可验证
            nodes_before = srv.get("/gc")["total_nodes_deleted"]
            check("等待作业期间 v1 根节点未被删除",
                  srv.get("/retire?v=1")["root"] == v1["root"])
            d2 = srv.get("/query/rect?x0=0&y0=0&x1=15&y1=15")
            check("v2 区间查询与证明正常", d2["version"] == 2 and len(d2["points"]) == 4)

            print("\n" + "=" * 72)
            print("场景 3：退役版上的已接实验单仍可做完（凭据门控取点）")
            print("=" * 72)
            # 无效凭据取点被拒（尚未领取时）
            code, body = srv.post("/lab/points", {"token": "0" * 32}, expect_error=True)
            check("无效凭据取点被拒(403)", code == 403)
            # 独立工作进程自行领取、凭凭据取点（退役版本同样放行）、核验证明并回报
            p = subprocess.run(
                WORKER + ["--url", srv.base, "--once", "--verify-proof"],
                capture_output=True, text=True)
            check("工作进程正常完成退役版作业", p.returncode == 0, p.stdout.strip())
            # 取该作业的已结算凭据（运维视图里的 done 作业不再带 token），
            # 用一张新窗口演示“领取->凭据取点->凭据失效”的完整门控
            srv.post("/lab/submit", {"group": "G", "sheet_id": "s2", "version": 2,
                                     "rects": [[2, 2, 4, 4]]})
            code, claim = srv.post("/lab/claim", {})
            token = claim["job"]["token"]
            code, pts = srv.post("/lab/points", {"token": token})
            check("有效凭据可读取窗口点与证明", code == 200
                  and pts["proof"]["depth"] == 4)
            # 让租约过期后另领：旧凭据立即失效
            time.sleep(5.5)
            code, claim2 = srv.post("/lab/claim", {})
            token2 = claim2["job"]["token"]
            check("租约过期后可另领新凭据", token2 is not None and token2 != token)
            code, body = srv.post("/lab/points", {"token": token}, expect_error=True)
            check("过期/被换领的旧凭据取点被拒(403)", code == 403)
            sh = srv.get("/lab/sheet?group=G&sheet_id=s1")
            check("退役版实验单结算、历史结果可查",
                  sh["status"] == "done"
                  and sh["completed_windows"][0]["result"]["n_points"] == 5)
            # 原样重送仍返回原单
            code, resub = srv.post("/lab/submit",
                                   {"group": "G", "sheet_id": "s1", "version": 1,
                                    "rects": [[0, 0, 15, 15]]})
            check("原样重送返回原单（幂等）", code == 200 and resub.get("resubmitted"))

            print("\n" + "=" * 72)
            print("场景 4：作业结算后继续回收 —— v1 独有节点真正物理删除")
            print("=" * 72)
            n2, mx2 = drain(srv)
            check("后续回收批次仍 ≤512", max(mx, mx2) <= 512)
            fin = srv.get("/retire?v=1")
            check("v1 回收完成且有节点被物理删除",
                  fin["status"] == "done" and fin["nodes_deleted"] > 0,
                  f"deleted={fin['nodes_deleted']}")
            check("总物理删除数增长", srv.get("/gc")["total_nodes_deleted"] > nodes_before)
            # v2 仍可验证（共享节点存活）
            d2 = srv.get("/query/rect?x0=0&y0=0&x1=15&y1=15")
            check("v2 在 v1 回收后仍完整可查", len(d2["points"]) == 4)

            print("\n" + "=" * 72)
            print("场景 5：回收中断（强杀服务）后用同一个库重启继续")
            print("=" * 72)
            # 制造新的回收工作量：退役 v2，并先制造未发布 head 变更（head 节点须保留）
            srv.post("/submit", {"id": "z", "x": 7, "y": 7})
            srv.post("/accept", {"id": "z"})
            srv.post("/retire", {"version": 2})
            for _ in range(2):  # 先推进两批，制造中途现场
                srv.post("/recycle")
            srv.kill()  # 强杀
            srv2 = Server(db, lease_seconds=5.0, port=port)
            try:
                gc0 = srv2.get("/gc")
                check("重启后回收状态仍在（走查/工作队列可续）",
                      gc0["bootstrap_done"] is True)
                n3, mx3 = drain(srv2)
                check(f"重启后续跑收敛，批次仍 ≤512（{n3} 批, max={mx3}）", mx3 <= 512)
                fin2 = srv2.get("/retire?v=2")
                check("v2 最终回收完成", fin2["status"] == "done")
                # 无开放版本时无版本号查询明确报错
                try:
                    urllib.request.urlopen(
                        srv2.base + "/query/rect?x0=0&y0=0&x1=15&y1=15", timeout=10)
                    check("无开放版本时明确返回", False)
                except urllib.error.HTTPError as e:
                    check("无开放版本时返回 409", e.code == 409)
                # 未发布 head 节点仍被保留，可正常继续接受点变更与发布
                srv2.post("/submit", {"id": "q", "x": 4, "y": 4})
                code, _acc = srv2.post("/accept", {"id": "q"})
                code, v3 = srv2.post("/publish")
                check("回收后服务仍接受点变更并发布新版本 v3（号段不复用）",
                      code == 200 and v3["version"] == 3)
                d3 = srv2.get("/query/rect?x0=0&y0=0&x1=15&y1=15")
                check("新版本查询正常", d3["version"] == 3 and len(d3["points"]) >= 1)
            finally:
                srv2.stop()
        finally:
            if srv.proc.poll() is None:
                srv.stop()
    finally:
        shutil.rmtree(work, ignore_errors=True)

    print("\n" + "=" * 72)
    passed = sum(1 for _, ok in CHECKS if ok)
    print(f"在线退役/回收小样全部检查通过：{passed}/{len(CHECKS)}")
    print("=" * 72)


if __name__ == "__main__":
    main()
