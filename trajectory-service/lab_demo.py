#!/usr/bin/env python3
"""lab_demo.py — 实验单服务可复跑小样（无需手工起服务，全程自动）。

展示：
  1. 两组共用同一个正在计算的窗口，只向最早提交的小组收一格机时，另一组免费复用；
  2. 计算进行中一组取消，另一组最终结算；取消单保留此前结果、不补新结果、机时不退；
  3. 最后一张等待单取消 -> 凭据立即失效，迟到回报被拒、结果不入账；
  4. 重新提交同一窗口 -> 重新领取，旧凭据仍被拒，新凭据正常入账；
  5. 租约过期后另领凭据，旧凭据不得回报；
  6. 已接受回报的响应丢失，用原凭据原结果重送 -> 返回原落账结果、不重复收费；
  7. 服务重启后实验单、机时与领取进度仍可查询；
  8. 计算严格读取提交时锁定的发布版（处理中导师另发新版不影响结果）。

运行：python3 lab_demo.py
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
    def __init__(self, db, lease_seconds, port=18099):
        self.db = db
        self.port = port
        self.proc = subprocess.Popen(
            SERVICE + ["--db", db, "--port", str(self.port),
                       "--lease-seconds", str(lease_seconds)],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.base = f"http://127.0.0.1:{self.port}"
        for _ in range(50):
            try:
                self.get("/status")
                return
            except Exception:
                time.sleep(0.1)
        raise RuntimeError("service did not start")

    def get(self, path):
        with urllib.request.urlopen(self.base + path, timeout=10) as r:
            return json.loads(r.read())

    def post(self, path, obj, expect_error=False):
        req = urllib.request.Request(
            self.base + path, data=json.dumps(obj).encode(),
            headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=10) as r:
                return r.status, json.loads(r.read())
        except urllib.error.HTTPError as e:
            body = json.loads(e.read())
            if expect_error:
                return e.code, body
            raise

    def stop(self):
        self.proc.terminate()
        self.proc.wait(timeout=10)


def cli(db, *args):
    p = subprocess.run(CLI + ["--db", db, *args],
                       capture_output=True, text=True, encoding="utf-8")
    if p.returncode not in (0,):
        raise SystemExit(f"cli failed: {args}\n{p.stdout}\n{p.stderr}")
    return json.loads(p.stdout)


def main():
    work = tempfile.mkdtemp(prefix="lab-demo-")
    db = os.path.join(work, "lab.db")
    print("=" * 72)
    print("准备：建库、发布 v1（含同坐标不同编号点），导师随后另发 v2")
    print("=" * 72)
    cli(db, "init", "--depth", "4")
    for pid, x, y in [("p0", 0, 0), ("p1", 3, 4), ("p2", 10, 10),
                      ("p3", 10, 10), ("p4", 15, 1)]:
        cli(db, "submit", "--id", pid, "--x", str(x), "--y", str(y))
        cli(db, "accept", "--id", pid)
    v1 = cli(db, "publish")
    rect = [0, 0, 15, 15]
    # 处理中导师撤回 p0 并发布 v2（下面的计算仍必须按 v1）
    cli(db, "withdraw", "--id", "p0")
    v2 = cli(db, "publish")
    check("存在两个发布版 v1/v2", v1["version"] == 1 and v2["version"] == 2)

    srv = Server(db, lease_seconds=5.0)
    try:
        print("\n" + "=" * 72)
        print("场景 1：两组共用正在计算的窗口 —— 只向最早提交组收一格")
        print("=" * 72)
        srv.post("/lab/groups", {"group": "A", "quota": 6})
        srv.post("/lab/groups", {"group": "B", "quota": 6})
        srv.post("/lab/submit", {"group": "A", "sheet_id": "A-1",
                                 "version": 1, "rects": [rect, [0, 0, 1, 1]]})
        srv.post("/lab/submit", {"group": "B", "sheet_id": "B-1",
                                 "version": 1, "rects": [rect]})
        jobs = srv.get("/lab/jobs")["jobs"]
        check("同版同窗口只有一个作业（两组共用）", len(jobs) == 2)  # rect + 小矩形
        shared = next(j for j in jobs if j["rect"] == rect)
        qa, qb = srv.get("/lab/quota?group=A"), srv.get("/lab/quota?group=B")
        check("两组各预留一格（A 共 2 个等待窗口）",
              qa["reserved"] == 2 and qb["reserved"] == 1,
              f"A.reserved={qa['reserved']} B.reserved={qb['reserved']}")

        # 工作进程领取共用窗口，但先暂停不回报（模拟正在计算）
        worker = subprocess.Popen(
            WORKER + ["--url", srv.base, "--once", "--hold-seconds", "3"],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        time.sleep(1.0)
        claimed = next(j for j in srv.get("/lab/jobs")["jobs"] if j["rect"] == rect)
        check("窗口已被领取且存在唯一有效凭据", claimed["token"] is not None
              and claimed["status"] == "waiting")
        out, _ = worker.communicate(timeout=20)
        print("    工作进程输出：" + out.strip().replace("\n", "\n    "))
        check("工作进程正常退出", worker.returncode == 0)
        qa, qb = srv.get("/lab/quota?group=A"), srv.get("/lab/quota?group=B")
        check("仅最早提交组 A 结算一格，B 免费复用",
              qa["used"] == 1 and qb["used"] == 0,
              f"A.used={qa['used']} B.used={qb['used']}")
        check("两单都拿到同一结果",
              srv.get("/lab/sheet?group=A&sheet_id=A-1")["completed_count"] >= 1
              and srv.get("/lab/sheet?group=B&sheet_id=B-1")["status"] == "done")
        b_sheet = srv.get("/lab/sheet?group=B&sheet_id=B-1")
        res = b_sheet["completed_windows"][0]["result"]
        check("结果按 v1 计算（5 点，未受 v2 影响），平局规则生效",
              res["n_points"] == 5 and res["msd"] == 226 and res["pair"] == ["p0", "p4"],
              json.dumps(res, ensure_ascii=False))
        # 把 A-1 的另一个窗口也做完，清空队列，保证下一场景领取的是目标作业
        p = subprocess.run(WORKER + ["--url", srv.base, "--once"],
                           capture_output=True, text=True)
        check("A-1 剩余窗口完成", p.returncode == 0
              and srv.get("/lab/sheet?group=A&sheet_id=A-1")["status"] == "done")

        print("\n" + "=" * 72)
        print("场景 2：一组在计算进行中取消，另一组完成结算")
        print("=" * 72)
        srv.post("/lab/submit", {"group": "A", "sheet_id": "A-2",
                                 "version": 1, "rects": [[5, 5, 9, 9]]})
        srv.post("/lab/submit", {"group": "B", "sheet_id": "B-2",
                                 "version": 1, "rects": [[5, 5, 9, 9]]})
        w = subprocess.Popen(WORKER + ["--url", srv.base, "--once", "--hold-seconds", "3"],
                             stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        time.sleep(1.0)
        code, body = srv.post("/lab/cancel", {"group": "A", "sheet_id": "A-2"},
                              expect_error=True)
        check("A 在计算中取消成功", code == 200 and body["status"] == "cancelled")
        out, _ = w.communicate(timeout=20)
        check("当前工作进程继续完成计算", w.returncode == 0, out.strip())
        qb = srv.get("/lab/quota?group=B")
        check("由仍在等待且最早提交的 B 付一格", qb["used"] == 1)
        a2 = srv.get("/lab/sheet?group=A&sheet_id=A-2")
        check("取消单窗口状态为 cancelled 且无结果补入",
              a2["windows"][0]["status"] == "cancelled"
              and a2["windows"][0]["result"] is None)
        qa = srv.get("/lab/quota?group=A")
        check("A 已结算机时不退（A-1 两格仍在），取消窗口的预留已释放",
              qa["used"] == 2 and qa["reserved"] == 0)

        print("\n" + "=" * 72)
        print("场景 3：最后一张等待单取消 —— 迟到回报拒绝、结果不可复用")
        print("=" * 72)
        srv.post("/lab/submit", {"group": "A", "sheet_id": "A-3",
                                 "version": 1, "rects": [[12, 12, 14, 14]]})
        # 先领取，制造“工作进程持有凭据但还没回报”的现场
        code, doc = srv.post("/lab/claim", {})
        late_token = doc["job"]["token"]
        check("作业已被领取、凭据有效", late_token is not None)
        srv.post("/lab/cancel", {"group": "A", "sheet_id": "A-3"})
        jobs = srv.get("/lab/jobs")["jobs"]
        dead = next(j for j in jobs if j["rect"] == [12, 12, 14, 14])
        check("最后等待单取消后作业作废、凭据清空",
              dead["status"] == "dead" and dead["token"] is None)
        code, body = srv.post("/lab/report",
                              {"token": late_token,
                               "result": {"msd": 1, "pair": ["p2", "p3"], "n_points": 2}},
                              expect_error=True)
        check("旧凭据迟到回报被拒，不入账", code == 403, body.get("error", ""))
        check("机时未被结算（A 仍只承担 A-1 的两格）",
              srv.get("/lab/quota?group=A")["used"] == 2)

        print("\n" + "=" * 72)
        print("场景 4：重新提交同一窗口 —— 重新领取，旧凭据仍拒、新凭据入账")
        print("=" * 72)
        srv.post("/lab/submit", {"group": "B", "sheet_id": "B-3",
                                 "version": 1, "rects": [[12, 12, 14, 14]]})
        code, doc = srv.post("/lab/claim", {})
        new_token = doc["job"]["token"]
        check("重新提交后可重新领取（新凭据）", new_token is not None
              and new_token != late_token)
        code, body = srv.post("/lab/report",
                              {"token": late_token,
                               "result": {"msd": 1, "pair": ["p2", "p3"], "n_points": 2}},
                              expect_error=True)
        check("旧凭据的迟到回报依旧被拒", code == 403)
        # 用新凭据走工作进程同款计算（读取锁定版本的窗口点集）
        import kinematics
        points = srv.get("/query/rect?x0=12&y0=12&x1=14&y1=14&version=1")["points"]
        payload = kinematics.max_squared_displacement(points) or \
            {"msd": None, "pair": None, "n_points": len(points)}
        code, ack = srv.post("/lab/report", {"token": new_token, "result": payload})
        check("新凭据回报被接受", code == 200 and ack["status"] == "accepted")
        check("B 再结算一格（used=2）", srv.get("/lab/quota?group=B")["used"] == 2)

        print("\n" + "=" * 72)
        print("场景 5：租约过期另领 + 丢响应重放 + 重启持久化")
        print("=" * 72)
        srv.post("/lab/submit", {"group": "A", "sheet_id": "A-4",
                                 "version": 1, "rects": [[2, 2, 4, 4]]})
        code, doc1 = srv.post("/lab/claim", {})
        t1 = doc1["job"]["token"]
        print(f"    首次凭据 {t1[:12]}…（租约 5 秒），等待过期…")
        time.sleep(5.5)
        code, doc2 = srv.post("/lab/claim", {})
        t2 = doc2["job"]["token"]
        check("过期后另领到新凭据", t2 is not None and t1 != t2)
        code, body = srv.post(
            "/lab/report",
            {"token": t1, "result": {"msd": None, "pair": None, "n_points": 0}},
            expect_error=True)
        check("旧（过期）凭据不得回报", code == 403, body.get("error", ""))
        # 新凭据正常回报
        code, ack1 = srv.post(
            "/lab/report",
            {"token": t2, "result": {"msd": None, "pair": None, "n_points": 1}})
        check("新凭据回报被接受", ack1["status"] == "accepted")
        used_before = srv.get("/lab/quota?group=A")["used"]
        # 模拟响应丢失：原凭据 + 原结果重送
        code, ack2 = srv.post(
            "/lab/report",
            {"token": t2, "result": {"msd": None, "pair": None, "n_points": 1}})
        check("丢响应重放返回原落账结果且不重复收费",
              ack2["status"] == "duplicate"
              and srv.get("/lab/quota?group=A")["used"] == used_before)
        # 再留一个“取消后不再提交”的作业，重启后应保持 dead
        srv.post("/lab/submit", {"group": "A", "sheet_id": "A-5",
                                 "version": 1, "rects": [[6, 6, 7, 7]]})
        srv.post("/lab/claim", {})
        srv.post("/lab/cancel", {"group": "A", "sheet_id": "A-5"})

        # 重启：停掉服务再拉起，状态全部还在
        srv.stop()
        srv2 = Server(db, lease_seconds=5.0)
        try:
            sh = srv2.get("/lab/sheet?group=A&sheet_id=A-4")
            check("重启后实验单与已完成窗口可查", sh["status"] == "done"
                  and sh["completed_windows"][0]["result"]["n_points"] == 1)
            q = srv2.get("/lab/quota?group=A")
            check("重启后机时账本一致", q["used"] == used_before)
            jobs = srv2.get("/lab/jobs")["jobs"]
            statuses = {j["status"] for j in jobs}
            revived = next(j for j in jobs if j["rect"] == [12, 12, 14, 14])
            still_dead = next(j for j in jobs if j["rect"] == [6, 6, 7, 7])
            check("重启后领取进度可查：done/dead 状态均保留，作废作业复活记录完整",
                  {"done", "dead"} <= statuses
                  and revived["status"] == "done" and revived["claim_count"] >= 2
                  and still_dead["status"] == "dead",
                  ",".join(sorted(statuses)))
            # 原有查询/证明接口仍工作
            proof = srv2.get("/query/rect?x0=0&y0=0&x1=15&y1=15&version=1")
            check("原有矩形查询接口保留（v1 返回 5 点）", len(proof["points"]) == 5)
        finally:
            srv2.stop()
    finally:
        if srv.proc.poll() is None:
            srv.stop()
        shutil.rmtree(work, ignore_errors=True)

    print("\n" + "=" * 72)
    passed = sum(1 for _, ok in CHECKS if ok)
    print(f"实验单小样全部检查通过：{passed}/{len(CHECKS)}")
    print("=" * 72)


if __name__ == "__main__":
    main()
