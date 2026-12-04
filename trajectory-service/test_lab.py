#!/usr/bin/env python3
"""test_lab.py — 实验单服务测试：计算规则、机时账本、共用/取消/重领、
凭据过期与重放、幂等提交、重启持久化、多连接并发串行化、HTTP+独立工作进程。"""
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
import unittest
import urllib.request
from http.server import ThreadingHTTPServer

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import kinematics
from app import App
from lab import Lab, LabError
from service import Handler

HERE = os.path.dirname(os.path.abspath(__file__))
WORKER = [sys.executable, os.path.join(HERE, "worker.py")]


class TestKinematics(unittest.TestCase):
    def test_basic_max(self):
        pts = [("a", 0, 0), ("b", 3, 4), ("c", 1, 1)]
        r = kinematics.max_squared_displacement(pts)
        self.assertEqual(r["msd"], 25)
        self.assertEqual(r["pair"], ["a", "b"])

    def test_tie_lexicographic_pair(self):
        pts = [("a", 0, 0), ("b", 1, 1), ("c", 1, 1)]
        r = kinematics.max_squared_displacement(pts)
        self.assertEqual(r["msd"], 2)  # a-b 与 a-c 并列
        self.assertEqual(r["pair"], ["a", "b"])  # 先排序点对，再取字典序最小

    def test_pair_ids_sorted_even_when_input_reversed(self):
        pts = [("z", 0, 0), ("a", 3, 4)]
        r = kinematics.max_squared_displacement(pts)
        self.assertEqual(r["pair"], ["a", "z"])

    def test_same_coordinate_distinct_ids_form_pair(self):
        pts = [("a", 5, 5), ("b", 5, 5)]
        r = kinematics.max_squared_displacement(pts)
        self.assertEqual(r["msd"], 0)
        self.assertEqual(r["pair"], ["a", "b"])

    def test_fewer_than_two_points_empty(self):
        self.assertIsNone(kinematics.max_squared_displacement([]))
        self.assertIsNone(kinematics.max_squared_displacement([("a", 1, 2)]))


class LabFixture(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="lab-test-")
        self.db = os.path.join(self.dir, "t.db")
        app = App(self.db)
        app.init(4)
        for pid, x, y in [("p0", 0, 0), ("p1", 3, 4), ("p2", 10, 10),
                          ("p3", 10, 10), ("p4", 15, 1)]:
            app.submit(pid, x, y)
            app.accept(pid)
        app.publish()  # v1
        self.app = app
        self.lab = Lab(app.store, lease_seconds=30.0)

    def tearDown(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def reopen(self):
        app = App(self.db)
        return app, Lab(app.store, lease_seconds=30.0)

    def rect_all(self):
        return [0, 0, 15, 15]

    def expected_all(self):
        return kinematics.max_squared_displacement(
            [("p0", 0, 0), ("p1", 3, 4), ("p2", 10, 10),
             ("p3", 10, 10), ("p4", 15, 1)])


class TestSheetAndQuota(LabFixture):
    def test_submit_reservation_and_quota_view(self):
        self.lab.configure_group("g1", 3)
        sheet = self.lab.submit_sheet("g1", "s1", 1, [self.rect_all()])
        self.assertEqual(sheet["status"], "waiting")
        q = self.lab.get_quota("g1")
        self.assertEqual(q, {"group": "g1", "quota": 3, "used": 0,
                             "reserved": 1, "available": 2})

    def test_unknown_group_and_version_rejected(self):
        with self.assertRaises(LabError) as cm:
            self.lab.submit_sheet("nope", "s", 1, [self.rect_all()])
        self.assertEqual(cm.exception.code, 404)
        self.lab.configure_group("g1", 3)
        with self.assertRaises(LabError) as cm:
            self.lab.submit_sheet("g1", "s", 99, [self.rect_all()])
        self.assertEqual(cm.exception.code, 404)

    def test_duplicate_rect_within_sheet_rejected(self):
        self.lab.configure_group("g1", 3)
        with self.assertRaises(LabError):
            self.lab.submit_sheet("g1", "s", 1,
                                  [[0, 0, 1, 1], [1, 1, 0, 0]])  # 规范化后重复

    def test_insufficient_quota_rejects_whole_sheet(self):
        self.lab.configure_group("g1", 1)
        with self.assertRaises(LabError) as cm:
            self.lab.submit_sheet("g1", "s", 1,
                                  [[0, 0, 1, 1], [2, 2, 3, 3]])
        self.assertEqual(cm.exception.code, 402)
        # 整单拒绝：不留任何作业/预留/单据
        self.assertEqual(self.lab.list_sheets(), [])
        self.assertEqual(self.lab.list_jobs(), [])
        self.assertEqual(self.lab.get_quota("g1")["reserved"], 0)

    def test_idempotent_resubmit_same_content(self):
        self.lab.configure_group("g1", 3)
        s1 = self.lab.submit_sheet("g1", "s1", 1, [[0, 0, 1, 1]])
        s2 = self.lab.submit_sheet("g1", "s1", 1, [[0, 0, 1, 1]])
        self.assertTrue(s2.get("resubmitted"))
        self.assertEqual(s1["sheet_id"], s2["sheet_id"])
        self.assertEqual(self.lab.get_quota("g1")["reserved"], 1)  # 未重复预留

    def test_resubmit_different_content_rejected(self):
        self.lab.configure_group("g1", 3)
        self.lab.submit_sheet("g1", "s1", 1, [[0, 0, 1, 1]])
        with self.assertRaises(LabError) as cm:
            self.lab.submit_sheet("g1", "s1", 1, [[2, 2, 3, 3]])
        self.assertEqual(cm.exception.code, 409)
        with self.assertRaises(LabError):
            self.lab.submit_sheet("g1", "s1", 2, [[0, 0, 1, 1]])


class TestJobLifecycle(LabFixture):
    def _setup_two_groups(self):
        self.lab.configure_group("g1", 2)
        self.lab.configure_group("g2", 2)
        self.lab.submit_sheet("g1", "s1", 1, [self.rect_all()])
        self.lab.submit_sheet("g2", "s2", 1, [self.rect_all()])
        jobs = self.lab.list_jobs()
        self.assertEqual(len(jobs), 1)  # 同版同窗口共用一个作业
        q1, q2 = self.lab.get_quota("g1"), self.lab.get_quota("g2")
        self.assertEqual((q1["reserved"], q2["reserved"]), (1, 1))
        return jobs[0]

    def test_shared_window_charges_earliest_group_only(self):
        self._setup_two_groups()
        job = self.lab.claim_job("w1")
        result = self.lab.compute_job(job["version"], job["rect"])
        ack = self.lab.report_result(job["token"], result)
        self.assertEqual(ack["status"], "accepted")
        self.assertEqual(ack["charged_group"], "g1")  # 最早提交的单
        self.assertEqual(ack["result"], self.expected_all())
        # 只收一格：g1 结算，g2 免费复用；两个组的预留都释放
        self.assertEqual(self.lab.get_quota("g1")["used"], 1)
        self.assertEqual(self.lab.get_quota("g2")["used"], 0)
        self.assertEqual(self.lab.get_quota("g1")["reserved"], 0)
        self.assertEqual(self.lab.get_quota("g2")["reserved"], 0)
        # 两张单都拿到同一结果
        for g, sid in (("g1", "s1"), ("g2", "s2")):
            sh = self.lab.get_sheet(g, sid)
            self.assertEqual(sh["status"], "done")
            self.assertEqual(sh["completed_windows"][0]["result"], self.expected_all())
        self.assertEqual(self.lab.list_jobs()[0]["status"], "done")

    def test_cancel_earliest_then_other_group_settles(self):
        # s1 含两个窗口：R1 先完成并保留结果；R2 与 g2 共用后取消
        self.lab.configure_group("g1", 3)
        self.lab.configure_group("g2", 3)
        r1, r2 = [0, 0, 2, 2], self.rect_all()
        self.lab.submit_sheet("g1", "s1", 1, [r1, r2])
        j1 = self.lab.claim_job()
        self.lab.report_result(j1["token"], self.lab.compute_job(j1["version"], j1["rect"]))
        self.lab.submit_sheet("g2", "s2", 1, [r2])
        j2 = self.lab.claim_job()
        self.assertIsNotNone(j2)
        # g1 在计算进行中取消
        sh = self.lab.cancel_sheet("g1", "s1")
        self.assertEqual(sh["status"], "cancelled")
        # g1 的预留释放；g2 仍预留；作业仍可由当前工作进程继续
        self.assertEqual(self.lab.get_quota("g1")["reserved"], 0)
        self.assertEqual(self.lab.get_quota("g2")["reserved"], 1)
        # 当前凭据仍有效，回报由仍在等待且最早的 g2 结算
        ack = self.lab.report_result(j2["token"], self.lab.compute_job(j2["version"], j2["rect"]))
        self.assertEqual(ack["charged_group"], "g2")
        self.assertEqual(self.lab.get_quota("g2")["used"], 1)
        # 取消单：此前结果保留，之后的结果不补进
        s1 = self.lab.get_sheet("g1", "s1")
        statuses = {tuple(w["rect"]): w for w in s1["windows"]}
        self.assertEqual(statuses[tuple(r1)]["status"], "done")
        self.assertIsNotNone(statuses[tuple(r1)]["result"])
        self.assertEqual(statuses[tuple(r2)]["status"], "cancelled")
        self.assertIsNone(statuses[tuple(r2)]["result"])
        # 已结算机时不退（g1 为 r1 付的一格仍在）
        self.assertEqual(self.lab.get_quota("g1")["used"], 1)

    def test_last_waiter_cancel_kills_job_and_rejects_late_report(self):
        self.lab.configure_group("g3", 2)
        self.lab.submit_sheet("g3", "s1", 1, [self.rect_all()])
        job = self.lab.claim_job()
        token = job["token"]
        self.lab.cancel_sheet("g3", "s1")
        self.assertEqual(self.lab.list_jobs()[0]["status"], "dead")
        self.assertEqual(self.lab.get_quota("g3")["reserved"], 0)
        # 迟到结果不得入账
        with self.assertRaises(LabError) as cm:
            self.lab.report_result(token, self.expected_all())
        self.assertEqual(cm.exception.code, 403)
        self.assertEqual(self.lab.list_jobs()[0]["status"], "dead")
        self.assertIsNone(self.lab.list_jobs()[0]["result"])
        self.assertEqual(self.lab.get_quota("g3")["used"], 0)

    def test_resubmit_same_window_revives_for_reclaim(self):
        self.lab.configure_group("g3", 2)
        self.lab.submit_sheet("g3", "s1", 1, [self.rect_all()])
        t1 = self.lab.claim_job()["token"]
        self.lab.cancel_sheet("g3", "s1")
        with self.assertRaises(LabError):
            self.lab.report_result(t1, self.expected_all())
        # 重新有人提交同一窗口（新单）-> 作业复活，可重新领取
        self.lab.submit_sheet("g3", "s2", 1, [self.rect_all()])
        job = self.lab.list_jobs()[0]
        self.assertEqual(job["status"], "waiting")
        t2 = self.lab.claim_job()["token"]
        self.assertNotEqual(t1, t2)
        self.assertEqual(job["job_id"], self.lab.list_jobs()[0]["job_id"])  # 复用同一作业身份
        # 旧凭据的迟到回报仍被拒
        with self.assertRaises(LabError):
            self.lab.report_result(t1, self.expected_all())
        ack = self.lab.report_result(t2, self.lab.compute_job(1, self.rect_all()))
        self.assertEqual(ack["status"], "accepted")

    def test_lease_expiry_allows_reclaim_and_old_token_rejected(self):
        self.lab.configure_group("g1", 2)
        self.lab.submit_sheet("g1", "s1", 1, [self.rect_all()])
        t1 = self.lab.claim_job()["token"]
        # 租约过期（不依赖真实 sleep）
        self.app.store.conn.execute(
            "UPDATE lab_jobs SET lease_until=? WHERE token=?", (0.0, t1))
        j2 = self.lab.claim_job()
        self.assertNotEqual(t1, j2["token"])
        self.assertEqual(j2["claim_count"], 2)
        with self.assertRaises(LabError) as cm:
            self.lab.report_result(t1, self.expected_all())
        self.assertEqual(cm.exception.code, 403)
        # 未过期但已被取代的凭据同样不得回报
        ack = self.lab.report_result(j2["token"], self.lab.compute_job(1, self.rect_all()))
        self.assertEqual(ack["status"], "accepted")

    def test_expired_token_even_without_reclaim_is_rejected(self):
        lab = Lab(self.app.store, lease_seconds=0.05)
        lab.configure_group("g1", 2)
        lab.submit_sheet("g1", "s1", 1, [self.rect_all()])
        job = lab.claim_job()
        import time
        time.sleep(0.08)
        with self.assertRaises(LabError) as cm:
            lab.report_result(job["token"], self.expected_all())
        self.assertEqual(cm.exception.code, 403)

    def test_duplicate_report_returns_original_without_double_charge(self):
        self.lab.configure_group("g1", 2)
        self.lab.submit_sheet("g1", "s1", 1, [self.rect_all()])
        job = self.lab.claim_job()
        result = self.lab.compute_job(1, self.rect_all())
        ack1 = self.lab.report_result(job["token"], result)
        ack2 = self.lab.report_result(job["token"], result)  # 模拟响应丢失重送
        self.assertEqual(ack1["status"], "accepted")
        self.assertEqual(ack2["status"], "duplicate")
        self.assertEqual(ack2["result"], result)
        rows = self.app.store.conn.execute(
            "SELECT COUNT(*) FROM lab_ledger").fetchone()[0]
        self.assertEqual(rows, 1)  # 未重复收费
        with self.assertRaises(LabError):
            self.lab.report_result(job["token"], {**result, "msd": 1})  # 同凭据换结果

    def test_completed_window_reused_without_reservation_or_charge(self):
        self.lab.configure_group("g1", 3)
        self.lab.submit_sheet("g1", "s1", 1, [self.rect_all()])
        job = self.lab.claim_job()
        self.lab.report_result(job["token"], self.lab.compute_job(1, self.rect_all()))
        self.assertEqual(self.lab.get_quota("g1")["used"], 1)
        # 另一张单复用已完成窗口
        s2 = self.lab.submit_sheet("g1", "s2", 1, [self.rect_all(), [0, 0, 1, 1]])
        done_win = next(w for w in s2["windows"]
                        if w["rect"] == self.rect_all())
        self.assertEqual(done_win["status"], "done")
        q = self.lab.get_quota("g1")
        self.assertEqual(q["used"], 1)       # 复用不收费
        self.assertEqual(q["reserved"], 1)   # 只为新窗口预留一格

    def test_fewer_than_two_points_gives_empty_result(self):
        self.lab.configure_group("g1", 2)
        # 矩形只框住 p0 一个点
        self.lab.submit_sheet("g1", "s1", 1, [[0, 0, 0, 0]])
        job = self.lab.claim_job()
        ack = self.lab.report_result(job["token"], self.lab.compute_job(1, [0, 0, 0, 0]))
        self.assertEqual(ack["result"], {"msd": None, "pair": None, "n_points": 1})

    def test_compute_pins_submitted_version_even_after_new_publish(self):
        self.lab.configure_group("g1", 2)
        self.lab.submit_sheet("g1", "s1", 1, [self.rect_all()])
        job = self.lab.claim_job()
        # 处理中导师撤回 p0 并发布 v2
        self.app.withdraw("p0")
        self.app.publish()
        result = self.lab.compute_job(job["version"], job["rect"])
        self.assertEqual(result, self.expected_all())  # 仍是 v1 的点集
        ack = self.lab.report_result(job["token"], result)
        self.assertEqual(ack["version"], 1)
        # v2 的计算确实少一个点
        v2 = self.lab.compute_job(2, self.rect_all())
        self.assertEqual(v2["n_points"], 4)


class TestPersistence(LabFixture):
    def test_state_survives_restart(self):
        self.lab.configure_group("g1", 3)
        self.lab.submit_sheet("g1", "s1", 1, [[0, 0, 2, 2], [3, 3, 5, 5]])
        job = self.lab.claim_job()
        self.lab.report_result(job["token"], self.lab.compute_job(job["version"], job["rect"]))
        app2, lab2 = self.reopen()  # 模拟服务重启
        sh = lab2.get_sheet("g1", "s1")
        self.assertEqual(sh["completed_count"], 1)
        q = lab2.get_quota("g1")
        self.assertEqual((q["used"], q["reserved"]), (1, 1))
        jobs = lab2.list_jobs()
        self.assertEqual({j["status"] for j in jobs}, {"done", "waiting"})
        # 重启后领取进度仍在，可继续领取剩余窗口
        again = lab2.claim_job()
        self.assertIsNotNone(again)
        app2.store.conn.close()


class TestConcurrentSerialization(LabFixture):
    def test_cancel_and_report_interleave(self):
        lab = self.lab
        lab.configure_group("g1", 2)
        lab.configure_group("g2", 2)
        lab.submit_sheet("g1", "s1", 1, [self.rect_all()])
        lab.submit_sheet("g2", "s2", 1, [self.rect_all()])
        token = lab.claim_job()["token"]
        errors = []

        def use(fn):
            try:
                fn()
            except LabError as e:
                errors.append(e)
            except sqlite3.OperationalError as e:
                errors.append(e)

        # 多个独立连接（各自 App/Lab）并发取消与回报
        conns = []

        def make_lab():
            app = App(self.db)
            conns.append(app)
            return Lab(app.store, lease_seconds=30.0)

        result = self.expected_all()
        lab_a = make_lab()
        lab_b = make_lab()
        lab_c = make_lab()
        threads = [
            threading.Thread(target=use, args=(lambda: lab_a.cancel_sheet("g1", "s1"),)),
            threading.Thread(target=use, args=(lambda: lab_b.cancel_sheet("g1", "s1"),)),
            threading.Thread(target=use, args=(lambda: lab_c.report_result(token, result),)),
            threading.Thread(target=use, args=(lambda: make_lab().report_result(token, result),)),
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        for c in conns:
            c.store.conn.close()
        job = self.lab.list_jobs()[0]
        ledger = self.app.store.conn.execute(
            "SELECT gid, COUNT(*) FROM lab_ledger GROUP BY gid").fetchall()
        total_charged = sum(n for _, n in ledger)
        # g2 从未取消：无论如何交错，作业最终要么 done（恰好一格、付给 g2），
        # 要么仍 waiting（取消先发生时 g1 取消不影响 g2 的等待）；绝不会 dead。
        self.assertIn(job["status"], ("done", "waiting"))
        if job["status"] == "done":
            # 结果入账：恰好一格，且付给未取消的等待单小组 g2
            self.assertEqual(total_charged, 1)
            self.assertEqual(ledger, [("g2", 1)])
            self.assertEqual(self.app.store.conn.execute(
                "SELECT COUNT(*) FROM lab_reservations").fetchone()[0], 0)
        else:
            self.assertEqual(total_charged, 0)
            # g2 的预留仍在，凭据仍可被当前工作进程回报
            self.assertEqual(self.lab.get_quota("g2")["reserved"], 1)
        # 不存在“扣给已取消单”的情况
        rows = self.app.store.conn.execute(
            "SELECT l.sheet_id FROM lab_ledger l JOIN lab_sheets s "
            "ON s.gid=l.gid AND s.sheet_id=l.sheet_id WHERE s.status='cancelled'").fetchall()
        self.assertEqual(rows, [])


class TestHttpAndWorker(LabFixture):
    def test_worker_subprocess_end_to_end(self):
        Handler.app = self.app
        Handler.lab = self.lab
        srv = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        port = srv.server_address[1]
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        try:
            base = f"http://127.0.0.1:{port}"
            def post(path, obj):
                req = urllib.request.Request(
                    base + path, data=json.dumps(obj).encode(),
                    headers={"Content-Type": "application/json"})
                try:
                    with urllib.request.urlopen(req) as resp:
                        return resp.status, json.loads(resp.read())
                except Exception as e:  # urllib HTTPError
                    return e.code, json.loads(e.read())

            def get(path):
                with urllib.request.urlopen(base + path) as resp:
                    return json.loads(resp.read())

            post("/lab/groups", {"group": "g1", "quota": 2})
            # 无作业时 --once 退出码为 1
            p_idle = subprocess.run(WORKER + ["--url", base, "--once"],
                                    capture_output=True, text=True)
            self.assertEqual(p_idle.returncode, 1, p_idle.stdout + p_idle.stderr)
            post("/lab/submit", {"group": "g1", "sheet_id": "s1", "version": 1,
                                 "rects": [self.rect_all()]})
            # 独立工作进程领取并回报
            p = subprocess.run(WORKER + ["--url", base, "--once"],
                               capture_output=True, text=True)
            self.assertEqual(p.returncode, 0, p.stderr)
            self.assertIn('"event": "reported"', p.stdout)
            sh = get("/lab/sheet?group=g1&sheet_id=s1")
            self.assertEqual(sh["status"], "done")
            self.assertEqual(sh["completed_windows"][0]["result"], self.expected_all())
            q = get("/lab/quota?group=g1")
            self.assertEqual(q["used"], 1)
            # 作业清空后再次领取 -> 空闲
            p_idle2 = subprocess.run(WORKER + ["--url", base, "--once"],
                                     capture_output=True, text=True)
            self.assertEqual(p_idle2.returncode, 1)
            # 原有查询接口仍可用
            doc = get("/query/rect?x0=0&y0=0&x1=15&y1=15&version=1")
            self.assertEqual(len(doc["points"]), 5)
        finally:
            srv.shutdown()


if __name__ == "__main__":
    unittest.main(verbosity=2)
