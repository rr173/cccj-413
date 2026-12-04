#!/usr/bin/env python3
"""test_retire.py — 在线退役与分批回收的单元测试。

覆盖：
  - 退役受理有界、可重复查询进度、版本号不复用、根值与状态永久可查；
  - 退役后普通区间/点号查询与新实验单被拒；省略版本号取最近开放版，无开放版明确报错；
  - 已接实验单照常查询/取消/结算，原样重送返回原单，未完成窗口可重新领取并用当时发布版算完；
  - 工作进程只能凭当前有效凭据取点：过期/换领/取消最后等待单/已结算凭据均被拒；
  - 回收分批且每批读+改持久记录 ≤512；共享节点保留，无主节点真正物理删除；
  - 开放版本、待发布 head、等待作业的节点绝不被提前删除；
  - 进程强杀后用同一库继续回收；旧库（无 node_refs）bootstrap 后行为正确。
"""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import mqt
from app import App, GC_BUDGET, RetiredVersionError, NoOpenVersionError
from lab import Lab, LabError

HERE = os.path.dirname(os.path.abspath(__file__))
CLI = [sys.executable, os.path.join(HERE, "cli.py")]


class RetireFixture(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="retire-test-")
        self.db = os.path.join(self.dir, "t.db")
        self.app = App(self.db)
        self.app.init(4)
        for pid, (x, y) in {"a": (1, 1), "b": (2, 2), "c": (10, 10),
                            "d": (11, 11), "e": (3, 3)}.items():
            self.app.submit(pid, x, y)
            self.app.accept(pid)
        self.v1 = self.app.publish()                      # v1: a,b,c,d,e
        self.app.withdraw("a")
        self.v2 = self.app.publish()                      # v2: b,c,d,e（与 v1 大量共享）
        self.lab = Lab(self.app.store, lease_seconds=30.0)
        self.lab.configure_group("G", 20)

    def tearDown(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def reopen(self):
        app = App(self.db)
        return app, Lab(app.store, lease_seconds=30.0)

    def drain(self, app=None):
        """把回收推进到当前可达成的稳定态，返回 (步数, 单批最大读写条数)。"""
        app = app or self.app
        mx, n = 0, 0
        while True:
            s = app.recycle_step()
            mx = max(mx, s.get("records_total", 0))
            n += 1
            if s.get("idle") or s.get("phase") == "finish":
                break
            self.assertLess(n, 2000)
        return n, mx

    # ---------- 退役受理与版本语义 ----------

    def test_retire_is_bounded_and_repeatable(self):
        self.app.store.reset_counters()
        st = self.app.retire_version(1)
        self.assertIn(st["status"], ("queued", "active"))
        # 受理本身读+改持久记录远低于 512（只改版本行、入一条走查根）
        self.assertLessEqual(self.app.store.reads + self.app.store.writes, GC_BUDGET)
        again = self.app.retire_version(1)              # 重复请求返回当前进度
        self.assertEqual(again["version"], 1)
        self.assertEqual(again["root"], self.v1["root"])
        # 版本号不复用：再发布得到 v3
        v3 = self.app.publish()
        self.assertEqual(v3["version"], 3)

    def test_retired_keeps_root_and_status_forever(self):
        self.app.retire_version(1)
        self.drain()
        info = self.app.version_info(1)
        self.assertEqual(info["root"], self.v1["root"])
        self.assertEqual(info["count"], self.v1["count"])
        self.assertEqual(info["status"], "retired")
        # 旧离线证明仍可用原根值验证（证明文档在退役前取得）
        doc = None
        app2 = App(self.db)
        # 重新构造一份等价证明不可取（节点可能已删）；这里直接验证根值仍可查且未被复用
        self.assertEqual(app2.store.get_version(1)["root"], self.v1["root"])

    def test_public_queries_rejected_after_retire(self):
        self.app.retire_version(1)
        with self.assertRaises(RetiredVersionError) as cm:
            self.app.query_rect(0, 0, 15, 15, version=1)
        self.assertEqual(cm.exception.code, 410)
        with self.assertRaises(RetiredVersionError) as cm:
            self.app.query_id("b", version=1)
        self.assertEqual(cm.exception.code, 410)
        # version_info 是根值发布通道，退役后仍可查（原根值/状态保留）
        self.assertEqual(self.app.version_info(1)["status"], "retired")

    def test_versionless_uses_latest_open_then_explicit_no_open(self):
        doc = self.app.query_rect(0, 0, 15, 15)   # 退役前默认最新
        self.assertEqual(doc["version"], 2)
        self.app.retire_version(1)
        doc = self.app.query_rect(0, 0, 15, 15)   # v1 退役不影响默认指向 v2
        self.assertEqual(doc["version"], 2)
        self.app.retire_version(2)
        self.drain()
        with self.assertRaises(NoOpenVersionError) as cm:
            self.app.query_rect(0, 0, 15, 15)
        self.assertEqual(cm.exception.code, 409)

    def test_new_sheet_rejected_but_resubmit_returns_original(self):
        # 退役前先接一张单
        sh = self.lab.submit_sheet("G", "s1", 1, [[0, 0, 15, 15]])
        self.assertEqual(sh["status"], "waiting")
        self.app.retire_version(1)
        # 新单被拒
        with self.assertRaises(RetiredVersionError):
            self.lab.submit_sheet("G", "s-new", 1, [[0, 0, 1, 1]])
        # 原样重送返回原单
        again = self.lab.submit_sheet("G", "s1", 1, [[0, 0, 15, 15]])
        self.assertTrue(again.get("resubmitted"))
        self.assertEqual(again["sheet_id"], "s1")

    # ---------- 已接实验单在退役后仍可做完 ----------

    def test_existing_sheet_completes_on_retired_version(self):
        self.lab.submit_sheet("G", "s1", 1, [[0, 0, 15, 15]])
        self.app.retire_version(1)
        self.drain()
        # 等待作业仍把 v1 整棵树留住
        self.assertIsNotNone(self.app.store.get_node(self.v1["root"]))
        job = self.lab.claim_job()
        self.assertEqual(job["version"], 1)
        _j, proof = self.lab.points_for_claim(job["token"])
        ok, msg = mqt.verify_rect_proof(
            4, self.v1["root"], tuple(proof["rect"]), proof["points"],
            proof["proof"], expected_count=self.v1["count"])
        self.assertTrue(ok, msg)
        self.assertEqual(len(proof["points"]), 5)
        ack = self.lab.report_result(
            job["token"], self.lab.compute_job(job["version"], job["rect"]))
        self.assertEqual(ack["status"], "accepted")
        # 结算后该版无主节点被回收
        self.drain()
        self.assertIsNone(self.app.store.get_node(self.v1["root"]))
        # 历史结果仍可查
        sh = self.lab.get_sheet("G", "s1")
        self.assertEqual(sh["status"], "done")
        self.assertEqual(sh["completed_windows"][0]["result"]["n_points"], 5)

    def test_unclaimed_and_expired_window_still_claimable_after_retire(self):
        self.lab.submit_sheet("G", "s1", 1, [[0, 0, 15, 15]])
        self.app.retire_version(1)
        # 从未领取：仍可领取
        job = self.lab.claim_job()
        self.assertIsNotNone(job)
        # 令其租约过期后另领
        self.app.store.conn.execute(
            "UPDATE lab_jobs SET lease_until=0.0 WHERE token=?", (job["token"],))
        job2 = self.lab.claim_job()
        self.assertNotEqual(job["token"], job2["token"])
        # 旧凭据取点被拒，新凭据可取
        with self.assertRaises(LabError):
            self.lab.points_for_claim(job["token"])
        _j, proof = self.lab.points_for_claim(job2["token"])
        self.assertTrue(proof["points"])

    def test_credential_gated_reads_reject_bad_tokens(self):
        # 两张退役前已接的单共用同一窗口
        self.lab.submit_sheet("G", "s1", 1, [[0, 0, 15, 15]])
        self.lab.submit_sheet("G", "s2", 1, [[0, 0, 15, 15]])
        self.app.retire_version(1)
        # 从未签发的凭据
        with self.assertRaises(LabError) as cm:
            self.lab.points_for_claim("deadbeef" * 8)
        self.assertEqual(cm.exception.code, 403)
        job = self.lab.claim_job()
        # 取消其中一张：另一张仍等待，凭据仍有效可取点
        self.lab.cancel_sheet("G", "s1")
        _j, proof = self.lab.points_for_claim(job["token"])
        self.assertTrue(proof["points"])
        # 取消最后一张等待单 -> 凭据立即不能取点，作业作废
        self.lab.cancel_sheet("G", "s2")
        with self.assertRaises(LabError):
            self.lab.points_for_claim(job["token"])
        # 已结算凭据拒绝：领取另一窗口作业并结算
        self.lab.submit_sheet("G", "s3", 2, [[0, 0, 15, 15]])  # v2 仍开放
        job2 = self.lab.claim_job()
        _j, proof = self.lab.points_for_claim(job2["token"])
        self.assertTrue(proof["points"])
        self.lab.report_result(job2["token"],
                               self.lab.compute_job(job2["version"], job2["rect"]))
        with self.assertRaises(LabError):
            self.lab.points_for_claim(job2["token"])

    # ---------- 回收预算、共享保留与物理删除 ----------

    def test_every_recycle_batch_within_budget(self):
        self.app.retire_version(1)
        _n, mx = self.drain()
        self.assertLessEqual(mx, GC_BUDGET)
        # 无负引用、无零引用残留、工作队列排空
        self.assertEqual(
            self.app.store.conn.execute(
                "SELECT COUNT(*) FROM node_refs WHERE refs<=0").fetchone()[0], 0)
        self.assertEqual(
            self.app.store.conn.execute("SELECT COUNT(*) FROM gc_work").fetchone()[0], 0)
        self.assertEqual(
            self.app.store.conn.execute(
                "SELECT COUNT(*) FROM gc_walk WHERE status='open'").fetchone()[0], 0)

    def test_shared_nodes_survive_until_last_keeper_gone(self):
        # v2 仍开放：v1/v2 共享节点必须保留；v1 独有节点删除
        self.app.retire_version(1)
        self.drain()
        self.assertIsNotNone(self.app.store.get_node(self.v2["root"]))
        d2 = self.app.query_rect(0, 0, 15, 15)
        ok, msg = mqt.verify_rect_proof(
            4, self.v2["root"], tuple(d2["rect"]), d2["points"], d2["proof"],
            expected_count=self.v2["count"])
        self.assertTrue(ok, msg)
        # v1 独有的 a 叶子应已物理删除（v2 不含 a）
        self.assertIsNone(self.app.store.get_node(self.v1["root"]))
        # 再退役 v2：其节点最终全部移除（head 仍指向 v2 同一棵树，故先制造 head 变化）
        self.app.submit("z", 7, 7)
        self.app.accept("z")
        self.app.retire_version(2)
        self.drain()
        self.assertIsNone(self.app.store.get_node(self.v2["root"]))

    def test_unpublished_head_nodes_always_retained(self):
        self.app.retire_version(1)
        self.app.retire_version(2)
        # head 与 v2 同根；制造一个未发布变更，head 成为独立保留根
        self.app.submit("z", 7, 7)
        self.app.accept("z")
        self.drain()
        head_root, _ = self.app.tree.head()
        self.assertIsNotNone(self.app.store.get_node(head_root))

    # ---------- 崩溃续跑 ----------

    def test_recycle_resumes_after_hard_kill(self):
        self.app.retire_version(1)
        # 故障注入：本批提交前 os._exit(3) 模拟强杀（事务回滚，库保持一致）
        p = subprocess.run(
            CLI + ["--db", self.db, "recycle", "--crash-after-batch"],
            capture_output=True, timeout=30)
        self.assertEqual(p.returncode, 3)
        # 强杀的批次已回滚；用同一个库继续，最终仍能收敛完成
        app2, _lab2 = self.reopen()
        _n, mx = self.drain(app2)
        self.assertLessEqual(mx, GC_BUDGET)
        st = app2.retirement_status(1)
        self.assertEqual(st["status"], "done")
        self.assertEqual(
            app2.store.conn.execute(
                "SELECT COUNT(*) FROM node_refs WHERE refs<0").fetchone()[0], 0)
        app2.store.conn.close()

    # ---------- 旧库 bootstrap ----------

    def test_legacy_db_bootstrap_then_retire(self):
        # 模拟退役功能上线前的旧库：直接删掉 GC 表与 refs，重建连接触发升级标记
        self.app.store.conn.execute("DROP TABLE IF EXISTS gc_work")
        self.app.store.conn.execute("DROP TABLE IF EXISTS gc_walk")
        self.app.store.conn.execute("DROP TABLE IF EXISTS node_refs")
        self.app.store.conn.execute("DROP TABLE IF EXISTS gc_pending")
        self.app.store.conn.execute("DROP TABLE IF EXISTS gc_state")
        self.app.store.conn.execute("DROP TABLE IF EXISTS gc_versions")
        self.app.store.conn.execute("DROP TABLE IF EXISTS gc_batches")
        app2 = App(self.db)   # 重新打开：识别为旧库，置 legacy_db
        self.assertEqual(app2.store.gc_state_get("legacy_db"), "1")
        # 先跑完 bootstrap 播种走查，把旧库各保留根（含 head、开放版本）的引用计数补齐
        _n0, mx0 = self.drain(app2)
        self.assertLessEqual(mx0, GC_BUDGET)
        lab2 = Lab(app2.store)
        lab2.configure_group("H", 5)
        lab2.submit_sheet("H", "h1", 2, [[0, 0, 15, 15]])
        app2.retire_version(2)
        _n, mx = self.drain(app2)
        self.assertLessEqual(mx, GC_BUDGET)
        # bootstrap 后所有存活节点都有正引用，无负/零残留
        self.assertEqual(
            app2.store.conn.execute(
                "SELECT COUNT(*) FROM node_refs WHERE refs<=0").fetchone()[0], 0)
        # v2 被等待作业保留，根仍在；作业做完后可回收
        self.assertIsNotNone(app2.store.get_node(self.v2["root"]))
        job = lab2.claim_job()
        lab2.report_result(job["token"], lab2.compute_job(job["version"], job["rect"]))
        self.drain(app2)
        # 作业结算后 v2 无保留方（head 已变为含 z 的新树时由对应测试覆盖），节点可回收
        app2.store.conn.close()

    # ---------- 离线证明在节点物理删除后仍可用原根验证 ----------

    def test_offline_proof_verifies_after_nodes_deleted(self):
        # 退役前取得一份矩形证明与点号证明及可信根值（学生离线保存）
        doc = self.app.query_rect(0, 0, 15, 15, version=1)
        idoc = self.app.query_id("b", version=1)
        root, count, depth = self.v1["root"], self.v1["count"], 4
        # 退役并把 v1 节点彻底回收（无等待作业引用 v1）
        self.app.retire_version(1)
        self.drain()
        self.assertIsNone(self.app.store.get_node(self.v1["root"]))
        # 纯离线验证：不读数据库，只用证明自带哈希与原根值
        ok, msg = mqt.verify_rect_proof(
            depth, root, tuple(doc["rect"]), doc["points"], doc["proof"],
            expected_count=count)
        self.assertTrue(ok, msg)
        # 点号证明同理
        ok, msg = mqt.verify_id_proof(
            depth, root, idoc["id"], idoc["x"], idoc["y"], idoc["member"],
            idoc["proof"])
        self.assertTrue(ok, msg)
        # 历史实验结果与已结算机时在节点删除后仍可查
        self.lab.configure_group("K", 5)
        self.lab.submit_sheet("K", "k1", 2, [[0, 0, 15, 15]])
        job = self.lab.claim_job()
        self.lab.report_result(job["token"],
                               self.lab.compute_job(job["version"], job["rect"]))
        self.drain()
        sh = self.lab.get_sheet("K", "k1")
        self.assertEqual(sh["completed_windows"][0]["result"]["n_points"], 4)
        self.assertEqual(self.lab.get_quota("K")["used"], 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
