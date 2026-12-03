#!/usr/bin/env python3
"""tests.py — 单元测试：哈希、树构建一致性、证明往返、完备性/隐私、限额、恢复、HTTP。"""
import json
import os
import random
import shutil
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import mqt
from app import App

HERE = os.path.dirname(os.path.abspath(__file__))
CLI = [sys.executable, os.path.join(HERE, "cli.py")]


class TestHash(unittest.TestCase):
    def test_empty_hashes_distinct_per_level(self):
        E = mqt.empty_hashes(8)
        self.assertEqual(len(set(E)), 9)

    def test_leaf_hash_order_insensitive(self):
        self.assertEqual(mqt.leaf_hash(["b", "a"]), mqt.leaf_hash(["a", "b"]))

    def test_node_hash_binds_count_and_level(self):
        E = mqt.empty_hashes(4)
        h1 = mqt.node_hash(2, [(E[1], 1), (E[1], 0), (E[1], 0), (E[1], 0)])
        h2 = mqt.node_hash(2, [(E[1], 0), (E[1], 1), (E[1], 0), (E[1], 0)])
        h3 = mqt.node_hash(3, [(E[1], 1), (E[1], 0), (E[1], 0), (E[1], 0)])
        self.assertNotEqual(h1, h2)
        self.assertNotEqual(h1, h3)


class TempAppMixin(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="mqt-test-")
        self.db = os.path.join(self.dir, "t.db")

    def tearDown(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def make_app(self, depth=4):
        app = App(self.db)
        app.init(depth)
        return app


class TestTree(TempAppMixin):
    def _random_points(self, rng, space, n):
        pts = {}
        serial = [0]
        while len(pts) < n:
            x, y = rng.randrange(space), rng.randrange(space)
            pts.setdefault((x, y), []).append(f"p{serial[0]}")
            serial[0] += 1
        return [(pid, x, y) for (x, y), ids in pts.items() for pid in ids]

    def test_bulk_vs_incremental_root(self):
        rng = random.Random(42)
        pts = self._random_points(rng, 16, 200)
        # 批量
        app1 = self.make_app(4)
        root1, count1, nodes = app1.tree.bulk_load(pts)
        # 增量
        db2 = os.path.join(self.dir, "t2.db")
        app2 = App(db2)
        app2.init(4)
        for pid, x, y in pts:
            app2.submit(pid, x, y)
            app2.accept(pid)
        root2, count2 = app2.tree.head()
        self.assertEqual(root1, root2)
        self.assertEqual(count1, count2)

    def test_rect_proof_roundtrip_and_completeness(self):
        rng = random.Random(7)
        app = self.make_app(4)
        pts = self._random_points(rng, 16, 120)
        for pid, x, y in pts:
            app.submit(pid, x, y)
            app.accept(pid)
        app.publish()
        root, count = app.tree.head()
        approved = [(pid, x, y) for pid, x, y in pts]
        for _ in range(60):
            x0 = rng.randrange(-4, 20)
            y0 = rng.randrange(-4, 20)
            x1 = x0 + rng.randrange(0, 10)
            y1 = y0 + rng.randrange(0, 10)
            doc = app.query_rect(x0, y0, x1, y1)
            ok, msg = mqt.verify_rect_proof(4, root, (x0, y0, x1, y1),
                                            doc["points"], doc["proof"],
                                            expected_count=count)
            self.assertTrue(ok, msg)
            got = sorted((p[0], p[1], p[2]) for p in doc["points"])
            want = sorted((pid, x, y) for pid, x, y in approved
                          if x0 <= x <= x1 and y0 <= y <= y1)
            self.assertEqual(got, want, f"rect {(x0,y0,x1,y1)}")

    def test_missing_point_detected(self):
        app = self.make_app(4)
        for i, (x, y) in enumerate([(1, 1), (2, 2), (3, 3), (3, 3)]):
            app.submit(f"p{i}", x, y)
            app.accept(f"p{i}")
        app.publish()
        root, count = app.tree.head()
        doc = app.query_rect(0, 0, 15, 15)
        self.assertEqual(len(doc["points"]), 4)
        # 漏报一个实际命中点 -> 必须被识别
        doc["points"] = doc["points"][:3]
        ok, msg = mqt.verify_rect_proof(4, root, (0, 0, 15, 15), doc["points"], doc["proof"])
        self.assertFalse(ok)

    def test_outside_space_rect_empty(self):
        app = self.make_app(4)
        app.submit("a", 1, 1)
        app.accept("a")
        app.publish()
        root, _ = app.tree.head()
        doc = app.query_rect(100, -50, 200, -10)
        self.assertEqual(doc["points"], [])
        self.assertIsNone(doc["proof"])
        ok, msg = mqt.verify_rect_proof(4, root, (100, -50, 200, -10), [], None)
        self.assertTrue(ok, msg)
        # 空间外矩形配非空证明 -> 拒绝
        ok, _ = mqt.verify_rect_proof(4, root, (100, -50, 200, -10),
                                      [["a", 1, 1]], {"t": "full", "n": 1})
        self.assertFalse(ok)

    def test_id_proof_member_and_nonmember(self):
        app = self.make_app(4)
        app.submit("p", 3, 4)
        app.submit("q", 3, 4)   # 同坐标
        app.submit("r", 5, 5)
        for pid in ("p", "q", "r"):
            app.accept(pid)
        app.publish()          # v1: p,q,r
        app.withdraw("p")
        app.publish()          # v2: q,r
        v1 = app.store.get_version(1)
        v2 = app.store.get_version(2)
        d = app.query_id("p", version=1)
        ok, msg = mqt.verify_id_proof(4, v1["root"], "p", 3, 4, True, d["proof"])
        self.assertTrue(ok, msg)
        d = app.query_id("p", version=2)
        self.assertFalse(d["member"])
        ok, msg = mqt.verify_id_proof(4, v2["root"], "p", 3, 4, False, d["proof"])
        self.assertTrue(ok, msg)
        # 同坐标的 q 在 v2 仍是成员
        d = app.query_id("q", version=2)
        ok, msg = mqt.verify_id_proof(4, v2["root"], "q", 3, 4, True, d["proof"])
        self.assertTrue(ok, msg)

    def test_old_proof_still_verifies_after_change(self):
        app = self.make_app(4)
        app.submit("p", 3, 4)
        app.submit("q", 3, 4)
        app.accept("p")
        app.accept("q")
        app.publish()
        v1 = app.store.get_version(1)
        doc_v1 = app.query_rect(3, 4, 3, 4, version=1)
        app.withdraw("p")
        app.publish()
        v2 = app.store.get_version(2)
        # 旧证明 + 旧根：仍有效，且仍含 p 和 q
        ok, msg = mqt.verify_rect_proof(4, v1["root"], (3, 4, 3, 4),
                                        doc_v1["points"], doc_v1["proof"],
                                        expected_count=v1["count"])
        self.assertTrue(ok, msg)
        self.assertEqual(sorted(p[0] for p in doc_v1["points"]), ["p", "q"])
        # 新证明只含 q
        doc_v2 = app.query_rect(3, 4, 3, 4, version=2)
        self.assertEqual([p[0] for p in doc_v2["points"]], ["q"])
        ok, msg = mqt.verify_rect_proof(4, v2["root"], (3, 4, 3, 4),
                                        doc_v2["points"], doc_v2["proof"],
                                        expected_count=v2["count"])
        self.assertTrue(ok, msg)
        # 旧证明 + 新根：必须失败
        ok, _ = mqt.verify_rect_proof(4, v2["root"], (3, 4, 3, 4),
                                      doc_v1["points"], doc_v1["proof"])
        self.assertFalse(ok)

    def test_recover_roll_forward(self):
        app = self.make_app(4)
        app.submit("p", 1, 1)
        app.accept("p")
        app.publish()
        # 手工构造“阶段1已提交、阶段2未执行”的中断现场
        app.store.begin()
        new_root, new_count = app.tree.update(1, 1, "p", False)
        app.store.set_meta("journal", json.dumps(
            {"op": "withdraw", "id": "p", "new_root": new_root, "new_count": new_count}))
        app.store.commit()
        # 重新打开 -> 自动恢复
        app2 = App(self.db)
        self.assertIsNotNone(app2.recovery_note)
        self.assertIn("rolled forward", app2.recovery_note)
        self.assertEqual(app2.store.get_point("p")["status"], "withdrawn")
        root, count = app2.tree.head()
        self.assertEqual((root, count), (new_root, new_count))


class TestLimits(TempAppMixin):
    """规模样例：65,536 规则网格点（256×256，depth=8）。"""

    def test_grid_limits(self):
        app = self.make_app(8)
        app.load_grid()
        app.publish()
        # 撤回单点：读写均 ≤ 512 条持久记录
        app.store.reset_counters()
        app.withdraw("g100-100")
        self.assertLessEqual(app.store.reads, 512, f"reads={app.store.reads}")
        self.assertLessEqual(app.store.writes, 512, f"writes={app.store.writes}")
        app.publish()
        # 冷启动 8×8 证明：读取 ≤ 512 + 返回点数；证明 ≤ 512 项 + 返回点数
        for rect in [(100, 100, 107, 107), (96, 96, 103, 103), (0, 0, 7, 7)]:
            app.store.reset_counters()
            doc = app.query_rect(*rect)
            n = len(doc["points"])
            items = mqt.count_proof_items(doc["proof"])
            want = 64 - (1 if (rect[0] <= 100 <= rect[2] and rect[1] <= 100 <= rect[3]) else 0)
            self.assertEqual(n, want)
            self.assertLessEqual(app.store.reads, 512 + n,
                                 f"rect={rect} reads={app.store.reads}")
            self.assertLessEqual(items, 512 + n, f"rect={rect} items={items}")
            ok, msg = mqt.verify_rect_proof(8, doc["root"], rect, doc["points"],
                                            doc["proof"], expected_count=doc["count"])
            self.assertTrue(ok, msg)


class TestCliCrashRecovery(TempAppMixin):
    """通过子进程复现改动中途失败（exit 3）。"""

    def run_cli(self, *args, expect=0):
        p = subprocess.run(CLI + ["--db", self.db, *args],
                           capture_output=True, text=True, encoding="utf-8")
        self.assertEqual(p.returncode, expect,
                         f"cli {args} -> {p.returncode}\n{p.stdout}\n{p.stderr}")
        return json.loads(p.stdout) if p.stdout.strip() else {}

    def test_crash_phase1_then_recover(self):
        self.run_cli("init", "--depth", "4")
        self.run_cli("submit", "--id", "p", "--x", "1", "--y", "1")
        self.run_cli("accept", "--id", "p")
        self.run_cli("publish")
        self.run_cli("withdraw", "--id", "p", "--crash-after", "phase1", expect=3)
        rec = self.run_cli("recover")
        self.assertTrue(rec["recovered"])
        self.assertIn("rolled forward", rec["detail"])
        st = self.run_cli("status")
        self.assertEqual(st["points"].get("withdrawn"), 1)
        pub = self.run_cli("publish")
        self.assertEqual(pub["version"], 2)

    def test_crash_mid1_rolls_back(self):
        self.run_cli("init", "--depth", "4")
        self.run_cli("submit", "--id", "p", "--x", "1", "--y", "1")
        self.run_cli("accept", "--id", "p")
        self.run_cli("publish")
        self.run_cli("withdraw", "--id", "p", "--crash-after", "mid1", expect=3)
        rec = self.run_cli("recover")
        self.assertFalse(rec["recovered"])  # 阶段1未提交，无 journal
        st = self.run_cli("status")
        self.assertEqual(st["points"].get("approved"), 1)  # p 仍获准


class TestHttp(TempAppMixin):
    def test_http_api(self):
        import threading
        import urllib.request
        from http.server import ThreadingHTTPServer
        from service import Handler

        app = self.make_app(4)
        Handler.app = app
        srv = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        port = srv.server_address[1]
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        try:
            def post(path, obj):
                req = urllib.request.Request(
                    f"http://127.0.0.1:{port}{path}", data=json.dumps(obj).encode(),
                    headers={"Content-Type": "application/json"})
                return json.loads(urllib.request.urlopen(req).read())

            def get(path):
                return json.loads(urllib.request.urlopen(f"http://127.0.0.1:{port}{path}").read())

            post("/submit", {"id": "p", "x": 3, "y": 4})
            post("/accept", {"id": "p"})
            pub = post("/publish", {})
            doc = get("/query/rect?x0=0&y0=0&x1=15&y1=15")
            ok, msg = mqt.verify_rect_proof(4, pub["root"], (0, 0, 15, 15),
                                            doc["points"], doc["proof"])
            self.assertTrue(ok, msg)
            d = get("/query/id?id=p")
            self.assertTrue(d["member"])
            ok, msg = mqt.verify_id_proof(4, pub["root"], "p", 3, 4, True, d["proof"])
            self.assertTrue(ok, msg)
        finally:
            srv.shutdown()


if __name__ == "__main__":
    unittest.main(verbosity=2)
