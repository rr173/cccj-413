#!/usr/bin/env python3
"""test_alerts.py — 观察区域预警服务单元测试。

覆盖：
  - 阈值/矩形校验（整数、0<=lower<upper、闭矩形边界、同坐标不同编号各计一次）；
  - 首版只建立初始状态不发通知；normal->alarm（>=upper）、alarm->recovery（<=lower）、
    两线之间保持原状态；
  - 规则快照：登记/改规则/停用前后发布的版本各按当时规则判定，未判定的旧版本
    即使改了规则也按旧规则做完；通知带当时规则快照；
  - 通知稳定编号、收件箱过滤、确认幂等、进度查询、按发布顺序产生；
  - 批处理有界：一次最多处理调用方指定数量的组合，批间服务可继续发布/改规则/退役；
  - 租约与崩溃：强杀后租约到期可重领，重启后补齐且通知不重不漏；
  - 退役不影响应得通知；预警完成前版本节点保留，完成后释放保留根、回收继续；
  - 发布/退役受理不随订阅数量增长（有界）；失败的发布不参与预警。
"""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from app import App
from alerts import AlertService, AlertError, FANOUT_PAGE

HERE = os.path.dirname(os.path.abspath(__file__))
CLI = [sys.executable, os.path.join(HERE, "cli.py")]


class AlertFixture(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="alert-test-")
        self.db = os.path.join(self.dir, "t.db")
        self.app = App(self.db)
        self.app.init(4)
        self.alerts = self.app.alerts

    def tearDown(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def reopen(self):
        app = App(self.db)
        return app, app.alerts

    # ---- 构造点与发布的小工具 ----
    def add_point(self, pid, x, y):
        self.app.submit(pid, x, y)
        self.app.accept(pid)

    def publish(self):
        return self.app.publish()["version"]

    def drain_alerts(self, max_items=50):
        """把预警待办推进到稳定态，返回批次数。"""
        n = 0
        while True:
            s = self.alerts.evaluate_batch(max_items)
            n += 1
            if s["idle"]:
                return n
            self.assertLess(n, 500)

    def notif_kinds(self, ta="ta1"):
        return [(n["sub_id"], n["version"], n["kind"], n["count"], n["rule_seq"])
                for n in self.alerts.list_notifications(ta)["notifications"]]


class TestValidation(AlertFixture):
    def test_thresholds_must_be_integers_with_lower_below_upper(self):
        with self.assertRaises(AlertError):
            self.alerts.subscribe("ta1", [0, 0, 9, 9], upper=1, lower=1)
        with self.assertRaises(AlertError):
            self.alerts.subscribe("ta1", [0, 0, 9, 9], upper=1, lower=2)
        with self.assertRaises(AlertError):
            self.alerts.subscribe("ta1", [0, 0, 9, 9], upper=0, lower=-1)
        # 合法边界：lower=0
        doc = self.alerts.subscribe("ta1", [0, 0, 9, 9], upper=1, lower=0)
        self.assertEqual(doc["rule"]["upper_limit"], 1)

    def test_rect_validation_and_normalization(self):
        with self.assertRaises(Exception):
            self.alerts.subscribe("ta1", [0, 0, 9], upper=2, lower=1)
        with self.assertRaises(Exception):
            self.alerts.subscribe("ta1", "not-a-rect", upper=2, lower=1)
        # 端点顺序自动归一化
        doc = self.alerts.subscribe("ta1", [9, 9, 0, 0], upper=2, lower=1, sub_id="s")
        self.assertEqual(doc["rule"]["rect"], [0, 0, 9, 9])

    def test_duplicate_sub_id_and_lifecycle_errors(self):
        self.alerts.subscribe("ta1", [0, 0, 9, 9], 2, 1, sub_id="s1")
        with self.assertRaises(AlertError) as cm:
            self.alerts.subscribe("ta1", [0, 0, 9, 9], 2, 1, sub_id="s1")
        self.assertEqual(cm.exception.code, 409)
        self.alerts.disable("s1")
        with self.assertRaises(AlertError):
            self.alerts.disable("s1")          # 重复停用
        with self.assertRaises(AlertError):
            self.alerts.modify("s1", upper=5)  # 已停用不可改
        with self.assertRaises(AlertError) as cm:
            self.alerts.get_subscription("nope")
        self.assertEqual(cm.exception.code, 404)


class TestStateMachine(AlertFixture):
    def test_first_version_only_establishes_state(self):
        # 首版 2 点、上限 2：进入 alarm 但不发通知
        self.alerts.subscribe("ta1", [0, 0, 9, 9], upper=2, lower=1, sub_id="s1")
        self.add_point("a", 1, 1)
        self.add_point("b", 2, 2)
        self.publish()
        self.drain_alerts()
        self.assertEqual(self.alerts.get_subscription("s1")["progress"],
                         {"last_version": 1, "state": "alarm"})
        self.assertEqual(self.notif_kinds(), [])
        # 首版点数低于上限：normal
        self.alerts.subscribe("ta1", [0, 0, 9, 9], upper=5, lower=1, sub_id="s2")
        self.publish()
        self.drain_alerts()
        self.assertEqual(self.alerts.get_subscription("s2")["progress"],
                         {"last_version": 2, "state": "normal"})

    def test_full_alarm_recovery_cycle_with_hysteresis(self):
        self.alerts.subscribe("ta1", [0, 0, 9, 9], upper=3, lower=1, sub_id="s1")
        self.add_point("a", 1, 1)
        self.publish()                                    # v1: 1 -> normal
        self.drain_alerts()
        self.add_point("b", 2, 2)
        self.add_point("c", 3, 3)
        self.publish()                                    # v2: 3 >= upper -> alarm
        self.add_point("d", 4, 4)
        self.publish()                                    # v3: 4，仍 alarm -> 无通知
        self.app.withdraw("a")
        self.publish()                                    # v4: 3，两线之间 -> 无通知
        self.app.withdraw("b")
        self.app.withdraw("c")
        self.publish()                                    # v5: 1 <= lower -> recovery
        self.app.withdraw("d")
        self.publish()                                    # v6: 0，仍 normal -> 无通知
        self.drain_alerts()
        self.assertEqual(self.notif_kinds(), [
            ("s1", 2, "alarm", 3, 1),
            ("s1", 5, "recovery", 1, 1),
        ])
        self.assertEqual(self.alerts.get_subscription("s1")["progress"],
                         {"last_version": 6, "state": "normal"})

    def test_closed_rect_boundary_and_distinct_ids_counted(self):
        # 闭矩形：边界点计入；同坐标不同编号各计一次
        self.alerts.subscribe("ta1", [5, 5, 9, 9], upper=3, lower=1, sub_id="s1")
        self.add_point("a", 5, 5)     # 角点
        self.publish()                 # v1: 界内 1 -> 首版 normal
        self.add_point("b", 9, 9)     # 角点
        self.add_point("c", 9, 5)     # 边界
        self.add_point("d", 7, 7)
        self.add_point("e", 7, 7)     # 同坐标不同编号
        self.add_point("f", 10, 10)   # 界外
        self.publish()                 # v2: 界内 5（不含 f）>= upper -> alarm
        self.drain_alerts()
        kinds = self.notif_kinds()
        self.assertEqual(len(kinds), 1)
        self.assertEqual(kinds[0], ("s1", 2, "alarm", 5, 1))

    def test_notification_content_has_rule_and_count_but_no_points(self):
        self.alerts.subscribe("ta1", [0, 0, 9, 9], upper=2, lower=0, sub_id="s1")
        self.add_point("a", 1, 1)
        self.publish()                                # v1 首版 normal
        self.add_point("b", 2, 2)
        self.publish()                                # v2 alarm
        self.drain_alerts()
        n = self.alerts.get_notification(1)
        self.assertEqual(n["kind"], "alarm")
        self.assertEqual(n["version"], 2)
        self.assertEqual(n["count"], 2)
        self.assertEqual(n["sub_id"], "s1")
        self.assertEqual(n["ta"], "ta1")
        self.assertEqual(n["rule"]["rect"], [0, 0, 9, 9])
        self.assertEqual((n["rule"]["upper_limit"], n["rule"]["lower_limit"]), (2, 0))
        # 不含任何点坐标或编号
        self.assertNotIn("points", n)
        self.assertNotIn("ids", n)
        self.assertNotIn("x", n)


class TestRuleSnapshots(AlertFixture):
    def test_modify_only_affects_later_published_versions(self):
        self.alerts.subscribe("ta1", [0, 0, 9, 9], upper=5, lower=1, sub_id="s1")
        for pid, xy in [("a", (1, 1)), ("b", (2, 2)), ("c", (3, 3))]:
            self.add_point(pid, *xy)
        self.publish()                                   # v1: 3，首版 normal（旧规则）
        self.publish()                                   # v2: 3，旧规则下两线之间
        # 改规则：上限降到 2（v1/v2 已发布但尚未判定，必须按旧规则做完）
        self.alerts.modify("s1", upper=2, lower=1)
        self.publish()                                   # v3: 3，新规则下 -> alarm
        self.drain_alerts()
        kinds = self.notif_kinds()
        self.assertEqual(len(kinds), 1)
        self.assertEqual(kinds[0], ("s1", 3, "alarm", 3, 2))  # rule_seq=2
        n = self.alerts.get_notification(1)
        self.assertEqual(n["rule"]["rule_seq"], 2)
        self.assertEqual(n["rule"]["upper_limit"], 2)

    def test_pending_versions_judged_with_old_rule_after_modify(self):
        self.alerts.subscribe("ta1", [0, 0, 9, 9], upper=10, lower=0, sub_id="s1")
        for pid, xy in [("a", (1, 1)), ("b", (2, 2))]:
            self.add_point(pid, *xy)
        self.publish()                                   # v1 旧规则首版
        self.alerts.modify("s1", upper=1, lower=0)
        self.publish()                                   # v2 新规则 -> alarm
        self.drain_alerts()
        kinds = self.notif_kinds()
        self.assertEqual([k[1] for k in kinds], [2])
        self.assertEqual(kinds[0][4], 2)                 # v2 用新规则
        # v1 用旧规则快照：首版 normal（点数 2 < 旧上限 10）
        self.assertEqual(self.alerts.get_subscription("s1")["progress"]["state"],
                         "alarm")

    def test_disable_stops_new_versions_but_finishes_pending(self):
        self.alerts.subscribe("ta1", [0, 0, 9, 9], upper=2, lower=0, sub_id="s1")
        self.add_point("a", 1, 1)
        self.add_point("b", 2, 2)
        self.publish()                                   # v1 首版 alarm（无通知）
        self.alerts.disable("s1")
        self.add_point("c", 3, 3)
        self.publish()                                   # v2：停用后不再 fan-out
        # 但 v1 仍按旧规则处理完（首版无通知），且没有 v2 的待办
        self.drain_alerts()
        self.assertEqual(self.alerts.get_subscription("s1")["progress"],
                         {"last_version": 1, "state": "alarm"})
        self.assertEqual(self.notif_kinds(), [])
        self.assertEqual(self.alerts.overview()["pending_pairs"], 0)
        self.assertEqual(self.alerts.get_subscription("s1")["status"], "disabled")

    def test_modify_rect_changes_counting_region(self):
        self.alerts.subscribe("ta1", [0, 0, 4, 4], upper=2, lower=0, sub_id="s1")
        self.add_point("a", 1, 1)
        self.add_point("b", 8, 8)
        self.publish()                                   # v1: 界内 1，首版 normal
        self.alerts.modify("s1", rect=[0, 0, 9, 9])
        self.publish()                                   # v2: 新矩形界内 2 -> alarm
        self.drain_alerts()
        kinds = self.notif_kinds()
        self.assertEqual(kinds, [("s1", 2, "alarm", 2, 2)])


class TestInboxAndAck(AlertFixture):
    def test_inbox_filters_ack_idempotency_and_stable_ids(self):
        self.alerts.subscribe("ta1", [0, 0, 9, 9], upper=2, lower=0, sub_id="s1")
        self.add_point("a", 1, 1)
        self.publish()                                   # v1 首版 normal（1 < upper）
        self.add_point("b", 2, 2)
        self.publish()                                   # v2: 2 >= upper -> alarm
        self.app.withdraw("b")
        self.publish()                                   # v3: 1，两线之间，无通知
        self.app.withdraw("a")
        self.publish()                                   # v4: 0 <= lower -> recovery
        self.drain_alerts()
        ids = [n["n_id"] for n in
               self.alerts.list_notifications("ta1")["notifications"]]
        self.assertEqual(ids, [1, 2])                    # 稳定自增编号
        self.assertEqual(
            len(self.alerts.list_notifications("ta1", "unacknowledged")["notifications"]), 2)
        ack1 = self.alerts.acknowledge(1)
        self.assertEqual(ack1["ack_result"], "acknowledged")
        ack1b = self.alerts.acknowledge(1)               # 重复确认相同结果
        self.assertEqual(ack1b["ack_result"], "already_acknowledged")
        self.assertEqual(ack1b["n_id"], ack1["n_id"])
        self.assertEqual(
            len(self.alerts.list_notifications("ta1", "acknowledged")["notifications"]), 1)
        self.assertEqual(
            len(self.alerts.list_notifications("ta1", "unacknowledged")["notifications"]), 1)
        with self.assertRaises(AlertError) as cm:
            self.alerts.acknowledge(999)
        self.assertEqual(cm.exception.code, 404)
        # 通知按助教隔离
        self.assertEqual(
            self.alerts.list_notifications("someone-else")["notifications"], [])

    def test_notifications_per_subscription_in_version_order(self):
        self.alerts.subscribe("ta1", [0, 0, 9, 9], upper=2, lower=0, sub_id="s1")
        self.alerts.subscribe("ta1", [0, 0, 9, 9], upper=2, lower=0, sub_id="s2")
        self.add_point("a", 1, 1)
        self.publish()                                   # v1 首版 normal
        self.add_point("b", 2, 2)
        self.publish()                                   # v2 alarm
        self.app.withdraw("a")
        self.app.withdraw("b")
        self.publish()                                   # v3 recovery
        self.drain_alerts()
        for sub in ("s1", "s2"):
            versions = [n["version"] for n in self.alerts.list_notifications(
                "ta1", sub_id=sub)["notifications"]]
            self.assertEqual(versions, sorted(versions))  # 严格发布顺序
            self.assertEqual(versions, [2, 3])


class TestBatchingAndCrash(AlertFixture):
    def test_batch_respects_max_items_and_service_continues(self):
        # 3 个订阅 × 4 个发布版；fan-out 每页展开一个版本（每页 3 个组合）
        for sid in ("s1", "s2", "s3"):
            self.alerts.subscribe("ta1", [0, 0, 9, 9], upper=1, lower=0, sub_id=sid)
        for i in range(4):
            self.add_point(f"p{i}", i % 16, (i * 3) % 16)
            self.publish()
        seen_max = 0
        steps = 0
        first = self.alerts.evaluate_batch(2)
        self.assertLessEqual(first["leased"], 2)
        self.assertLessEqual(first["evaluated"], 2)
        # 批与批之间服务照常发布
        self.add_point("z", 7, 7)
        self.publish()
        while True:
            s = self.alerts.evaluate_batch(2)
            steps += 1
            seen_max = max(seen_max, s["evaluated"], s["leased"])
            if s["idle"]:
                break
            self.assertLess(steps, 500)
        self.assertLessEqual(seen_max, 2)               # 每批判定数绝不超过调用方上限
        self.assertEqual(self.alerts.overview()["pending_pairs"], 0)
        for sid in ("s1", "s2", "s3"):
            self.assertEqual(
                self.alerts.get_subscription(sid)["progress"]["last_version"], 5)

    def test_lease_blocks_duplicate_processing_until_expiry(self):
        self.alerts.subscribe("ta1", [0, 0, 9, 9], upper=1, lower=0, sub_id="s1")
        self.add_point("a", 1, 1)
        self.publish()
        self.publish()
        self.drain_alerts()                             # v1/v2 正常判定完
        rule_seq = self.alerts.get_subscription("s1")["rule"]["rule_seq"]
        conn = self.app.store.conn
        # 模拟一个“在途后台进程”：重建 v2 的待办并挂上未过期租约
        conn.execute(
            "INSERT INTO alert_pending(sub_id,version,rule_seq) VALUES('s1',2,?)",
            (rule_seq,))
        conn.execute(
            "INSERT INTO alert_leases(lease_key,sub_id,version,token,expires_at,created) "
            "VALUES('s1:2','s1',2,'tok-in-flight',9e18,?)", (self.alerts._now(),))
        blocked = self.alerts.evaluate_batch(10)
        self.assertTrue(blocked["idle"])               # 租约未到期：另一进程领不走
        self.assertEqual(self.alerts.overview()["active_leases"], 1)
        # 租约过期后可重新领取；重处理不会重复发通知（版本不晚于已处理进度）
        conn.execute("UPDATE alert_leases SET expires_at=0.0")
        s3 = self.alerts.evaluate_batch(10)
        self.assertGreaterEqual(s3["leased"], 1)
        while not self.alerts.evaluate_batch(10)["idle"]:
            pass
        notes = self.alerts.list_notifications("ta1")["notifications"]
        self.assertEqual(len(notes), len({n["n_id"] for n in notes}))
        self.assertEqual(self.alerts.overview()["active_leases"], 0)

    def test_hard_kill_after_lease_then_restart_completes_exactly_once(self):
        self.alerts.subscribe("ta1", [0, 0, 9, 9], upper=1, lower=0, sub_id="s1")
        self.add_point("a", 1, 1)
        for _ in range(4):
            self.publish()
        p = subprocess.run(
            CLI + ["--db", self.db, "alert-evaluate", "--max-items", "10",
                   "--lease-seconds", "300", "--crash-after-lease"],
            capture_output=True, timeout=30)
        self.assertEqual(p.returncode, 3)
        # 重启：租约仍在且未过期 -> 先无组合可领；模拟到期后续跑补齐
        app2, alerts2 = self.reopen()
        self.assertEqual(alerts2.overview()["active_leases"], 1)
        app2.store.conn.execute("UPDATE alert_leases SET expires_at=0.0")
        while True:
            s = alerts2.evaluate_batch(10)
            if s["idle"]:
                break
        # 不重不漏：每个版本的状态只推进一次
        progress = alerts2.get_subscription("s1")["progress"]
        self.assertEqual(progress["last_version"], 4)
        notes = alerts2.list_notifications("ta1")["notifications"]
        self.assertEqual(len(notes), len({n["n_id"] for n in notes}))
        app2.store.conn.close()

    def test_restart_preserves_backlog_and_rule_snapshots(self):
        self.alerts.subscribe("ta1", [0, 0, 9, 9], upper=5, lower=0, sub_id="s1")
        self.add_point("a", 1, 1)
        self.publish()
        self.alerts.modify("s1", upper=1, lower=0)
        self.add_point("b", 2, 2)
        self.publish()
        _app2, alerts2 = self.reopen()
        # 积压与规则快照跨重启保留（未 fan-out 的版本记在 fanout_open）
        self.assertEqual(alerts2.overview()["fanout_open"], 2)
        while not alerts2.evaluate_batch(10)["idle"]:
            pass
        self.assertEqual(alerts2.overview()["pending_pairs"], 0)
        kinds = [(n["version"], n["rule_seq"], n["kind"])
                 for n in alerts2.list_notifications("ta1")["notifications"]]
        self.assertEqual(kinds, [(2, 2, "alarm")])
        _app2.store.conn.close()


class TestBoundedPublishAndFanout(AlertFixture):
    def test_publish_cost_does_not_grow_with_subscriptions(self):
        for i in range(200):
            self.alerts.subscribe(f"ta{i}", [0, 0, 9, 9], upper=2, lower=1)
        self.add_point("a", 1, 1)
        self.app.store.reset_counters()
        self.app.publish()
        total = self.app.store.reads + self.app.store.writes
        # 发布只写版本行、两条走查根、事件与 fan-out 行，与订阅数无关
        self.assertLess(total, 40, f"publish touched {total} records for 200 subscriptions")
        # fan-out 分页：首批 FANOUT_PAGE 条，反复调用最终覆盖全部 200 个订阅
        first = self.alerts.evaluate_batch(1)
        self.assertEqual(first["fanned_out"], FANOUT_PAGE)
        while True:
            s = self.alerts.evaluate_batch(50)
            if s["idle"]:
                break
        self.assertEqual(self.alerts.overview()["pending_pairs"], 0)

    def test_failed_publish_does_not_participate(self):
        self.alerts.subscribe("ta1", [0, 0, 9, 9], upper=1, lower=0, sub_id="s1")
        self.add_point("a", 1, 1)
        # 故障注入必须在独立进程中跑（os._exit 会杀掉当前进程）
        p = subprocess.run(
            CLI + ["--db", self.db, "publish", "--crash-after", "tx"],
            capture_output=True, timeout=30)
        self.assertEqual(p.returncode, 3)
        app2, alerts2 = self.reopen()
        self.assertIsNone(app2.store.latest_version())
        self.assertEqual(alerts2.overview()["fanout_open"], 0)
        self.assertEqual(alerts2.evaluate_batch(10)["idle"], True)
        app2.store.conn.close()


class TestRetireAndReclamation(AlertFixture):
    def drain_gc(self, app=None):
        app = app or self.app
        while True:
            s = app.recycle_step()
            if s.get("idle") or s.get("phase") == "finish":
                return

    def test_retired_version_still_produces_due_notification(self):
        self.alerts.subscribe("ta1", [0, 0, 9, 9], upper=2, lower=0, sub_id="s1")
        for pid, xy in [("a", (1, 1)), ("b", (2, 2)), ("c", (10, 10))]:
            self.add_point(pid, *xy)
        v1 = self.publish()                          # v1 首版（界内 2 -> alarm，无通知）
        self.app.withdraw("c")
        v2 = self.publish()                          # v2 界内 2，仍 alarm 无通知
        # 预警尚未判定就退役 v1：应得的处理（首版建状态）仍必须完成
        self.app.retire_version(v1)
        self.drain_gc()
        # 预警判定未完成前，v1 根节点仍被 alert 保留根护住
        v1root = self.app.store.get_version(v1)["root"]
        self.assertIsNotNone(self.app.store.get_node(v1root))
        self.drain_alerts()
        self.assertEqual(self.alerts.get_subscription("s1")["progress"]["last_version"], v2)
        # 预警处理完：释放 alert 保留根，继续回收 -> v1 独有节点物理删除
        self.drain_gc()
        self.assertIsNone(self.app.store.get_node(v1root))
        # v2 仍开放可查
        self.assertEqual(self.app.version_info(v2)["status"], "open")
        # alert fan-out 全部释放
        self.assertEqual(self.alerts.overview()["retained_versions"], 0)

    def test_alert_retention_walks_balanced_after_drain(self):
        self.alerts.subscribe("ta1", [0, 0, 9, 9], upper=1, lower=0, sub_id="s1")
        self.add_point("a", 1, 1)
        self.publish()
        self.publish()
        self.drain_alerts()
        # 每个版本的 alert inc/dec 走查成对落库；推进回收批次把走查全部展开
        self.drain_gc()
        open_walks = self.app.store.conn.execute(
            "SELECT COUNT(*) FROM gc_walk WHERE status='open'").fetchone()[0]
        self.assertEqual(open_walks, 0)
        fanout = self.app.store.conn.execute(
            "SELECT version, released FROM alert_fanout ORDER BY version").fetchall()
        self.assertTrue(all(row[1] == 1 for row in fanout))


class TestMultipleSubscribers(AlertFixture):
    def test_concurrent_workers_exactly_once_and_ordered(self):
        # 两个独立连接上的 AlertService 并发跑批处理（短租约模拟在途/超时重领）
        import threading
        for s in range(5):
            self.alerts.subscribe(f"ta{s}", [0, 0, 20, 20], upper=3, lower=1,
                                  sub_id=f"s{s}")
        for v in range(20):                       # 点数 0..5 波动，制造多次翻转
            n = v % 6
            for i in range(n):
                self.add_point(f"v{v}-p{i}", i, i)
            self.publish()
            for i in range(n):
                self.app.withdraw(f"v{v}-p{i}")
        app2, svc2 = self.reopen()
        errs = []

        def worker(svc):
            try:
                for _ in range(300):
                    if svc.evaluate_batch(3, lease_seconds=0.05)["idle"]:
                        return
            except Exception as e:  # noqa: BLE001
                errs.append(repr(e))

        t1 = threading.Thread(target=worker, args=(self.alerts,))
        t2 = threading.Thread(target=worker, args=(svc2,))
        t1.start(); t2.start(); t1.join(); t2.join()
        self.assertEqual(errs, [])
        ov = self.alerts.overview()
        self.assertEqual((ov["pending_pairs"], ov["active_leases"], ov["fanout_open"]),
                         (0, 0, 0))
        for s in range(5):
            p = self.alerts.get_subscription(f"s{s}")
            self.assertEqual(p["progress"]["last_version"], 20)
            notes = self.alerts.list_notifications(f"ta{s}")["notifications"]
            versions = [n["version"] for n in notes]
            self.assertEqual(versions, sorted(versions))       # 按发布顺序
            kinds = [n["kind"] for n in notes]
            self.assertTrue(                                   # alarm/recovery 交替
                all(kinds[i] != kinds[i + 1] for i in range(len(kinds) - 1)))
            self.assertEqual(len({n["n_id"] for n in notes}), len(notes))  # 编号唯一
        app2.store.conn.close()

    def test_independent_subscriptions_and_ta_inboxes(self):
        self.alerts.subscribe("alice", [0, 0, 4, 4], upper=2, lower=0, sub_id="sA")
        self.alerts.subscribe("bob", [8, 8, 12, 12], upper=2, lower=0, sub_id="sB")
        self.add_point("a", 1, 1)     # 只在 alice 矩形
        self.add_point("b", 9, 9)     # 只在 bob 矩形
        self.publish()                 # 两个首版分别建 normal 状态
        self.add_point("a2", 2, 2)
        self.add_point("b2", 10, 10)
        self.publish()                 # 两条 alarm
        self.drain_alerts()
        alice = self.alerts.list_notifications("alice")["notifications"]
        bob = self.alerts.list_notifications("bob")["notifications"]
        self.assertEqual([n["sub_id"] for n in alice], ["sA"])
        self.assertEqual([n["sub_id"] for n in bob], ["sB"])
        self.assertEqual(alice[0]["count"], 2)
        self.assertEqual(bob[0]["count"], 2)
        # 总览与列表
        ov = self.alerts.overview()
        self.assertEqual(ov["subscriptions"], 2)
        self.assertEqual(ov["notifications"], 2)
        self.assertEqual(len(self.alerts.list_subscriptions(status="active")), 2)


if __name__ == "__main__":
    unittest.main(verbosity=2)
