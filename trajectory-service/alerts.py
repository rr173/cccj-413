"""alerts.py — 观察区域预警订阅服务（与轨迹服务共用同一个 SQLite 库）。

助教（ta）登记订阅：一个轴对齐闭矩形 + 触发上限 upper + 恢复下限 lower
（整数，0 <= lower < upper）。后台对每个**已发布版本**判定矩形内的获准点数
（不同编号各计一次，同坐标不同编号分别计数），按状态机发出预警/恢复通知。

状态机（同一订阅按发布版本顺序判定）
  - 订阅登记后的首个发布版只建立初始状态：点数 >= upper 进入 alarm，否则 normal，
    首版**不发通知**。
  - normal：点数 >= upper -> 发 alarm，进入 alarm。
  - alarm ：点数 <= lower -> 发 recovery，回到 normal。
  - 两条阈值线之间保持原状态。

规则快照与串行顺序
  - 登记/改规则/停用/发布都只往只增的 alert_events 写一条事件，事件序号即该
    SQLite 库上写事务的完整先后顺序（所有写者 BEGIN IMMEDIATE 串行化）。
  - 发布本身只入一条 alert_fanout 行（O(1)，不遍历订阅）； fan-out 在批处理
    入口分页把“发布时有效”的规则快照成 alert_pending(sub_id, version, rule_seq)。
    因此改规则/停用之前已发布但未判定的版本永远按旧规则判定。
  - 待发布的点变更不在任何版本里，发布失败也不会产生版本，故只有成功发布的
    版本才参与预警。

通知与收件箱
  - 通知带稳定自增编号，内容含订阅、当时规则快照、发布版本、点数、类型，
    不含任何点坐标或编号。
  - 确认幂等：重复确认同一条返回相同结果；收件箱可包含或筛掉已确认项。

崩溃/重跑语义（不重不漏）
  - 每个待判定组合先在一个事务里写带过期时间的租约，再逐组合单事务判定，
    判定成功的同一事务里删除 pending 与租约。进程中断后租约到期可被重新领取，
    已完成的组合 pending 已不存在 -> 通知恰好一次。
  - 同一订阅的通知与进度严格按版本顺序产生；全部状态落盘，重启可续。

退役/回收配合
  - 发布时为该版开一次 alert:vN 的 inc 保留根走查；fan-out 完成且该版全部
    待判定组合处理完后开 dec 走查。于是某版本即使已退役，预警判定完成前其
    Merkle 节点不会被回收；判定完成后不再为它保留任何可回收节点。
"""
from __future__ import annotations

import json
import secrets
import time

import mqt
from app import AppError

ALERT_SCHEMA = """
CREATE TABLE IF NOT EXISTS alert_subs (
  sub_id               TEXT PRIMARY KEY,
  ta                   TEXT NOT NULL,
  status               TEXT NOT NULL,            -- active | disabled
  register_event_seq   INTEGER NOT NULL,
  disabled_event_seq   INTEGER,
  created              REAL NOT NULL,
  updated              REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS alert_rules (
  sub_id           TEXT NOT NULL,
  rule_seq         INTEGER NOT NULL,
  rect             TEXT NOT NULL,                 -- 快照矩形 json [x0,y0,x1,y1]
  x0 INTEGER NOT NULL, y0 INTEGER NOT NULL,
  x1 INTEGER NOT NULL, y1 INTEGER NOT NULL,
  upper_limit      INTEGER NOT NULL,
  lower_limit      INTEGER NOT NULL,
  status           TEXT NOT NULL,                 -- active | superseded | disabled
  since_event_seq  INTEGER NOT NULL,              -- 该规则生效所依据的事件序号
  created          REAL NOT NULL,
  PRIMARY KEY (sub_id, rule_seq)
);
CREATE INDEX IF NOT EXISTS idx_alert_rules_effective
  ON alert_rules(sub_id, since_event_seq);
CREATE INDEX IF NOT EXISTS idx_alert_subs_status ON alert_subs(status);
CREATE TABLE IF NOT EXISTS alert_events (
  -- 只增事件日志：seq 即写事务先后顺序（单库 BEGIN IMMEDIATE 串行）。
  seq       INTEGER PRIMARY KEY AUTOINCREMENT,
  kind      TEXT NOT NULL,                        -- rule | disable | publish
  sub_id    TEXT,
  rule_seq  INTEGER,
  version   INTEGER,
  created   REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS alert_fanout (
  -- 每个发布版一行：fan-out 是否完成、订阅分页游标、保留根是否已释放。
  version      INTEGER PRIMARY KEY,
  event_seq    INTEGER NOT NULL,                  -- 该发布事件的序号
  sub_cursor   TEXT NOT NULL DEFAULT '',
  done         INTEGER NOT NULL DEFAULT 0,
  released     INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS alert_pending (
  -- 待判定的（订阅, 发布版）组合；rule_seq 是发布时刻有效规则的冻结快照。
  sub_id     TEXT NOT NULL,
  version    INTEGER NOT NULL,
  rule_seq   INTEGER NOT NULL,
  PRIMARY KEY (sub_id, version)
);
CREATE INDEX IF NOT EXISTS idx_alert_pending_pick
  ON alert_pending(version, sub_id);
CREATE INDEX IF NOT EXISTS idx_alert_pending_version ON alert_pending(version);
CREATE TABLE IF NOT EXISTS alert_state (
  sub_id        TEXT PRIMARY KEY,
  last_version  INTEGER NOT NULL,                 -- 已判定到哪个发布版
  state         TEXT NOT NULL                     -- normal | alarm
);
CREATE TABLE IF NOT EXISTS alert_notifications (
  n_id         INTEGER PRIMARY KEY AUTOINCREMENT, -- 稳定通知编号
  sub_id       TEXT NOT NULL,
  ta           TEXT NOT NULL,
  version      INTEGER NOT NULL,
  rule_seq     INTEGER NOT NULL,
  rect         TEXT NOT NULL,
  upper_limit  INTEGER NOT NULL,
  lower_limit  INTEGER NOT NULL,
  n_count      INTEGER NOT NULL,
  kind         TEXT NOT NULL,                     -- alarm | recovery
  acknowledged INTEGER NOT NULL DEFAULT 0,
  created      REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_alert_notif_ta ON alert_notifications(ta, n_id);
CREATE TABLE IF NOT EXISTS alert_leases (
  lease_key   TEXT PRIMARY KEY,                   -- '<sub_id>:<version>'
  sub_id      TEXT NOT NULL,
  version     INTEGER NOT NULL,
  token       TEXT NOT NULL,
  expires_at  REAL NOT NULL,
  created     REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS alert_batches (
  id             INTEGER PRIMARY KEY AUTOINCREMENT,
  fanned_out     INTEGER NOT NULL DEFAULT 0,
  leased         INTEGER NOT NULL DEFAULT 0,
  evaluated      INTEGER NOT NULL DEFAULT 0,
  notifications  INTEGER NOT NULL DEFAULT 0,
  note           TEXT,
  created        REAL NOT NULL
);
"""

FANOUT_PAGE = 64          # 每次批处理最多 fan-out 的订阅数（有界）
DEFAULT_LEASE_SECONDS = 30.0


class AlertError(ValueError):
    """预警服务业务错误（HTTP 层映射为 4xx）。"""

    def __init__(self, message, code=400):
        super().__init__(message)
        self.code = code


class AlertService:
    """预警订阅、后台判定与收件箱；与 App 共享同一 Store。"""

    def __init__(self, app, lease_seconds=DEFAULT_LEASE_SECONDS):
        self.app = app
        self.store = app.store
        self.lease_seconds = float(lease_seconds)
        self.store.conn.executescript(ALERT_SCHEMA)

    # ---------- 基础工具 ----------

    def _now(self):
        return time.time()

    def _rollback(self):
        if self.store.conn.in_transaction:
            self.store.conn.execute("ROLLBACK")

    def _event(self, conn, kind, sub_id=None, rule_seq=None, version=None):
        cur = conn.execute(
            "INSERT INTO alert_events(kind,sub_id,rule_seq,version,created) "
            "VALUES(?,?,?,?,?)", (kind, sub_id, rule_seq, version, self._now()))
        return cur.lastrowid

    @staticmethod
    def _normalize_rect(rect):
        if not (isinstance(rect, (list, tuple)) and len(rect) == 4):
            raise AlertError(f"invalid rectangle {rect!r}: need [x0,y0,x1,y1]")
        x0, y0, x1, y1 = (int(v) for v in rect)
        # 与实验单服务一致：端点自动归一化后交给 mqt 校验
        rect = mqt.norm_rect(min(x0, x1), min(y0, y1), max(x0, x1), max(y0, y1))
        return rect

    def _validate_thresholds(self, upper, lower):
        upper, lower = int(upper), int(lower)
        if lower < 0:
            raise AlertError("lower limit must be >= 0")
        if not (lower < upper):
            raise AlertError(f"need 0 <= lower < upper; got lower={lower}, upper={upper}")
        return upper, lower

    def _load_sub(self, conn, sub_id):
        row = conn.execute(
            "SELECT sub_id,ta,status,register_event_seq,disabled_event_seq,created,updated "
            "FROM alert_subs WHERE sub_id=?", (sub_id,)).fetchone()
        if row is None:
            raise AlertError(f"unknown subscription {sub_id!r}", 404)
        return {"sub_id": row[0], "ta": row[1], "status": row[2],
                "register_event_seq": row[3], "disabled_event_seq": row[4],
                "created": row[5], "updated": row[6]}

    def _current_rule(self, conn, sub_id):
        row = conn.execute(
            "SELECT rule_seq,rect,x0,y0,x1,y1,upper_limit,lower_limit,status,since_event_seq "
            "FROM alert_rules WHERE sub_id=? AND status='active' ORDER BY rule_seq DESC LIMIT 1",
            (sub_id,)).fetchone()
        if row is None:
            return None
        return {"rule_seq": row[0], "rect": json.loads(row[1]),
                "x0": row[2], "y0": row[3], "x1": row[4], "y1": row[5],
                "upper_limit": row[6], "lower_limit": row[7], "status": row[8],
                "since_event_seq": row[9]}

    def _rule_snapshot(self, conn, sub_id, rule_seq):
        row = conn.execute(
            "SELECT rule_seq,rect,x0,y0,x1,y1,upper_limit,lower_limit,since_event_seq "
            "FROM alert_rules WHERE sub_id=? AND rule_seq=?", (sub_id, rule_seq)).fetchone()
        if row is None:
            # 理论不可达：pending 行引用的规则快照必然存在
            raise AlertError(f"rule snapshot missing: sub={sub_id} rule_seq={rule_seq}", 500)
        return {"rule_seq": row[0], "rect": json.loads(row[1]),
                "x0": row[2], "y0": row[3], "x1": row[4], "y1": row[5],
                "upper_limit": row[6], "lower_limit": row[7],
                "since_event_seq": row[8]}

    # ---------- 登记 / 修改 / 停用 ----------

    def subscribe(self, ta, rect, upper, lower, sub_id=None):
        ta = str(ta)
        if not ta:
            raise AlertError("empty teaching-assistant id")
        rect = self._normalize_rect(rect)
        upper, lower = self._validate_thresholds(upper, lower)
        now = self._now()
        self.store.begin()
        conn = self.store.conn
        if sub_id is None:
            row = conn.execute(
                "SELECT value FROM meta WHERE key='alert_sub_seq'").fetchone()
            n = 1 if row is None else int(row[0]) + 1
            conn.execute("INSERT OR REPLACE INTO meta(key,value) VALUES('alert_sub_seq',?)",
                         (str(n),))
            sub_id = f"sub-{n}"
        else:
            sub_id = str(sub_id)
            if conn.execute("SELECT 1 FROM alert_subs WHERE sub_id=?", (sub_id,)).fetchone():
                self._rollback()
                raise AlertError(f"subscription {sub_id!r} already exists", 409)
        reg_seq = self._event(conn, "rule", sub_id=sub_id, rule_seq=1)
        conn.execute(
            "INSERT INTO alert_subs(sub_id,ta,status,register_event_seq,created,updated) "
            "VALUES(?,?,'active',?,?,?)", (sub_id, ta, reg_seq, now, now))
        conn.execute(
            "INSERT INTO alert_rules(sub_id,rule_seq,rect,x0,y0,x1,y1,upper_limit,"
            "lower_limit,status,since_event_seq,created) VALUES(?,?,?,?,?,?,?,?,?,'active',?,?)",
            (sub_id, 1, json.dumps(list(rect)), rect[0], rect[1], rect[2], rect[3],
             upper, lower, reg_seq, now))
        self.store.commit()
        return self.get_subscription(sub_id)

    def modify(self, sub_id, rect=None, upper=None, lower=None):
        sub_id = str(sub_id)
        self.store.begin()
        conn = self.store.conn
        sub = self._load_sub(conn, sub_id)
        if sub["status"] != "active":
            self._rollback()
            raise AlertError(
                f"subscription {sub_id!r} is {sub['status']}; only active subscriptions "
                "can be modified", 409)
        old = self._current_rule(conn, sub_id)
        new_rect = self._normalize_rect(rect) if rect is not None else tuple(old["rect"])
        new_upper = int(upper) if upper is not None else old["upper_limit"]
        new_lower = int(lower) if lower is not None else old["lower_limit"]
        new_upper, new_lower = self._validate_thresholds(new_upper, new_lower)
        if (list(new_rect) == old["rect"] and new_upper == old["upper_limit"]
                and new_lower == old["lower_limit"]):
            self._rollback()
            view = self.get_subscription(sub_id)
            view["unchanged"] = True
            return view
        new_seq = old["rule_seq"] + 1
        now = self._now()
        event_seq = self._event(conn, "rule", sub_id=sub_id, rule_seq=new_seq)
        # 旧规则封存：已发布未判定的 pending 仍指向旧 rule_seq，按旧规则做完。
        conn.execute("UPDATE alert_rules SET status='superseded' WHERE sub_id=? AND rule_seq=?",
                     (sub_id, old["rule_seq"]))
        conn.execute(
            "INSERT INTO alert_rules(sub_id,rule_seq,rect,x0,y0,x1,y1,upper_limit,"
            "lower_limit,status,since_event_seq,created) VALUES(?,?,?,?,?,?,?,?,?,'active',?,?)",
            (sub_id, new_seq, json.dumps(list(new_rect)), new_rect[0], new_rect[1],
             new_rect[2], new_rect[3], new_upper, new_lower, event_seq, now))
        conn.execute("UPDATE alert_subs SET updated=? WHERE sub_id=?", (now, sub_id))
        self.store.commit()
        return self.get_subscription(sub_id)

    def disable(self, sub_id):
        sub_id = str(sub_id)
        self.store.begin()
        conn = self.store.conn
        sub = self._load_sub(conn, sub_id)
        if sub["status"] != "active":
            self._rollback()
            raise AlertError(f"subscription {sub_id!r} is not active (status={sub['status']})",
                             409)
        rule = self._current_rule(conn, sub_id)
        now = self._now()
        seq = self._event(conn, "disable", sub_id=sub_id, rule_seq=rule["rule_seq"])
        conn.execute(
            "UPDATE alert_subs SET status='disabled',disabled_event_seq=?,updated=? "
            "WHERE sub_id=?", (seq, now, sub_id))
        conn.execute("UPDATE alert_rules SET status='disabled' WHERE sub_id=? AND rule_seq=?",
                     (sub_id, rule["rule_seq"]))
        self.store.commit()
        return self.get_subscription(sub_id)

    # ---------- 发布挂钩（由 App.publish 在同一事务内调用） ----------

    def publish_hook(self, version):
        """发布事务内调用：登记发布事件与 fan-out 队列，并开一次 alert 保留根 inc 走查。

        只做 O(1) 条记录写入，不遍历任何订阅；具体 (订阅, 版本) 组合由后续
        批处理分页 fan-out 生成。发布时刻没有任何有效订阅时该版本与预警无关，
        不留 fan-out/保留根（此时没有任何应得通知需要保护）。
        """
        conn = self.store.conn
        active = conn.execute(
            "SELECT 1 FROM alert_subs WHERE status='active' LIMIT 1").fetchone()
        if active is None:
            return
        seq = self._event(conn, "publish", version=int(version))
        conn.execute(
            "INSERT INTO alert_fanout(version,event_seq) VALUES(?,?)", (version, seq))
        # 该版本在预警判定全部完成前保留其 Merkle 节点（空树走查自动跳过）。
        v = self.store.get_version(version)
        self.store.gc_walk_open("inc", f"alert:v{version}", v["root"],
                                self.app.depth, version=int(version))

    # ---------- fan-out：把发布时分页展开为带规则快照的 pending 组合 ----------

    def _fanout_page(self, conn):
        row = conn.execute(
            "SELECT version,event_seq,sub_cursor,done FROM alert_fanout "
            "WHERE done=0 ORDER BY version LIMIT 1").fetchone()
        if row is None:
            return 0, None
        version, publish_seq, cursor, _done = row
        # 发布时刻（publish_seq 之前）已登记且未停用的订阅；取该时刻最新的规则快照。
        rows = conn.execute(
            """
            SELECT s.sub_id, r.rule_seq
            FROM alert_subs s
            JOIN (
                SELECT sub_id, MAX(rule_seq) AS rule_seq
                FROM alert_rules
                WHERE since_event_seq < ?
                GROUP BY sub_id
            ) m ON m.sub_id = s.sub_id
            JOIN alert_rules r ON r.sub_id = m.sub_id AND r.rule_seq = m.rule_seq
            WHERE s.register_event_seq < ?
              AND (s.disabled_event_seq IS NULL OR s.disabled_event_seq > ?)
              AND s.sub_id > ?
            ORDER BY s.sub_id LIMIT ?
            """,
            (publish_seq, publish_seq, publish_seq, cursor, FANOUT_PAGE)).fetchall()
        for sub_id, rule_seq in rows:
            conn.execute(
                "INSERT OR IGNORE INTO alert_pending(sub_id,version,rule_seq) VALUES(?,?,?)",
                (sub_id, version, rule_seq))
        if len(rows) < FANOUT_PAGE:
            conn.execute("UPDATE alert_fanout SET done=1, sub_cursor='' WHERE version=?",
                         (version,))
            self._maybe_release_version(conn, version)
        else:
            conn.execute("UPDATE alert_fanout SET sub_cursor=? WHERE version=?",
                         (rows[-1][0], version))
        return len(rows), version

    def _maybe_release_version(self, conn, version):
        """fan-out 完成且无剩余待判定组合 -> 释放该版的 alert 保留根（dec 走查）。"""
        row = conn.execute(
            "SELECT done,released FROM alert_fanout WHERE version=?", (version,)).fetchone()
        if row is None or not row[0] or row[1]:
            return False
        pending = conn.execute(
            "SELECT COUNT(*) FROM alert_pending WHERE version=?", (version,)).fetchone()[0]
        if pending:
            return False
        v = self.store.get_version(version)
        self.store.gc_walk_open("dec", f"alert:v{version}", v["root"],
                                self.app.depth, version=int(version))
        conn.execute("UPDATE alert_fanout SET released=1 WHERE version=?", (version,))
        return True

    # ---------- 后台批处理入口（可反复调用） ----------

    def evaluate_batch(self, max_items, lease_seconds=None, crash_after_lease=False):
        """判定至多 max_items 个（订阅, 发布版）组合；返回本批摘要。

        步骤：先做一页有界 fan-out（发布本身不展开订阅），再领取不带有效租约的
        pending 组合（写租约事务），随后逐组合单事务判定。每个组合的状态推进、
        通知落库、pending/租约删除在同一事务内完成 -> 重跑不重不漏。
        """
        max_items = int(max_items)
        if max_items < 1:
            raise AlertError("max_items must be >= 1")
        ttl = float(lease_seconds) if lease_seconds is not None else self.lease_seconds
        now = self._now()

        # 事务 1：过期租约清理 + 一页 fan-out + 领取本批租约
        self.store.begin()
        conn = self.store.conn
        conn.execute("DELETE FROM alert_leases WHERE expires_at<=?", (now,))
        fanned, fanout_version = self._fanout_page(conn)
        rows = conn.execute(
            """
            SELECT p.sub_id, p.version, p.rule_seq
            FROM alert_pending p
            LEFT JOIN alert_leases l
              ON l.lease_key = p.sub_id || ':' || p.version
            WHERE l.lease_key IS NULL
              AND NOT EXISTS (
                  -- 同一订阅严格按发布版顺序：更旧版本未处理（含被其他进程租走）时，
                  -- 绝不预租更新版本，保证通知与进度按发布顺序产生。
                  SELECT 1 FROM alert_pending p2
                  WHERE p2.sub_id = p.sub_id AND p2.version < p.version)
            ORDER BY p.version, p.sub_id
            LIMIT ?
            """, (max_items,)).fetchall()
        token = secrets.token_hex(16)
        expires = now + ttl
        for sub_id, version, _rule_seq in rows:
            conn.execute(
                "INSERT INTO alert_leases(lease_key,sub_id,version,token,expires_at,created) "
                "VALUES(?,?,?,?,?,?)",
                (f"{sub_id}:{version}", sub_id, version, token, expires, now))
        self.store.commit()
        leased = len(rows)
        if crash_after_lease:
            import os
            os._exit(3)  # 故障注入：租约已落盘、判定未开始，模拟后台进程被强杀

        # 逐组合单事务判定（批与批之间服务可继续受理发布/改规则/退役）
        evaluated = 0
        notifications = 0
        kinds = []
        for sub_id, version, rule_seq in rows:
            n = self._process_one(sub_id, version, rule_seq, token)
            evaluated += 1
            if n is not None:
                notifications += 1
                kinds.append({"sub_id": sub_id, "version": version, "kind": n})
        self.store.begin()
        bid = self.store.conn.execute(
            "INSERT INTO alert_batches(fanned_out,leased,evaluated,notifications,note,created) "
            "VALUES(?,?,?,?,?,?)",
            (fanned, leased, evaluated, notifications,
             f"fanout_version={fanout_version}", self._now())).lastrowid
        remaining = self.store.conn.execute(
            "SELECT COUNT(*) FROM alert_pending").fetchone()[0]
        fanout_left = self.store.conn.execute(
            "SELECT COUNT(*) FROM alert_fanout WHERE done=0").fetchone()[0]
        self.store.commit()
        return {"idle": leased == 0 and fanned == 0,
                "batch_id": bid, "fanned_out": fanned, "leased": leased,
                "evaluated": evaluated, "notifications": notifications,
                "notification_events": kinds,
                "pending_remaining": int(remaining),
                "fanout_remaining": int(fanout_left),
                "lease_token": token, "lease_expires_at": expires}

    def _count_in_rect(self, version, rect):
        """统计某发布版矩形内获准点数：不同编号各计一次（含同坐标不同编号）。"""
        v = self.store.get_version(version)
        if v is None:
            raise AlertError(f"unknown published version {version}", 404)
        _proof, points = self.app.tree.rect_proof(v["root"], v["count"], tuple(rect))
        return len(points), v

    def _process_one(self, sub_id, version, rule_seq, token):
        """单组合判定；返回发出的通知类型（None 表示本版无状态变化/仅建初始状态）。"""
        self.store.begin()
        conn = self.store.conn
        lease_key = f"{sub_id}:{version}"
        # 租约校验：只有持有本批 token 的有效租约才能判定（防并发重复处理）
        lease = conn.execute(
            "SELECT token,expires_at FROM alert_leases WHERE lease_key=?",
            (lease_key,)).fetchone()
        if lease is None or lease[0] != token:
            self._rollback()
            return None
        pending = conn.execute(
            "SELECT 1 FROM alert_pending WHERE sub_id=? AND version=? AND rule_seq=?",
            (sub_id, version, rule_seq)).fetchone()
        if pending is None:
            # 已被别的进程处理完：清理孤租约后跳过
            conn.execute("DELETE FROM alert_leases WHERE lease_key=?", (lease_key,))
            self.store.commit()
            return None
        sub = self._load_sub(conn, sub_id)
        rule = self._rule_snapshot(conn, sub_id, rule_seq)
        self.store.commit()  # 快照读完；点数读取只碰不可变内容寻址节点

        count, _vinfo = self._count_in_rect(version, rule["rect"])

        self.store.begin()
        conn = self.store.conn
        kind = None
        st_row = conn.execute(
            "SELECT last_version,state FROM alert_state WHERE sub_id=?", (sub_id,)).fetchone()
        if st_row is None:
            # 首版只建立初始状态，不发通知
            new_state = "alarm" if count >= rule["upper_limit"] else "normal"
            conn.execute(
                "INSERT INTO alert_state(sub_id,last_version,state) VALUES(?,?,?)",
                (sub_id, version, new_state))
        else:
            last_version, state = st_row
            new_state = state
            if version > last_version:
                if state == "normal" and count >= rule["upper_limit"]:
                    kind, new_state = "alarm", "alarm"
                elif state == "alarm" and count <= rule["lower_limit"]:
                    kind, new_state = "recovery", "normal"
                if kind is not None:
                    conn.execute(
                        "INSERT INTO alert_notifications(sub_id,ta,version,rule_seq,rect,"
                        "upper_limit,lower_limit,n_count,kind,created) "
                        "VALUES(?,?,?,?,?,?,?,?,?,?)",
                        (sub_id, sub["ta"], version, rule_seq,
                         json.dumps(rule["rect"]), rule["upper_limit"], rule["lower_limit"],
                         count, kind, self._now()))
                conn.execute(
                    "UPDATE alert_state SET last_version=?, state=? WHERE sub_id=?",
                    (version, new_state, sub_id))
            # 防御性：version <= last_version（迟到旧版）时不倒推进度、不发通知，
            # 仅清理该 pending 与租约。正常路径下不会发生（领取顺序已保证版本有序）。
        conn.execute("DELETE FROM alert_pending WHERE sub_id=? AND version=?",
                     (sub_id, version))
        conn.execute("DELETE FROM alert_leases WHERE lease_key=?", (lease_key,))
        self._maybe_release_version(conn, version)
        self.store.commit()
        return kind

    # ---------- 收件箱与确认 ----------

    def list_notifications(self, ta, nfilter="all", sub_id=None):
        ta = str(ta)
        nfilter = nfilter or "all"
        if nfilter not in ("all", "acknowledged", "unacknowledged"):
            raise AlertError("filter must be one of all|acknowledged|unacknowledged")
        sql = ("SELECT n_id,sub_id,ta,version,rule_seq,rect,upper_limit,lower_limit,"
               "n_count,kind,acknowledged,created FROM alert_notifications WHERE ta=?")
        args = [ta]
        if nfilter == "acknowledged":
            sql += " AND acknowledged=1"
        elif nfilter == "unacknowledged":
            sql += " AND acknowledged=0"
        if sub_id is not None:
            sql += " AND sub_id=?"
            args.append(str(sub_id))
        sql += " ORDER BY n_id"
        rows = self.store.conn.execute(sql, args).fetchall()
        return {"ta": ta, "filter": nfilter,
                "notifications": [self._notif_row(r) for r in rows]}

    def get_notification(self, n_id):
        row = self.store.conn.execute(
            "SELECT n_id,sub_id,ta,version,rule_seq,rect,upper_limit,lower_limit,"
            "n_count,kind,acknowledged,created FROM alert_notifications WHERE n_id=?",
            (int(n_id),)).fetchone()
        if row is None:
            raise AlertError(f"unknown notification {n_id}", 404)
        return self._notif_row(row)

    def acknowledge(self, n_id):
        n_id = int(n_id)
        self.store.begin()
        row = self.store.conn.execute(
            "SELECT acknowledged FROM alert_notifications WHERE n_id=?", (n_id,)).fetchone()
        if row is None:
            self._rollback()
            raise AlertError(f"unknown notification {n_id}", 404)
        already = bool(row[0])
        if not already:
            self.store.conn.execute(
                "UPDATE alert_notifications SET acknowledged=1 WHERE n_id=?", (n_id,))
        self.store.commit()
        doc = self.get_notification(n_id)
        # 重复确认得到相同结果
        doc["ack_result"] = "already_acknowledged" if already else "acknowledged"
        return doc

    @staticmethod
    def _notif_row(row):
        return {"n_id": row[0], "sub_id": row[1], "ta": row[2], "version": row[3],
                "rule_seq": row[4], "rule": {"rule_seq": row[4], "rect": json.loads(row[5]),
                                              "upper_limit": row[6], "lower_limit": row[7]},
                "rect": json.loads(row[5]), "upper_limit": row[6], "lower_limit": row[7],
                "count": row[8], "kind": row[9], "acknowledged": bool(row[10]),
                "created": row[11]}

    # ---------- 查询 ----------

    def list_subscriptions(self, ta=None, status=None):
        sql = "SELECT sub_id FROM alert_subs"
        cond, args = [], []
        if ta is not None:
            cond.append("ta=?")
            args.append(str(ta))
        if status is not None:
            cond.append("status=?")
            args.append(str(status))
        if cond:
            sql += " WHERE " + " AND ".join(cond)
        sql += " ORDER BY sub_id"
        rows = self.store.conn.execute(sql, args).fetchall()
        return [self.get_subscription(r[0]) for r in rows]

    def get_subscription(self, sub_id):
        conn = self.store.conn
        sub = self._load_sub(conn, str(sub_id))
        rule = self._current_rule(conn, sub_id)
        st_row = conn.execute(
            "SELECT last_version,state FROM alert_state WHERE sub_id=?", (sub_id,)).fetchone()
        pending = conn.execute(
            "SELECT COUNT(*) FROM alert_pending WHERE sub_id=?", (sub_id,)).fetchone()[0]
        nxt = conn.execute(
            "SELECT MIN(version) FROM alert_pending WHERE sub_id=?", (sub_id,)).fetchone()[0]
        notif_counts = conn.execute(
            "SELECT COUNT(*), SUM(acknowledged) FROM alert_notifications WHERE sub_id=?",
            (sub_id,)).fetchone()
        return {**sub, "rule": rule,
                "progress": None if st_row is None
                else {"last_version": st_row[0], "state": st_row[1]},
                "pending_count": int(pending), "next_pending_version": nxt,
                "notifications_total": int(notif_counts[0] or 0),
                "notifications_acknowledged": int(notif_counts[1] or 0)}

    def overview(self):
        conn = self.store.conn
        def scalar(q, *a):
            return int(conn.execute(q, a).fetchone()[0])
        return {
            "subscriptions": scalar("SELECT COUNT(*) FROM alert_subs"),
            "active_subscriptions": scalar(
                "SELECT COUNT(*) FROM alert_subs WHERE status='active'"),
            "fanout_open": scalar("SELECT COUNT(*) FROM alert_fanout WHERE done=0"),
            "pending_pairs": scalar("SELECT COUNT(*) FROM alert_pending"),
            "active_leases": scalar("SELECT COUNT(*) FROM alert_leases"),
            "notifications": scalar("SELECT COUNT(*) FROM alert_notifications"),
            "unacknowledged": scalar(
                "SELECT COUNT(*) FROM alert_notifications WHERE acknowledged=0"),
            "retained_versions": scalar(
                "SELECT COUNT(*) FROM alert_fanout WHERE released=0"),
            "recent_batches": [
                {"id": r[0], "fanned_out": r[1], "leased": r[2], "evaluated": r[3],
                 "notifications": r[4], "note": r[5], "created": r[6]}
                for r in conn.execute(
                    "SELECT id,fanned_out,leased,evaluated,notifications,note,created "
                    "FROM alert_batches ORDER BY id DESC LIMIT 20")],
        }
