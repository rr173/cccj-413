"""app.py — 持久化存储（SQLite）与轨迹服务应用逻辑。

持久化设计：
  - nodes：内容寻址的不可变 Merkle 节点（hash -> json）。正常业务永不修改；
    退役回收（GC）在确认无任何保留方引用后才会真正删除节点行。
  - node_refs：每个节点被“保留根”引用的次数（引用计数）。保留根包括：
    仍开放的发布版根、当前 head（待发布点变更）、实验单仍等待作业锁定的版本根。
    计数由接受/撤回（写时复制）、发布、退役与实验单作业状态转移增量维护；
    旧库首次回收时用可分批、可续跑的 bootstrap 修复补齐（见 recycle 状态机）。
  - points：点号 -> (x, y, status)，status ∈ submitted/approved/withdrawn。
  - versions：发布冻结的版本（version -> root, count, status）；
    status ∈ open（对外提供点数据）/ retired（已受理退役，拒绝公开取点与新单，
    但根值、计数与状态永久保留，版本号不复用）。
  - meta：head 指针（当前获准集合根）、depth、崩溃恢复日志 journal。
  - gc_*：在线退役/回收的分批状态机（队列、修复工作集、批次台账、游标）。

崩溃恢复：每次接受/撤回分两阶段提交——
  阶段1：写入新 Merkle 节点 + journal（同一事务）；
  阶段2：推进 head、更新点状态、清除 journal（同一事务）。
  进程在任意时刻死亡，重启后 recover() 依据 journal 前滚或回滚，状态始终一致。
  每个回收批次同样是单事务：进程被杀后用同一个库即可从 gc_* 状态继续回收。
"""
from __future__ import annotations

import json
import os
import sqlite3
import time

import mqt

SCHEMA = """
CREATE TABLE IF NOT EXISTS nodes (
  hash TEXT PRIMARY KEY,
  json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS points (
  id TEXT PRIMARY KEY,
  x INTEGER NOT NULL,
  y INTEGER NOT NULL,
  status TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS versions (
  version INTEGER PRIMARY KEY,
  root TEXT NOT NULL,
  count INTEGER NOT NULL,
  created REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS meta (
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL
);
"""

# 在线退役与分批回收的表（只新增，不改动既有表的语义）。
GC_SCHEMA = """
CREATE TABLE IF NOT EXISTS node_refs (
  hash TEXT PRIMARY KEY,
  refs INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS gc_work (
  -- 某次保留根走查（gc_walk）的待展开节点队列；一行 = 一个待处理节点。
  -- UNIQUE(walk_id,hash)：同一次走查中内容寻址重复的节点（同哈希子树）只展开一次。
  walk_id INTEGER NOT NULL,
  hash    TEXT NOT NULL,
  level   INTEGER NOT NULL,
  UNIQUE (walk_id, hash)
);
CREATE TABLE IF NOT EXISTS gc_walk (
  -- 一次保留根出现(inc)/消失(dec)的完整走查；只有 status=done 才代表该保留根
  -- 对整棵树（含全部共享后代节点）的引用影响已全部计入 node_refs。
  id      INTEGER PRIMARY KEY AUTOINCREMENT,
  kind    TEXT NOT NULL,              -- inc | dec
  source  TEXT NOT NULL,              -- v3 / job7 / head / seed:v1 ...
  version INTEGER,                    -- 影响的退役/发布版本号（job 走查取其作业版本）
  status  TEXT NOT NULL DEFAULT 'open',  -- open（尚有节点待展开）| done
  created REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_gc_walk_status ON gc_walk(status, id);
CREATE TABLE IF NOT EXISTS gc_pending (
  -- 仅旧库 bootstrap 期间使用：写路径落在“尚无 refs 行的旧节点”上的净增量，
  -- 工作队列处理到该节点时并入初始计数；bootstrap 完成后此表恒为空。
  hash  TEXT PRIMARY KEY,
  delta INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS gc_versions (
  version       INTEGER PRIMARY KEY,
  status        TEXT NOT NULL,          -- queued | active | done
  batches       INTEGER NOT NULL DEFAULT 0,
  nodes_deleted INTEGER NOT NULL DEFAULT 0,
  created       REAL NOT NULL,
  finished      REAL
);
CREATE TABLE IF NOT EXISTS gc_batches (
  id            INTEGER PRIMARY KEY AUTOINCREMENT,
  version       INTEGER,                -- 归属退役版本（维护性批次可为 NULL）
  phase         TEXT NOT NULL,          -- seed | ref | sweep
  scanned       INTEGER NOT NULL DEFAULT 0,
  deleted       INTEGER NOT NULL DEFAULT 0,
  started       REAL NOT NULL,
  finished      REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS gc_state (
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL
);
"""

# 单个回收批次/退役受理允许读取或修改的持久业务与回收记录上限。
GC_BUDGET = 512


class AppError(ValueError):
    """轨迹服务业务错误（HTTP 层按 code 映射）。"""

    def __init__(self, message, code=400):
        super().__init__(message)
        self.code = code


class RetiredVersionError(AppError):
    def __init__(self, version):
        super().__init__(f"version {version} has been retired and no longer serves point data",
                         410)


class NoOpenVersionError(AppError):
    def __init__(self):
        super().__init__("no open published version available", 409)


class Store:
    """SQLite 持久记录存储；reads/writes 统计持久记录读写条数（用于限额核验）。"""

    def __init__(self, path):
        self.conn = sqlite3.connect(path, isolation_level=None, check_same_thread=False)
        # WAL + synchronous=NORMAL：进程被 SIGKILL/os._exit 强杀时已提交事务不丢、
        # 库不损坏（仅整机断电可能丢最后一个未 checkpoint 事务，本场景不涉及）。
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.conn.executescript(SCHEMA)
        self._ensure_version_status()
        # 是否为“退役功能上线前已存在”的旧库：升级前没有 node_refs/gc_walk 表。
        legacy = self.conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='node_refs'"
        ).fetchone() is None
        self.conn.executescript(GC_SCHEMA)
        # 预警服务（alerts.py）只新增自己的表：延迟导入避免模块级循环依赖，
        # 即使只使用轨迹/实验单功能，预警表也一并就位，发布挂钩即可安全生效。
        try:
            from alerts import ALERT_SCHEMA as _ALERT_SCHEMA
            self.conn.executescript(_ALERT_SCHEMA)
        except ImportError:
            pass
        if legacy and self.conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='nodes'"
        ).fetchone() is not None and self.conn.execute(
                "SELECT COUNT(*) FROM nodes").fetchone()[0] > 0:
            # 旧库且已有节点：标记需要 bootstrap，首次回收时按当时保留根补齐计数。
            self.conn.execute(
                "INSERT OR IGNORE INTO gc_state(key,value) VALUES('legacy_db','1')")
        self.reads = 0
        self.writes = 0

    def _ensure_version_status(self):
        """旧库升级：给 versions 增加 status 列（open/retired），默认 open。"""
        cols = [r[1] for r in self.conn.execute("PRAGMA table_info(versions)").fetchall()]
        if "status" not in cols:
            self.conn.execute("ALTER TABLE versions ADD COLUMN status TEXT NOT NULL DEFAULT 'open'")

    def reset_counters(self):
        self.reads = 0
        self.writes = 0

    def begin(self):
        # 回收同连接上被遗弃的未提交事务（例如上层方法在事务中抛异常），
        # 未提交的改动本就不应生效，回滚后再开启新的写事务。
        if self.conn.in_transaction:
            self.conn.execute("ROLLBACK")
        self.conn.execute("BEGIN IMMEDIATE")

    def commit(self):
        self.conn.execute("COMMIT")

    # ---- nodes ----
    def get_node(self, h):
        self.reads += 1
        row = self.conn.execute("SELECT json FROM nodes WHERE hash=?", (h,)).fetchone()
        return json.loads(row[0]) if row else None

    def put_node(self, h, obj):
        self.writes += 1
        self.conn.execute("INSERT OR IGNORE INTO nodes(hash,json) VALUES(?,?)",
                          (h, json.dumps(obj, separators=(",", ":"))))

    def put_nodes_many(self, items):
        self.writes += len(items)
        self.conn.executemany(
            "INSERT OR IGNORE INTO nodes(hash,json) VALUES(?,?)",
            [(h, json.dumps(o, separators=(",", ":"))) for h, o in items])

    # ---- points ----
    def get_point(self, pid):
        self.reads += 1
        row = self.conn.execute("SELECT id,x,y,status FROM points WHERE id=?", (pid,)).fetchone()
        return {"id": row[0], "x": row[1], "y": row[2], "status": row[3]} if row else None

    def put_point(self, pid, x, y, status):
        self.writes += 1
        self.conn.execute("INSERT INTO points(id,x,y,status) VALUES(?,?,?,?)",
                          (pid, x, y, status))

    def put_points_many(self, rows):
        self.writes += len(rows)
        self.conn.executemany("INSERT INTO points(id,x,y,status) VALUES(?,?,?,?)", rows)

    def set_point_status(self, pid, status):
        self.writes += 1
        self.conn.execute("UPDATE points SET status=? WHERE id=?", (status, pid))

    def list_points(self, status=None):
        if status:
            rows = self.conn.execute(
                "SELECT id,x,y,status FROM points WHERE status=? ORDER BY id", (status,)).fetchall()
        else:
            rows = self.conn.execute("SELECT id,x,y,status FROM points ORDER BY id").fetchall()
        self.reads += max(1, len(rows))
        return [{"id": r[0], "x": r[1], "y": r[2], "status": r[3]} for r in rows]

    def count_by_status(self):
        rows = self.conn.execute("SELECT status, COUNT(*) FROM points GROUP BY status").fetchall()
        self.reads += 1
        return {r[0]: r[1] for r in rows}

    # ---- meta ----
    def get_meta(self, key, default=None):
        self.reads += 1
        row = self.conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        return row[0] if row else default

    def set_meta(self, key, value):
        self.writes += 1
        self.conn.execute("INSERT OR REPLACE INTO meta(key,value) VALUES(?,?)", (key, value))

    def del_meta(self, key):
        self.writes += 1
        self.conn.execute("DELETE FROM meta WHERE key=?", (key,))

    # ---- versions ----
    def add_version(self, v, root, count):
        self.writes += 1
        self.conn.execute(
            "INSERT INTO versions(version,root,count,created,status) VALUES(?,?,?,?,'open')",
            (v, root, count, time.time()))

    def get_version(self, v):
        self.reads += 1
        row = self.conn.execute(
            "SELECT version,root,count,created,status FROM versions WHERE version=?",
            (v,)).fetchone()
        return {"version": row[0], "root": row[1], "count": row[2],
                "created": row[3], "status": row[4]} if row else None

    def latest_version(self):
        self.reads += 1
        row = self.conn.execute(
            "SELECT version,root,count,created,status FROM versions "
            "ORDER BY version DESC LIMIT 1").fetchone()
        return {"version": row[0], "root": row[1], "count": row[2],
                "created": row[3], "status": row[4]} if row else None

    def latest_open_version(self):
        """省略版本号的查询使用最近仍开放的版本；没有开放版本时返回 None。"""
        self.reads += 1
        row = self.conn.execute(
            "SELECT version,root,count,created,status FROM versions "
            "WHERE status='open' ORDER BY version DESC LIMIT 1").fetchone()
        return {"version": row[0], "root": row[1], "count": row[2],
                "created": row[3], "status": row[4]} if row else None

    def list_versions(self):
        self.reads += 1
        rows = self.conn.execute(
            "SELECT version,root,count,created,status FROM versions ORDER BY version").fetchall()
        return [{"version": r[0], "root": r[1], "count": r[2],
                 "created": r[3], "status": r[4]} for r in rows]

    def retire_version_row(self, v):
        self.writes += 1
        self.conn.execute("UPDATE versions SET status='retired' WHERE version=?", (v,))

    # ---- node_refs（保留根引用计数，增量维护） ----
    def put_node_refs_many(self, items):
        """初始化用：[(hash, refs), ...] 直接置计数（旧库 bootstrap inc 播种）。"""
        if not items:
            return
        self.writes += len(items)
        self.conn.executemany(
            "INSERT OR REPLACE INTO node_refs(hash,refs) VALUES(?,?)", items)

    def apply_ref_deltas(self, deltas):
        """批量把有符号引用增量并入 node_refs（一条 executemany，最多 limit 行）。"""
        if not deltas:
            return
        self.writes += len(deltas)
        self.conn.executemany(
            "INSERT INTO node_refs(hash,refs) VALUES(?,?) "
            "ON CONFLICT(hash) DO UPDATE SET refs=node_refs.refs+excluded.refs",
            list(deltas.items()))

    def add_node_refs(self, deltas):
        """head 写时复制的有界路径引用增量（每次点变更仅 O(depth) 条）。

        旧库 bootstrap 期间遇到尚无 refs 行的旧节点：把净增量记进 gc_pending，
        播种 inc 走查到该节点时并入初始计数，避免出现“负数计数把尚未修复的存活
        节点误删”。新库或 bootstrap 完成后用一条批量 upsert 落账。
        """
        if not deltas:
            return
        repairing = self.gc_state_get("legacy_db") == "1" and \
            self.gc_state_get("bootstrap_done") != "1"
        if not repairing:
            self.apply_ref_deltas(deltas)
            return
        for h, n in deltas.items():
            row = self.conn.execute(
                "SELECT refs FROM node_refs WHERE hash=?", (h,)).fetchone()
            self.reads += 1
            if row is not None:
                self.writes += 1
                self.conn.execute("UPDATE node_refs SET refs=refs+? WHERE hash=?", (n, h))
            else:
                self.writes += 1
                self.conn.execute(
                    "INSERT INTO gc_pending(hash,delta) VALUES(?,?) "
                    "ON CONFLICT(hash) DO UPDATE SET delta=gc_pending.delta+excluded.delta",
                    (h, n))

    def get_node_ref(self, h):
        self.reads += 1
        row = self.conn.execute("SELECT refs FROM node_refs WHERE hash=?", (h,)).fetchone()
        return int(row[0]) if row else None

    def count_zero_refs(self):
        self.reads += 1
        return int(self.conn.execute(
            "SELECT COUNT(*) FROM node_refs WHERE refs<=0").fetchone()[0])

    def gc_pending_pop(self, h):
        self.reads += 1
        row = self.conn.execute("SELECT delta FROM gc_pending WHERE hash=?", (h,)).fetchone()
        if row is None:
            return 0
        self.writes += 1
        self.conn.execute("DELETE FROM gc_pending WHERE hash=?", (h,))
        return int(row[0])

    # ---- gc_walk / gc_work（保留根引用变化的有界走查队列） ----
    def gc_walk_open(self, kind, source, root, level, version=None):
        """开启一次保留根走查并入队根节点；空树（预计算常量）无需走查，返回 None。"""
        if root == mqt.empty_hashes(level)[level]:
            return None
        self.writes += 1
        wid = self.conn.execute(
            "INSERT INTO gc_walk(kind,source,version,status,created) "
            "VALUES(?,?,?, 'open', ?)",
            (kind, source, version, time.time())).lastrowid
        self.gc_work_enqueue(wid, root, level)
        return wid

    def gc_walk_seed_many(self, rows):
        """旧库 bootstrap 播种：[(kind, source, version, root, level), ...]，逐根开走查。"""
        for kind, source, version, root, level in rows:
            self.gc_walk_open(kind, source, root, level, version)

    def gc_walk_mark_done(self, wid):
        self.writes += 1
        self.conn.execute("UPDATE gc_walk SET status='done' WHERE id=?", (wid,))

    def gc_open_walks(self):
        self.reads += 1
        return self.conn.execute(
            "SELECT id,kind,source,version FROM gc_walk WHERE status='open' ORDER BY id"
        ).fetchall()

    def gc_walk_open_for_version(self, version):
        self.reads += 1
        return self.conn.execute(
            "SELECT COUNT(*) FROM gc_walk WHERE version=? AND status='open'",
            (version,)).fetchone()[0]

    def gc_work_enqueue(self, walk_id, hash_, level):
        # UNIQUE(walk_id,hash) 保证同一次走查里内容寻址重复的子树只展开一次
        self.writes += 1
        self.conn.execute(
            "INSERT OR IGNORE INTO gc_work(walk_id,hash,level) VALUES(?,?,?)",
            (walk_id, hash_, level))

    def gc_work_enqueue_many(self, rows):
        """[(walk_id, hash, level), ...] 批量入队。"""
        if not rows:
            return
        self.writes += len(rows)
        self.conn.executemany(
            "INSERT OR IGNORE INTO gc_work(walk_id,hash,level) VALUES(?,?,?)", rows)

    def gc_work_pop(self, limit):
        """按走查 FIFO 弹出下一批节点；同一走查的节点连续处理。"""
        rows = self.conn.execute(
            "SELECT w.walk_id, k.kind, k.source, k.version, w.hash, w.level "
            "FROM gc_work w JOIN gc_walk k ON k.id=w.walk_id "
            "ORDER BY w.walk_id, w.level DESC, w.hash LIMIT ?", (limit,)).fetchall()
        self.reads += len(rows) or 1
        if rows:
            self.writes += len(rows)
            self.conn.executemany(
                "DELETE FROM gc_work WHERE walk_id=? AND hash=?",
                [(r[0], r[4]) for r in rows])
        return rows

    def gc_work_remaining(self):
        self.reads += 1
        return int(self.conn.execute("SELECT COUNT(*) FROM gc_work").fetchone()[0])

    def gc_work_remaining_version(self, version):
        self.reads += 1
        return int(self.conn.execute(
            "SELECT COUNT(*) FROM gc_work w JOIN gc_walk k ON k.id=w.walk_id "
            "WHERE k.version=?", (version,)).fetchone()[0])

    def gc_work_remaining_walk(self, walk_id):
        self.reads += 1
        return int(self.conn.execute(
            "SELECT COUNT(*) FROM gc_work WHERE walk_id=?", (walk_id,)).fetchone()[0])

    # ---- gc 状态机 ----
    def gc_state_get(self, key, default=None):
        self.reads += 1
        row = self.conn.execute("SELECT value FROM gc_state WHERE key=?", (key,)).fetchone()
        return row[0] if row else default

    def gc_state_set(self, key, value):
        self.writes += 1
        self.conn.execute(
            "INSERT INTO gc_state(key,value) VALUES(?,?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key, str(value)))

    def gc_sweep_cursor(self):
        return self.gc_state_get("sweep_cursor", "")

    def gc_sweep_next(self, cursor, limit):
        """按主键顺序枚举 nodes；空串游标从头开始。读取计为实际行数。"""
        rows = self.conn.execute(
            "SELECT hash FROM nodes WHERE hash>? ORDER BY hash LIMIT ?",
            (cursor, limit)).fetchall()
        self.reads += max(1, len(rows))
        return [r[0] for r in rows]

    def gc_sweep_zero_in_window(self, cursor, limit):
        """枚举 (cursor, +limit) 主键窗口内 refs<=0 的节点 hash（一条连接查询）。"""
        rows = self.conn.execute(
            "SELECT n.hash FROM nodes n JOIN node_refs r ON r.hash=n.hash "
            "WHERE n.hash>? AND r.refs<=0 ORDER BY n.hash LIMIT ?",
            (cursor, limit)).fetchall()
        self.reads += max(1, len(rows))
        return [r[0] for r in rows]

    def gc_delete_nodes_many(self, hashes):
        if not hashes:
            return
        self.writes += len(hashes) * 2  # 每条节点的 nodes 行 + node_refs 行
        self.conn.executemany("DELETE FROM nodes WHERE hash=?", [(h,) for h in hashes])
        self.conn.executemany("DELETE FROM node_refs WHERE hash=?", [(h,) for h in hashes])

    def gc_add_batch(self, version, phase, scanned, deleted, started, finished):
        self.writes += 1
        cur = self.conn.execute(
            "INSERT INTO gc_batches(version,phase,scanned,deleted,started,finished) "
            "VALUES(?,?,?,?,?,?)", (version, phase, scanned, deleted, started, finished))
        return cur.lastrowid

    def gc_enqueue_version(self, v):
        self.writes += 1
        self.conn.execute(
            "INSERT INTO gc_versions(version,status,created) VALUES(?, 'queued', ?)",
            (v, time.time()))

    def gc_get_version(self, v):
        self.reads += 1
        row = self.conn.execute(
            "SELECT version,status,batches,nodes_deleted,created,finished "
            "FROM gc_versions WHERE version=?", (v,)).fetchone()
        if row is None:
            return None
        return {"version": row[0], "status": row[1], "batches": row[2],
                "nodes_deleted": row[3], "created": row[4], "finished": row[5]}

    def gc_list_versions(self):
        self.reads += 1
        rows = self.conn.execute(
            "SELECT version,status,batches,nodes_deleted,created,finished "
            "FROM gc_versions ORDER BY version").fetchall()
        return [{"version": r[0], "status": r[1], "batches": r[2],
                 "nodes_deleted": r[3], "created": r[4], "finished": r[5]} for r in rows]

    def gc_next_queued(self):
        self.reads += 1
        row = self.conn.execute(
            "SELECT version FROM gc_versions WHERE status='queued' ORDER BY version LIMIT 1"
        ).fetchone()
        return row[0] if row else None

    def gc_activate(self, v):
        self.writes += 1
        self.conn.execute(
            "UPDATE gc_versions SET status='active' WHERE version=? AND status='queued'", (v,))

    def gc_bump_version(self, v, deleted):
        self.writes += 1
        self.conn.execute(
            "UPDATE gc_versions SET batches=batches+1, nodes_deleted=nodes_deleted+? "
            "WHERE version=?", (deleted, v))

    def gc_finish_version(self, v):
        self.writes += 1
        self.conn.execute(
            "UPDATE gc_versions SET status='done', finished=? WHERE version=?",
            (time.time(), v))

    def gc_count_versions(self, status=None):
        self.reads += 1
        if status:
            return int(self.conn.execute(
                "SELECT COUNT(*) FROM gc_versions WHERE status=?", (status,)).fetchone()[0])
        return int(self.conn.execute("SELECT COUNT(*) FROM gc_versions").fetchone()[0])

    def gc_list_batches(self, limit=100):
        self.reads += 1
        rows = self.conn.execute(
            "SELECT id,version,phase,scanned,deleted,started,finished "
            "FROM gc_batches ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
        return [{"id": r[0], "version": r[1], "phase": r[2], "scanned": r[3],
                 "deleted": r[4], "started": r[5], "finished": r[6]} for r in rows]

    def gc_total_deleted(self):
        self.reads += 1
        return int(self.conn.execute(
            "SELECT COALESCE(SUM(deleted),0) FROM gc_batches").fetchone()[0])


class Tree:
    """Merkle 四叉树的持久化操作（写时复制）。"""

    def __init__(self, store: Store, depth: int):
        self.store = store
        self.depth = depth
        self.EMPTY = mqt.empty_hashes(depth)

    # ---- 头指针 ----
    def head(self):
        raw = self.store.get_meta("head")
        if raw is None:
            return self.EMPTY[self.depth], 0
        j = json.loads(raw)
        return j["root"], j["count"]

    def set_head(self, root, count):
        self.store.set_meta("head", json.dumps({"root": root, "count": count}))

    # ---- 单点增删：仅重写根到叶子的路径（≤ depth+1 条记录） ----
    def update(self, x, y, pid, add):
        root, _ = self.head()
        deltas = {}
        new_root, new_count = self._update(root, self.depth, 0, 0, x, y, pid, add, deltas)
        # head 保留根随写时复制做有界路径增量：换出的旧路径节点 -1、换入的新路径
        # 节点 +1（O(depth)）。发布版/作业等整棵树保留根才走开行走查，避免每次
        # 点变更都展开整棵树。
        self.store.add_node_refs(deltas)
        return new_root, new_count

    def _update(self, h, level, rx, ry, x, y, pid, add, deltas):
        if level == 0:
            old = h
            ids = []
            if h != self.EMPTY[0]:
                ids = list(self.store.get_node(h)["ids"])
            s = set(ids)
            if add:
                s.add(pid)
            else:
                s.discard(pid)
            ids = sorted(s)
            if not ids:
                nh = self.EMPTY[0]
            else:
                nh = mqt.leaf_hash(ids)
                self.store.put_node(nh, {"t": "L", "ids": ids})
            if old != nh:
                if old != self.EMPTY[0]:
                    deltas[old] = deltas.get(old, 0) - 1
                if nh != self.EMPTY[0]:
                    deltas[nh] = deltas.get(nh, 0) + 1
            return nh, len(ids)
        old = h
        if h == self.EMPTY[level]:
            children = [[self.EMPTY[level - 1], 0] for _ in range(4)]
        else:
            children = [list(c) for c in self.store.get_node(h)["c"]]
        q = mqt.quad_of(level, rx, ry, x, y)
        crx, cry = mqt.quad_origin(level, rx, ry, q)
        nh, nn = self._update(children[q][0], level - 1, crx, cry, x, y, pid, add, deltas)
        children[q] = [nh, nn]
        total = sum(c[1] for c in children)
        if total == 0:
            h2 = self.EMPTY[level]
        else:
            h2 = mqt.node_hash(level, children)
            self.store.put_node(h2, {"t": "N", "n": total, "c": children})
        if old != h2:
            if old != self.EMPTY[level]:
                deltas[old] = deltas.get(old, 0) - 1
            if h2 != self.EMPTY[level]:
                deltas[h2] = deltas.get(h2, 0) + 1
        return h2, total

    # ---- 批量构建（装载用，单事务） ----
    def bulk_load(self, points):
        """points: [(id,x,y),...] -> (root, count, nodes_dict)。自底向上一次构建。

        引用计数不在此处建立：装载后 head 走查（由后续发布或回收 bootstrap）统一负责。
        """
        nodes = {}
        cells = {}
        for pid, x, y in points:
            cells.setdefault((x, y), []).append(pid)
        cur = {}
        for (x, y), ids in cells.items():
            ids = sorted(ids)
            h = mqt.leaf_hash(ids)
            nodes[h] = {"t": "L", "ids": ids}
            cur[(x, y)] = (h, len(ids))
        level = 0
        while level < self.depth:
            level += 1
            parents = {}
            for (ox, oy), (h, n) in cur.items():
                px = (ox >> level) << level
                py = (oy >> level) << level
                q = ((ox >> (level - 1)) & 1) | (((oy >> (level - 1)) & 1) << 1)
                parents.setdefault((px, py), [None, None, None, None])[q] = (h, n)
            nxt = {}
            E = self.EMPTY[level - 1]
            for (px, py), slots in parents.items():
                children = [slots[i] if slots[i] is not None else (E, 0) for i in range(4)]
                h = mqt.node_hash(level, children)
                total = sum(c[1] for c in children)
                nodes[h] = {"t": "N", "n": total, "c": [[c[0], c[1]] for c in children]}
                nxt[(px, py)] = (h, total)
            cur = nxt
        if cur:
            root, count = cur[(0, 0)]
        else:
            root, count = self.tree.EMPTY[self.depth], 0
        return root, count, nodes

    # ---- 矩形范围证明 ----
    def rect_proof(self, root, count, rect):
        points = []
        proof = self._proof(root, count, self.depth, 0, 0, rect, points)
        return proof, points

    def _proof(self, h, n, level, rx, ry, rect, out):
        size = 1 << level
        region = (rx, ry, rx + size - 1, ry + size - 1)
        if not mqt.region_intersects(region, rect):
            return {"t": "pruned", "n": n, "h": h}
        if mqt.region_inside(rect, region):
            if n:
                self._collect(h, level, rx, ry, out)
            return {"t": "full", "n": n}
        # 部分相交（只可能发生在内部节点；单元格要么全在要么全不在）
        if h == self.EMPTY[level]:
            children = [[self.EMPTY[level - 1], 0]] * 4
        else:
            children = self.store.get_node(h)["c"]
        subs = []
        for q in range(4):
            crx, cry = mqt.quad_origin(level, rx, ry, q)
            subs.append(self._proof(children[q][0], children[q][1], level - 1, crx, cry, rect, out))
        return {"t": "node", "c": subs}

    def _collect(self, h, level, rx, ry, out):
        if h == self.EMPTY[level]:
            return
        node = self.store.get_node(h)
        if level == 0:
            for pid in node["ids"]:
                out.append([pid, rx, ry])
            return
        for q in range(4):
            ch, cn = node["c"][q]
            if cn:
                crx, cry = mqt.quad_origin(level, rx, ry, q)
                self._collect(ch, level - 1, crx, cry, out)

    # ---- 点号（id）证明 ----
    def id_proof(self, root, x, y):
        slots = []
        h = root
        rx = ry = 0
        for lvl in range(self.depth, 0, -1):
            if h == self.EMPTY[lvl]:
                children = [[self.EMPTY[lvl - 1], 0]] * 4
            else:
                children = self.store.get_node(h)["c"]
            q = mqt.quad_of(lvl, rx, ry, x, y)
            row = [list(c) for c in children]
            row[q] = None
            slots.append(row)
            h = children[q][0]
            rx, ry = mqt.quad_origin(lvl, rx, ry, q)
        leaf_ids = []
        if h != self.EMPTY[0]:
            leaf_ids = list(self.store.get_node(h)["ids"])
        return {"slots": slots, "leaf_ids": leaf_ids}


class App:
    """轨迹服务应用层：提交/接受/撤回/发布/查询/恢复。"""

    def __init__(self, db_path):
        self.store = Store(db_path)
        d = self.store.get_meta("depth")
        self.depth = int(d) if d is not None else None
        self.tree = Tree(self.store, self.depth) if self.depth is not None else None
        self.recovery_note = self._recover()
        # 预警订阅服务（与本 App 共用同一 Store；publish 在同事务内挂接 fan-out）。
        from alerts import AlertService
        self.alerts = AlertService(self)

    @property
    def space(self):
        return 1 << self.depth

    def init(self, depth):
        if self.store.get_meta("depth") is not None:
            raise ValueError("database already initialized")
        if not (1 <= int(depth) <= 24):
            raise ValueError("depth must be in [1, 24]")
        self.store.set_meta("depth", str(int(depth)))
        self.depth = int(depth)
        self.tree = Tree(self.store, self.depth)
        self.tree.set_head(self.tree.EMPTY[self.depth], 0)

    # ---- 提交 / 接受 / 撤回 ----
    def submit(self, pid, x, y):
        self._require_init()
        pid = str(pid)
        x, y = int(x), int(y)
        if not pid:
            raise ValueError("empty point id")
        if len(pid) > 128:
            raise ValueError("point id too long")
        if not (0 <= x < self.space and 0 <= y < self.space):
            raise ValueError(f"coordinate ({x},{y}) outside space [0,{self.space})")
        if self.store.get_point(pid) is not None:
            raise ValueError(f"point id {pid!r} already exists")
        self.store.put_point(pid, x, y, "submitted")
        return {"ok": True, "id": pid, "x": x, "y": y, "status": "submitted"}

    def accept(self, pid, crash_after=None):
        return self._change(str(pid), True, crash_after)

    def withdraw(self, pid, crash_after=None):
        return self._change(str(pid), False, crash_after)

    def _change(self, pid, add, crash_after):
        self._require_init()
        p = self.store.get_point(pid)
        if p is None:
            raise ValueError(f"unknown point id {pid!r}")
        desired = "approved" if add else "withdrawn"
        if p["status"] == desired:
            return {"ok": True, "noop": True, "id": pid, "status": desired,
                    "note": "already in desired state"}
        if not add and p["status"] != "approved":
            # 未获准的点不在树中，仅需更新状态（单事务，无 journal）
            self.store.set_point_status(pid, "withdrawn")
            return {"ok": True, "noop": True, "id": pid, "status": "withdrawn",
                    "note": "point was not approved; status updated only"}
        # 阶段 1：写新 Merkle 节点 + journal（同一事务）；head 引用的路径增量
        # 已在 tree.update 内同事务写入 node_refs。
        self.store.begin()
        new_root, new_count = self.tree.update(p["x"], p["y"], pid, add)
        journal = {"op": "accept" if add else "withdraw", "id": pid,
                   "new_root": new_root, "new_count": new_count}
        self.store.set_meta("journal", json.dumps(journal))
        if crash_after == "mid1":
            os._exit(3)  # 模拟阶段 1 中途崩溃：事务未提交，SQLite 回滚
        self.store.commit()
        if crash_after == "phase1":
            os._exit(3)  # 模拟阶段 1 已提交、阶段 2 未开始
        # 阶段 2：推进 head + 更新状态 + 清 journal（同一事务）
        self.store.begin()
        self.tree.set_head(new_root, new_count)
        self.store.set_point_status(pid, desired)
        self.store.del_meta("journal")
        if crash_after == "phase2":
            os._exit(3)  # 模拟阶段 2 中途崩溃：事务回滚，journal 仍在
        self.store.commit()
        return {"ok": True, "id": pid, "status": desired,
                "root": new_root, "count": new_count}

    def _recover(self):
        """启动时自动恢复；也可通过 recover 命令显式触发。"""
        if self.depth is None:
            return None
        raw = self.store.get_meta("journal")
        if raw is None:
            return None
        journal = json.loads(raw)
        head_root, _ = self.tree.head()
        if head_root == journal["new_root"]:
            self.store.del_meta("journal")
            return "stale journal cleared (change was already committed)"
        # journal 存在 ⟹ 阶段 1 已提交（节点与 journal 同事务）。防御性校验后前滚。
        if (journal["new_root"] != self.tree.EMPTY[self.depth]
                and self.store.get_node(journal["new_root"]) is None):
            self.store.del_meta("journal")
            return "rolled back interrupted change (phase-1 nodes missing)"
        self.store.begin()
        # head 引用的路径增量已随阶段 1 事务提交（tree.update 内），前滚只需推进
        # head 指针与点状态、清 journal；不再额外开走查，避免重复计数。
        self.tree.set_head(journal["new_root"], journal["new_count"])
        self.store.set_point_status(
            journal["id"], "approved" if journal["op"] == "accept" else "withdrawn")
        self.store.del_meta("journal")
        self.store.commit()
        return (f"rolled forward interrupted {journal['op']} of "
                f"point {journal['id']!r}")

    # ---- 发布 ----
    def publish(self, crash_after=None):
        self._require_init()
        root, count = self.tree.head()
        latest = self.store.latest_version()
        v = 1 if latest is None else latest["version"] + 1
        self.store.begin()
        self.store.add_version(v, root, count)
        # 新发布版成为一条保留根：开启一次有界 inc 走查，整棵树（含与历史版本共享的
        # 节点）的引用 +1 由回收批次分批展开，发布本身保持 O(depth) 有界。
        self.store.gc_walk_open("inc", f"v{v}", root, self.depth, version=v)
        # 预警挂钩（同事务，只写 O(1) 条事件/fan-out 行 + 一次 inc 走查，
        # 不遍历订阅）：只有成功提交的发布版才会进入预警判定。
        self.alerts.publish_hook(v)
        if crash_after == "tx":
            os._exit(3)  # 模拟发布事务中途崩溃：回滚，版本与走查都不产生
        self.store.commit()
        return {"ok": True, "version": v, "root": root, "count": count}

    def _enqueue_root_work(self, kind, label, root, version=None):
        """保留根出现/消失的统一入口；空树（预计算常量、不落盘）无需走查。"""
        self.store.gc_walk_open(kind, label, root, self.depth, version=version)

    # ---- 退役（在线，受理只做有界操作；回收分批推进） ----
    def retire_version(self, version):
        """受理某发布版的退役。

        单事务内完成：版本置 retired（普通取点与新实验单随即被拒）、入回收队列、
        把该版整棵树的引用 -1 工作集落库（实际计数减少在后续回收批次中分批执行）。
        重复请求同一版本返回其当前回收进度，不重复入队。
        """
        self._require_init()
        version = int(version)
        v = self.store.get_version(version)
        if v is None:
            raise AppError(f"unknown version {version}", 404)
        progress = self.store.gc_get_version(version)
        if progress is not None:
            return self.retirement_status(version)
        now = time.time()
        self.store.begin()
        try:
            self.store.retire_version_row(version)
            self.store.gc_enqueue_version(version)
            # 受理本身保持有界：只开启该版根的一次 dec 走查，子树展开与计数
            # 减少全部放到回收批次中分批完成。
            self._enqueue_root_work("dec", f"v{version}", v["root"], version=version)
        except BaseException:
            self.store.conn.execute("ROLLBACK")
            raise
        self.store.commit()
        return self.retirement_status(version)

    def retirement_status(self, version=None):
        """可查询的退役/回收进度；省略版本号时返回全部退役版本台账。"""
        self._require_init()
        if version is None:
            return {"retirements": self.store.gc_list_versions(),
                    "work_remaining": self.store.gc_work_remaining(),
                    "zero_ref_remaining": self.store.count_zero_refs(),
                    "total_nodes_deleted": self.store.gc_total_deleted()}
        version = int(version)
        v = self.store.get_version(version)
        if v is None:
            raise AppError(f"unknown version {version}", 404)
        if v["status"] != "retired":
            raise AppError(f"version {version} is not retired (status={v['status']})", 409)
        item = self.store.gc_get_version(version)
        return {**item, "root": v["root"], "count": v["count"], "version_status": v["status"],
                "work_remaining": self.store.gc_work_remaining_version(version),
                "open_walks": self.store.gc_walk_open_for_version(version)}

    def gc_overview(self):
        self._require_init()
        return {
            "bootstrap_started": self.store.gc_state_get("bootstrap_started") == "1",
            "bootstrap_done": self.store.gc_state_get("bootstrap_done") == "1",
            "work_remaining": self.store.gc_work_remaining(),
            "open_walks": len(self.store.gc_open_walks()),
            "zero_ref_remaining": self.store.count_zero_refs(),
            "queued": self.store.gc_count_versions("queued"),
            "active": self.store.gc_count_versions("active"),
            "done": self.store.gc_count_versions("done"),
            "total_nodes_deleted": self.store.gc_total_deleted(),
            "retirements": self.store.gc_list_versions(),
            "recent_batches": self.store.gc_list_batches(),
        }

    # ---- 分批回收（每批一个事务，读+改持久记录合计 ≤ GC_BUDGET） ----
    SEED_PAGE = 64  # 旧库 bootstrap 每批播种的保留根上限（连同其余记录仍 ≤512）

    def _keep_roots_page(self, conn, segment, seg_offset, limit):
        """旧库 bootstrap：分段分页枚举保留根（有界，绝不一次扫全库）。

        segment 0=head（至多 1 条）、1=开放版本、2=waiting 实验单作业。
        返回 (rows, next_segment, next_seg_offset)；某段取不满 limit 即推进到下一段。
        rows 元素为 (kind, source, version, root, depth)。
        """
        depth = self.depth
        if segment == 0:
            rows = []
            if seg_offset == 0:
                head_raw = self.store.get_meta("head")
                if head_raw is not None:
                    hroot = json.loads(head_raw)["root"]
                    if hroot != self.tree.EMPTY[depth]:
                        rows.append(("inc", "seed:head", None, hroot, depth))
            if len(rows) >= limit:
                return rows, 0, seg_offset + len(rows)
            return rows, 1, 0
        if segment == 1:
            vrows = conn.execute(
                "SELECT version, root FROM versions WHERE status='open' "
                "ORDER BY version LIMIT ? OFFSET ?", (limit, seg_offset)).fetchall()
            self.store.reads += max(1, len(vrows))
            rows = [("inc", f"seed:v{ver}", ver, root, depth) for ver, root in vrows]
            if len(vrows) == limit:
                return rows, 1, seg_offset + len(vrows)
            return rows, 2, 0
        # segment == 2：waiting 实验单作业（lab 表可能尚未创建）
        if conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='lab_jobs'"
        ).fetchone() is None:
            return [], 3, 0
        jrows = conn.execute(
            "SELECT j.id, j.version, v.root FROM lab_jobs j "
            "JOIN versions v ON v.version=j.version WHERE j.status='waiting' "
            "ORDER BY j.id LIMIT ? OFFSET ?", (limit, seg_offset)).fetchall()
        self.store.reads += max(1, len(jrows))
        rows = [("inc", f"seed:job{jid}", ver, root, depth)
                for jid, ver, root in jrows]
        if len(jrows) == limit:
            return rows, 2, seg_offset + len(jrows)
        return rows, 3, 0  # segment 3 = 全部枚举完毕

    def recycle_step(self, crash_after_batch=False):
        """推进一次回收，返回本批摘要；没有待办时返回 idle 摘要。

        阶段顺序：旧库 bootstrap 播种（一次性）→ 按 FIFO 处理根引用工作队列
        （发布/退役/实验单作业的 inc/dec，子树在批内分批展开）→ 队列排空后
        扫掠删除零引用物理节点；某退役版本对应的 dec 全部生效且无零引用残留后
        标记回收完成。每批只处理有界条数，批次之间服务照常接受点变更、发布与
        实验单请求；进程强杀后用同一个库即可从 gc_work/gc_state 继续。
        """
        self._require_init()
        self.store.begin()
        started = time.time()
        try:
            step = self._recycle_locked(started)
        except BaseException:
            if self.store.conn.in_transaction:
                self.store.conn.execute("ROLLBACK")
            raise
        if crash_after_batch:
            os._exit(3)  # 故障注入：本批已完成、提交前模拟强杀（事务回滚，可续跑）
        self.store.commit()
        step["records_read"] = self.store.reads
        step["records_written"] = self.store.writes
        step["records_total"] = self.store.reads + self.store.writes
        return step

    def _recycle_locked(self, started):
        st = self.store
        st.reset_counters()
        # 阶段 0：旧库 bootstrap —— 为没有 refs 行的旧节点，按当时保留根集合播种 inc 事件。
        if st.gc_state_get("bootstrap_done") != "1":
            step = self._bootstrap_locked(started)
            if step is not None:
                return step
        # 阶段 1：FIFO 处理走查节点（inc/dec），每批有界。存在未完成走查时绝不扫掠，
        # 因此仍被等待作业/开放版本/head 持有的节点（含全部共享后代）不可能被提前删掉。
        if st.gc_work_remaining() > 0 or st.gc_open_walks():
            return self._work_locked(started)
        active = st.gc_state_get("active_version")
        if active in (None, ""):
            # 只激活“涉及该版本的所有走查都已完成”的退役版本；仍有等待作业保留该版时，
            # 对应 inc 走查未完成，该版本保持 queued，不会被错误标记完成。
            v = self._next_drainable_retirement(st)
            if v is not None:
                st.gc_activate(v)
                st.gc_state_set("active_version", v)
                active = v
            else:
                active = None
        if active is None:
            # 无退役版本或退役版本仍被实验单保留：正常写路径不留零引用节点，无垃圾即空闲。
            if st.count_zero_refs() == 0:
                st.gc_state_set("sweep_cursor", "")
                return {"idle": True, "note": "no drainable retirement in progress"}
            step, _pass = self._sweep_locked(None, started)
            if step is None:
                st.gc_state_set("sweep_cursor", "")
                return {"idle": True, "note": "no drainable retirement in progress"}
            return step
        active = int(active)
        # 阶段 2：扫掠删除无主节点；一整趟走完且无零引用残留才算该版本回收完成。
        step, pass_complete = self._sweep_locked(active, started)
        if step is not None:
            return step
        if (not pass_complete or st.count_zero_refs() > 0
                or st.gc_work_remaining() > 0 or st.gc_open_walks()):
            # 上一趟与并发写交错（批次间允许点变更/发布/实验单请求），残留新产生的
            # 零引用节点或新引用工作：回到队列处理后再开一趟，最终必收敛。
            st.gc_state_set("sweep_cursor", "")
            return {"idle": False, "phase": "sweep", "version": active,
                    "scanned": 0, "deleted": 0, "note": "interleaved writes detected; re-checking",
                    "finished": time.time() - started}
        st.gc_state_set("sweep_cursor", "")
        st.gc_finish_version(active)
        st.gc_state_set("active_version", "")
        nxt = self._next_drainable_retirement(st)
        if nxt is not None:
            st.gc_activate(nxt)
            st.gc_state_set("active_version", nxt)
        return {"idle": False, "phase": "finish", "version": active,
                "note": f"version {active} fully reclaimed", "scanned": 0, "deleted": 0,
                "finished": time.time() - started}

    def _next_drainable_retirement(self, st):
        """返回下一个可回收的退役版本：未完成且涉及该版本的走查全部 done。"""
        for item in st.gc_list_versions():
            if item["status"] == "done":
                continue
            if st.gc_walk_open_for_version(item["version"]) == 0:
                return item["version"]
        return None

    def _bootstrap_locked(self, started):
        st = self.store
        if st.gc_state_get("bootstrap_started") != "1":
            st.gc_state_set("bootstrap_started", 1)
            # 仅“退役功能上线前已存在且含节点”的旧库需要播种；新库的计数全部由
            # 发布/head/作业走查负责，不能因为 refs 行尚未走到就误判为旧库。
            if st.gc_state_get("legacy_db") != "1":
                st.gc_state_set("bootstrap_done", 1)
                return None
            st.gc_state_set("seed_segment", 0)
            st.gc_state_set("seed_offset", 0)
        if st.gc_state_get("legacy_db") == "1":
            # 分段分页播种保留根：每批至多 SEED_PAGE 个，保证单批读写记录有界；
            # 一段取不满时同批继续下一段，直到段游标到 3（枚举完毕）。
            segment = int(st.gc_state_get("seed_segment", 0))
            seg_offset = int(st.gc_state_get("seed_offset", 0))
            all_rows, remaining = [], self.SEED_PAGE
            while segment < 3 and remaining > 0:
                rows, segment, seg_offset = self._keep_roots_page(
                    st.conn, segment, seg_offset, remaining)
                all_rows.extend(rows)
                remaining -= len(rows)
            st.gc_walk_seed_many(all_rows)
            st.gc_state_set("seed_segment", segment)
            st.gc_state_set("seed_offset", seg_offset)
            if segment >= 3:
                # 保留根已全部入队，清升级标记，进入走查处理阶段。
                st.gc_state_set("legacy_db", "")
            return self._finish_batch(None, "seed", len(all_rows), 0, started,
                                      note="legacy DB bootstrap seed page")
        if not st.gc_open_walks() and st.gc_work_remaining() == 0:
            st.gc_state_set("bootstrap_done", 1)
            return self._finish_batch(None, "seed", 0, 0, started,
                                      note="legacy DB bootstrap complete")
        return None

    def _work_locked(self, started):
        """处理一批走查节点：弹出节点，沿子树展开，把 inc/dec 计入 node_refs。

        同一次走查内的重复哈希由 gc_work 的 UNIQUE(walk_id,hash) 去重；不同走查
        （不同保留根）之间的共享节点各自贡献一次引用。某走查的队列清空即标记 done。
        普通 dec 用一条批量 upsert 落账，避免逐节点 SQL；仅旧库 bootstrap 的 inc
        走查需要逐节点并入 gc_pending 初始计数。
        """
        st = self.store
        rows = st.gc_work_pop(48)
        if not rows:
            return {"idle": True, "note": "work queue drained"}
        legacy = st.gc_state_get("bootstrap_done") != "1"
        deltas = {}
        init_rows = []
        child_rows = []
        touched_walks = set()
        for walk_id, kind, source, version, h, lv in rows:
            touched_walks.add(walk_id)
            if kind == "inc" and legacy:
                # 旧库 bootstrap：并入写路径暂存净增量后建立初始计数（只在升级时发生）
                pend = st.gc_pending_pop(h)
                init_rows.append((h, 1 + pend))
            else:
                deltas[h] = deltas.get(h, 0) + (1 if kind == "inc" else -1)
            if lv > 0:
                node = st.get_node(h)
                for ch, cn in node["c"]:
                    if cn:
                        child_rows.append((walk_id, ch, lv - 1))
        if init_rows:
            st.put_node_refs_many(init_rows)
        if deltas:
            st.apply_ref_deltas(deltas)
        st.gc_work_enqueue_many(child_rows)
        for wid in touched_walks:
            if st.gc_work_remaining_walk(wid) == 0:
                st.gc_walk_mark_done(wid)
        versions = {r[3] for r in rows if r[3] is not None}
        version = next(iter(versions)) if len(versions) == 1 else None
        return self._finish_batch(version, "ref", len(rows), 0, started,
                                  note=f"applied {len(rows)} walk node(s)")

    def _sweep_locked(self, version, started):
        """扫掠一批节点，物理删除 refs<=0 的行（向量连接查询，仍按记录数有界）。

        返回 (step, pass_complete)：step 非 None 表示本批有动作；
        pass_complete=True 表示本批取数已到库尾、一整趟扫描结束。
        游标按 nodes 主键推进；批次间新写入的节点由下一趟兜底。
        """
        st = self.store
        cursor = st.gc_sweep_cursor()
        window = st.gc_sweep_next(cursor, 96)   # 本批覆盖的主键窗口（计为读取记录）
        if not window:
            return None, True
        last = window[-1]
        zero = st.gc_sweep_zero_in_window(cursor, 96)  # 窗口内的零引用节点（再计一次读取）
        st.gc_delete_nodes_many(zero)
        st.gc_state_set("sweep_cursor", last)
        pass_complete = len(window) < 96
        return self._finish_batch(version, "sweep", len(window), len(zero), started), \
            pass_complete

    def _finish_batch(self, version, phase, scanned, deleted, started, note=None):
        st = self.store
        bid = st.gc_add_batch(version, phase, scanned, deleted, started, time.time())
        if version is not None:
            st.gc_bump_version(version, deleted)
        return {"idle": False, "batch_id": bid, "phase": phase, "version": version,
                "scanned": scanned, "deleted": deleted,
                "note": note or f"{phase} batch", "finished": time.time() - started}

    # ---- 查询 ----
    def _resolve_version(self, version):
        if version is None:
            v = self.store.latest_open_version()
            if v is None:
                if self.store.latest_version() is None:
                    raise AppError("no published version yet", 404)
                raise NoOpenVersionError()
            return v
        v = self.store.get_version(int(version))
        if v is None:
            raise AppError(f"unknown version {version}", 404)
        return v

    def _require_open_version(self, version):
        """公开取点（普通查询/新实验单）只允许仍开放的版本。"""
        v = self.store.get_version(int(version))
        if v is None:
            raise AppError(f"unknown version {version}", 404)
        if v["status"] == "retired":
            raise RetiredVersionError(version)
        return v

    def query_rect(self, x0, y0, x1, y1, version=None):
        self._require_init()
        rect = mqt.norm_rect(x0, y0, x1, y1)
        vinfo = self._resolve_version(version)
        if vinfo["status"] == "retired":
            raise RetiredVersionError(vinfo["version"])
        return self._rect_doc(vinfo, rect)

    def query_rect_authorized(self, vinfo, rect):
        """供实验单工作凭据使用的取点：版本可已退役，但调用方必须已通过凭据校验。"""
        self._require_init()
        rect = mqt.norm_rect(*rect)
        return self._rect_doc(vinfo, rect)

    def _rect_doc(self, vinfo, rect):
        doc = {"format": mqt.FORMAT, "kind": "rect-proof",
               "version": vinfo["version"], "root": vinfo["root"],
               "count": vinfo["count"], "depth": self.depth, "space": self.space,
               "rect": list(rect), "version_status": vinfo["status"]}
        if not mqt.region_intersects((0, 0, self.space - 1, self.space - 1), rect):
            doc["points"] = []
            doc["proof"] = None
        else:
            proof, points = self.tree.rect_proof(vinfo["root"], vinfo["count"], rect)
            doc["points"] = points
            doc["proof"] = proof
        return doc

    def query_id(self, pid, version=None):
        self._require_init()
        pid = str(pid)
        p = self.store.get_point(pid)
        if p is None:
            raise AppError(f"unknown point id {pid!r}", 404)
        vinfo = self._resolve_version(version)
        if vinfo["status"] == "retired":
            raise RetiredVersionError(vinfo["version"])
        proof = self.tree.id_proof(vinfo["root"], p["x"], p["y"])
        member = pid in proof["leaf_ids"]
        return {"format": mqt.FORMAT, "kind": "id-proof",
                "version": vinfo["version"], "root": vinfo["root"],
                "count": vinfo["count"], "depth": self.depth, "space": self.space,
                "id": pid, "x": p["x"], "y": p["y"], "member": member, "proof": proof,
                "version_status": vinfo["status"]}

    def version_info(self, version=None):
        self._require_init()
        v = self._resolve_version(version)
        return {"format": mqt.FORMAT, "kind": "version", "version": v["version"],
                "root": v["root"], "count": v["count"], "status": v["status"],
                "depth": self.depth, "space": self.space}

    # ---- 一致性交叉核验：同一版上区间查询与点号查询不得互相矛盾 ----
    def cross_check(self, x0, y0, x1, y1, version=None, outside_samples=8):
        self._require_init()
        rect = mqt.norm_rect(x0, y0, x1, y1)
        vinfo = self._resolve_version(version)
        root = vinfo["root"]
        problems = []

        doc = self.query_rect(*rect, version=vinfo["version"])
        ok, msg = mqt.verify_rect_proof(self.depth, root, rect, doc["points"],
                                        doc["proof"], expected_count=vinfo["count"])
        if not ok:
            problems.append(f"rect proof invalid: {msg}")
        in_ids = {}
        for pid, x, y in doc["points"]:
            in_ids[pid] = (x, y)

        # 矩形返回的每个点：点号查询必须同样报告 member=True 且坐标一致
        for pid, (x, y) in in_ids.items():
            d = self.query_id(pid, version=vinfo["version"])
            ok2, msg2 = mqt.verify_id_proof(self.depth, root, pid, d["x"], d["y"],
                                            d["member"], d["proof"])
            if not ok2:
                problems.append(f"id proof invalid for {pid!r}: {msg2}")
            if not d["member"] or (d["x"], d["y"]) != (x, y):
                problems.append(f"contradiction for {pid!r}: rect says {(x, y)}, "
                                f"id query says member={d['member']} at {(d['x'], d['y'])}")

        # 矩形外的获准点：点号查询报告 member=True 且坐标在矩形外、且不在矩形结果中
        outside = [p for p in self.store.list_points("approved")
                   if not (rect[0] <= p["x"] <= rect[2] and rect[1] <= p["y"] <= rect[3])]
        for p in outside[:outside_samples]:
            d = self.query_id(p["id"], version=vinfo["version"])
            ok3, msg3 = mqt.verify_id_proof(self.depth, root, p["id"], d["x"], d["y"],
                                            d["member"], d["proof"])
            if not ok3:
                problems.append(f"id proof invalid for {p['id']!r}: {msg3}")
            if not d["member"] or p["id"] in in_ids:
                problems.append(f"contradiction for outside point {p['id']!r}")

        return {"version": vinfo["version"], "root": root, "rect": list(rect),
                "points_in_rect": len(in_ids), "outside_sampled": len(outside[:outside_samples]),
                "consistent": not problems, "problems": problems}

    # ---- 状态 ----
    def status(self):
        self._require_init()
        head_root, head_count = self.tree.head()
        latest = self.store.latest_version()
        latest_open = self.store.latest_open_version()
        return {"depth": self.depth, "space": self.space,
                "head_root": head_root, "head_count": head_count,
                "latest_version": latest["version"] if latest else None,
                "latest_open_version": latest_open["version"] if latest_open else None,
                "versions": self.store.list_versions(),
                "points": self.store.count_by_status(),
                "reclamation": self.store.gc_count_versions() and {
                    "queued": self.store.gc_count_versions("queued"),
                    "active": self.store.gc_count_versions("active"),
                    "done": self.store.gc_count_versions("done"),
                    "nodes_deleted": self.store.gc_total_deleted()}}

    # ---- 装载 65,536 规则网格 ----
    def load_grid(self):
        self._require_init()
        s = self.space
        pts = [(f"g{x}-{y}", x, y) for x in range(s) for y in range(s)]
        self.store.begin()
        root, count, nodes = self.tree.bulk_load(pts)
        self.store.put_nodes_many(list(nodes.items()))
        # head 保留根：初始引用计数直接置 1（每个落盘节点被 head 引用一次），有界。
        self.store.put_node_refs_many([(h, 1) for h in nodes])
        self.store.put_points_many([(pid, x, y, "approved") for pid, x, y in pts])
        self.tree.set_head(root, count)
        self.store.commit()
        return {"ok": True, "points": count, "nodes_written": len(nodes), "root": root}

    def _require_init(self):
        if self.depth is None:
            raise ValueError("database not initialized (run init first)")
