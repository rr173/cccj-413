"""app.py — 持久化存储（SQLite）与轨迹服务应用逻辑。

持久化设计：
  - nodes：内容寻址的不可变 Merkle 节点（hash -> json），永不修改/删除，
    因此历史版本的根永远可验证（写时复制，撤回只新增路径上的节点）。
  - points：点号 -> (x, y, status)，status ∈ submitted/approved/withdrawn。
  - versions：发布冻结的版本（version -> root, count）。
  - meta：head 指针（当前获准集合根）、depth、崩溃恢复日志 journal。

崩溃恢复：每次接受/撤回分两阶段提交——
  阶段1：写入新 Merkle 节点 + journal（同一事务）；
  阶段2：推进 head、更新点状态、清除 journal（同一事务）。
  进程在任意时刻死亡，重启后 recover() 依据 journal 前滚或回滚，状态始终一致。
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


class Store:
    """SQLite 持久记录存储；reads/writes 统计持久记录读写条数（用于限额核验）。"""

    def __init__(self, path):
        self.conn = sqlite3.connect(path, isolation_level=None, check_same_thread=False)
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.executescript(SCHEMA)
        self.reads = 0
        self.writes = 0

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
        self.conn.execute("INSERT INTO versions(version,root,count,created) VALUES(?,?,?,?)",
                          (v, root, count, time.time()))

    def get_version(self, v):
        self.reads += 1
        row = self.conn.execute(
            "SELECT version,root,count,created FROM versions WHERE version=?", (v,)).fetchone()
        return {"version": row[0], "root": row[1], "count": row[2], "created": row[3]} if row else None

    def latest_version(self):
        self.reads += 1
        row = self.conn.execute(
            "SELECT version,root,count,created FROM versions ORDER BY version DESC LIMIT 1").fetchone()
        return {"version": row[0], "root": row[1], "count": row[2], "created": row[3]} if row else None

    def list_versions(self):
        self.reads += 1
        rows = self.conn.execute(
            "SELECT version,root,count,created FROM versions ORDER BY version").fetchall()
        return [{"version": r[0], "root": r[1], "count": r[2], "created": r[3]} for r in rows]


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
        return self._update(root, self.depth, 0, 0, x, y, pid, add)

    def _update(self, h, level, rx, ry, x, y, pid, add):
        if level == 0:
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
                return self.EMPTY[0], 0
            nh = mqt.leaf_hash(ids)
            self.store.put_node(nh, {"t": "L", "ids": ids})
            return nh, len(ids)
        if h == self.EMPTY[level]:
            children = [[self.EMPTY[level - 1], 0] for _ in range(4)]
        else:
            children = [list(c) for c in self.store.get_node(h)["c"]]
        q = mqt.quad_of(level, rx, ry, x, y)
        crx, cry = mqt.quad_origin(level, rx, ry, q)
        nh, nn = self._update(children[q][0], level - 1, crx, cry, x, y, pid, add)
        children[q] = [nh, nn]
        total = sum(c[1] for c in children)
        if total == 0:
            return self.EMPTY[level], 0
        h2 = mqt.node_hash(level, children)
        self.store.put_node(h2, {"t": "N", "n": total, "c": children})
        return h2, total

    # ---- 批量构建（装载用，单事务） ----
    def bulk_load(self, points):
        """points: [(id,x,y),...] -> (root, count, nodes_dict)。自底向上一次构建。"""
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
            root, count = self.EMPTY[self.depth], 0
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
        # 阶段 1：写新 Merkle 节点 + journal（同一事务）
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
        if crash_after == "tx":
            os._exit(3)  # 模拟发布事务中途崩溃：回滚，版本不产生
        self.store.commit()
        return {"ok": True, "version": v, "root": root, "count": count}

    # ---- 查询 ----
    def _resolve_version(self, version):
        if version is None:
            v = self.store.latest_version()
            if v is None:
                raise ValueError("no published version yet")
            return v
        v = self.store.get_version(int(version))
        if v is None:
            raise ValueError(f"unknown version {version}")
        return v

    def query_rect(self, x0, y0, x1, y1, version=None):
        self._require_init()
        rect = mqt.norm_rect(x0, y0, x1, y1)
        vinfo = self._resolve_version(version)
        doc = {"format": mqt.FORMAT, "kind": "rect-proof",
               "version": vinfo["version"], "root": vinfo["root"],
               "count": vinfo["count"], "depth": self.depth, "space": self.space,
               "rect": list(rect)}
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
            raise ValueError(f"unknown point id {pid!r}")
        vinfo = self._resolve_version(version)
        proof = self.tree.id_proof(vinfo["root"], p["x"], p["y"])
        member = pid in proof["leaf_ids"]
        return {"format": mqt.FORMAT, "kind": "id-proof",
                "version": vinfo["version"], "root": vinfo["root"],
                "count": vinfo["count"], "depth": self.depth, "space": self.space,
                "id": pid, "x": p["x"], "y": p["y"], "member": member, "proof": proof}

    def version_info(self, version=None):
        self._require_init()
        v = self._resolve_version(version)
        return {"format": mqt.FORMAT, "kind": "version", "version": v["version"],
                "root": v["root"], "count": v["count"],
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
        return {"depth": self.depth, "space": self.space,
                "head_root": head_root, "head_count": head_count,
                "latest_version": latest["version"] if latest else None,
                "versions": self.store.list_versions(),
                "points": self.store.count_by_status()}

    # ---- 装载 65,536 规则网格 ----
    def load_grid(self):
        self._require_init()
        s = self.space
        pts = [(f"g{x}-{y}", x, y) for x in range(s) for y in range(s)]
        self.store.begin()
        root, count, nodes = self.tree.bulk_load(pts)
        self.store.put_nodes_many(list(nodes.items()))
        self.store.put_points_many([(pid, x, y, "approved") for pid, x, y in pts])
        self.tree.set_head(root, count)
        self.store.commit()
        return {"ok": True, "points": count, "nodes_written": len(nodes), "root": root}

    def _require_init(self):
        if self.depth is None:
            raise ValueError("database not initialized (run init first)")
