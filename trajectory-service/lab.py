"""lab.py — 实验单服务应用层：实验单、机时账本、窗口作业与领取凭据。

与现有轨迹服务共用同一个 SQLite 库（同一个 Store 连接），只新增本模块的表，
不改动 versions/nodes/points/meta，因此现有查询与证明接口完全保留。

核心对象
  小组 group        预配置机时额度 quota 的使用单位（字符串组名）。
  实验单 sheet      小组提交：指定一个已发布版本 version 与一组互不重复的
                    轴对齐闭矩形 rect（观察窗口）。调用方提供单号 sheet_id
                    做幂等识别。
  窗口作业 job      身份为 (version, rect)，可被多张实验单共用；每段成功
                    计算只向一个小组收一格机时，结果对所有等待单可复用。
  机时              used = 已结算格数（ledger）；reserved = 本组实验单仍在
                    等待结果的不同窗口数（reservations，同组多单重复等待只
                    预留一次）；available = quota - used - reserved。

机时规则
  - 提交时：每个窗口若结果尚未产出且本组尚未预留，则预留一格；余额不够
    覆盖全部新增预留时整单拒绝，不产生任何预留/占用。
  - 已完成窗口直接复用：不预留、不再收费。
  - 回报被接受时：仍在等待且最早提交的实验单所属小组付一格（ledger 记账 +
    释放该窗口的全部预留）；其余小组的预留同时释放。
  - 取消：释放本单仍等待窗口上本组独有的预留；已结算机时不退；已完成窗口
    的结果保留在单上，之后其他单算出的结果不会补进该单。
  - 最后一张等待单取消：该窗口的当前领取凭据立即失效，迟到回报不得入账、
    结果不可复用；之后重新有人提交同一窗口会生成新作业、可重新领取。

领取（lease）
  每个窗口作业至多一份当前有效的领取凭据 token，带过期时间；过期后可另领，
  旧 token 立即失效、不得回报。同凭据同结果重送（例如响应丢失后重试）
  返回原落账结果，不重复收费。

一致性
  所有写操作均在单个 BEGIN IMMEDIATE 事务内完成；取消/领取/回报并发时，
  SQLite 的写锁把这些事务串行化，任一可观察状态都对应某个完整的先后顺序，
  不会出现扣两次、扣给已取消单或结果已公布但机时未结算的中间状态。
  全部状态落盘，服务重启后实验单、机时与领取进度均可查询。
"""
from __future__ import annotations

import json
import secrets
import sqlite3
import time

import kinematics
import mqt
from app import RetiredVersionError, AppError

LAB_SCHEMA = """
CREATE TABLE IF NOT EXISTS lab_groups (
  gid          TEXT PRIMARY KEY,
  quota        INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS lab_ledger (
  id           INTEGER PRIMARY KEY AUTOINCREMENT,
  gid          TEXT NOT NULL,
  job_id       INTEGER NOT NULL,
  sheet_id     TEXT NOT NULL,
  amount       INTEGER NOT NULL DEFAULT 1,
  created      REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS lab_reservations (
  gid          TEXT NOT NULL,
  job_id       INTEGER NOT NULL,
  sheet_id     TEXT NOT NULL,
  created      REAL NOT NULL,
  PRIMARY KEY (gid, job_id)
);
CREATE TABLE IF NOT EXISTS lab_jobs (
  id           INTEGER PRIMARY KEY AUTOINCREMENT,
  seq          INTEGER NOT NULL UNIQUE,
  version      INTEGER NOT NULL,
  rect         TEXT NOT NULL,            -- 规范化矩形 json: [x0,y0,x1,y1]
  status       TEXT NOT NULL,            -- waiting | done | dead
  result       TEXT,                     -- status=done 时的结果 json
  token        TEXT,                     -- 当前有效领取凭据（无则 NULL）
  done_token   TEXT,                     -- 产出已接受结果的凭据（仅用于丢响应重放）
  lease_until  REAL,
  claim_count  INTEGER NOT NULL DEFAULT 0,
  created      REAL NOT NULL,
  updated      REAL NOT NULL,
  UNIQUE (version, rect)
);
CREATE TABLE IF NOT EXISTS lab_sheets (
  id           INTEGER PRIMARY KEY AUTOINCREMENT,
  sheet_id     TEXT NOT NULL,            -- 调用方提供的单号
  gid          TEXT NOT NULL,
  version      INTEGER NOT NULL,
  status       TEXT NOT NULL,            -- waiting | done | cancelled
  created      REAL NOT NULL,
  UNIQUE (gid, sheet_id)
);
CREATE TABLE IF NOT EXISTS lab_sheet_windows (
  sheet_pk     INTEGER NOT NULL,
  job_id       INTEGER NOT NULL,
  rect         TEXT NOT NULL,
  status       TEXT NOT NULL,            -- waiting | done | cancelled
  result       TEXT,                     -- 完成时复制的结果快照（取消后不补写）
  PRIMARY KEY (sheet_pk, job_id)
);
CREATE INDEX IF NOT EXISTS idx_lab_sw_job ON lab_sheet_windows(job_id);
CREATE INDEX IF NOT EXISTS idx_lab_res_job ON lab_reservations(job_id);
"""


class LabError(ValueError):
    """实验单服务的业务错误（HTTP 层映射为 4xx）。"""

    def __init__(self, message, code=400):
        super().__init__(message)
        self.code = code


class Lab:
    """实验单服务；与轨迹 App 共享同一个 Store（同一 SQLite 文件）。"""

    def __init__(self, store, lease_seconds=30.0):
        self.store = store
        self.lease_seconds = float(lease_seconds)
        store.conn.execute("PRAGMA busy_timeout=5000")
        # 清掉同一连接上可能残留的事务（例如上个 Lab 实例异常退出）
        if store.conn.in_transaction:
            store.conn.execute("ROLLBACK")
        # executescript 会先隐式提交任何挂起事务，再执行建表脚本；
        # 结束后再防御性地提交一次，保证连接回到 autocommit。
        store.conn.executescript(LAB_SCHEMA)
        try:
            store.conn.execute("COMMIT")
        except sqlite3.OperationalError:
            pass

    def _rollback(self):
        if self.store.conn.in_transaction:
            self.store.conn.execute("ROLLBACK")

    # ---------- 基础工具 ----------

    def _now(self):
        return time.time()

    def _next_seq(self, key):
        row = self.store.conn.execute(
            "SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        n = 1 if row is None else int(row[0]) + 1
        self.store.conn.execute(
            "INSERT OR REPLACE INTO meta(key,value) VALUES(?,?)", (key, str(n)))
        return n

    def _normalize_rects(self, rects):
        if not isinstance(rects, list) or not rects:
            raise LabError("at least one rectangle is required")
        out = []
        seen = set()
        for r in rects:
            if not (isinstance(r, list) and len(r) == 4):
                raise LabError(f"invalid rectangle {r!r}: need [x0,y0,x1,y1]")
            # 轴对齐闭矩形：端点自动归一化（min/max），再交给 mqt 做类型校验
            rect = mqt.norm_rect(min(r[0], r[2]), min(r[1], r[3]),
                                 max(r[0], r[2]), max(r[1], r[3]))
            key = json.dumps(list(rect), separators=(",", ":"))
            if key in seen:
                raise LabError(f"duplicate rectangle within sheet: {list(rect)}")
            seen.add(key)
            out.append((rect, key))
        return out

    def _job_root_ref(self, conn, job_id, version, delta):
        """等待作业对其版本根的保留引用增减（inc=进入 waiting，dec=离开 waiting）。

        每个 waiting 作业独立持有一条根引用；作业离开 waiting（dead/done）时释放。
        只入队一条有界根事件，整棵树（含与其他版本共享的节点）的引用计数由回收
        批次分批展开，保证退役回收不会删掉已接实验单仍需读取的任何节点。
        来源名 job<id> 稳定，inc/dec 成对出现。
        """
        root = conn.execute("SELECT root FROM versions WHERE version=?",
                            (version,)).fetchone()[0]
        depth = int(self.store.get_meta("depth"))
        if root == mqt.empty_hashes(depth)[depth]:
            return
        kind = "inc" if delta > 0 else "dec"
        # 每个作业的进入/离开 waiting 各开一次走查；走查完成前该版本不会被判定可回收。
        self.store.gc_walk_open(kind, f"job{job_id}", root, depth, version=int(version))

    # ---------- 小组与机时额度 ----------

    def configure_group(self, gid, quota):
        gid = str(gid)
        quota = int(quota)
        if not gid:
            raise LabError("empty group id")
        if quota < 0:
            raise LabError("quota must be non-negative")
        self.store.begin()
        self.store.conn.execute(
            "INSERT INTO lab_groups(gid,quota) VALUES(?,?) "
            "ON CONFLICT(gid) DO UPDATE SET quota=excluded.quota", (gid, quota))
        self.store.commit()
        return self.get_quota(gid)

    def _require_group(self, conn, gid):
        row = conn.execute("SELECT quota FROM lab_groups WHERE gid=?", (gid,)).fetchone()
        if row is None:
            raise LabError(f"unknown group {gid!r}; configure quota first", 404)
        return int(row[0])

    def _usage(self, conn, gid):
        used = conn.execute(
            "SELECT COALESCE(SUM(amount),0) FROM lab_ledger WHERE gid=?", (gid,)).fetchone()[0]
        reserved = conn.execute(
            "SELECT COUNT(*) FROM lab_reservations WHERE gid=?", (gid,)).fetchone()[0]
        return int(used), int(reserved)

    def get_quota(self, gid):
        gid = str(gid)
        quota = self._require_group(self.store.conn, gid)
        used, reserved = self._usage(self.store.conn, gid)
        return {"group": gid, "quota": quota, "used": used,
                "reserved": reserved, "available": quota - used - reserved}

    def list_quotas(self):
        rows = self.store.conn.execute("SELECT gid FROM lab_groups ORDER BY gid").fetchall()
        return [self.get_quota(r[0]) for r in rows]

    # ---------- 实验单提交（幂等） ----------

    def submit_sheet(self, gid, sheet_id, version, rects):
        gid, sheet_id = str(gid), str(sheet_id)
        if not sheet_id:
            raise LabError("empty sheet id")
        version = int(version)
        norm = self._normalize_rects(rects)
        now = self._now()

        self.store.begin()
        conn = self.store.conn
        quota = self._require_group(conn, gid)
        vrow = conn.execute(
            "SELECT root,status FROM versions WHERE version=?", (version,)).fetchone()
        if vrow is None:
            raise LabError(f"unknown published version {version}", 404)

        # 幂等：同组同单号 -> 内容必须完全一致（同版本、同一组窗口），否则拒绝。
        # 已接实验单的原样重送即使发生在版本退役之后，也仍返回原单（不产生新作业）。
        existing = conn.execute(
            "SELECT id,version FROM lab_sheets WHERE gid=? AND sheet_id=?",
            (gid, sheet_id)).fetchone()
        if existing is not None:
            if existing[1] != version:
                raise LabError(
                    f"sheet {sheet_id!r} already exists for group {gid!r} with a different version",
                    409)
            old_rects = conn.execute(
                "SELECT rect FROM lab_sheet_windows WHERE sheet_pk=? ORDER BY rowid",
                (existing[0],)).fetchall()
            if [r[0] for r in old_rects] != [key for _, key in norm]:
                raise LabError(
                    f"sheet {sheet_id!r} already exists for group {gid!r} with different windows",
                    409)
            self.store.commit()
            view = self.get_sheet(gid, sheet_id)
            view["resubmitted"] = True
            return view

        if vrow[1] == "retired":
            # 受理退役后的版本拒绝“新”实验单；退役与提交在写事务上串行化，先成功者为准。
            raise RetiredVersionError(version)

        used, reserved = self._usage(conn, gid)
        # 估算新增预留：作业不存在或未完成、且本组尚未预留的窗口
        extra = 0
        planned = []
        for rect, key in norm:
            job = conn.execute(
                "SELECT id,status FROM lab_jobs WHERE version=? AND rect=?",
                (version, key)).fetchone()
            if job is None or job[1] != "done":
                job_id = job[0] if job is not None else None
                if job_id is None or conn.execute(
                        "SELECT 1 FROM lab_reservations WHERE gid=? AND job_id=?",
                        (gid, job_id)).fetchone() is None:
                    extra += 1
            planned.append((rect, key, job))
        if used + reserved + extra > quota:
            self._rollback()
            raise LabError(
                f"insufficient machine-time quota for group {gid!r}: "
                f"need {extra} new reservation(s), available={quota - used - reserved}",
            402)

        sheet_pk = conn.execute(
            "INSERT INTO lab_sheets(sheet_id,gid,version,status,created) "
            "VALUES(?,?,?,'waiting',?)", (sheet_id, gid, version, now)).lastrowid
        for rect, key, job in planned:
            if job is None:
                job_id = conn.execute(
                    "INSERT INTO lab_jobs(seq,version,rect,status,created,updated) "
                    "VALUES(?,?,?,'waiting',?,?)",
                    (self._next_seq("lab_job_seq"), version, key, now, now)).lastrowid
                # 新等待作业锁定该发布版：成为一条保留根，整棵树引用 +1，
                # 保证退役回收不会删掉已接实验单仍需读取的节点。
                self._job_root_ref(conn, job_id, version, +1)
            else:
                job_id = job[0]
                if job[1] == "dead":  # 最后等待单曾取消，重新提交 -> 重新领取
                    conn.execute(
                        "UPDATE lab_jobs SET status='waiting',token=NULL,lease_until=NULL,"
                        "updated=? WHERE id=? AND status='dead'", (now, job_id))
                    self._job_root_ref(conn, job_id, version, +1)
            win_status = "done" if (job is not None and job[1] == "done") else "waiting"
            result = None
            if win_status == "done":
                result = conn.execute(
                    "SELECT result FROM lab_jobs WHERE id=?", (job_id,)).fetchone()[0]
            conn.execute(
                "INSERT INTO lab_sheet_windows(sheet_pk,job_id,rect,status,result) "
                "VALUES(?,?,?,?,?)", (sheet_pk, job_id, key, win_status, result))
            if win_status == "waiting" and conn.execute(
                    "SELECT 1 FROM lab_reservations WHERE gid=? AND job_id=?",
                    (gid, job_id)).fetchone() is None:
                # 同组多张单重复等待同一窗口：只预留一次
                conn.execute(
                    "INSERT INTO lab_reservations(gid,job_id,sheet_id,created) "
                    "VALUES(?,?,?,?)", (gid, job_id, sheet_id, now))
        if not conn.execute(
                "SELECT 1 FROM lab_sheet_windows WHERE sheet_pk=? AND status='waiting'",
                (sheet_pk,)).fetchone():
            conn.execute("UPDATE lab_sheets SET status='done' WHERE id=?", (sheet_pk,))
        self.store.commit()
        return self.get_sheet(gid, sheet_id)

    # ---------- 取消 ----------

    def cancel_sheet(self, gid, sheet_id):
        gid, sheet_id = str(gid), str(sheet_id)
        self.store.begin()
        conn = self.store.conn
        sheet = conn.execute(
            "SELECT id,status FROM lab_sheets WHERE gid=? AND sheet_id=?",
            (gid, sheet_id)).fetchone()
        if sheet is None:
            raise LabError(f"unknown sheet {sheet_id!r} for group {gid!r}", 404)
        sheet_pk, status = sheet
        if status != "waiting":
            raise LabError(f"sheet {sheet_id!r} is not waiting (status={status})", 409)
        now = self._now()
        # 本单仍在等待的窗口
        rows = conn.execute(
            "SELECT job_id FROM lab_sheet_windows WHERE sheet_pk=? AND status='waiting'",
            (sheet_pk,)).fetchall()
        for (job_id,) in rows:
            conn.execute(
                "UPDATE lab_sheet_windows SET status='cancelled' "
                "WHERE sheet_pk=? AND job_id=? AND status='waiting'",
                (sheet_pk, job_id))
            # 仅当没有本小组其他单仍在等待该窗口时，才释放本组预留
            if conn.execute(
                    "SELECT 1 FROM lab_sheet_windows w JOIN lab_sheets s ON s.id=w.sheet_pk "
                    "WHERE w.job_id=? AND s.gid=? AND w.status='waiting' LIMIT 1",
                    (job_id, gid)).fetchone() is None:
                conn.execute("DELETE FROM lab_reservations WHERE gid=? AND job_id=?",
                             (gid, job_id))
            # 最后一张等待单取消：凭据立即失效，作业作废，迟到结果不得入账
            if conn.execute(
                    "SELECT 1 FROM lab_sheet_windows WHERE job_id=? AND status='waiting' "
                    "LIMIT 1", (job_id,)).fetchone() is None:
                row = conn.execute(
                    "SELECT version FROM lab_jobs WHERE id=? AND status!='done'",
                    (job_id,)).fetchone()
                conn.execute(
                    "UPDATE lab_jobs SET status='dead',token=NULL,lease_until=NULL,updated=? "
                    "WHERE id=? AND status!='done'", (now, job_id))
                if row is not None:
                    # 最后一份等待需求消失：无须再为历史实验单保留该版轨迹节点
                    self._job_root_ref(conn, job_id, int(row[0]), -1)
        conn.execute("UPDATE lab_sheets SET status='cancelled' WHERE id=?", (sheet_pk,))
        self.store.commit()
        return self.get_sheet(gid, sheet_id)

    # ---------- 领取有期限的工作 ----------

    def claim_job(self, worker_id=None):
        """领取一个可做的窗口作业；当前没有则返回 None。

        选取顺序：最早创建（seq）的 waiting 作业；当前凭据缺失或已过期才可领取，
        领取后旧凭据立即失效，同一窗口始终只有一份有效凭据。
        """
        now = self._now()
        self.store.begin()
        conn = self.store.conn
        row = conn.execute(
            "SELECT id FROM lab_jobs WHERE status='waiting' AND "
            "(token IS NULL OR lease_until IS NULL OR lease_until<?) "
            "ORDER BY seq LIMIT 1", (now,)).fetchone()
        if row is None:
            self._rollback()
            return None
        job_id = row[0]
        token = secrets.token_hex(16)
        lease_until = now + self.lease_seconds
        conn.execute(
            "UPDATE lab_jobs SET token=?,lease_until=?,claim_count=claim_count+1,updated=? "
            "WHERE id=?", (token, lease_until, now, job_id))
        j = self._load_job(conn, job_id)
        self.store.commit()
        j["lease_seconds"] = self.lease_seconds
        j["worker_id"] = worker_id
        return j

    # ---------- 回报结果 ----------

    def report_result(self, token, result):
        """工作进程回报。返回 accepted，或丢响应重放时的原落账结果（不重复收费）。"""
        token = str(token)
        payload = self._validate_result(result)
        now = self._now()

        self.store.begin()
        conn = self.store.conn
        job = conn.execute(
            "SELECT id,version,rect,status,token,done_token,lease_until,result,updated "
            "FROM lab_jobs WHERE token=? OR done_token=?", (token, token)).fetchone()
        if job is None:
            # 从未签发过的凭据：拒绝
            self._rollback()
            raise LabError("invalid claim token", 403)
        job_id, version, rect_key, status, cur_token, done_token, lease_until, \
            old_result, _upd = job
        if status == "done" and token == done_token:
            # 已接受回报因响应丢失而用原凭据、原结果重送：回原落账结果，不再收费
            self._rollback()
            if old_result != json.dumps(payload, separators=(",", ":"), sort_keys=True):
                raise LabError("same token reused with a different result", 409)
            return {"status": "duplicate", "job_id": job_id, "version": version,
                    "rect": json.loads(rect_key), "result": json.loads(old_result),
                    "note": "original accepted result returned; not charged again"}
        if token != cur_token or status != "waiting":
            # 旧凭据（已过期被另领/作业已作废）不得回报
            self._rollback()
            raise LabError("stale or superseded claim token", 403)
        if lease_until is not None and now > float(lease_until):
            # 凭据已过期：不得回报（即使服务端尚未把它另领出去）
            self._rollback()
            raise LabError("claim token has expired", 403)

        # 仍在等待且最早提交的实验单所属小组付一格
        payer = conn.execute(
            "SELECT s.gid, s.sheet_id FROM lab_sheet_windows w "
            "JOIN lab_sheets s ON s.id=w.sheet_pk "
            "WHERE w.job_id=? AND w.status='waiting' "
            "ORDER BY s.created, s.id LIMIT 1", (job_id,)).fetchone()
        if payer is None:
            # 凭据尚有效但已无等待单（防御性路径）：作废，拒绝入账
            conn.execute(
                "UPDATE lab_jobs SET status='dead',token=NULL,lease_until=NULL,updated=? "
                "WHERE id=?", (now, job_id))
            self._job_root_ref(conn, job_id, version, -1)
            self.store.commit()
            raise LabError("no sheet is waiting for this job; result rejected", 409)
        gid, sheet_id = payer
        quota = self._require_group(conn, gid)
        used, reserved = self._usage(conn, gid)
        # 该小组为这个窗口持有一格预留；预留建立时已校验过额度，
        # 因此只要 used+reserved 不超过额度就一定能结算（即使额度后来被下调，
        # 已持有的预留仍然有效）。
        if used + reserved > quota:
            self._rollback()
            raise LabError(
                f"group {gid!r} quota was reduced below its commitments "
                f"(used={used}, reserved={reserved}, quota={quota}); restore quota first",
                402)
        result_json = json.dumps(payload, separators=(",", ":"), sort_keys=True)
        conn.execute("INSERT INTO lab_ledger(gid,job_id,sheet_id,amount,created) "
                     "VALUES(?,?,?,1,?)", (gid, job_id, sheet_id, now))
        conn.execute("DELETE FROM lab_reservations WHERE job_id=?", (job_id,))
        conn.execute(
            "UPDATE lab_jobs SET status='done',result=?,token=NULL,done_token=?,"
            "lease_until=NULL,updated=? WHERE id=?",
            (result_json, token, now, job_id))
        # 作业完成：历史结果已落盘，不再需要读取该版轨迹节点，释放保留根引用
        self._job_root_ref(conn, job_id, version, -1)
        # 所有仍在等待的窗口落同一结果；已取消的窗口不补写
        conn.execute(
            "UPDATE lab_sheet_windows SET status='done',result=? "
            "WHERE job_id=? AND status='waiting'", (result_json, job_id))
        # 全部窗口出结果的实验单置 done
        conn.execute(
            "UPDATE lab_sheets SET status='done' WHERE status='waiting' AND NOT EXISTS "
            "(SELECT 1 FROM lab_sheet_windows w WHERE w.sheet_pk=lab_sheets.id "
            "AND w.status='waiting')")
        self.store.commit()
        return {"status": "accepted", "job_id": job_id, "version": version,
                "rect": json.loads(rect_key), "result": payload,
                "charged_group": gid, "charged_sheet": sheet_id}

    @staticmethod
    def _validate_result(result):
        if not isinstance(result, dict):
            raise LabError("result must be an object")
        n = result.get("n_points")
        if not isinstance(n, int) or n < 0:
            raise LabError("result.n_points must be a non-negative integer")
        if n < 2:
            if result.get("msd") is not None or result.get("pair") is not None:
                raise LabError("empty result must have msd=null and pair=null")
            return {"msd": None, "pair": None, "n_points": n}
        msd = result.get("msd")
        pair = result.get("pair")
        if not isinstance(msd, int) or msd < 0:
            raise LabError("result.msd must be a non-negative integer")
        if not (isinstance(pair, list) and len(pair) == 2
                and all(isinstance(x, str) for x in pair)):
            raise LabError("result.pair must be [id_a, id_b] of strings")
        if pair[0] > pair[1]:
            raise LabError("result.pair must be sorted lexicographically")
        if pair[0] == pair[1]:
            raise LabError("result.pair must be two distinct point ids")
        return {"msd": msd, "pair": [pair[0], pair[1]], "n_points": n}

    # ---------- 查询 ----------

    def _load_job(self, conn, job_id):
        row = conn.execute(
            "SELECT id,seq,version,rect,status,result,token,lease_until,claim_count,"
            "created,updated FROM lab_jobs WHERE id=?", (job_id,)).fetchone()
        (jid, seq, version, rect, status, result, token, lease_until,
         claim_count, created, updated) = row
        return {"job_id": jid, "seq": seq, "version": version, "rect": json.loads(rect),
                "status": status,
                "result": json.loads(result) if result is not None else None,
                "token": token, "lease_until": lease_until, "claim_count": claim_count,
                "created": created, "updated": updated}

    def list_jobs(self):
        rows = self.store.conn.execute("SELECT id FROM lab_jobs ORDER BY seq").fetchall()
        return [self._load_job(self.store.conn, r[0]) for r in rows]

    def get_sheet(self, gid, sheet_id):
        gid, sheet_id = str(gid), str(sheet_id)
        conn = self.store.conn
        sheet = conn.execute(
            "SELECT id,version,status,created FROM lab_sheets WHERE gid=? AND sheet_id=?",
            (gid, sheet_id)).fetchone()
        if sheet is None:
            raise LabError(f"unknown sheet {sheet_id!r} for group {gid!r}", 404)
        sheet_pk, version, status, created = sheet
        wins = []
        for rect, st, res in conn.execute(
                "SELECT rect,status,result FROM lab_sheet_windows "
                "WHERE sheet_pk=? ORDER BY rowid", (sheet_pk,)).fetchall():
            wins.append({"rect": json.loads(rect), "status": st,
                         "result": json.loads(res) if res is not None else None})
        completed = [w for w in wins if w["status"] == "done"]
        return {"group": gid, "sheet_id": sheet_id, "version": version,
                "status": status, "created": created, "windows": wins,
                "completed_windows": completed,
                "completed_count": len(completed), "window_count": len(wins)}

    def list_sheets(self, gid=None):
        conn = self.store.conn
        if gid is not None:
            rows = conn.execute(
                "SELECT gid,sheet_id FROM lab_sheets WHERE gid=? ORDER BY id",
                (str(gid),)).fetchall()
        else:
            rows = conn.execute("SELECT gid,sheet_id FROM lab_sheets ORDER BY id").fetchall()
        return [self.get_sheet(g, sid) for g, sid in rows]

    # ---------- 凭据授权的工作点读取 ----------

    def points_for_claim(self, token):
        """工作进程只能凭当前有效领取凭据读取对应版本、对应窗口的点。

        校验通过后即使该版本已退役，仍可读取（已接实验单必须能做完）；过期、
        换领（旧凭据）、最后等待单取消（dead）与已结算（done）的凭据一律拒绝。
        返回 (作业视图, 矩形证明文档)。
        """
        token = str(token)
        now = self._now()
        self.store.begin()
        conn = self.store.conn
        row = conn.execute(
            "SELECT id,seq,version,rect,status,result,token,lease_until,claim_count,"
            "created,updated FROM lab_jobs WHERE token=?", (token,)).fetchone()
        if row is None:
            self._rollback()
            raise LabError("invalid or superseded claim token", 403)
        (jid, seq, version, rect_key, status, result, cur_token, lease_until,
         claim_count, created, updated) = row
        if status != "waiting" or token != cur_token:
            self._rollback()
            raise LabError("claim token is no longer valid for reading points", 403)
        if lease_until is not None and now > float(lease_until):
            self._rollback()
            raise LabError("claim token has expired", 403)
        v = self.store.get_version(version)  # 退役版本也允许：凭据本身即授权
        rect = json.loads(rect_key)
        from app import Tree
        tree = Tree(self.store, int(self.store.get_meta("depth")))
        doc = App_rect_doc(self.store, tree, v, rect)
        job = {"job_id": jid, "seq": seq, "version": version, "rect": rect,
               "status": status, "result": json.loads(result) if result is not None else None,
               "token": cur_token, "lease_until": lease_until, "claim_count": claim_count,
               "created": created, "updated": updated}
        self.store.commit()
        return job, doc

    # ---------- 供工作进程离线复算：读指定发布版（即使期间又发了新版） ----------

    def points_for_job(self, version, rect):
        """读取指定发布版矩形内的全部获准点（含边界、含同坐标不同编号点）。

        仅供本地离线工作进程在已领取作业后内部调用；HTTP 通道必须走
        points_for_claim 的凭据校验。
        """
        version = int(version)
        rect = mqt.norm_rect(*rect)
        v = self.store.get_version(version)
        if v is None:
            raise LabError(f"unknown published version {version}", 404)
        # 深度信息来自 meta；版本不可变，根值始终可被旧树解析
        depth = int(self.store.get_meta("depth"))
        from app import Tree  # 避免与 app 模块的循环导入
        tree = Tree(self.store, depth)
        _proof, points = tree.rect_proof(v["root"], v["count"], rect)
        return points  # [[id, x, y], ...]

    def compute_job(self, version, rect):
        """工作进程侧计算：严格按提交时指定的发布版取点。"""
        points = self.points_for_job(version, rect)
        res = kinematics.max_squared_displacement(points)
        return res if res is not None else {"msd": None, "pair": None,
                                            "n_points": len(points)}


def App_rect_doc(store, tree, vinfo, rect):
    """与 App._rect_doc 相同的证明文档构造（避免循环导入，复用同一份约定）。"""
    depth = int(store.get_meta("depth"))
    space = 1 << depth
    doc = {"format": mqt.FORMAT, "kind": "rect-proof",
           "version": vinfo["version"], "root": vinfo["root"],
           "count": vinfo["count"], "depth": depth, "space": space,
           "rect": list(rect), "version_status": vinfo["status"]}
    if not mqt.region_intersects((0, 0, space - 1, space - 1), rect):
        doc["points"] = []
        doc["proof"] = None
    else:
        proof, points = tree.rect_proof(vinfo["root"], vinfo["count"], rect)
        doc["points"] = points
        doc["proof"] = proof
    return doc
