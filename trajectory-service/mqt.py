"""mqt.py — Merkle Quad Tree：获准轨迹点集合的可认证数据结构（纯函数核心，无 I/O）。

结构：
  - 空间为 [0, 2**depth) × [0, 2**depth) 的整数格点。
  - 0 层 = 单元格（叶子），depth 层 = 根。
  - 叶子保存同一坐标下所有获准点的有序 id 列表（同坐标多点共存）。
  - 内部节点保存 4 个象限孩子的 (hash, count)，计数绑定进哈希。
  - 空子树哈希为预计算常量，不落盘、不占记录。

证明类型（矩形范围证明）：
  - pruned：与矩形不相交的子树，只携带 (hash, count) —— 不泄露界外点的坐标与编号。
  - full：   完全落入矩形的子树，其全部点按遍历顺序进入 points 列表。
  - node：   与矩形边界相交的内部节点，递归展开 4 个孩子。
  验证者从根递归走查，整个空间被完整剖分：任何实际命中点若被遗漏，
  要么叶子哈希对不上（根哈希失配），要么子树被错误标记为 pruned（区域相交检查拒绝）。

点号（id）证明：从根到目标单元格的路径，每层给出 3 个兄弟槽位 (hash, count)，
  末层给出叶子完整 id 列表，可证明成员/非成员。
"""
from __future__ import annotations

import hashlib

FORMAT = "mqt1"


class ProofError(Exception):
    """证明结构不合法。"""


# ---------- 哈希 ----------

def _u32(i: int) -> bytes:
    return i.to_bytes(4, "big")


def _s(s: str) -> bytes:
    b = s.encode("utf-8")
    return _u32(len(b)) + b


def _h(*parts: bytes) -> str:
    m = hashlib.sha256()
    for p in parts:
        m.update(p)
    return m.hexdigest()


def leaf_hash(ids) -> str:
    ids = sorted(str(i) for i in ids)
    return _h(b"MQT1/L", _u32(len(ids)), *(_s(i) for i in ids))


def node_hash(level: int, children) -> str:
    """children: 4 个 (hash_hex, count)。计数与层级均绑定进哈希。"""
    parts = [b"MQT1/N", _u32(level)]
    for ch in children:
        h, n = ch[0], ch[1]
        parts.append(_u32(int(n)))
        parts.append(bytes.fromhex(h))
    return _h(*parts)


_empty_cache: dict = {}


def empty_hashes(depth: int) -> list:
    """empty_hashes(depth)[level] = 该层空子树哈希常量。"""
    if depth not in _empty_cache:
        vals = [leaf_hash([])]
        for lv in range(1, depth + 1):
            vals.append(node_hash(lv, [(vals[lv - 1], 0)] * 4))
        _empty_cache[depth] = vals
    return _empty_cache[depth]


# ---------- 几何（闭矩形，边界计入） ----------

def norm_rect(x0, y0, x1, y1):
    x0, y0, x1, y1 = int(x0), int(y0), int(x1), int(y1)
    if x0 > x1 or y0 > y1:
        raise ProofError("invalid rectangle: need x0<=x1 and y0<=y1")
    return (x0, y0, x1, y1)


def region_intersects(region, rect) -> bool:
    rx0, ry0, rx1, ry1 = region
    x0, y0, x1, y1 = rect
    return rx0 <= x1 and x0 <= rx1 and ry0 <= y1 and y0 <= ry1


def region_inside(rect, region) -> bool:
    rx0, ry0, rx1, ry1 = region
    x0, y0, x1, y1 = rect
    return x0 <= rx0 and rx1 <= x1 and y0 <= ry0 and ry1 <= y1


def quad_of(level: int, rx: int, ry: int, x: int, y: int) -> int:
    half = 1 << (level - 1)
    return (1 if x >= rx + half else 0) | ((1 if y >= ry + half else 0) << 1)


def quad_origin(level: int, rx: int, ry: int, q: int):
    half = 1 << (level - 1)
    return rx + (q & 1) * half, ry + ((q >> 1) & 1) * half


# ---------- 证明项计数 ----------

def count_proof_items(item) -> int:
    t = item.get("t") if isinstance(item, dict) else None
    if t in ("pruned", "full"):
        return 1
    if t == "node":
        return 1 + sum(count_proof_items(c) for c in item["c"])
    raise ProofError(f"unknown proof item type: {t!r}")


# ---------- 离线验证 ----------

def _check_point(p):
    if not (isinstance(p, (list, tuple)) and len(p) == 3):
        raise ProofError("point entry must be [id, x, y]")
    pid, x, y = p
    if not isinstance(pid, str) or not isinstance(x, int) or not isinstance(y, int):
        raise ProofError("point entry has wrong types")
    return pid, x, y


def build_subtree_hash(level: int, rx: int, ry: int, pts, EMPTY) -> str:
    """从明文点集确定性重建子树哈希（验证 full 项时使用）。"""
    if level == 0:
        ids = []
        for p in pts:
            pid, x, y = _check_point(p)
            if x != rx or y != ry:
                raise ProofError("point coordinate outside its leaf cell")
            ids.append(pid)
        if len(set(ids)) != len(ids):
            raise ProofError("duplicate point id inside leaf")
        return leaf_hash(ids)
    size = 1 << level
    buckets = [[], [], [], []]
    for p in pts:
        pid, x, y = _check_point(p)
        if not (rx <= x < rx + size and ry <= y < ry + size):
            raise ProofError("point coordinate outside its subtree region")
        buckets[quad_of(level, rx, ry, x, y)].append(p)
    children = []
    for q in range(4):
        crx, cry = quad_origin(level, rx, ry, q)
        if buckets[q]:
            children.append((build_subtree_hash(level - 1, crx, cry, buckets[q], EMPTY),
                             len(buckets[q])))
        else:
            children.append((EMPTY[level - 1], 0))
    return node_hash(level, children)


def verify_rect_proof(depth, root, rect, points, proof, expected_count=None):
    """验证矩形范围证明。返回 (ok, message)。

    depth/root/expected_count 来自发布版本（可信通道）；rect 是学生自选的闭矩形。
    """
    try:
        rect = norm_rect(*rect)
    except ProofError as e:
        return False, str(e)
    space = 1 << depth
    if not region_intersects((0, 0, space - 1, space - 1), rect):
        if proof in (None, {}, []) and (points in (None, [])):
            return True, "ok: rectangle outside space, empty proof"
        return False, "rectangle is outside space but proof/points are not empty"
    if proof is None:
        return False, "missing proof for rectangle intersecting space"
    EMPTY = empty_hashes(depth)
    pts = list(points)
    pos = [0]

    def take(k):
        if pos[0] + k > len(pts):
            raise ProofError("proof consumes more points than provided")
        chunk = pts[pos[0]:pos[0] + k]
        pos[0] += k
        return chunk

    def walk(item, level, rx, ry):
        size = 1 << level
        region = (rx, ry, rx + size - 1, ry + size - 1)
        t = item.get("t") if isinstance(item, dict) else None
        if t == "pruned":
            if region_intersects(region, rect):
                raise ProofError("pruned subtree region intersects the rectangle")
            return item["h"], int(item["n"])
        if t == "full":
            if not region_inside(rect, region):
                raise ProofError("'full' subtree region is not inside the rectangle")
            k = int(item["n"])
            chunk = take(k)
            return build_subtree_hash(level, rx, ry, chunk, EMPTY), k
        if t == "node":
            if level == 0:
                raise ProofError("internal node at leaf level")
            if not region_intersects(region, rect):
                raise ProofError("expanded node region is disjoint from the rectangle")
            children = []
            for q in range(4):
                crx, cry = quad_origin(level, rx, ry, q)
                children.append(walk(item["c"][q], level - 1, crx, cry))
            return node_hash(level, children), sum(c[1] for c in children)
        raise ProofError(f"unknown proof item type: {t!r}")

    try:
        h, n = walk(proof, depth, 0, 0)
        if pos[0] != len(pts):
            raise ProofError("point list has unconsumed entries")
        for p in pts:
            _, x, y = _check_point(p)
            if not (rect[0] <= x <= rect[2] and rect[1] <= y <= rect[3]):
                raise ProofError("returned point lies outside the rectangle")
    except ProofError as e:
        return False, str(e)
    if h != root:
        return False, "root hash mismatch"
    if expected_count is not None and n != expected_count:
        return False, f"approved-count mismatch: proof={n} published={expected_count}"
    return True, "ok"


def verify_id_proof(depth, root, pid, x, y, member, proof):
    """验证点号（id）查询证明（成员或非成员）。返回 (ok, message)。"""
    EMPTY = empty_hashes(depth)
    space = 1 << depth
    if not (0 <= x < space and 0 <= y < space):
        return False, "coordinate outside space"
    leaf_ids = proof.get("leaf_ids") if isinstance(proof, dict) else None
    slots = proof.get("slots") if isinstance(proof, dict) else None
    if not isinstance(leaf_ids, list) or not isinstance(slots, list) or len(slots) != depth:
        return False, "malformed id proof"
    if (pid in leaf_ids) != bool(member):
        return False, "membership claim inconsistent with revealed leaf"
    h = leaf_hash(leaf_ids) if leaf_ids else EMPTY[0]
    n = len(leaf_ids)
    rx = ry = 0
    qs = []
    for lvl in range(depth, 0, -1):
        q = quad_of(lvl, rx, ry, x, y)
        qs.append(q)
        rx, ry = quad_origin(lvl, rx, ry, q)
    for i in range(depth - 1, -1, -1):
        lvl = depth - i  # slots[0] 是根（第 depth 层）的孩子，slots[depth-1] 是第 1 层的孩子
        s = slots[i]
        if not isinstance(s, list) or len(s) != 4:
            return False, "malformed slots"
        if s[qs[i]] is not None:
            return False, "path slot must be null"
        s = [list(c) if c is not None else None for c in s]
        s[qs[i]] = [h, n]
        h = node_hash(lvl, s)
        n = sum(c[1] for c in s)
    if h != root:
        return False, "root hash mismatch"
    return True, "ok"
