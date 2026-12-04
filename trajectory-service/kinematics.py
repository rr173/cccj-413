"""kinematics.py — 运动学计算纯函数核心（无 I/O，便于审计与离线复算）。

窗口观察量：轴对齐闭矩形内任意两点间的**最大平方位移**。

规则（与实验单服务约定一致）：
  - 点按原编号（字符串 id）区分；编号不同但坐标相同的两个点也可以成对（位移 0）。
  - 平局时先把每一对的两个编号按字典序排好，再在所有取得最大值的点对中
    取字典序最小的一对。
  - 窗口内不足两个点时结果为空（msd/pair 均为 None）。

平方位移 = (x1-x0)^2 + (y1-y0)^2；坐标为整数，结果必为整数。
"""
from __future__ import annotations


def max_squared_displacement(points):
    """计算最大平方位移及代表点对。

    points: 可迭代的 (id, x, y)，id 为字符串，坐标为 int，id 互不相同。
    返回 None（不足两点）或：
        {"msd": int, "pair": [id_a, id_b], "n_points": int}
    其中 id_a < id_b（字典序），平局 pair 取字典序最小。
    """
    pts = [(pid, int(x), int(y)) for pid, x, y in points]
    n = len(pts)
    if n < 2:
        return None
    best_d2 = None
    best_pair = None
    for i in range(n):
        id_i, xi, yi = pts[i]
        for j in range(i + 1, n):
            id_j, xj, yj = pts[j]
            d2 = (xi - xj) ** 2 + (yi - yj) ** 2
            a, b = (id_i, id_j) if id_i <= id_j else (id_j, id_i)
            if best_d2 is None or d2 > best_d2 or (d2 == best_d2 and (a, b) < best_pair):
                best_d2 = d2
                best_pair = (a, b)
    return {"msd": best_d2, "pair": [best_pair[0], best_pair[1]], "n_points": n}
