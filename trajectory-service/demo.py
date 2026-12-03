#!/usr/bin/env python3
"""demo.py — 端到端可复跑演示：规模限额、版本冻结、同坐标撤回、空间外矩形、
一致性交叉核验、改动中途失败恢复、篡改证明识别。

运行：python3 demo.py
产物：demo_out/ 下保存全部证明、版本参数与篡改样本，可用 cli.py 逐条复跑验证。
"""
import json
import os
import shutil
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
CLI = [sys.executable, os.path.join(HERE, "cli.py")]
OUT = os.path.join(HERE, "demo_out")

sys.path.insert(0, HERE)
import mqt  # noqa: E402

CHECKS = []


def check(name, cond, detail=""):
    CHECKS.append((name, bool(cond)))
    print(f"  [{'✓' if cond else '✗'}] {name}" + (f" — {detail}" if detail else ""))
    if not cond:
        raise SystemExit(f"CHECK FAILED: {name} {detail}")


def run(args, expect=0, db=None):
    cmd = CLI + (["--db", db] if db else []) + args
    p = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8")
    if expect is not None and p.returncode != expect:
        raise SystemExit(f"command failed ({p.returncode}): {' '.join(cmd)}\n{p.stdout}\n{p.stderr}")
    return p


def jrun(args, expect=0, db=None):
    return json.loads(run(args, expect, db).stdout)


def verify_rect(proof_path, root, expect_valid, version_info=None):
    args = ["verify-rect", "--proof", proof_path, "--root", root]
    if version_info:
        args += ["--version-info", version_info]
    p = run(args, expect=None)
    r = json.loads(p.stdout)
    ok = (p.returncode == 0 and r["valid"])
    return ok, r.get("message", "")


def verify_id(proof_path, root, expect_valid):
    p = run(["verify-id", "--proof", proof_path, "--root", root], expect=None)
    r = json.loads(p.stdout)
    return (p.returncode == 0 and r["valid"]), r.get("message", "")


def main():
    if os.path.exists(OUT):
        shutil.rmtree(OUT)
    os.makedirs(OUT)
    BIG = os.path.join(OUT, "big.db")
    SMALL = os.path.join(OUT, "small.db")

    print("=" * 72)
    print("场景 1：规模样例 —— 65,536 个规则网格点（256×256，depth=8）")
    print("=" * 72)
    jrun(["init", "--depth", "8"], db=BIG)
    r = jrun(["load-grid"], db=BIG)
    check("装载 65,536 网格点", r["points"] == 65536, f"points={r['points']}")
    v1 = jrun(["publish"], db=BIG)
    R1, C1 = v1["root"], v1["count"]
    check("发布 v1 冻结获准集合", v1["version"] == 1 and C1 == 65536)
    json.dump({"v1": v1}, open(os.path.join(OUT, "roots.json"), "w"))

    print("\n场景 2：冷启动 8×8 紧邻点证明 —— 读取/证明规模限额")
    for name, rect in [("unaligned", (100, 100, 107, 107)), ("aligned", (96, 96, 103, 103))]:
        pf = os.path.join(OUT, f"proof8x8-{name}.json")
        r = jrun(["query-rect", "--x0", str(rect[0]), "--y0", str(rect[1]),
                  "--x1", str(rect[2]), "--y1", str(rect[3]), "--out", pf], db=BIG)
        n, reads, items = r["points_returned"], r["records_read"], r["proof_items"]
        check(f"8×8({name}) 返回 64 点", n == 64, f"n={n}")
        check(f"8×8({name}) 读取 ≤ 512+返回点数", reads <= 512 + n, f"reads={reads} ≤ {512+n}")
        check(f"8×8({name}) 证明 ≤ 512 项+返回点数", items <= 512 + n, f"items={items} ≤ {512+n}")
        ok, msg = verify_rect(pf, R1, True)
        check(f"8×8({name}) 证明离线验证通过", ok, msg)
        # 隐私：证明文件不得包含矩形外点的编号；且绝不是全量明文遍历
        text = open(pf, encoding="utf-8").read()
        leaked = [pid for pid in ("g0-0", "g200-200", "g100-150") if pid in text]
        check(f"8×8({name}) 证明不泄露界外点编号", not leaked)
        check(f"8×8({name}) 证明非全量明文（仅 64 点）", text.count('"g') == 64)

    print("\n场景 3：撤回单点 —— 持久记录读写限额 + 旧版本仍可验证")
    r = jrun(["withdraw", "--id", "g100-100"], db=BIG)
    check("撤回单点读取 ≤ 512 条", r["records_read"] <= 512, f"reads={r['records_read']}")
    check("撤回单点写入 ≤ 512 条", r["records_written"] <= 512, f"writes={r['records_written']}")
    v2 = jrun(["publish"], db=BIG)
    R2 = v2["root"]
    json.dump({"v1": v1, "v2": v2}, open(os.path.join(OUT, "roots.json"), "w"))
    pf2 = os.path.join(OUT, "proof8x8-after-withdraw.json")
    r = jrun(["query-rect", "--x0", "100", "--y0", "100", "--x1", "107", "--y1", "107",
              "--out", pf2], db=BIG)
    check("撤回后同矩形返回 63 点", r["points_returned"] == 63)
    ok, msg = verify_rect(pf2, R2, True)
    check("v2 新证明验证通过", ok, msg)
    ok, msg = verify_rect(os.path.join(OUT, "proof8x8-unaligned.json"), R1, True)
    check("旧证明 + 旧根 v1：仍验证通过（版本不可变）", ok, msg)
    ok, msg = verify_rect(os.path.join(OUT, "proof8x8-unaligned.json"), R2, True)
    check("旧证明 + 新根 v2：必须拒绝", not ok, msg)

    print("\n场景 4：同坐标多点 p、q —— 撤回 p 后旧证明仍含 p,q，新证明只含 q")
    jrun(["init", "--depth", "4"], db=SMALL)
    for pid, x, y in [("p", 3, 4), ("q", 3, 4), ("r", 5, 5)]:
        jrun(["submit", "--id", pid, "--x", str(x), "--y", str(y)], db=SMALL)
        jrun(["accept", "--id", pid], db=SMALL)
    sv1 = jrun(["publish"], db=SMALL)
    pq_v1 = os.path.join(OUT, "pq-v1.json")
    jrun(["query-rect", "--x0", "3", "--y0", "4", "--x1", "3", "--y1", "4",
          "--out", pq_v1], db=SMALL)
    doc = json.load(open(pq_v1))
    check("v1 单元格含 p 和 q", sorted(p[0] for p in doc["points"]) == ["p", "q"])
    jrun(["withdraw", "--id", "p"], db=SMALL)
    sv2 = jrun(["publish"], db=SMALL)
    pq_v2 = os.path.join(OUT, "pq-v2.json")
    jrun(["query-rect", "--x0", "3", "--y0", "4", "--x1", "3", "--y1", "4",
          "--out", pq_v2], db=SMALL)
    doc2 = json.load(open(pq_v2))
    check("v2 同单元格只含 q", [p[0] for p in doc2["points"]] == ["q"])
    ok, msg = verify_rect(pq_v1, sv1["root"], True)
    check("旧证明（含 p,q）对 v1 根仍有效", ok, msg)
    ok, msg = verify_rect(pq_v2, sv2["root"], True)
    check("新证明（仅 q）对 v2 根有效", ok, msg)
    # 点号查询：p 在 v1 是成员、v2 非成员
    idp1 = os.path.join(OUT, "id-p-v1.json")
    idp2 = os.path.join(OUT, "id-p-v2.json")
    jrun(["query-id", "--id", "p", "--version", "1", "--out", idp1], db=SMALL)
    jrun(["query-id", "--id", "p", "--version", "2", "--out", idp2], db=SMALL)
    ok, msg = verify_id(idp1, sv1["root"], True)
    check("点号查询 p@v1 = 成员，证明有效", ok, msg)
    r2 = json.load(open(idp2))
    ok, msg = verify_id(idp2, sv2["root"], True)
    check("点号查询 p@v2 = 非成员，证明有效", ok and r2["member"] is False, msg)

    print("\n场景 5：矩形落在空间外 —— 正确证明为空")
    pf_out = os.path.join(OUT, "outside-rect.json")
    r = jrun(["query-rect", "--x0", "1000", "--y0", "-50", "--x1", "2000", "--y1", "-10",
              "--out", pf_out], db=SMALL)
    check("空间外矩形返回 0 点、空证明", r["points_returned"] == 0 and r["proof_items"] == 0)
    ok, msg = verify_rect(pf_out, sv2["root"], True)
    check("空证明离线验证通过", ok, msg)
    pf_part = os.path.join(OUT, "partial-outside.json")
    r = jrun(["query-rect", "--x0", "14", "--y0", "0", "--x1", "100", "--y1", "15",
              "--out", pf_part], db=SMALL)
    ok, msg = verify_rect(pf_part, sv2["root"], True)
    check("部分越界矩形（裁剪到空间内）验证通过", ok, msg)

    print("\n场景 6：同一版上区间查询与点号查询不得互相矛盾")
    r = jrun(["cross-check", "--x0", "100", "--y0", "100", "--x1", "107", "--y1", "107",
              "--version", "2"], db=BIG)
    check("大库 v2 交叉核验一致", r["consistent"],
          f"in_rect={r['points_in_rect']} outside_sampled={r['outside_sampled']}")
    r = jrun(["cross-check", "--x0", "0", "--y0", "0", "--x1", "15", "--y1", "15"], db=SMALL)
    check("小库最新版交叉核验一致", r["consistent"])

    print("\n场景 7：改动中途失败 —— 可复跑的崩溃与恢复")
    # 7a. 阶段1提交后崩溃 -> 恢复时前滚
    jrun(["submit", "--id", "s1", "--x", "9", "--y", "9"], db=SMALL)
    jrun(["accept", "--id", "s1"], db=SMALL)
    jrun(["publish"], db=SMALL)  # v3
    run(["withdraw", "--id", "s1", "--crash-after", "phase1"], expect=3, db=SMALL)
    rec = jrun(["recover"], db=SMALL)
    check("阶段1后崩溃：恢复前滚该撤回", rec["recovered"] and "rolled forward" in rec["detail"],
          rec["detail"])
    st = jrun(["status"], db=SMALL)
    check("恢复后 s1 已撤回", st["points"].get("withdrawn", 0) >= 1)
    pub = jrun(["publish"], db=SMALL)  # v4
    check("恢复后可继续发布", pub["version"] == 4)
    # 7b. 阶段1中途崩溃 -> 事务回滚，状态不变
    run(["withdraw", "--id", "r", "--crash-after", "mid1"], expect=3, db=SMALL)
    rec = jrun(["recover"], db=SMALL)
    check("阶段1中途崩溃：无需恢复（已回滚）", not rec["recovered"], rec["detail"])
    d = jrun(["query-id", "--id", "r"], db=SMALL)
    check("r 仍然获准（改动未生效）", d["member"] is True)
    jrun(["withdraw", "--id", "r"], db=SMALL)
    jrun(["publish"], db=SMALL)  # 发布后新版本才对查询可见
    d = jrun(["query-id", "--id", "r"], db=SMALL)
    check("重试撤回 r 成功", d["member"] is False)
    # 7c. 阶段2中途崩溃 -> 回滚后由 journal 前滚
    jrun(["submit", "--id", "s2", "--x", "10", "--y", "10"], db=SMALL)
    run(["accept", "--id", "s2", "--crash-after", "phase2"], expect=3, db=SMALL)
    rec = jrun(["recover"], db=SMALL)
    check("阶段2中途崩溃：恢复前滚该接受", rec["recovered"], rec["detail"])
    jrun(["publish"], db=SMALL)
    d = jrun(["query-id", "--id", "s2"], db=SMALL)
    check("s2 已获准", d["member"] is True)
    # 7d. 发布事务中途崩溃 -> 版本不产生，可重发
    before = jrun(["versions"], db=SMALL)["versions"]
    run(["publish", "--crash-after", "tx"], expect=3, db=SMALL)
    after = jrun(["versions"], db=SMALL)["versions"]
    check("发布中途崩溃：版本数不变", len(before) == len(after))
    jrun(["publish"], db=SMALL)
    check("重新发布成功", True)

    print("\n场景 8：篡改证明 —— 全部必须被离线验证拒绝")
    tamper_dir = os.path.join(OUT, "tamper")
    os.makedirs(tamper_dir)
    base = json.load(open(os.path.join(OUT, "proof8x8-unaligned.json")))
    root_v1, root_v2 = v1["root"], v2["root"]

    def save_tamper(name, mutate):
        doc = json.loads(json.dumps(base))
        mutate(doc)
        path = os.path.join(tamper_dir, f"{name}.json")
        json.dump(doc, open(path, "w"))
        return path

    cases = []
    cases.append(("remove-point", save_tamper("remove-point",
                  lambda d: d["points"].pop(10)), root_v1))
    cases.append(("add-point", save_tamper("add-point",
                  lambda d: d["points"].append(["evil", 101, 103])), root_v1))

    def move_point(d):
        d["points"][0][1] += 1  # 改坐标（仍在矩形内）
    cases.append(("move-point", save_tamper("move-point", move_point), root_v1))

    def first_pruned(item):
        if item["t"] == "pruned":
            return item
        if item["t"] == "node":
            for c in item["c"]:
                r = first_pruned(c)
                if r:
                    return r
        return None

    def flip_hash(d):
        pr = first_pruned(d["proof"])
        pr["h"] = ("0" if pr["h"][0] != "0" else "1") + pr["h"][1:]
    cases.append(("flip-hash", save_tamper("flip-hash", flip_hash), root_v1))

    def bump_count(d):
        first_pruned(d["proof"])["n"] += 1
    cases.append(("bump-count", save_tamper("bump-count", bump_count), root_v1))

    # 把界内 full 子树伪装成 pruned（企图隐藏命中点）
    aligned = json.load(open(os.path.join(OUT, "proof8x8-aligned.json")))

    def hide_subtree(d):
        def walk(item, level):
            if item["t"] == "full" and item["n"] == 64:
                item.clear()
                item.update({"t": "pruned", "n": 0, "h": mqt.empty_hashes(8)[level]})
                return True
            if item["t"] == "node":
                for c in item["c"]:
                    if walk(c, level - 1):
                        return True
            return False
        walk(d["proof"], 8)
        d["points"] = []
    path_hide = os.path.join(tamper_dir, "hide-subtree.json")
    json.dump((lambda d: (hide_subtree(d), d)[1])(json.loads(json.dumps(aligned))),
              open(path_hide, "w"))
    cases.append(("hide-subtree", path_hide, root_v1))

    cases.append(("wrong-root", os.path.join(OUT, "proof8x8-unaligned.json"), root_v2))

    def shrink_rect(d):
        d["rect"] = [100, 100, 106, 107]
    cases.append(("shrink-rect", save_tamper("shrink-rect", shrink_rect), root_v1))

    for name, path, root in cases:
        ok, msg = verify_rect(path, root, False)
        check(f"篡改[{name}] 被拒绝", not ok, msg)

    # 篡改点号证明：把成员证明的叶子 id 抹掉
    iddoc = json.load(open(idp1))
    iddoc["proof"]["leaf_ids"] = ["q"]
    bad_id = os.path.join(tamper_dir, "id-proof-removed-leaf.json")
    json.dump(iddoc, open(bad_id, "w"))
    ok, msg = verify_id(bad_id, sv1["root"], False)
    check("篡改[id-proof-removed-leaf] 被拒绝", not ok, msg)

    print("\n" + "=" * 72)
    passed = sum(1 for _, ok in CHECKS if ok)
    print(f"全部检查通过：{passed}/{len(CHECKS)}")
    print(f"产物目录：{OUT}（证明、版本根值 roots.json、篡改样本 tamper/）")
    print("复跑示例：")
    print(f"  python3 cli.py verify-rect --proof {OUT}/proof8x8-unaligned.json \\")
    print(f"      --root {root_v1}")
    print(f"  python3 cli.py verify-rect --proof {OUT}/tamper/remove-point.json \\")
    print(f"      --root {root_v1}   # 应拒绝")
    print("=" * 72)


if __name__ == "__main__":
    main()
