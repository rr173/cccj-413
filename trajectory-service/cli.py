#!/usr/bin/env python3
"""cli.py — 轨迹服务命令行：维护、发布、查询、离线验证、崩溃恢复、故障注入。

用法示例：
  python3 cli.py --db data.db init --depth 8
  python3 cli.py --db data.db load-grid
  python3 cli.py --db data.db publish
  python3 cli.py --db data.db query-rect --x0 100 --y0 100 --x1 107 --y1 107 --out proof.json
  python3 cli.py verify-rect --proof proof.json --root <hex>     # 离线验证，无需数据库
"""
from __future__ import annotations

import argparse
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import mqt
from app import App
from lab import Lab, LabError
from alerts import AlertError


def out(obj):
    json.dump(obj, sys.stdout, ensure_ascii=False, indent=2)
    sys.stdout.write("\n")


def die(msg, code=1):
    json.dump({"error": str(msg)}, sys.stderr, ensure_ascii=False)
    sys.stderr.write("\n")
    sys.exit(code)


def get_app(args):
    app = App(args.db)
    return app


def with_stats(app, result):
    result["records_read"] = app.store.reads
    result["records_written"] = app.store.writes
    return result


def main():
    p = argparse.ArgumentParser(prog="cli.py", description="实验轨迹可认证发布服务")
    p.add_argument("--db", default=os.environ.get("TRAJ_DB", "trajectory.db"),
                   help="SQLite 数据库路径（默认 trajectory.db）")
    sub = p.add_subparsers(dest="cmd", required=True)

    sp = sub.add_parser("init", help="初始化空间（side = 2^depth）")
    sp.add_argument("--depth", type=int, required=True)

    sub.add_parser("load-grid", help="装载 2^depth × 2^depth 规则网格点并全部获准")

    sp = sub.add_parser("submit", help="学生提交点（保留原编号）")
    sp.add_argument("--id", required=True)
    sp.add_argument("--x", type=int, required=True)
    sp.add_argument("--y", type=int, required=True)

    for name in ("accept", "withdraw"):
        sp = sub.add_parser(name, help="导师接受/撤回某一点")
        sp.add_argument("--id", required=True)
        sp.add_argument("--crash-after", choices=["mid1", "phase1", "phase2"],
                        help="故障注入：在指定阶段后模拟进程崩溃（exit 3）")

    sp = sub.add_parser("publish", help="发布：冻结当前获准集合为新版本")
    sp.add_argument("--crash-after", choices=["tx"], help="故障注入：发布事务中途崩溃")

    sp = sub.add_parser("retire", help="受理某发布版退役（重复请求返回当前回收进度）")
    sp.add_argument("--version", type=int, required=True)

    sp = sub.add_parser("recycle", help="推进一个回收批次（可反复复跑，进程被杀后续跑同一库）")
    sp.add_argument("--crash-after-batch", action="store_true",
                    help="故障注入：本批完成、提交前模拟强杀（exit 3）")

    sub.add_parser("retirements", help="全部退役版本与回收进度台账")

    sp = sub.add_parser("retirement", help="单个退役版本的回收进度")
    sp.add_argument("--version", type=int, required=True)

    sub.add_parser("gc", help="回收状态机总览（走查/工作队列/零引用/批次）")

    sub.add_parser("status", help="服务状态")
    sub.add_parser("recover", help="崩溃恢复（每次启动也会自动执行）")
    sub.add_parser("versions", help="列出已发布版本")

    sp = sub.add_parser("version-info", help="导出某版本的根值等公开参数")
    sp.add_argument("--version", type=int, default=None)
    sp.add_argument("--out", default=None)

    sp = sub.add_parser("query-rect", help="区间（轴对齐闭矩形）查询，输出证明")
    sp.add_argument("--x0", type=int, required=True)
    sp.add_argument("--y0", type=int, required=True)
    sp.add_argument("--x1", type=int, required=True)
    sp.add_argument("--y1", type=int, required=True)
    sp.add_argument("--version", type=int, default=None)
    sp.add_argument("--out", default=None)

    sp = sub.add_parser("query-id", help="点号查询，输出成员/非成员证明")
    sp.add_argument("--id", required=True)
    sp.add_argument("--version", type=int, default=None)
    sp.add_argument("--out", default=None)

    sp = sub.add_parser("cross-check", help="同一版上区间查询与点号查询的一致性交叉核验")
    sp.add_argument("--x0", type=int, required=True)
    sp.add_argument("--y0", type=int, required=True)
    sp.add_argument("--x1", type=int, required=True)
    sp.add_argument("--y1", type=int, required=True)
    sp.add_argument("--version", type=int, default=None)

    sp = sub.add_parser("verify-rect", help="离线验证矩形证明（无需数据库）")
    sp.add_argument("--proof", required=True)
    sp.add_argument("--root", default=None, help="发布时获得的版本根值")
    sp.add_argument("--version-info", default=None, help="version-info 导出的 JSON（含根值与计数）")

    sp = sub.add_parser("verify-id", help="离线验证点号证明（无需数据库）")
    sp.add_argument("--proof", required=True)
    sp.add_argument("--root", default=None)
    sp.add_argument("--version-info", default=None)

    # ---- 实验单服务 ----
    sp = sub.add_parser("lab-group", help="配置小组机时额度")
    sp.add_argument("--group", required=True)
    sp.add_argument("--quota", type=int, required=True)

    sub.add_parser("lab-quotas", help="查询各组 已用/预留/可用 机时")

    sp = sub.add_parser("lab-submit", help="提交实验单（幂等：同组同单号）")
    sp.add_argument("--group", required=True)
    sp.add_argument("--sheet-id", required=True)
    sp.add_argument("--version", type=int, required=True)
    sp.add_argument("--rect", action="append", required=True,
                    help="x0,y0,x1,y1；可重复提供，单内不得重复")

    sp = sub.add_parser("lab-cancel", help="取消未完成的实验单")
    sp.add_argument("--group", required=True)
    sp.add_argument("--sheet-id", required=True)

    sp = sub.add_parser("lab-sheet", help="查询整单状态及已完成窗口")
    sp.add_argument("--group", required=True)
    sp.add_argument("--sheet-id", required=True)

    sub.add_parser("lab-sheets", help="列出全部实验单")
    sub.add_parser("lab-jobs", help="列出窗口作业与领取进度（运维视图）")

    sp = sub.add_parser("lab-points", help="凭当前有效领取凭据读取对应窗口点与证明")
    sp.add_argument("--token", required=True)
    sp.add_argument("--out", default=None)

    # ---- 观察区域预警 ----
    sp = sub.add_parser("alert-subscribe", help="登记预警订阅（矩形+上限+恢复下限）")
    sp.add_argument("--ta", required=True, help="助教编号（通知进入其服务端收件箱）")
    sp.add_argument("--rect", required=True, help="x0,y0,x1,y1 轴对齐闭矩形")
    sp.add_argument("--upper", type=int, required=True, help="触发上限（整数）")
    sp.add_argument("--lower", type=int, required=True, help="恢复下限（整数，0<=lower<upper）")
    sp.add_argument("--sub-id", default=None, help="自定义订阅编号（省略则自动分配）")

    sp = sub.add_parser("alert-modify", help="修改订阅规则（未提供的字段保持不变）")
    sp.add_argument("--sub-id", required=True)
    sp.add_argument("--rect", default=None)
    sp.add_argument("--upper", type=int, default=None)
    sp.add_argument("--lower", type=int, default=None)

    sp = sub.add_parser("alert-disable", help="停用订阅")
    sp.add_argument("--sub-id", required=True)

    sp = sub.add_parser("alert-evaluate", help="后台批处理：判定至多 N 个订阅×发布版组合")
    sp.add_argument("--max-items", type=int, required=True)
    sp.add_argument("--lease-seconds", type=float, default=None)
    sp.add_argument("--crash-after-lease", action="store_true",
                    help="故障注入：租约落盘后、判定前模拟强杀（exit 3）")

    sp = sub.add_parser("alert-subscriptions", help="列出订阅及处理进度（可按助教/状态过滤）")
    sp.add_argument("--ta", default=None)
    sp.add_argument("--status", default=None)

    sp = sub.add_parser("alert-subscription", help="单订阅详情（含已处理到哪个版本）")
    sp.add_argument("--sub-id", required=True)

    sp = sub.add_parser("alert-notifications", help="助教收件箱（可筛已确认/未确认）")
    sp.add_argument("--ta", required=True)
    sp.add_argument("--filter", choices=["all", "acknowledged", "unacknowledged"],
                    default="all")
    sp.add_argument("--sub-id", default=None)

    sp = sub.add_parser("alert-notification", help="按稳定编号查单条通知")
    sp.add_argument("--n-id", type=int, required=True)

    sp = sub.add_parser("alert-ack", help="确认通知（重复确认得到相同结果）")
    sp.add_argument("--n-id", type=int, required=True)

    sub.add_parser("alert-overview", help="预警状态机总览")

    args = p.parse_args()

    try:
        if args.cmd == "init":
            app = get_app(args)
            out(with_stats(app, app.init(args.depth) or {"ok": True, "depth": args.depth,
                                                         "space": 1 << args.depth}))
            return
        if args.cmd == "load-grid":
            app = get_app(args)
            app.store.reset_counters()
            out(with_stats(app, app.load_grid()))
            return
        if args.cmd == "submit":
            app = get_app(args)
            app.store.reset_counters()
            out(with_stats(app, app.submit(args.id, args.x, args.y)))
            return
        if args.cmd in ("accept", "withdraw"):
            app = get_app(args)
            app.store.reset_counters()
            fn = app.accept if args.cmd == "accept" else app.withdraw
            out(with_stats(app, fn(args.id, crash_after=args.crash_after)))
            return
        if args.cmd == "publish":
            app = get_app(args)
            app.store.reset_counters()
            out(with_stats(app, app.publish(crash_after=args.crash_after)))
            return
        if args.cmd == "retire":
            app = get_app(args)
            app.store.reset_counters()
            out(with_stats(app, app.retire_version(args.version)))
            return
        if args.cmd == "recycle":
            app = get_app(args)
            out(app.recycle_step(crash_after_batch=args.crash_after_batch))
            return
        if args.cmd == "retirements":
            app = get_app(args)
            out(app.retirement_status())
            return
        if args.cmd == "retirement":
            app = get_app(args)
            out(app.retirement_status(args.version))
            return
        if args.cmd == "gc":
            app = get_app(args)
            out(app.gc_overview())
            return
        if args.cmd == "status":
            app = get_app(args)
            st = app.status()
            if app.recovery_note:
                st["recovery"] = app.recovery_note
            out(st)
            return
        if args.cmd == "recover":
            app = get_app(args)
            out({"recovered": app.recovery_note is not None,
                 "detail": app.recovery_note or "nothing to recover"})
            return
        if args.cmd == "versions":
            app = get_app(args)
            out({"versions": app.store.list_versions()})
            return
        if args.cmd == "version-info":
            app = get_app(args)
            doc = app.version_info(args.version)
            if args.out:
                with open(args.out, "w", encoding="utf-8") as f:
                    json.dump(doc, f, ensure_ascii=False, indent=2)
            out(doc)
            return
        if args.cmd == "query-rect":
            app = get_app(args)
            app.store.reset_counters()
            doc = app.query_rect(args.x0, args.y0, args.x1, args.y1, version=args.version)
            stats = {"records_read": app.store.reads,
                     "records_written": app.store.writes,
                     "points_returned": len(doc["points"]),
                     "proof_items": mqt.count_proof_items(doc["proof"]) if doc["proof"] else 0}
            doc["stats"] = stats
            if args.out:
                with open(args.out, "w", encoding="utf-8") as f:
                    json.dump(doc, f, ensure_ascii=False, indent=2)
                out({"ok": True, "out": args.out, "version": doc["version"],
                     "root": doc["root"], **stats})
            else:
                out(doc)
            return
        if args.cmd == "query-id":
            app = get_app(args)
            app.store.reset_counters()
            doc = app.query_id(args.id, version=args.version)
            stats = {"records_read": app.store.reads,
                     "records_written": app.store.writes}
            doc["stats"] = stats
            if args.out:
                with open(args.out, "w", encoding="utf-8") as f:
                    json.dump(doc, f, ensure_ascii=False, indent=2)
                out({"ok": True, "out": args.out, "version": doc["version"],
                     "root": doc["root"], "member": doc["member"], **stats})
            else:
                out(doc)
            return
        if args.cmd == "cross-check":
            app = get_app(args)
            out(app.cross_check(args.x0, args.y0, args.x1, args.y1, version=args.version))
            return
        if args.cmd == "verify-rect":
            doc = _load_json(args.proof)
            root, count = _resolve_root(args, doc)
            ok, msg = mqt.verify_rect_proof(doc["depth"], root, tuple(doc["rect"]),
                                            doc["points"], doc.get("proof"),
                                            expected_count=count)
            out({"valid": ok, "message": msg, "version": doc.get("version"),
                 "root": root, "points": len(doc.get("points") or [])})
            sys.exit(0 if ok else 2)
        if args.cmd == "verify-id":
            doc = _load_json(args.proof)
            root, _ = _resolve_root(args, doc)
            ok, msg = mqt.verify_id_proof(doc["depth"], root, doc["id"], doc["x"], doc["y"],
                                          doc["member"], doc["proof"])
            out({"valid": ok, "message": msg, "id": doc["id"], "member": doc["member"]})
            sys.exit(0 if ok else 2)
        # ---- 实验单服务 ----
        if args.cmd == "lab-group":
            app = get_app(args)
            out(Lab(app.store).configure_group(args.group, args.quota))
            return
        if args.cmd == "lab-quotas":
            app = get_app(args)
            out({"quotas": Lab(app.store).list_quotas()})
            return
        if args.cmd == "lab-submit":
            app = get_app(args)
            rects = [[int(v) for v in spec.split(",")] for spec in args.rect]
            out(Lab(app.store).submit_sheet(
                args.group, args.sheet_id, args.version, rects))
            return
        if args.cmd == "lab-cancel":
            app = get_app(args)
            out(Lab(app.store).cancel_sheet(args.group, args.sheet_id))
            return
        if args.cmd == "lab-sheet":
            app = get_app(args)
            out(Lab(app.store).get_sheet(args.group, args.sheet_id))
            return
        if args.cmd == "lab-sheets":
            app = get_app(args)
            out({"sheets": Lab(app.store).list_sheets()})
            return
        if args.cmd == "lab-jobs":
            app = get_app(args)
            out({"jobs": Lab(app.store).list_jobs()})
            return
        if args.cmd == "lab-points":
            app = get_app(args)
            job, doc = Lab(app.store).points_for_claim(args.token)
            payload = {"job": {"job_id": job["job_id"], "version": job["version"],
                               "rect": job["rect"], "status": job["status"]},
                       "proof": doc}
            if args.out:
                with open(args.out, "w", encoding="utf-8") as f:
                    json.dump(payload, f, ensure_ascii=False, indent=2)
            out(payload)
            return
        # ---- 观察区域预警 ----
        if args.cmd == "alert-subscribe":
            app = get_app(args)
            rect = [int(v) for v in args.rect.split(",")]
            out(app.alerts.subscribe(args.ta, rect, args.upper, args.lower,
                                     sub_id=args.sub_id))
            return
        if args.cmd == "alert-modify":
            app = get_app(args)
            rect = [int(v) for v in args.rect.split(",")] if args.rect else None
            out(app.alerts.modify(args.sub_id, rect=rect,
                                  upper=args.upper, lower=args.lower))
            return
        if args.cmd == "alert-disable":
            app = get_app(args)
            out(app.alerts.disable(args.sub_id))
            return
        if args.cmd == "alert-evaluate":
            app = get_app(args)
            out(app.alerts.evaluate_batch(
                args.max_items, lease_seconds=args.lease_seconds,
                crash_after_lease=args.crash_after_lease))
            return
        if args.cmd == "alert-subscriptions":
            app = get_app(args)
            out({"subscriptions": app.alerts.list_subscriptions(
                ta=args.ta, status=args.status)})
            return
        if args.cmd == "alert-subscription":
            app = get_app(args)
            out(app.alerts.get_subscription(args.sub_id))
            return
        if args.cmd == "alert-notifications":
            app = get_app(args)
            out(app.alerts.list_notifications(
                args.ta, nfilter=args.filter, sub_id=args.sub_id))
            return
        if args.cmd == "alert-notification":
            app = get_app(args)
            out(app.alerts.get_notification(args.n_id))
            return
        if args.cmd == "alert-ack":
            app = get_app(args)
            out(app.alerts.acknowledge(args.n_id))
            return
        if args.cmd == "alert-overview":
            app = get_app(args)
            out(app.alerts.overview())
            return
    except LabError as e:
        die(e, code=2)
    except AlertError as e:
        die(e, code=2)
    except ValueError as e:
        die(e)
    except mqt.ProofError as e:
        die(e)


def _load_json(path):
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def _resolve_root(args, doc):
    """根值优先取命令行 --root，其次 --version-info，最后才用证明自带值（自声明，打印警告）。"""
    root = args.root
    count = None
    if args.version_info:
        vi = _load_json(args.version_info)
        if vi.get("root"):
            root = root or vi["root"]
        count = vi.get("count")
        if "depth" in vi and vi["depth"] != doc.get("depth"):
            die("version-info depth mismatch with proof")
    if root is None:
        root = doc.get("root")
        sys.stderr.write("warning: verifying against the proof's self-asserted root; "
                         "pass --root or --version-info for a trusted root\n")
    if doc.get("root") and root != doc["root"]:
        out({"valid": False, "message": "proof was issued for a different root",
             "expected_root": root, "proof_root": doc["root"]})
        sys.exit(2)
    return root, count


if __name__ == "__main__":
    main()
