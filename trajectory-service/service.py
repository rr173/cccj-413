#!/usr/bin/env python3
"""service.py — 轨迹服务 HTTP JSON API（仅标准库）。

端点（轨迹发布/查询，原有）：
  GET  /status                          服务状态
  GET  /versions                        已发布版本列表
  GET  /version?v=N                     某版本公开参数（根值等）
  POST /submit   {"id","x","y"}         学生提交点（保留原编号）
  POST /accept   {"id"}                 导师接受
  POST /withdraw {"id"}                 导师撤回
  POST /publish  {}                     冻结当前获准集合为新版本
  GET  /query/rect?x0&y0&x1&y1&version  区间查询 + 完备性证明
  GET  /query/id?id&version             点号查询 + 成员/非成员证明

端点（实验单服务，新增）：
  POST /lab/groups  {"group","quota"}                 配置小组机时额度
  GET  /lab/quotas                                     全部小组 已用/预留/可用
  GET  /lab/quota?group=G                              单小组机时
  POST /lab/submit {"group","sheet_id","version","rects":[[x0,y0,x1,y1],...]}
  POST /lab/cancel {"group","sheet_id"}                取消未完成实验单
  GET  /lab/sheet?group=G&sheet_id=S                   整单状态与已完成窗口
  GET  /lab/sheets?group=G                             实验单列表（group 可省）
  GET  /lab/jobs                                       窗口作业与领取进度（运维视图）
  POST /lab/claim   {"worker_id"?}                     工作进程领取有期限作业
  POST /lab/points  {"token"}                          凭据授权读取对应窗口点+证明
  POST /lab/report  {"token","result"}                 工作进程回报结果

端点（在线退役与分批回收，新增）：
  POST /retire    {"version"}                          受理退役（重复请求返回当前进度）
  GET  /retire?v=N                                     某版本退役/回收进度
  GET  /retirements                                    全部退役版本台账
  POST /recycle   {"crash_after_batch"?: bool}         推进一个回收批次（可复跑）
  GET  /gc                                             回收状态机总览

端点（观察区域预警，新增）：
  POST /alerts/subscribe   {"ta","rect","upper","lower","sub_id"?}  登记订阅
  POST /alerts/modify      {"sub_id","rect"?,"upper"?,"lower"?}     修改规则
  POST /alerts/disable     {"sub_id"}                                停用订阅
  GET  /alerts/subscriptions?ta=&status=                             订阅与处理进度
  GET  /alerts/subscription?sub_id=S                                  单订阅（含已处理到哪个版本）
  POST /alerts/evaluate    {"max_items","lease_seconds"?,"crash_after_lease"?}
                                                                     后台批处理入口（可反复调用）
  GET  /alerts/notifications?ta=&filter=all|acknowledged|unacknowledged&sub_id=
                                                                     助教服务端收件箱
  GET  /alerts/notification?n_id=N                                    单条通知（稳定编号）
  POST /alerts/ack         {"n_id"}                                  确认（幂等）
  GET  /alerts/overview                                               预警状态机总览
"""
from __future__ import annotations

import json
import os
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from app import App, AppError
from lab import Lab, LabError
from alerts import AlertError

_LOCK = threading.Lock()  # 单写者：请求串行化（演示服务，够用）


class Handler(BaseHTTPRequestHandler):
    app: App = None  # 由 main() 注入
    lab: Lab = None

    def log_message(self, *a):
        pass

    def do_GET(self):
        with _LOCK:
            self._do_GET()

    def do_POST(self):
        with _LOCK:
            self._do_POST()

    def _send(self, obj, code=200):
        body = json.dumps(obj, ensure_ascii=False, indent=2).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _body(self):
        n = int(self.headers.get("Content-Length") or 0)
        if not n:
            return {}
        return json.loads(self.rfile.read(n).decode("utf-8"))

    def _qs(self):
        return {k: v[0] for k, v in parse_qs(urlparse(self.path).query).items()}

    def _do_GET(self):
        path = urlparse(self.path).path
        q = self._qs()
        try:
            if path == "/status":
                self._send(self.app.status())
            elif path == "/versions":
                self._send({"versions": self.app.store.list_versions()})
            elif path == "/version":
                v = int(q["v"]) if "v" in q else None
                self._send(self.app.version_info(v))
            elif path == "/query/rect":
                doc = self.app.query_rect(int(q["x0"]), int(q["y0"]),
                                          int(q["x1"]), int(q["y1"]),
                                          version=int(q["version"]) if "version" in q else None)
                self._send(doc)
            elif path == "/query/id":
                doc = self.app.query_id(q["id"],
                                        version=int(q["version"]) if "version" in q else None)
                self._send(doc)
            elif path == "/lab/quotas":
                self._send({"quotas": self.lab.list_quotas()})
            elif path == "/lab/quota":
                self._send(self.lab.get_quota(q["group"]))
            elif path == "/lab/sheet":
                self._send(self.lab.get_sheet(q["group"], q["sheet_id"]))
            elif path == "/lab/sheets":
                self._send({"sheets": self.lab.list_sheets(q.get("group"))})
            elif path == "/lab/jobs":
                self._send({"jobs": self.lab.list_jobs()})
            elif path == "/retire":
                self._send(self.app.retirement_status(int(q["v"])))
            elif path == "/retirements":
                self._send(self.app.retirement_status())
            elif path == "/gc":
                self._send(self.app.gc_overview())
            elif path == "/alerts/overview":
                self._send(self.app.alerts.overview())
            elif path == "/alerts/subscriptions":
                self._send({"subscriptions": self.app.alerts.list_subscriptions(
                    ta=q.get("ta"), status=q.get("status"))})
            elif path == "/alerts/subscription":
                self._send(self.app.alerts.get_subscription(q["sub_id"]))
            elif path == "/alerts/notifications":
                self._send(self.app.alerts.list_notifications(
                    q["ta"], nfilter=q.get("filter", "all"), sub_id=q.get("sub_id")))
            elif path == "/alerts/notification":
                self._send(self.app.alerts.get_notification(int(q["n_id"])))
            else:
                self._send({"error": "not found"}, 404)
        except (LabError, AppError, AlertError) as e:
            self._send({"error": str(e)}, e.code)
        except (ValueError, KeyError) as e:
            self._send({"error": str(e)}, 400)

    def _do_POST(self):
        path = urlparse(self.path).path
        try:
            body = self._body()
            if path == "/submit":
                self._send(self.app.submit(body["id"], body["x"], body["y"]))
            elif path == "/accept":
                self._send(self.app.accept(body["id"]))
            elif path == "/withdraw":
                self._send(self.app.withdraw(body["id"]))
            elif path == "/publish":
                self._send(self.app.publish())
            elif path == "/lab/groups":
                self._send(self.lab.configure_group(body["group"], body["quota"]))
            elif path == "/lab/submit":
                self._send(self.lab.submit_sheet(
                    body["group"], body["sheet_id"], body["version"], body["rects"]))
            elif path == "/lab/cancel":
                self._send(self.lab.cancel_sheet(body["group"], body["sheet_id"]))
            elif path == "/lab/claim":
                job = self.lab.claim_job(body.get("worker_id"))
                if job is None:
                    self._send({"job": None, "note": "no work available"})
                else:
                    self._send({"job": job})
            elif path == "/lab/report":
                self._send(self.lab.report_result(body["token"], body["result"]))
            elif path == "/lab/points":
                job, doc = self.lab.points_for_claim(body["token"])
                self._send({"job": {"job_id": job["job_id"], "version": job["version"],
                                    "rect": job["rect"], "status": job["status"],
                                    "lease_until": job["lease_until"]},
                            "proof": doc})
            elif path == "/retire":
                self.app.store.reset_counters()
                doc = self.app.retire_version(body["version"])
                doc["records_read"] = self.app.store.reads
                doc["records_written"] = self.app.store.writes
                self._send(doc)
            elif path == "/recycle":
                self._send(self.app.recycle_step(
                    crash_after_batch=bool(body.get("crash_after_batch"))))
            elif path == "/alerts/subscribe":
                self._send(self.app.alerts.subscribe(
                    body["ta"], body["rect"], body["upper"], body["lower"],
                    sub_id=body.get("sub_id")))
            elif path == "/alerts/modify":
                self._send(self.app.alerts.modify(
                    body["sub_id"], rect=body.get("rect"),
                    upper=body.get("upper"), lower=body.get("lower")))
            elif path == "/alerts/disable":
                self._send(self.app.alerts.disable(body["sub_id"]))
            elif path == "/alerts/evaluate":
                self._send(self.app.alerts.evaluate_batch(
                    body["max_items"],
                    lease_seconds=body.get("lease_seconds"),
                    crash_after_lease=bool(body.get("crash_after_lease"))))
            elif path == "/alerts/ack":
                self._send(self.app.alerts.acknowledge(body["n_id"]))
            else:
                self._send({"error": "not found"}, 404)
        except (LabError, AppError, AlertError) as e:
            self._send({"error": str(e)}, e.code)
        except (ValueError, KeyError) as e:
            self._send({"error": str(e)}, 400)


def main():
    import argparse
    p = argparse.ArgumentParser()
    p.add_argument("--db", default=os.environ.get("TRAJ_DB", "trajectory.db"))
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8080)
    p.add_argument("--lease-seconds", type=float, default=30.0,
                   help="工作进程领取凭据的有效期（秒）")
    p.add_argument("--group", action="append", default=[],
                   help="预配置小组额度，格式 组名:机时数；可重复")
    args = p.parse_args()
    Handler.app = App(args.db)
    Handler.lab = Lab(Handler.app.store, lease_seconds=args.lease_seconds)
    for spec in args.group:
        if ":" not in spec:
            raise SystemExit(f"bad --group spec {spec!r}, need NAME:QUOTA")
        gid, quota = spec.split(":", 1)
        Handler.lab.configure_group(gid, int(quota))
    if Handler.app.recovery_note:
        print(f"recovery: {Handler.app.recovery_note}", file=sys.stderr)
    srv = ThreadingHTTPServer((args.host, args.port), Handler)
    print(f"trajectory service on http://{args.host}:{args.port} (db={args.db})", flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
