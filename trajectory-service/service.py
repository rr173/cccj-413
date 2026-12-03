#!/usr/bin/env python3
"""service.py — 轨迹服务 HTTP JSON API（仅标准库）。

端点：
  GET  /status                          服务状态
  GET  /versions                        已发布版本列表
  GET  /version?v=N                     某版本公开参数（根值等）
  POST /submit   {"id","x","y"}         学生提交点（保留原编号）
  POST /accept   {"id"}                 导师接受
  POST /withdraw {"id"}                 导师撤回
  POST /publish  {}                     冻结当前获准集合为新版本
  GET  /query/rect?x0&y0&x1&y1&version  区间查询 + 完备性证明
  GET  /query/id?id&version             点号查询 + 成员/非成员证明
"""
from __future__ import annotations

import json
import os
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from app import App

_LOCK = threading.Lock()  # 单写者：请求串行化（演示服务，够用）


class Handler(BaseHTTPRequestHandler):
    app: App = None  # 由 main() 注入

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
            else:
                self._send({"error": "not found"}, 404)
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
            else:
                self._send({"error": "not found"}, 404)
        except (ValueError, KeyError) as e:
            self._send({"error": str(e)}, 400)


def main():
    import argparse
    p = argparse.ArgumentParser()
    p.add_argument("--db", default=os.environ.get("TRAJ_DB", "trajectory.db"))
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8080)
    args = p.parse_args()
    Handler.app = App(args.db)
    if Handler.app.recovery_note:
        print(f"recovery: {Handler.app.recovery_note}", file=sys.stderr)
    srv = ThreadingHTTPServer((args.host, args.port), Handler)
    print(f"trajectory service on http://{args.host}:{args.port} (db={args.db})")
    srv.serve_forever()


if __name__ == "__main__":
    main()
