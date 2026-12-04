#!/usr/bin/env python3
"""worker.py — 可独立运行的工作进程：向实验单服务领取有期限的窗口作业并回报结果。

与服务进程完全解耦，仅通过 HTTP JSON 接口通信（可部署在别的机器上）：

  循环：
    1. POST /lab/claim  领取一个作业（含一次性领取凭据 token 与租约时间）；
    2. 按作业指定的**发布版本**拉取窗口内点集 GET /query/rect?version=...
       —— 即使处理中导师又发布了新版，计算仍读取提交时锁定的版本；
    3. 用 kinematics.max_squared_displacement 纯函数计算最大平方位移；
    4. POST /lab/report 带原 token 回报；token 过期/作废时服务拒绝，本进程
       丢弃结果并重新领取。响应丢失时用原凭据、原结果重送，服务返回原落账结果。

用法：
  python3 worker.py --url http://127.0.0.1:8080                # 常驻轮询
  python3 worker.py --url http://127.0.0.1:8080 --once         # 领一个做完即退出
  python3 worker.py --url ... --hold-seconds 1.5               # 领取后暂停再回报（演示用）
  python3 worker.py --db local.db --once                        # 不走 HTTP，直接操作本地库
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import kinematics  # noqa: E402


class HttpLabClient:
    def __init__(self, base_url):
        self.base_url = base_url.rstrip("/")

    def _post(self, path, obj):
        data = json.dumps(obj).encode("utf-8")
        req = urllib.request.Request(
            self.base_url + path, data=data,
            headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            body = e.read().decode("utf-8", "replace")
            try:
                detail = json.loads(body)
            except json.JSONDecodeError:
                detail = {"error": body}
            raise WorkerError(e.code, detail.get("error", body))

    def _get(self, path):
        with urllib.request.urlopen(self.base_url + path, timeout=60) as resp:
            return json.loads(resp.read().decode("utf-8"))

    def claim(self, worker_id):
        doc = self._post("/lab/claim", {"worker_id": worker_id})
        return doc.get("job") if isinstance(doc, dict) and "job" in doc else doc

    def report(self, token, result):
        return self._post("/lab/report", {"token": token, "result": result})

    def points_for_claim(self, token):
        """凭当前有效领取凭据读取对应窗口的点集与完备性证明（退役版本同样放行）。"""
        doc = self._post("/lab/points", {"token": token})
        return doc["proof"]["points"], doc["proof"], doc["job"]

    def health(self):
        return self._get("/status")


class WorkerError(Exception):
    def __init__(self, http_code, message):
        super().__init__(f"HTTP {http_code}: {message}")
        self.http_code = http_code


def compute_from_points(points):
    """纯计算：点集 [[id,x,y],...] -> 结果负载。"""
    res = kinematics.max_squared_displacement(points)
    if res is None:
        return {"msd": None, "pair": None, "n_points": len(points)}
    return res


def process_one(client, worker_id, hold_seconds=0.0, verify_proof=False,
                trusted_roots=None):
    """领取并完成一个作业；无作业返回 False，正常处理（含被拒）返回 True。"""
    job = client.claim(worker_id)
    if not job:
        print(json.dumps({"event": "idle", "worker": worker_id}, ensure_ascii=False))
        return False
    token = job["token"]
    version, rect = job["version"], job["rect"]
    print(json.dumps({"event": "claimed", "worker": worker_id, "job_id": job["job_id"],
                      "version": version, "rect": rect, "lease_until": job["lease_until"]},
                     ensure_ascii=False))
    # 计算严格读取作业锁定的发布版：取点必须携带本次领取凭据，
    # 服务校验凭据对应版本/窗口；退役版本上的已接作业仍可读取。
    points, proof_doc, _job = client.points_for_claim(token)
    if verify_proof:
        import mqt
        root = (trusted_roots or {}).get(str(version)) or proof_doc["root"]
        ok, msg = mqt.verify_rect_proof(
            proof_doc["depth"], root, tuple(rect), proof_doc["points"],
            proof_doc["proof"], expected_count=proof_doc["count"])
        if not ok:
            raise WorkerError(0, f"rect proof for job {job['job_id']} failed verification: {msg}")
    result = compute_from_points(points)
    if hold_seconds:
        time.sleep(hold_seconds)  # 演示：模拟长计算，便于观察取消/过期并发
    try:
        ack = client.report(token, result)
    except WorkerError as e:
        # 过期/作废凭据：服务拒绝，丢弃结果，等待下一轮重新领取
        print(json.dumps({"event": "report-rejected", "worker": worker_id,
                          "job_id": job["job_id"], "error": str(e)}, ensure_ascii=False))
        return True
    print(json.dumps({"event": "reported", "worker": worker_id, "job_id": job["job_id"],
                      "outcome": ack.get("status"), "result": result,
                      **({"charged_group": ack["charged_group"]}
                         if ack.get("status") == "accepted" else {})},
                     ensure_ascii=False))
    return True


def run_http(args):
    import socket
    worker_id = args.worker_id or f"w-{socket.gethostname()}-{os.getpid()}"
    client = HttpLabClient(args.url)
    client.health()
    trusted_roots = None
    if args.verify_proof:
        vi = client._get("/versions")
        trusted_roots = {str(v["version"]): v["root"] for v in vi["versions"]}
    while True:
        try:
            did = process_one(client, worker_id, args.hold_seconds,
                              args.verify_proof, trusted_roots=trusted_roots)
        except urllib.error.URLError as e:
            print(json.dumps({"event": "server-unreachable", "error": str(e)},
                             ensure_ascii=False), file=sys.stderr)
            did = False
        if args.once:
            return 0 if did else 1
        if not did:
            time.sleep(args.poll_interval)


def run_local(args):
    """不走 HTTP：直接打开同一 SQLite 库（用于离线批处理/测试）。"""
    from app import App
    from lab import Lab
    app = App(args.db)
    lab = Lab(app.store, lease_seconds=args.lease_seconds)
    worker_id = args.worker_id or f"local-{os.getpid()}"
    job = lab.claim_job(worker_id)
    if not job:
        print(json.dumps({"event": "idle", "worker": worker_id}, ensure_ascii=False))
        return 1
    print(json.dumps({"event": "claimed", "worker": worker_id, "job_id": job["job_id"],
                      "version": job["version"], "rect": job["rect"]}, ensure_ascii=False))
    if args.hold_seconds:
        time.sleep(args.hold_seconds)
    # 与 HTTP 模式一致：只能凭当前有效领取凭据读取对应窗口的点（退役版本同样放行）
    try:
        _job, proof_doc = lab.points_for_claim(job["token"])
    except Exception as e:  # 凭据已失效（过期/换领/取消/结算）：放弃本作业
        print(json.dumps({"event": "points-rejected", "worker": worker_id,
                          "job_id": job["job_id"], "error": str(e)}, ensure_ascii=False))
        return 2
    result = compute_from_points(proof_doc["points"])
    try:
        ack = lab.report_result(job["token"], result)
    except Exception as e:  # 凭据失效等：结果丢弃
        print(json.dumps({"event": "report-rejected", "worker": worker_id,
                          "job_id": job["job_id"], "error": str(e)}, ensure_ascii=False))
        return 2
    print(json.dumps({"event": "reported", "worker": worker_id,
                      "job_id": job["job_id"], "outcome": ack.get("status"),
                      "result": result}, ensure_ascii=False))
    return 0


def main():
    p = argparse.ArgumentParser(description="实验单工作进程")
    p.add_argument("--url", default=os.environ.get("LAB_URL", "http://127.0.0.1:8080"),
                   help="实验单服务基地址（HTTP 模式）")
    p.add_argument("--db", default=None, help="直接操作本地 SQLite 库（离线模式，替代 --url）")
    p.add_argument("--worker-id", default=None)
    p.add_argument("--once", action="store_true", help="只领取并完成一个作业后退出")
    p.add_argument("--poll-interval", type=float, default=1.0, help="无作业时轮询间隔秒数")
    p.add_argument("--hold-seconds", type=float, default=0.0,
                   help="领取后、回报前暂停的秒数（演示长计算/取消并发）")
    p.add_argument("--lease-seconds", type=float, default=30.0,
                   help="离线模式下领取凭据有效期（HTTP 模式由服务端决定）")
    p.add_argument("--verify-proof", action="store_true",
                   help="回报前用版本根值离线核验矩形证明")
    args = p.parse_args()
    if args.db:
        sys.exit(run_local(args))
    sys.exit(run_http(args))


if __name__ == "__main__":
    main()
