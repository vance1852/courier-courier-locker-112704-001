"""本地设备资料回放。"""

import argparse
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from locker import LockerService, analyze_scene  # re-exported for callers

ROOT = Path(__file__).resolve().parent


def read(name):
    return json.loads((ROOT / name).read_text(encoding="utf-8"))


def observations(path=None):
    path = path or ROOT / "observations.ndjson"
    rows = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    if [r["seq"] for r in rows] != list(range(1, len(rows) + 1)):
        raise ValueError("观测序号须连续")
    return rows


def build_locker(rows=None):
    """用 bench 的 devices/policy/observations 构建设备证据服务。"""

    locker = LockerService(read("devices.json"), read("policy.json"))
    if rows is not None:
        locker.ingest_many(rows)
    return locker


def listen(rows, port):
    devices = read("devices.json")
    locker = build_locker(rows)

    class Handler(BaseHTTPRequestHandler):
        def reply(self, status, body):
            payload = json.dumps(body, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def do_GET(self):
            path = urlsplit(self.path)
            if path.path == "/devices":
                self.reply(200, devices)
                return
            if path.path in {"/state", "/snapshot", "/report", "/api/state"}:
                qs = parse_qs(path.query)
                now_raw = qs.get("now", qs.get("at", [None]))[0]
                try:
                    now_value = float(now_raw) if now_raw is not None else None
                except ValueError:
                    self.reply(400, {"error": "now/at 必须是数字秒"})
                    return
                self.reply(200, locker.snapshot(now=now_value))
                return
            if path.path in {"/cells", "/api/cells"}:
                snap = locker.snapshot()
                self.reply(200, {"items": snap["cells"], "available": snap["available_cells"]})
                return
            if path.path in {"/rentals", "/api/rentals"}:
                self.reply(200, {"items": locker.snapshot()["rentals"]})
                return
            if path.path in {"/items", "/locations"}:
                self.reply(200, {"items": locker.snapshot()["trusted_locations"]})
                return
            if path.path in {"/actions", "/diagnostics", "/field-actions", "/verifications", "/audit", "/records"}:
                snap = locker.snapshot()
                key = {
                    "/actions": "actions",
                    "/diagnostics": "diagnostics",
                    "/field-actions": "field_actions",
                    "/verifications": "field_actions",
                    "/audit": "audit",
                    "/records": "records",
                }[path.path]
                self.reply(200, {"items": snap[key]})
                return
            if path.path != "/observations":
                self.reply(404, {"error": "路径不存在"})
                return
            query = parse_qs(path.query)
            try:
                after = int(query.get("after", [0])[0])
                limit = int(query.get("limit", [16])[0])
                if after < 0 or not 1 <= limit <= 100:
                    raise ValueError
            except ValueError:
                self.reply(400, {"error": "无效游标"})
                return
            page = rows[after:after + limit]
            self.reply(200, {"items": page, "cursor": page[-1]["seq"] if page else after})

        def do_POST(self):
            path = urlsplit(self.path).path.rstrip("/") or "/"
            try:
                size = int(self.headers.get("Content-Length") or 0)
                if not 0 < size <= 65536:
                    raise ValueError
                data = json.loads(self.rfile.read(size))
                if not isinstance(data, dict):
                    raise ValueError
            except (json.JSONDecodeError, ValueError, TypeError):
                self.reply(400, {"error": "消息不是有效 JSON 或长度无效"})
                return

            if path in {"/open", "/pickup/open", "/release"}:
                if not data.get("token") or not data.get("cell"):
                    self.reply(400, {"error": "需要 token 和 cell"})
                    return
                outcome = locker.issue_open(
                    str(data["token"]),
                    str(data["cell"]),
                    intent_id=data.get("intent_id") or data.get("id"),
                    at=data.get("at"),
                    item=data.get("item") or data.get("box"),
                )
                self.reply(outcome["status"], outcome["decision"])
                return

            if path in {"/pickup", "/pickups", "/redeem"}:
                if not data.get("token") or not data.get("cell"):
                    self.reply(400, {"error": "需要 token 和 cell"})
                    return
                result = locker.request_pickup(
                    str(data["token"]),
                    str(data["cell"]),
                    at=data.get("at"),
                    request_id=data.get("request_id") or data.get("id"),
                    item=data.get("item") or data.get("box"),
                )
                status = 200 if result.get("allowed") else 409
                if result.get("decision") == "hold":
                    status = 202
                self.reply(status, result)
                return

            if path in {"/ingest", "/observations"}:
                incoming = data.get("observations") if isinstance(data.get("observations"), list) else [data]
                locker.ingest_many(incoming)
                self.reply(202, {"accepted": len(incoming), "cursor": locker.cursor})
                return

            if path != "/intents":
                self.reply(404, {"error": "路径不存在"})
                return

            try:
                if data["device"] not in devices or not all(
                    isinstance(data[k], str) and data[k] for k in ("id", "action")
                ):
                    raise ValueError
            except (KeyError, ValueError, TypeError):
                self.reply(400, {"error": "消息缺少有效设备或动作标识"})
                return
            locker.post_intent(data)
            self.reply(202, {"id": data["id"], "device": data["device"], "effect": "received-only"})

        def log_message(self, format, *args):
            pass

    return ThreadingHTTPServer(("127.0.0.1", port), Handler)


def main():
    cli = argparse.ArgumentParser(description="本地设备资料回放")
    cli.add_argument("--listen", type=int, help="回环地址的本机端口")
    cli.add_argument("--scene", type=Path, help="同格式的观测记录")
    args = cli.parse_args()
    events = observations(args.scene)
    if args.listen is None:
        print(f"读取 {len(read('devices.json'))} 个设备或来源，{len(events)} 条观测")
    else:
        with listen(events, args.listen) as server:
            print(f"监听 127.0.0.1:{server.server_port}", flush=True)
            try:
                server.serve_forever()
            except KeyboardInterrupt:
                pass


if __name__ == "__main__":
    main()
