"""本地智能寄存柜 HTTP 服务。

标准库实现，不依赖 Flask/FastAPI。它可以直接读取 observations.ndjson 做一次性
投影，也可以通过 ``--bench http://127.0.0.1:8765`` 拉取 bench 回放记录。

示例：
    python3 service.py --report
    python3 service.py --listen 8800
    python3 service.py --listen 8800 --bench http://127.0.0.1:8765 --poll 1
"""

from __future__ import annotations

import argparse
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit
from urllib.request import urlopen

from locker import LockerService, load_json, load_observations, load_scene_inputs

ROOT = Path(__file__).resolve().parent


def create_service(
    scene: str | Path | None = None,
    devices_path: str | Path | None = None,
    policy_path: str | Path | None = None,
) -> LockerService:
    if scene is None and devices_path is None and policy_path is None:
        inputs = load_scene_inputs(ROOT)
        service = LockerService(inputs["devices"], inputs["policy"])
        service.ingest_many(inputs["observations"])
        return service

    devices = load_json(devices_path) if devices_path else load_json(ROOT / "devices.json")
    policy = load_json(policy_path) if policy_path else load_json(ROOT / "policy.json")
    service = LockerService(devices, policy)
    rows = load_observations(scene) if scene else load_observations(ROOT / "observations.ndjson")
    service.ingest_many(rows)
    return service


def fetch_json(url: str, timeout: float = 4.0) -> Any:
    with urlopen(url, timeout=timeout) as response:  # noqa: S310 - loopback/local URL
        return json.load(response)


def sync_from_bench(service: LockerService, base_url: str) -> int:
    """从 bench 拉取 cursor 之后的观测。返回新接入条数。"""

    base_url = base_url.rstrip("/")
    after = service.cursor
    payload = fetch_json(f"{base_url}/observations?after={after}&limit=100")
    items = payload.get("items", []) if isinstance(payload, dict) else []
    if items:
        service.ingest_many(items)
    return len(items)


def start_poller(service: LockerService, bench_url: str, interval: float) -> threading.Thread:
    stop = threading.Event()

    def loop() -> None:
        while not stop.wait(interval):
            try:
                sync_from_bench(service, bench_url)
            except Exception:
                # 回放端尚未启动或暂时不可用时，值班服务本身继续可用。
                pass

    thread = threading.Thread(target=loop, name="bench-sync", daemon=True)
    thread.start()
    thread.stop_event = stop  # type: ignore[attr-defined]
    return thread


def create_server(service: LockerService, host: str = "127.0.0.1", port: int = 8800) -> ThreadingHTTPServer:
    class Handler(BaseHTTPRequestHandler):
        server_version = "SmartLocker/1.0"

        def _send(self, status: int, body: Any) -> None:
            payload = json.dumps(body, ensure_ascii=False, indent=2).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(payload)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(payload)

        def _json_body(self) -> dict[str, Any] | list[Any] | None:
            size = int(self.headers.get("Content-Length") or 0)
            if size <= 0 or size > 2 * 1024 * 1024:
                return None
            raw = self.rfile.read(size)
            return json.loads(raw.decode("utf-8"))

        def log_message(self, fmt: str, *args: Any) -> None:
            # 测试和本地终端保持安静；需要调试时可改为 print。
            return

        def do_GET(self) -> None:  # noqa: N802
            url = urlsplit(self.path)
            path = url.path.rstrip("/") or "/"
            query = parse_qs(url.query)
            snap = service.snapshot()

            if path in {"/", "/health"}:
                self._send(200, {
                    "service": "evidence-driven-smart-locker",
                    "ok": True,
                    "cursor": snap["cursor"],
                    "usable_cells": snap["usable_cells"],
                    "field_actions": len(snap["field_actions"]),
                    "endpoints": [
                        "/state", "/cells", "/rentals", "/items", "/actions",
                        "/field-actions", "/diagnostics", "/observations",
                        "POST /pickups", "POST /ingest", "POST /resolve", "/intents",
                    ],
                })
            elif path in {"/state", "/snapshot", "/report", "/readback", "/api/state", "/api/report"}:
                now_raw = query.get("now", query.get("at", [None]))[0]
                try:
                    now_value = float(now_raw) if now_raw is not None else None
                except ValueError:
                    self._send(400, {"error": "now/at 必须是数字秒"})
                    return
                self._send(200, service.snapshot(now=now_value))
            elif path in {"/available-cells", "/availability", "/api/available-cells"}:
                item = query.get("item", [None])[0]
                online_raw = query.get("online", [None])[0]
                online = None if online_raw is None else online_raw.lower() in {"1", "true", "yes"}
                self._send(200, {
                    "items": service.available_cells(item, online=online),
                    "physical": service.snapshot()["physical_available_cells"],
                    "remote": service.snapshot()["remote_available_cells"],
                })
            elif path in {"/cells", "/api/cells"}:
                self._send(200, {"items": snap["cells"], "available": snap["available_cells"]})
            elif path.startswith("/cells/"):
                cell_id = path.rsplit("/", 1)[-1]
                cell = next((c for c in snap["cells"] if c["id"] == cell_id), None)
                self._send(200 if cell else 404, cell or {"error": "unknown_cell"})
            elif path in {"/rentals", "/api/rentals"}:
                self._send(200, {"items": snap["rentals"]})
            elif path.startswith("/rentals/"):
                rental_id = path.rsplit("/", 1)[-1]
                rental = next((r for r in snap["rentals"] if r["id"] == rental_id), None)
                self._send(200 if rental else 404, rental or {"error": "unknown_rental"})
            elif path.startswith("/tokens/"):
                token = path.rsplit("/", 1)[-1]
                view = snap["tokens"].get(token)
                if not view:
                    self._send(404, {"error": "unknown_token"})
                    return
                rental = next((r for r in snap["rentals"] if r["id"] == view["rental"]), None)
                self._send(200, {"token": view, "rental": rental, "grant": snap["grants"].get(token)})
            elif path in {"/items", "/locations", "/api/items"}:
                self._send(200, {"items": snap["trusted_locations"]})
            elif path.startswith("/items/"):
                item = path.rsplit("/", 1)[-1]
                view = snap["trusted_locations"].get(item)
                self._send(200 if view else 404, view or {"error": "unknown_item"})
            elif path in {"/actions", "/api/actions"}:
                self._send(200, {"items": snap["actions"]})
            elif path in {"/diagnostics", "/api/diagnostics"}:
                self._send(200, {"items": snap["diagnostics"]})
            elif path in {"/field-actions", "/verifications", "/pending", "/api/field-actions"}:
                self._send(200, {"items": snap["field_actions"]})
            elif path in {"/audit", "/records"}:
                self._send(200, {"items": snap["audit"]})
            elif path in {"/grants"}:
                self._send(200, {"items": snap["grants"]})
            elif path in {"/pickups", "/pickup-requests"}:
                self._send(200, {"items": snap["pickup_requests"]})
            elif path in {"/allocate", "/cells/allocate"}:
                item = query.get("item", [None])[0]
                litres = query.get("litres", [None])[0]
                online_raw = query.get("online", [None])[0]
                online = None if online_raw is None else online_raw.lower() in {"1", "true", "yes"}
                try:
                    litres_num = float(litres) if litres is not None else None
                except ValueError:
                    self._send(400, {"error": "litres 必须是数字"})
                    return
                cell = service.select_cell(item, litres=litres_num, online=online)
                self._send(200 if cell else 404, cell or {"error": "no_available_cell"})
            elif path == "/devices":
                self._send(200, service.devices)
            elif path == "/policy":
                self._send(200, service.policy)
            elif path == "/observations":
                try:
                    after = int(query.get("after", ["0"])[0])
                    limit = int(query.get("limit", ["100"])[0])
                    if after < 0 or not 1 <= limit <= 1000:
                        raise ValueError
                except ValueError:
                    self._send(400, {"error": "无效游标或 limit"})
                    return
                items = [r for r in service.rows if int(r.get("seq", 0)) > after][:limit]
                cursor = max((int(r["seq"]) for r in items), default=after)
                self._send(200, {"items": items, "cursor": cursor})
            else:
                self._send(404, {"error": "路径不存在", "path": path})

        def do_POST(self) -> None:  # noqa: N802
            url = urlsplit(self.path)
            path = url.path.rstrip("/") or "/"
            try:
                body = self._json_body()
            except (json.JSONDecodeError, ValueError):
                self._send(400, {"error": "JSON 无效"})
                return

            if path == "/intents":
                if not isinstance(body, dict) or not body.get("device") or not body.get("id") or not body.get("action"):
                    self._send(400, {"error": "消息缺少有效设备或动作标识"})
                    return
                result = service.post_intent(body)
                self._send(result["status"], result["body"])
                return

            if body is None:
                self._send(400, {"error": "请求体必须是 JSON 对象或数组"})
                return

            try:
                if path in {"/ingest", "/observations", "/api/observations"}:
                    rows: list[dict[str, Any]]
                    if isinstance(body, list):
                        rows = body
                    elif isinstance(body, dict) and isinstance(body.get("observations"), list):
                        rows = body["observations"]
                    else:
                        rows = [body]  # type: ignore[list-item]
                    service.ingest_many(rows)
                    self._send(202, {"accepted": len(rows), "cursor": service.cursor})
                    return

                if path in {"/pickup", "/api/pickup", "/pickups", "/api/pickups", "/redeem", "/api/redeem"}:
                    if not isinstance(body, dict) or not body.get("token") or not body.get("cell"):
                        self._send(400, {"error": "需要 token 和 cell"})
                        return
                    result = service.request_pickup(
                        str(body["token"]),
                        str(body["cell"]),
                        at=body.get("at"),
                        request_id=body.get("request_id") or body.get("id"),
                        source=str(body.get("source", "http")),
                        item=body.get("item") or body.get("box"),
                    )
                    status = 200 if result.get("allowed") else 409
                    # hold 已受理为独占授权，用 202 更贴近“稍后凭物理证据核定”。
                    if result.get("decision") == "hold":
                        status = 202
                    self._send(status, result)
                    return

                if path in {"/open", "/api/open", "/pickup/open", "/api/pickup/open", "/release"}:
                    if not isinstance(body, dict) or not body.get("token") or not body.get("cell"):
                        self._send(400, {"error": "需要 token 和 cell"})
                        return
                    outcome = service.issue_open(
                        str(body["token"]),
                        str(body["cell"]),
                        intent_id=body.get("intent_id") or body.get("id"),
                        action=str(body.get("action", "open")),
                        at=body.get("at"),
                        request_id=body.get("request_id"),
                        item=body.get("item") or body.get("box"),
                    )
                    self._send(outcome["status"], outcome["decision"])
                    return

                if path in {"/bookings", "/api/bookings", "/book", "/api/book", "/rentals"}:
                    if not isinstance(body, dict) or not body.get("rental") or not body.get("item"):
                        self._send(400, {"error": "需要 rental 和 item；cell 可省略以便自动派格"})
                        return
                    try:
                        result = service.book_item(
                            str(body["rental"]),
                            str(body["item"]),
                            body.get("cell"),
                            at=body.get("at"),
                            litres=body.get("litres"),
                            online=body.get("online"),
                        )
                    except LookupError as exc:
                        self._send(409, {"error": str(exc)})
                        return
                    self._send(201, {"accepted": True, **result})
                    return

                if path in {"/moves", "/api/moves", "/move", "/api/move"}:
                    if not isinstance(body, dict) or not body.get("rental"):
                        self._send(400, {"error": "需要 rental；target 可省略以自动选较大格"})
                        return
                    try:
                        row = service.start_move(
                            str(body["rental"]),
                            body.get("target"),
                            source=body.get("source"),
                            at=body.get("at"),
                            require_larger=bool(body.get("require_larger", True)),
                            online=body.get("online"),
                            move_id=body.get("id") or body.get("ref"),
                        )
                    except (LookupError, KeyError) as exc:
                        self._send(409, {"error": str(exc)})
                        return
                    self._send(201, {"accepted": True, "move": row})
                    return

                if path in {"/tickets", "/ticket"}:
                    if not isinstance(body, dict) or not body.get("rental") or not body.get("token"):
                        self._send(400, {"error": "需要 rental 和 token"})
                        return
                    service.ingest({"device": "desk", "kind": "ticket", **body})
                    self._send(201, {"accepted": True})
                    return

                if path in {"/resolve", "/field-actions/resolve", "/verifications/resolve"}:
                    if not isinstance(body, dict) or not body.get("case_key") or not body.get("outcome"):
                        self._send(400, {"error": "需要 case_key 和 outcome"})
                        return
                    result = service.resolve_field_action(
                        str(body["case_key"]),
                        outcome=str(body["outcome"]),
                        cell=body.get("cell"),
                        rental=body.get("rental"),
                        item=body.get("item"),
                        note=str(body.get("note", "")),
                        operator=str(body.get("operator", "staff")),
                        at=body.get("at"),
                    )
                    self._send(200, result)
                    return

                if path == "/sync":
                    bench_url = (body or {}).get("bench_url") if isinstance(body, dict) else None
                    if not bench_url:
                        self._send(400, {"error": "需要 bench_url"})
                        return
                    count = sync_from_bench(service, str(bench_url))
                    self._send(200, {"synced": count, "cursor": service.cursor})
                    return

                self._send(404, {"error": "路径不存在", "path": path})
            except KeyError as exc:
                self._send(400, {"error": "缺少字段", "field": str(exc)})
            except (TypeError, ValueError) as exc:
                self._send(400, {"error": "请求参数无效", "detail": str(exc)})

    return ThreadingHTTPServer((host, port), Handler)


def main() -> None:
    parser = argparse.ArgumentParser(description="证据驱动的本地智能寄存柜服务")
    parser.add_argument("--listen", "--port", dest="port", type=int, default=8800,
                        help="监听回环地址端口，默认 8800；--report 只输出报告")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--scene", type=Path, help="同格式 observations NDJSON")
    parser.add_argument("--devices", type=Path, help="devices.json 路径")
    parser.add_argument("--policy", type=Path, help="policy.json 路径")
    parser.add_argument("--report", action="store_true", help="输出 JSON 报告后退出")
    parser.add_argument("--bench", help="bench.py 回放端地址，例如 http://127.0.0.1:8765")
    parser.add_argument("--poll", type=float, default=0.0, help="拉取 bench 新记录的秒间隔")
    parser.add_argument("--sync-once", action="store_true", help="启动前从 bench 同步一次")
    args = parser.parse_args()

    service = create_service(args.scene, args.devices, args.policy)

    if args.bench and args.sync_once:
        try:
            sync_from_bench(service, args.bench)
        except Exception as exc:
            print(f"bench 首次同步失败：{exc}")

    if args.report:
        print(json.dumps(service.snapshot(), ensure_ascii=False, indent=2))
        return

    if args.bench and args.poll > 0:
        start_poller(service, args.bench, args.poll)

    server = create_server(service, args.host, args.port)
    actual_port = server.server_address[1]
    print(f"智能寄存柜服务监听 http://{args.host}:{actual_port}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
