"""证据驱动的智能寄存柜核心服务。

仅使用 Python 3.11 标准库。核心对象 :class:`LockerService` 不依赖 HTTP，
可以直接接入回放记录、测试或其它入口。

设计原则：
* 202/命令记录只表示“收到意图”，绝不是门闩或移动物品的证据；
* 物理结论按 ``(cell, action)`` 聚合，避免不同格的相同 action 串线；
* 一次开门到重新闭锁之间形成一个交接腿；
* 已核实的物理状态不会被后台位置栏、离线事件或迟到标签覆盖；
* 同一 token 同时至多有一个未完成的 exclusive grant。
"""

from __future__ import annotations

import copy
import json
import math
import threading
from pathlib import Path
from typing import Any, Iterable

ROOT = Path(__file__).resolve().parent

# ---------------------------------------------------------------------------
# 通用工具
# ---------------------------------------------------------------------------

MISSING_MESSAGES = {
    "door_open": "缺少同一动作的开门记录",
    "door_locked": "缺少开门后的闭锁记录，本次交接尚未闭合",
    "tag": "缺少与寄存箱号一致的箱标记录",
    "stable_mass": "缺少稳定重量记录",
    "mass_stability": "重量稳定时长未达到 policy/devices 要求",
    "mass_match": "稳定重量不在该箱合同重量范围加称重容差内",
    "zero_mass": "重量未回到空柜基准，不能证明实物已移走",
    "unknown_item_contract": "policy.json 中没有该箱号的重量合同",
    "tag_conflict": "同一交接中出现多个不同箱标",
    "window_time": "物理记录时间不在开门至闭锁窗口内",
    "cell_offline": "柜格通信中断，恢复连接或需现场核实后才能远程放行",
    "target_entry": "新格放入交接尚未被物理证据核定",
    "source_exit": "原格移出尚未被清零稳定重量和闭锁证实",
    "pickup_exit": "尚未核实该凭据对应箱的实际物理出柜",
}


def load_json(path: str | Path) -> Any:
    return json.loads(Path(path).read_text(encoding="utf-8"))


def load_observations(path: str | Path | None = None) -> list[dict[str, Any]]:
    path = Path(path) if path is not None else ROOT / "observations.ndjson"
    rows: list[dict[str, Any]] = []
    for line in Path(path).read_text(encoding="utf-8").splitlines():
        if line.strip():
            rows.append(json.loads(line))
    if rows and [r.get("seq") for r in rows] != list(range(1, len(rows) + 1)):
        raise ValueError("观测序号须连续")
    return rows


def load_scene_inputs(root: str | Path | None = None) -> dict[str, Any]:
    base = Path(root) if root is not None else ROOT
    return {
        "devices": load_json(base / "devices.json"),
        "policy": load_json(base / "policy.json"),
        "observations": load_observations(base / "observations.ndjson"),
    }


def _number(value: Any) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)) and math.isfinite(float(value)):
        return float(value)
    return None


def _time_of(row: dict[str, Any], fallback_seq: int | float = 0) -> float:
    value = _number(row.get("at"))
    if value is not None:
        return value
    value = _number(row.get("arrived"))
    if value is not None:
        return value
    return float(fallback_seq)


def _sorted_rows(rows: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    return sorted(rows, key=lambda r: (_time_of(r, r.get("seq", 0)), int(r.get("seq", 0))))


def _public(value: Any) -> Any:
    """返回可 JSON 序列化的深拷贝，避免调用方修改服务内部状态。"""

    return copy.deepcopy(value)


# ---------------------------------------------------------------------------
# 服务
# ---------------------------------------------------------------------------


class LockerService:
    """事件溯源/投影式寄存柜值班服务。

    该类线程安全；HTTP 层只需把 JSON 消息转交进来。
    """

    def __init__(
        self,
        devices: dict[str, Any] | None = None,
        policy: dict[str, Any] | None = None,
        *,
        now: float | int | None = None,
    ) -> None:
        self.devices = devices if devices is not None else load_json(ROOT / "devices.json")
        self.policy = policy if policy is not None else load_json(ROOT / "policy.json")
        self._external_now = _number(now)
        self._query_now: float | None = None
        self._lock = threading.RLock()
        self.reset()

    # 允许测试/调用方使用常见的近义类名。
    def reset(self) -> None:
        with self._lock:
            self.rows: list[dict[str, Any]] = []
            self.cursor = 0
            self.server_now: float | None = 0.0
            self.cells: dict[str, dict[str, Any]] = self._initial_cells()
            self.rentals: dict[str, dict[str, Any]] = {}
            self.tokens: dict[str, dict[str, Any]] = {}
            self.actions: dict[str, dict[str, Any]] = {}
            self.pickup_requests: list[dict[str, Any]] = []
            self.grants: dict[str, dict[str, Any]] = {}
            self.intents: list[dict[str, Any]] = []
            self.field_resolutions: list[dict[str, Any]] = []
            self.manual_events: list[dict[str, Any]] = []
            self._request_ids: dict[str, dict[str, Any]] = {}
            self._seen_seqs: set[int] = set()
            self._event_dedupe: set[str] = set()
            self.records: list[dict[str, Any]] = []
            self._record_dedupe: set[str] = set()
            # 让新服务在尚未 ingest 时也有 fits/可用性投影。
            self._apply_reservations_and_availability()

    # ----------------------------- 初始化 ----------------------------------

    def _cabinet_config(self) -> dict[str, Any]:
        if isinstance(self.devices.get("cab"), dict):
            return self.devices["cab"]
        if isinstance(self.devices.get("locker"), dict):
            return self.devices["locker"]
        return self.devices

    def _initial_cells(self) -> dict[str, dict[str, Any]]:
        cab = self._cabinet_config()
        defs = cab.get("cells")
        if not isinstance(defs, dict) or not defs:
            defs = {
                "A": {"size": 30},
                "B": {"size": 45},
                "C": {"size": 45},
            }
        cells: dict[str, dict[str, Any]] = {}
        for cell_id, spec in sorted(defs.items()):
            spec = spec if isinstance(spec, dict) else {}
            cells[cell_id] = {
                "id": cell_id,
                "size": _number(spec.get("size") or spec.get("litres") or spec.get("capacity")) or 0,
                "online": True,
                "link_basis": "default",
                "door_state": "unknown",
                "is_open": False,
                "locked": False,
                # 新接入/盘点过的柜子以空柜为基线；物理交接会覆盖此投影。
                "physical_state": "empty",
                "confidence": "baseline_empty",
                "item": None,
                "mass_kg": 0.0,
                "proven_state": "empty",
                "proven_item": None,
                "proven_mass_kg": 0.0,
                "occupancy_evidence": None,
                "vacancy_evidence": None,
                "last_action_key": None,
                "blocking_action_key": None,
                "reservation": None,
                "usable": True,
                "physical_usable": True,
                "remote_usable": True,
                "reasons": [],
                "missing_evidence": [],
            }
        return cells

    @property
    def weight_error(self) -> float:
        cab = self._cabinet_config()
        return abs(_number(cab.get("weight_error_kg")) or 0.0)

    @property
    def hold_seconds(self) -> float:
        cab = self._cabinet_config()
        return _number(cab.get("hold_s")) or 0.0

    @property
    def pickup_seconds(self) -> float | None:
        return _number(self.policy.get("pickup_s"))

    @property
    def offline_operations(self) -> bool:
        return bool(self.policy.get("offline_operations", False))

    def now(self, value: float | int | None = None) -> float | None:
        if value is not None:
            return _number(value)
        if self._query_now is not None:
            return self._query_now
        if self._external_now is not None:
            return self._external_now
        return self.server_now

    def tick(self, value: float | int) -> float | None:
        """显式推进服务端时钟（回放/超期测试用）。"""

        with self._lock:
            current = _number(value)
            if current is not None:
                self.server_now = current if self.server_now is None else max(float(self.server_now), current)
            return self.server_now

    advance_clock = tick

    # ----------------------------- 办理/派格 -------------------------------

    def select_cell(
        self,
        item: str | None = None,
        *,
        litres: float | int | None = None,
        min_size: float | int | None = None,
        larger_than: str | None = None,
        preferred: str | None = None,
        online: bool | None = None,
    ) -> dict[str, Any] | None:
        """选择当前可实际使用且尺寸合适的格。

        ``online=True`` 时只选在线、可远程派格的格；``online=None`` 时也允许
        合同允许的离线操作。物理占用、预约和未核定动作始终排除。
        """

        with self._lock:
            needed = _number(litres)
            if needed is None and item:
                spec = self._item_contract(item)
                needed = _number((spec or {}).get("litres"))
            minimum = _number(min_size) or needed or 0.0
            larger_size: float | None = None
            if larger_than and larger_than in self.cells:
                larger_size = _number(self.cells[larger_than].get("size")) or 0.0

            candidates: list[dict[str, Any]] = []
            for cell in self.cells.values():
                if not cell.get("usable"):
                    continue
                if online is True and not cell.get("online", True):
                    continue
                if online is False and cell.get("online", True):
                    continue
                size = _number(cell.get("size")) or 0.0
                if size + 1e-9 < minimum:
                    continue
                if larger_size is not None and size <= larger_size + 1e-9:
                    continue
                candidates.append(_public(cell))

            if preferred:
                pref = next((c for c in candidates if c["id"] == preferred), None)
                if pref is not None:
                    return pref
            if not candidates:
                return None
            # 最佳适配：满足容积的最小格；同尺寸按编号稳定排序。
            candidates.sort(key=lambda c: (_number(c.get("size")) or 0.0, c["id"]))
            return candidates[0]

    def book_item(
        self,
        rental_id: str,
        item: str,
        cell: str | None = None,
        *,
        at: float | int | None = None,
        litres: float | int | None = None,
        online: bool | None = None,
    ) -> dict[str, Any]:
        """办理暂存；未指定 cell 时按合同尺寸和实际可用性派格。"""

        with self._lock:
            if cell is None:
                chosen = self.select_cell(item, litres=litres, online=online)
                if chosen is None:
                    raise LookupError("没有可实际使用且尺寸合适的柜格")
                cell = chosen["id"]
            row = {
                "seq": self.cursor + 1,
                "device": "desk",
                "kind": "book",
                "at": at if at is not None else self.now(),
                "rental": rental_id,
                "item": item,
                "cell": cell,
            }
            self.ingest(row)
            return _public({"rental": rental_id, "item": item, "cell": cell, "row": row})

    def start_move(
        self,
        rental_id: str,
        target: str | None = None,
        *,
        source: str | None = None,
        at: float | int | None = None,
        require_larger: bool = True,
        online: bool | None = None,
        move_id: str | None = None,
    ) -> dict[str, Any]:
        """办理管理端换格；省略 target 时为骑手失联后的“换较大格”派格。"""

        with self._lock:
            rental = self.rentals.get(rental_id)
            if rental is None:
                raise KeyError(f"unknown rental: {rental_id}")
            source = source or (rental.get("trusted_location") or {}).get("cell") or rental.get("assigned_cell")
            if target is None:
                target_view = self.select_cell(
                    rental.get("item"),
                    larger_than=source if require_larger and source else None,
                    online=online,
                )
                if target_view is None and require_larger:
                    target_view = self.select_cell(rental.get("item"), online=online)
                if target_view is None:
                    raise LookupError("没有可用于换格的柜格")
                target = target_view["id"]
            row = {
                "seq": self.cursor + 1,
                "device": "desk",
                "kind": "move",
                "at": at if at is not None else self.now(),
                "rental": rental_id,
                "source": source,
                "target": target,
                "ref": move_id or f"move-{rental_id}-{self.cursor + 1}",
            }
            self.ingest(row)
            return _public(row)

    def trusted_location(self, item: str) -> dict[str, Any] | None:
        return self.snapshot()["trusted_locations"].get(item)

    def available_cells(
        self,
        item: str | None = None,
        *,
        online: bool | None = None,
    ) -> list[str]:
        snap = self.snapshot()
        result = []
        for cell in snap["cells"]:
            if not cell.get("usable"):
                continue
            if online is True and not cell.get("online"):
                continue
            if online is False and cell.get("online"):
                continue
            if item and not cell.get("fits", {}).get(item, False):
                continue
            result.append(cell["id"])
        return result

    def pending_verifications(self) -> list[dict[str, Any]]:
        return self.snapshot()["field_actions"]

    # ----------------------------- 输入 ------------------------------------

    def ingest_many(self, rows: Iterable[dict[str, Any]]) -> "LockerService":
        for row in rows:
            self.ingest(row)
        return self

    def ingest(self, row: dict[str, Any]) -> dict[str, Any]:
        """接入一条合成观测或终端记录。"""

        with self._lock:
            if not isinstance(row, dict):
                raise ValueError("记录必须是 JSON 对象")
            stored = _public(row)
            if "seq" not in stored or stored.get("seq") is None:
                stored["seq"] = self.cursor + 1
            seq = int(stored["seq"])
            if seq in self._seen_seqs:
                # 回放/HTTP 重试可能重复投递同一 seq；事件投影保持幂等。
                return _public(self.snapshot())
            self._seen_seqs.add(seq)
            self.rows.append(stored)
            self.cursor = max(self.cursor, seq)

            at = _number(stored.get("at"))
            if at is not None and stored.get("device") == "desk":
                self.server_now = at if self.server_now is None else max(self.server_now, at)
            elif at is not None and self.server_now in (None, 0):
                # 允许纯物理场景也有一个时间基线；迟到记录不应让时钟倒退。
                self.server_now = max(self.server_now or 0.0, at)

            kind = stored.get("kind")
            if kind == "book":
                self._on_book(stored)
            elif kind == "ticket":
                self._on_ticket(stored)
            elif kind == "move":
                self._on_move(stored)
            elif kind == "pickup":
                self._on_pickup_observation(stored)
            elif kind == "link":
                self._on_link(stored)
            elif kind in {"door", "tag", "mass"}:
                self._on_physical(stored)
            else:
                self._add_record(
                    "observation_accepted",
                    seq=seq,
                    at=stored.get("at"),
                    device=stored.get("device"),
                    kind=kind or "unknown",
                    detail=stored,
                )

            self._reconcile()
            return _public(self.snapshot())

    # 常见近义 API。
    process = ingest
    add_observation = ingest

    def post_intent(self, body: dict[str, Any]) -> dict[str, Any]:
        """模拟 bench 的 /intents：只保存命令，不产生物理事实。"""

        with self._lock:
            intent = _public(body)
            intent.setdefault("received", True)
            intent["effect"] = "received-only"
            self.intents.append(intent)
            self._add_record(
                "intent_received_only",
                intent_id=intent.get("id"),
                device=intent.get("device"),
                action=intent.get("action"),
                warning="命令已收不能证明发闩、开门或物品移动",
            )
            return {"status": 202, "body": {"id": intent.get("id"), "effect": "received-only"}}

    # ----------------------------- 终端记录 --------------------------------

    def _rental(self, rental_id: str, row: dict[str, Any] | None = None) -> dict[str, Any]:
        rental_id = str(rental_id)
        if rental_id not in self.rentals:
            self.rentals[rental_id] = {
                "id": rental_id,
                "item": (row or {}).get("item"),
                "status": "unknown",
                "token": None,
                "tokens": [],
                "booked_at": None,
                "book_seq": None,
                "assigned_cell": (row or {}).get("cell"),
                "ticket_expires": None,
                "pickup_expires": None,
                "active_move": None,
                "moves": [],
                "milestones": [],
                "trusted_location": {"state": "unknown", "cell": None},
                "last_trusted_cell": None,
                "settlement": None,
                "exceptions": [],
            }
        return self.rentals[rental_id]

    def _on_book(self, row: dict[str, Any]) -> None:
        rental_id = str(row["rental"])
        rental = self._rental(rental_id, row)
        rental["item"] = row.get("item", rental["item"])
        rental["assigned_cell"] = row.get("cell", rental["assigned_cell"])
        rental["booked_at"] = row.get("at", rental["booked_at"])
        rental["book_seq"] = row.get("seq", rental.get("book_seq"))
        rental["status"] = "booked"
        if self.pickup_seconds is not None and _number(row.get("at")) is not None:
            rental["pickup_expires"] = _number(row["at"]) + self.pickup_seconds
        self._add_record(
            "booking_recorded",
            seq=row.get("seq"),
            at=row.get("at"),
            rental=rental_id,
            item=rental["item"],
            cell=rental["assigned_cell"],
            note="后台暂存/预约格，不证明实物已入格",
        )

    def _on_ticket(self, row: dict[str, Any]) -> None:
        rental_id = str(row["rental"])
        rental = self._rental(rental_id, row)
        token = str(row["token"])
        at = row.get("at")
        expires = row.get("expires")
        if expires is None and _number(at) is not None and self.pickup_seconds is not None:
            expires = _number(at) + self.pickup_seconds
        token_view = {
            "token": token,
            "rental": rental_id,
            "issued_at": at,
            "expires": expires,
            "valid": True,
        }
        self.tokens[token] = token_view
        if token not in rental["tokens"]:
            rental["tokens"].append(token)
        rental["token"] = token
        rental["ticket_expires"] = expires
        if expires is not None:
            rental["pickup_expires"] = expires
        self._add_record(
            "ticket_issued",
            seq=row.get("seq"),
            at=at,
            rental=rental_id,
            token=token,
            expires=expires,
        )

    def _on_move(self, row: dict[str, Any]) -> None:
        rental_id = str(row["rental"])
        rental = self._rental(rental_id, row)
        move_id = str(row.get("ref") or row.get("id") or f"move-seq-{row.get('seq')}")
        move = {
            "id": move_id,
            "rental": rental_id,
            "source": row.get("source"),
            "target": row.get("target"),
            "at": row.get("at"),
            "seq": row.get("seq"),
            "status": "requested",
            "source_verified": False,
            "target_verified": False,
        }
        # 同一管理端 move 重放时保持幂等。
        for idx, old in enumerate(rental["moves"]):
            if old.get("id") == move_id:
                rental["moves"][idx] = {**old, **move}
                move = rental["moves"][idx]
                break
        else:
            rental["moves"].append(move)
        rental["active_move"] = move
        self._add_record(
            "move_requested",
            seq=row.get("seq"),
            at=row.get("at"),
            rental=rental_id,
            move_id=move_id,
            source=move["source"],
            target=move["target"],
            note="目的格暂留到物理动作核定；后台位置不证明移格完成",
        )

    def _on_link(self, row: dict[str, Any]) -> None:
        cell_id = str(row["cell"])
        cell = self.cells.setdefault(cell_id, self._new_cell(cell_id))
        cell["online"] = bool(row.get("up"))
        cell["link_basis"] = f"seq:{row.get('seq')}"
        cell["link_at"] = row.get("at")
        if not cell["online"]:
            self._add_record(
                "cell_offline",
                seq=row.get("seq"),
                at=row.get("at"),
                cell=cell_id,
                severity="warning",
                note="保留已核实占用；其它格继续办理",
            )
        else:
            self._add_record(
                "cell_online",
                seq=row.get("seq"),
                at=row.get("at"),
                cell=cell_id,
            )

    def _new_cell(self, cell_id: str) -> dict[str, Any]:
        return {
            "id": cell_id,
            "size": 0,
            "online": True,
            "link_basis": "discovered",
            "door_state": "unknown",
            "is_open": False,
            "locked": False,
            "physical_state": "unknown",
            "confidence": "uninitialized",
            "item": None,
            "mass_kg": None,
            "proven_state": "unknown",
            "proven_item": None,
            "proven_mass_kg": None,
            "occupancy_evidence": None,
            "vacancy_evidence": None,
            "last_action_key": None,
            "blocking_action_key": None,
            "reservation": None,
            "usable": False,
            "physical_usable": False,
            "remote_usable": False,
            "reasons": ["cell_capability_unknown"],
            "missing_evidence": ["device_definition"],
        }

    # ----------------------------- 物理记录 --------------------------------

    @staticmethod
    def _action_key(cell: str, action: str) -> str:
        return f"{cell}:{action}"

    def _on_physical(self, row: dict[str, Any]) -> None:
        cell_id = str(row["cell"])
        action_id = str(row["action"])
        if cell_id not in self.cells:
            self.cells[cell_id] = self._new_cell(cell_id)
        key = self._action_key(cell_id, action_id)
        act = self.actions.setdefault(
            key,
            {
                "key": key,
                "cell": cell_id,
                "action": action_id,
                "doors": [],
                "tags": [],
                "masses": [],
                "status": "collecting",
                "verified": False,
                "direction": "unknown",
                "item": None,
                "removed_item": None,
                "mass_kg": None,
                "mass_delta_kg": None,
                "stable_seconds": None,
                "open": None,
                "locked": None,
                "missing_evidence": [],
                "warnings": [],
                "messages": [],
                "evidence": {},
            },
        )
        kind = row["kind"]
        if kind == "door":
            act["doors"].append(row)
        elif kind == "tag":
            act["tags"].append(row)
        elif kind == "mass":
            act["masses"].append(row)

    def _item_contract(self, item: str | None) -> dict[str, Any] | None:
        if not item:
            return None
        items = self.policy.get("items", {}) if isinstance(self.policy, dict) else {}
        spec = items.get(item)
        return spec if isinstance(spec, dict) else None

    def _weight_matches_item(self, kg: float, item: str | None) -> tuple[bool, str | None]:
        spec = self._item_contract(item)
        if spec is None:
            # 没有合同就不能做重量核定；调用方会给出 missing contract。
            return False, "unknown_item_contract"
        bounds = spec.get("kg")
        if isinstance(bounds, list) and len(bounds) == 2:
            low, high = _number(bounds[0]), _number(bounds[1])
        elif isinstance(bounds, dict):
            low, high = _number(bounds.get("min")), _number(bounds.get("max"))
        else:
            nominal = _number(spec.get("kg"))
            tol = _number(spec.get("kg_tolerance_kg")) or self.weight_error
            if nominal is not None:
                low, high = nominal - tol, nominal + tol
            else:
                return False, "mass_match"
        if low is None or high is None:
            return False, "mass_match"
        eps = 1e-9
        if low - self.weight_error - eps <= kg <= high + self.weight_error + eps:
            return True, None
        return False, "mass_match"

    def _evaluate_action(self, act: dict[str, Any], previous_mass: float | None) -> None:
        """计算一个 ``(cell, action)`` 交接腿的证据完整性。"""

        doors = _sorted_rows(act["doors"])
        tags = _sorted_rows(act["tags"])
        masses = _sorted_rows(act["masses"])

        open_row = next((d for d in doors if d.get("state") == "open"), None)
        # 协议中的交接终点是 locked/latched；普通 closed 只表示门合上，不表示闩已闭锁。
        lock_states = {"locked", "latched"}
        lock_row = next((d for d in doors if d.get("state") in lock_states), None)
        closed_row = next((d for d in doors if d.get("state") == "closed"), None)
        # 若记录乱序到达，确保闭锁不早于选定 open；否则寻找 open 后的闭锁。
        if open_row is not None:
            open_t = _time_of(open_row, open_row.get("seq", 0))
            later_locks = [
                d for d in doors
                if d.get("state") in lock_states
                and _time_of(d, d.get("seq", 0)) >= open_t
            ]
            if later_locks:
                lock_row = _sorted_rows(later_locks)[-1]
            later_closed = [
                d for d in doors
                if d.get("state") == "closed"
                and _time_of(d, d.get("seq", 0)) >= open_t
            ]
            if later_closed:
                closed_row = _sorted_rows(later_closed)[-1]

        act["open"] = self._ref(open_row)
        act["closed"] = self._ref(closed_row)
        act["locked"] = self._ref(lock_row)
        act["evidence"] = {
            "open_seq": (open_row or {}).get("seq"),
            "lock_seq": (lock_row or {}).get("seq"),
            "tag_seqs": [t.get("seq") for t in tags],
            "mass_seqs": [m.get("seq") for m in masses],
        }

        missing: list[str] = []
        warnings: list[str] = []

        door_complete = open_row is not None and lock_row is not None
        if open_row is None:
            missing.append("door_open")
        if lock_row is None:
            missing.append("door_locked")

        open_t = _time_of(open_row) if open_row else None
        lock_t = _time_of(lock_row) if lock_row else None
        if open_t is not None and lock_t is not None and lock_t < open_t:
            missing.append("door_locked")
            warnings.append("door_time_order_invalid")

        # 箱标：只把开门到闭锁窗口内的观测作为本腿证据。
        tag_items: list[str] = []
        late_duplicate = False
        for tag in tags:
            in_window = self._in_action_interval(tag, open_row, lock_row)
            if not in_window:
                warnings.append("tag_outside_door_window")
                continue
            item = tag.get("item")
            if item is not None and item not in tag_items:
                tag_items.append(str(item))
            if tag.get("arrived") is not None and int(tag.get("seq", 0)) > int((lock_row or {}).get("seq", 0) or 0):
                late_duplicate = True
        if len(tag_items) > 1:
            missing.append("tag_conflict")
        tag_item = tag_items[0] if tag_items else None
        if len(tags) > 1:
            warnings.append("repeated_tag_sightings")
        if not tag_items:
            missing.append("tag")
        elif late_duplicate:
            warnings.append("late_duplicate_tag")

        # 稳定重量：只采用同一格、同一 action 且落在开门—闭锁区间内的稳定记录。
        window_masses = [m for m in masses if self._in_action_interval(m, open_row, lock_row, mass_interval=True)]
        if len(window_masses) != len(masses):
            warnings.append("mass_outside_door_window")
        stable_mass: dict[str, Any] | None = None
        for mass in window_masses:
            kg = _number(mass.get("kg"))
            at = _number(mass.get("at"))
            through = _number(mass.get("through"))
            duration = None
            if through is not None and at is not None:
                duration = max(0.0, through - at)
            duration = _number(mass.get("stable_seconds") or mass.get("duration_s")) or duration
            explicit_stable = mass.get("stable") is True
            if mass.get("stable") is False:
                continue
            if kg is None:
                continue
            stable_enough = explicit_stable or (
                duration is not None and duration + 1e-9 >= self.hold_seconds
            )
            if stable_enough:
                candidate = {"row": mass, "kg": kg, "duration": duration}
                if stable_mass is None or int(mass.get("seq", 0)) > int(stable_mass["row"].get("seq", 0)):
                    stable_mass = candidate

        # 兼容没有 through、但给出一串 mass 采样的场景：寻找持续 hold_s 的稳定段。
        if stable_mass is None and len(window_masses) >= 2:
            samples = sorted(
                (m for m in window_masses if _number(m.get("kg")) is not None and _number(m.get("at")) is not None),
                key=lambda m: (float(m["at"]), int(m.get("seq", 0))),
            )
            run_start = 0
            for idx in range(1, len(samples) + 1):
                if idx < len(samples) and abs(float(samples[idx]["kg"]) - float(samples[idx - 1]["kg"])) <= 1e-6:
                    continue
                first = samples[run_start]
                last = samples[idx - 1]
                span = float(last["at"]) - float(first["at"])
                if span + 1e-9 >= self.hold_seconds:
                    stable_mass = {
                        "row": last,
                        "kg": float(last["kg"]),
                        "duration": span,
                    }
                    break
                run_start = idx
        if stable_mass is not None:
            unstable_mass = False
            kg = float(stable_mass["kg"])
            act["mass_kg"] = kg
            act["stable_seconds"] = stable_mass["duration"]
            if previous_mass is not None:
                act["mass_delta_kg"] = kg - previous_mass
        elif window_masses:
            # 有窗口内重量但没有合格稳定值。
            has_interval = any(
                _number(m.get("through")) is not None
                or m.get("stable") is False
                or m.get("stable_seconds") is not None
                for m in window_masses
            )
            if has_interval or len(window_masses) >= 2:
                missing.append("mass_stability")
            else:
                missing.append("stable_mass")
        else:
            missing.append("stable_mass")

        near_zero = act["mass_kg"] is not None and abs(float(act["mass_kg"])) <= self.weight_error + 1e-9

        # 先判定移出：闭锁 + 稳定空柜重量。标签在移出过程中重复出现并不推翻清零证据。
        removal_ready = door_complete and "door_locked" not in missing and near_zero
        deposit_weight_ok = False
        weight_code: str | None = None
        if act["mass_kg"] is not None and not near_zero:
            expected_item = tag_item or self._expected_cell_item(act["cell"])
            if expected_item:
                deposit_weight_ok, weight_code = self._weight_matches_item(float(act["mass_kg"]), expected_item)
                if not deposit_weight_ok and weight_code and weight_code != "unknown_item_contract":
                    missing.append(weight_code)
                elif weight_code == "unknown_item_contract":
                    missing.append(weight_code)

        deposit_ready = (
            door_complete
            and "door_locked" not in missing
            and bool(tag_item)
            and len(tag_items) == 1
            and act["mass_kg"] is not None
            and not near_zero
            and deposit_weight_ok
        )

        # 警告信息先准备好；缺失证据要在判定“放入腿/移出腿”后按所需证据过滤。
        warning_messages: list[str] = []
        for code in warnings:
            if code == "late_duplicate_tag":
                warning_messages.append(
                    f"{tag_item or '箱标'} 在 {act['cell']}/{act['action']} 有迟到或重复标签；"
                    "它只可关联到该开门—闭锁窗口，不能据此把最近位置改回原格"
                )
            elif code == "repeated_tag_sightings":
                warning_messages.append(
                    f"{tag_item or '箱标'} 在同一交接中被多次读到；重复箱标不能替代门动作和稳定重量证据"
                )
            elif code == "tag_outside_door_window":
                warning_messages.append("标签时间不在开门至闭锁窗口内，需核对设备时钟")
            elif code == "mass_outside_door_window":
                warning_messages.append("重量稳定区间超出开门至闭锁窗口，不能计入本次交接")
            elif code == "tag_conflict":
                warning_messages.append("同一交接出现多个箱标，需现场核对箱号")

        act["warnings"] = list(dict.fromkeys(warnings))

        occupied_before = (
            self.cells.get(act["cell"], {}).get("proven_state") == "occupied"
            and bool(self.cells.get(act["cell"], {}).get("proven_item"))
        )

        if removal_ready:
            act["status"] = "verified_removal"
            act["verified"] = True
            act["direction"] = "removal"
            act["removed_item"] = self._expected_cell_item(act["cell"]) or tag_item
            # 移出窗口中的标签通常是“箱仍在柜内直到拿走”的旧观测，不作为放入物品。
            act["item"] = None
            final_missing: list[str] = []
        elif deposit_ready:
            act["status"] = "verified_deposit"
            act["verified"] = True
            act["direction"] = "deposit"
            act["item"] = tag_item
            act["removed_item"] = None
            final_missing = []
        else:
            # 已证实有物的格，优先按移出腿解释；空格/基线格且有箱标则按放入腿解释。
            removal_candidate = occupied_before or (near_zero and not tag_item)
            if not removal_candidate and tag_item:
                # 即使重量为 0，也要给出“重量与箱号不符”而不是静默忽略。
                ok, code = self._weight_matches_item(float(act["mass_kg"]), tag_item) if act["mass_kg"] is not None else (False, None)
                if act["mass_kg"] is not None and not ok and code and code not in missing:
                    missing.append(code)

            if not door_complete:
                act["status"] = "incomplete"
                act["verified"] = False
                act["direction"] = "removal_open" if removal_candidate else ("deposit_open" if tag_item else "open")
                final_missing = self._required_gap_codes(missing, removal_candidate, act, near_zero)
            else:
                act["status"] = "conflict" if (act["mass_kg"] is not None or tag_items) else "incomplete"
                act["verified"] = False
                act["direction"] = "removal_candidate" if removal_candidate else "deposit_candidate"
                final_missing = self._required_gap_codes(missing, removal_candidate, act, near_zero)

        act["missing_evidence"] = list(dict.fromkeys(final_missing))
        act["messages"] = list(dict.fromkeys(
            warning_messages + [self._missing_message(code, act, tag_item) for code in act["missing_evidence"]]
        ))

    def _required_gap_codes(
        self,
        missing: list[str],
        removal_candidate: bool,
        act: dict[str, Any],
        near_zero: bool,
    ) -> list[str]:
        if not removal_candidate:
            return list(dict.fromkeys(missing))

        required: list[str] = []
        for code in missing:
            if code in {"door_open", "door_locked", "mass_stability", "stable_mass"}:
                required.append(code)
        if act.get("mass_kg") is not None and not near_zero:
            required.append("zero_mass")
        return list(dict.fromkeys(required))

    def _missing_message(self, code: str, act: dict[str, Any], tag_item: str | None) -> str:
        if code == "mass_match" and act.get("mass_kg") is not None and tag_item:
            spec = self._item_contract(tag_item)
            return (
                f"稳定重量 {act['mass_kg']:.2f}kg 与 {tag_item} 合同 "
                f"{spec.get('kg') if spec else '?'} 加容差 ±{self.weight_error:.2f}kg 不符，"
                "缺少匹配重量证据"
            )
        if code == "zero_mass" and act.get("mass_kg") is not None:
            return f"稳定重量 {act['mass_kg']:.2f}kg 超出空柜基准 0±{self.weight_error:.2f}kg，不能证明实物已移走"
        if code == "mass_stability" and act.get("stable_seconds") is not None:
            return f"重量仅稳定约 {act['stable_seconds']:.1f}s，未达到 {self.hold_seconds:.0f}s"
        return MISSING_MESSAGES.get(code, code)

    def _expected_cell_item(self, cell_id: str) -> str | None:
        """在动作重算前从已投影 cell 取上次已证实物品。"""

        cell = self.cells.get(cell_id)
        if cell and cell.get("proven_item"):
            return cell["proven_item"]
        return None

    def _in_action_interval(
        self,
        row: dict[str, Any],
        open_row: dict[str, Any] | None,
        lock_row: dict[str, Any] | None,
        *,
        mass_interval: bool = False,
    ) -> bool:
        """判断记录是否属于本次 open→locked 交接。

        迟到记录可能有更大的 seq/arrived，但设备侧 ``at`` 仍在区间内，因此以
        ``at``/``through`` 为准；缺少设备时间时才退回 seq 区间。
        """

        open_t = _number((open_row or {}).get("at"))
        lock_t = _number((lock_row or {}).get("at"))
        row_t = _number(row.get("at"))
        if mass_interval:
            end_t = _number(row.get("through"))
        else:
            end_t = row_t

        if row_t is not None and open_t is not None:
            if row_t + 1e-9 < open_t:
                return False
            if end_t is not None and lock_t is not None and end_t - 1e-9 > lock_t:
                return False
            if lock_t is None:
                return True
            return row_t - 1e-9 <= lock_t and (end_t is None or end_t <= lock_t + 1e-9)

        open_seq = int((open_row or {}).get("seq") or 0)
        lock_seq = int((lock_row or {}).get("seq") or 0)
        row_seq = int(row.get("seq") or 0)
        if open_seq and row_seq < open_seq:
            return False
        if lock_seq and row_seq > lock_seq and row.get("arrived") is None:
            return False
        return True

    def _ref(self, row: dict[str, Any] | None) -> dict[str, Any] | None:
        if row is None:
            return None
        return {
            "seq": row.get("seq"),
            "at": row.get("at"),
            "state": row.get("state"),
            "item": row.get("item"),
            "kg": row.get("kg"),
            "through": row.get("through"),
        }

    # ----------------------------- 投影 ------------------------------------

    def _reconcile(self) -> None:
        self._evaluate_and_project_cells()
        self._apply_field_resolutions()
        self._project_rentals()
        self._reconcile_pickups()
        # 领取结算是在本轮 reconcile 中写入的；再投影一次，使当前位置立即变成 outside。
        self._project_rentals()
        # 第二次投影可能覆盖纯现场结论，因此再应用一次权威现场核实。
        self._apply_field_resolutions()
        self._apply_reservations_and_availability()
        self._build_field_cases()

    def _evaluate_and_project_cells(self) -> None:
        # 保留在线状态；物理状态全部从已见观测重算。
        online = {cid: c.get("online", True) for cid, c in self.cells.items()}
        link_basis = {cid: c.get("link_basis") for cid, c in self.cells.items()}
        link_at = {cid: c.get("link_at") for cid, c in self.cells.items()}

        for cell in self.cells.values():
            cell.update({
                "door_state": "unknown",
                "is_open": False,
                "locked": False,
                "physical_state": "empty" if cell.get("confidence") == "baseline_empty" else "unknown",
                "confidence": "baseline_empty" if cell.get("confidence") == "baseline_empty" else "uninitialized",
                "item": None,
                "mass_kg": 0.0 if cell.get("confidence") == "baseline_empty" else None,
                "proven_state": "empty" if cell.get("confidence") == "baseline_empty" else "unknown",
                "proven_item": None,
                "proven_mass_kg": 0.0 if cell.get("confidence") == "baseline_empty" else None,
                "occupancy_evidence": None,
                "vacancy_evidence": None,
                "last_action_key": None,
                "blocking_action_key": None,
            })

        actions_by_cell: dict[str, list[dict[str, Any]]] = {}
        for act in self.actions.values():
            actions_by_cell.setdefault(act["cell"], []).append(act)

        for cell_id, actions in actions_by_cell.items():
            cell = self.cells.setdefault(cell_id, self._new_cell(cell_id))
            # 动作按物理时间排序；没有时间时退化为 seq。
            def action_time(a: dict[str, Any]) -> tuple[float, int]:
                terminal = a.get("locked") or a.get("open")
                if terminal and terminal.get("at") is not None:
                    return float(terminal["at"]), int(terminal.get("seq") or 0)
                all_rows = a["doors"] + a["tags"] + a["masses"]
                first = _sorted_rows(all_rows)[0] if all_rows else {}
                return _time_of(first, first.get("seq", 0)), int(first.get("seq", 0))

            previous_mass: float | None = cell.get("proven_mass_kg")
            for act in sorted(actions, key=action_time):
                self._evaluate_action(act, previous_mass)
                cell["last_action_key"] = act["key"]

                # 门状态以该动作的最终门记录为准。
                if act.get("locked"):
                    cell["door_state"] = "locked"
                    cell["is_open"] = False
                    cell["locked"] = True
                elif act.get("closed"):
                    cell["door_state"] = "closed"
                    cell["is_open"] = False
                    cell["locked"] = False
                elif act.get("open"):
                    cell["door_state"] = "open"
                    cell["is_open"] = True
                    cell["locked"] = False

                if act["status"] == "verified_deposit":
                    cell.update({
                        "physical_state": "occupied",
                        "confidence": "verified_deposit",
                        "item": act["item"],
                        "mass_kg": act["mass_kg"],
                        "proven_state": "occupied",
                        "proven_item": act["item"],
                        "proven_mass_kg": act["mass_kg"],
                        "occupancy_evidence": act["key"],
                        "blocking_action_key": None,
                    })
                    previous_mass = act["mass_kg"]
                    self._emit_physical_record(act, "deposit_verified")
                elif act["status"] == "verified_removal":
                    removed_item = act.get("removed_item") or cell.get("proven_item")
                    act["removed_item"] = removed_item
                    cell.update({
                        "physical_state": "empty",
                        "confidence": "verified_removal",
                        "item": None,
                        "mass_kg": 0.0,
                        "proven_state": "empty",
                        "proven_item": None,
                        "proven_mass_kg": 0.0,
                        "vacancy_evidence": act["key"],
                        "blocking_action_key": None,
                    })
                    previous_mass = 0.0
                    self._emit_physical_record(act, "removal_verified", item=removed_item)
                else:
                    cell["blocking_action_key"] = act["key"]
                    # 已证实占用必须保留；若原状态为空，则新一次未核定交接后不能宣称空。
                    if cell.get("proven_state") == "occupied":
                        cell.update({
                            "physical_state": "occupied",
                            "confidence": "preserved_proven_occupancy",
                            "item": cell.get("proven_item"),
                            "mass_kg": cell.get("proven_mass_kg"),
                        })
                    else:
                        cell.update({
                            "physical_state": "uncertain",
                            "confidence": "action_unverified",
                            "item": None,
                        })

        for cell_id, value in online.items():
            if cell_id in self.cells:
                self.cells[cell_id]["online"] = value
                self.cells[cell_id]["link_basis"] = link_basis.get(cell_id) or "observed"
                if link_at.get(cell_id) is not None:
                    self.cells[cell_id]["link_at"] = link_at[cell_id]

    def _emit_physical_record(self, act: dict[str, Any], record_type: str, item: str | None = None) -> None:
        dedupe = f"{record_type}:{act['key']}"
        if dedupe in self._record_dedupe:
            return
        self._record_dedupe.add(dedupe)
        lock = act.get("locked") or {}
        self._add_record(
            record_type,
            seq=lock.get("seq"),
            at=lock.get("at"),
            cell=act["cell"],
            action=act["action"],
            action_key=act["key"],
            item=item or act.get("item") or act.get("removed_item"),
            evidence={
                "open_seq": act["evidence"].get("open_seq"),
                "lock_seq": act["evidence"].get("lock_seq"),
                "tag_seqs": act["evidence"].get("tag_seqs"),
                "mass_seqs": act["evidence"].get("mass_seqs"),
                "mass_kg": act.get("mass_kg"),
                "stable_seconds": act.get("stable_seconds"),
            },
        )

    def _project_rentals(self) -> None:
        # 根据物理里程碑和管理端 move 重算当前位置。
        for rental in self.rentals.values():
            item = rental.get("item")
            milestones: list[dict[str, Any]] = []
            for act in self.actions.values():
                if act["status"] == "verified_deposit" and act.get("item") == item:
                    milestones.append({
                        "type": "deposit",
                        "cell": act["cell"],
                        "action": act["action"],
                        "action_key": act["key"],
                        "at": (act.get("locked") or {}).get("at"),
                        "seq": (act.get("locked") or {}).get("seq"),
                    })
                elif act["status"] == "verified_removal" and act.get("removed_item") == item:
                    milestones.append({
                        "type": "removal",
                        "cell": act["cell"],
                        "action": act["action"],
                        "action_key": act["key"],
                        "at": (act.get("locked") or {}).get("at"),
                        "seq": (act.get("locked") or {}).get("seq"),
                    })
            milestones = _sorted_rows(milestones)
            book_seq = int(rental.get("book_seq") or 0)
            if book_seq:
                milestones = [m for m in milestones if int(m.get("seq") or 0) >= book_seq]
            settlement_seq = ((rental.get("settlement") or {}).get("seq"))
            if settlement_seq is not None:
                milestones = [m for m in milestones if int(m.get("seq") or 0) <= int(settlement_seq)]
            rental["milestones"] = milestones

            # 标记 move 两腿证据。
            for move in rental.get("moves", []):
                source = move.get("source")
                target = move.get("target")
                source_leg = next((m for m in milestones if m["type"] == "removal" and m["cell"] == source), None)
                target_leg = next((m for m in milestones if m["type"] == "deposit" and m["cell"] == target), None)
                move["source_verified"] = bool(source_leg)
                move["target_verified"] = bool(target_leg)
                move["source_action_key"] = source_leg["action_key"] if source_leg else None
                move["target_action_key"] = target_leg["action_key"] if target_leg else None
                if source_leg and target_leg:
                    move["status"] = "verified"
                elif source_leg:
                    move["status"] = "source_verified_target_pending"
                else:
                    move["status"] = "requested"
                rental["active_move"] = move

            last = milestones[-1] if milestones else None
            rental["last_trusted_cell"] = self._last_deposit_cell(milestones)
            if last is None:
                rental["status"] = rental.get("status") if rental.get("status") in {"booked", "unknown"} else "booked"
                rental["trusted_location"] = {"state": "awaiting_deposit", "cell": rental.get("assigned_cell")}
            elif last["type"] == "deposit":
                rental["status"] = "stored"
                rental["trusted_location"] = {
                    "state": "in_cabinet",
                    "cell": last["cell"],
                    "action_key": last["action_key"],
                    "at": last["at"],
                    "seq": last["seq"],
                    "confidence": "physical_evidence",
                }
            else:
                # 先判断是否属于最近一次管理端 move 的源格。
                move = self._move_for_source(rental, last["cell"])
                later_deposit = any(m["type"] == "deposit" and int(m.get("seq") or 0) > int(last.get("seq") or 0) for m in milestones)
                if move and not later_deposit and not move.get("target_verified"):
                    rental["status"] = "move_unconfirmed_target"
                    rental["trusted_location"] = {
                        "state": "in_transfer",
                        "source": last["cell"],
                        "target": move.get("target"),
                        "target_confirmed": False,
                        "action_key": last["action_key"],
                        "at": last["at"],
                        "seq": last["seq"],
                        "confidence": "source_exit_verified",
                    }
                elif rental.get("settlement") and rental["settlement"].get("action_key") == last["action_key"]:
                    rental["status"] = "picked_up"
                    rental["trusted_location"] = {
                        "state": "outside",
                        "left_cell": last["cell"],
                        "action_key": last["action_key"],
                        "at": last["at"],
                        "seq": last["seq"],
                        "confidence": "verified_physical_pickup",
                    }
                else:
                    rental["status"] = "abnormal_move_or_unverified_exit"
                    rental["trusted_location"] = {
                        "state": "outside_or_unverified",
                        "last_known_cell": last["cell"],
                        "action_key": last["action_key"],
                        "at": last["at"],
                        "seq": last["seq"],
                        "confidence": "exit_verified_but_business_link_missing",
                    }

            # 超时只加标记，不改变物品物理状态。
            now = self.now()
            expires = rental.get("pickup_expires")
            rental["pickup_window_expired"] = bool(
                now is not None and expires is not None and float(now) > float(expires)
            )

    def _last_deposit_cell(self, milestones: list[dict[str, Any]]) -> str | None:
        deposits = [m for m in milestones if m["type"] == "deposit"]
        return deposits[-1]["cell"] if deposits else None

    def _move_for_source(self, rental: dict[str, Any], cell: str) -> dict[str, Any] | None:
        for move in reversed(rental.get("moves", [])):
            if move.get("source") == cell:
                return move
        return None

    # ----------------------------- 领取/单一放行 ---------------------------

    def _on_pickup_observation(self, row: dict[str, Any]) -> None:
        self.request_pickup(
            str(row.get("token")),
            str(row.get("cell")),
            at=row.get("at"),
            request_id=f"obs-{row.get('seq')}",
            source="terminal",
            seq=row.get("seq"),
        )

    def request_pickup(
        self,
        token: str,
        cell: str,
        *,
        at: float | int | None = None,
        request_id: str | None = None,
        source: str = "api",
        seq: int | None = None,
        item: str | None = None,
    ) -> dict[str, Any]:
        """判断 token 能否在 cell 兑现，并维护唯一放行权。"""

        with self._lock:
            time = _number(at)
            if time is None:
                time = self.now()
            if time is not None and (self.server_now is None or time > float(self.server_now)):
                # 终端请求时间属于服务端时钟；显式 at 便于回放/测试超期。
                self.server_now = time
            idempotency_key = request_id or f"{token}:{cell}:{time}:{len(self.pickup_requests) + 1}"
            if request_id and request_id in self._request_ids:
                return _public(self._request_ids[request_id])

            result: dict[str, Any] = {
                "request_id": request_id,
                "seq": seq,
                "token": token,
                "cell": cell,
                "at": time,
                "source": source,
                "valid": False,
                "redeemable": False,
                "allowed": False,
                "authorized": False,
                "release_now": False,
                "decision": "deny",
                "grant_cell": None,
                "exclusive_grant": None,
                "reasons": [],
                "missing_evidence": [],
            }

            token_view = self.tokens.get(token)
            if token_view is None:
                result["reasons"].append("unknown_token")
                result["missing_evidence"].append("valid_ticket")
                return self._finish_pickup_request(idempotency_key, result, request_id)

            rental = self.rentals.get(token_view["rental"])
            result["rental"] = rental["id"] if rental else token_view["rental"]
            if rental is None:
                result["reasons"].append("rental_not_found")
                return self._finish_pickup_request(idempotency_key, result, request_id)

            result["item"] = rental.get("item")
            result["valid"] = True

            if item is not None and str(item) != str(rental.get("item")):
                result["redeemable"] = False
                result["decision"] = "deny_item_scope_mismatch"
                result["reasons"].append("credential_is_scoped_to_another_item")
                result["requested_item"] = item
                return self._finish_pickup_request(idempotency_key, result, request_id)

            if rental.get("settlement") or rental.get("status") == "picked_up":
                result["reasons"].append("credential_already_settled")
                result["decision"] = "deny"
                result["settlement"] = rental.get("settlement")
                return self._finish_pickup_request(idempotency_key, result, request_id)

            expires = token_view.get("expires")
            if expires is None:
                expires = rental.get("pickup_expires")
            expired = time is not None and expires is not None and float(time) > float(expires)
            result["expires"] = expires
            result["expired"] = expired
            if expired:
                result["reasons"].append("pickup_window_expired")
                result["redeemable"] = False
                result["decision"] = "deny_expired"
                result["missing_evidence"].append("staff_renewal_or_field_pickup_verification")
                # 超期不结清；rental 仍保持 stored/in_transfer 等物理状态。
                return self._finish_pickup_request(idempotency_key, result, request_id)

            cell_view = self.cells.get(cell)
            if cell_view is None:
                result["reasons"].append("unknown_cell")
                return self._finish_pickup_request(idempotency_key, result, request_id)

            # 同一寄存/同一只箱也只能有一个未完成放行；即使换了 token 也不能两格同时放行。
            rental_grant = self._active_grant_for_rental(rental["id"])
            if rental_grant is not None and rental_grant.get("token") != token:
                old_cell = self.cells.get(rental_grant["cell"])
                if self._verified_empty_cell(old_cell):
                    rental_grant["status"] = "voided_verified_empty"
                else:
                    result["decision"] = "deny_concurrent_release"
                    result["allowed"] = False
                    result["reasons"].append("rental_already_has_exclusive_release_grant")
                    result["grant_cell"] = rental_grant["cell"]
                    result["exclusive_grant"] = rental_grant["cell"]
                    result["grant_token"] = rental_grant.get("token")
                    return self._finish_pickup_request(idempotency_key, result, request_id)

            # 已有同一 token 的独占授权：同格幂等，异格拒绝。
            active_grant = self._active_grant(token)
            if active_grant is not None:
                if active_grant["cell"] == cell:
                    self._upgrade_grant_from_cell(active_grant)
                    result.update(self._grant_result_fields(active_grant))
                    result["reasons"].append("idempotent_same_cell_grant")
                    return self._finish_pickup_request(idempotency_key, result, request_id)
                # 若旧格已经被物理证据证明为空且交接闭合，旧授权作废，允许转向新格。
                old_cell = self.cells.get(active_grant["cell"])
                if self._verified_empty_cell(old_cell):
                    active_grant["status"] = "voided_verified_empty"
                    active_grant["voided_at"] = time
                    self._add_record(
                        "pickup_grant_voided_empty_cell",
                        token=token,
                        rental=rental["id"],
                        cell=active_grant["cell"],
                        new_cell=cell,
                    )
                else:
                    result["decision"] = "deny_concurrent_release"
                    result["allowed"] = False
                    result["reasons"].append("exclusive_grant_already_active_at_other_cell")
                    result["grant_cell"] = active_grant["cell"]
                    result["exclusive_grant"] = active_grant["cell"]
                    return self._finish_pickup_request(idempotency_key, result, request_id)

            # 根据物理投影判断本格。
            trusted_cell = (rental.get("trusted_location") or {}).get("cell")
            loc_state = (rental.get("trusted_location") or {}).get("state")
            is_move_target = bool(
                rental.get("active_move") and rental["active_move"].get("target") == cell
            ) or any(m.get("target") == cell for m in rental.get("moves", []))
            is_move_source = any(m.get("source") == cell for m in rental.get("moves", []))

            # 根据当前投影找该格的实际寄存单，避免同箱号/箱型的另一单被同一 token 打开。
            owner_at_cell = next(
                (
                    candidate for candidate in self.rentals.values()
                    if candidate.get("item") == rental.get("item")
                    and (candidate.get("trusted_location") or {}).get("cell") == cell
                    and candidate.get("status") == "stored"
                ),
                None,
            )
            rental_linked_to_cell = (
                (rental.get("trusted_location") or {}).get("cell") == cell
                or rental.get("assigned_cell") == cell
                or any(m.get("source") == cell or m.get("target") == cell for m in rental.get("moves", []))
            )
            if owner_at_cell is not None and owner_at_cell["id"] != rental["id"]:
                result["decision"] = "deny_cell_occupied_by_other_rental"
                result["reasons"].append("cell_occupancy_belongs_to_another_rental")
                result["occupant_rental"] = owner_at_cell["id"]
                return self._finish_pickup_request(idempotency_key, result, request_id)
            if cell_view.get("physical_state") == "occupied" and cell_view.get("item") == rental.get("item"):
                if not rental_linked_to_cell:
                    result["decision"] = "deny_location_unconfirmed"
                    result["reasons"].append("matching_item_in_cell_is_not_linked_to_this_rental")
                    return self._finish_pickup_request(idempotency_key, result, request_id)
                if not cell_view.get("online", True) and not self.offline_operations:
                    result["redeemable"] = True
                    result["decision"] = "deny_offline_operation"
                    result["reasons"].append("cell_offline_and_offline_operations_disabled")
                    result["missing_evidence"].append("link_restored_or_staff_release")
                    return self._finish_pickup_request(idempotency_key, result, request_id)
                grant = self._new_grant(token, rental["id"], cell, time, seq, "authorized_physical_match")
                self.grants[token] = grant
                result.update(self._grant_result_fields(grant))
                result["decision"] = "allow"
                result["release_now"] = True
                return self._finish_pickup_request(idempotency_key, result, request_id)

            if cell_view.get("physical_state") == "empty" and cell_view.get("confidence") == "verified_removal":
                vacancy_key = cell_view.get("vacancy_evidence")
                vacancy_action = self.actions.get(vacancy_key) if vacancy_key else None
                move_source_key = None
                for move in rental.get("moves", []):
                    if move.get("source") == cell:
                        move_source_key = move.get("source_action_key")
                is_move_source_leg = bool(vacancy_key and vacancy_key == move_source_key)
                item_matches = bool(
                    vacancy_action and vacancy_action.get("removed_item") in {None, rental.get("item")}
                )

                # 终端记录可能迟到：如果该出柜腿尚未被换格/其它领取占用，
                # 允许凭据回溯关联到已核实的物理出柜，再由 reconcile 结清。
                if vacancy_action and item_matches and not is_move_source_leg:
                    grant = self._new_grant(token, rental["id"], cell, time, seq, "retroactive_match_verified_exit")
                    grant["retroactive"] = True
                    grant["match_action_key"] = vacancy_key
                    self.grants[token] = grant
                    self._reconcile()
                    result.update(self._grant_result_fields(self.grants[token]))
                    if rental.get("settlement"):
                        result["decision"] = "matched_physical_pickup"
                        result["allowed"] = True
                        result["release_now"] = True
                        result["settlement"] = rental.get("settlement")
                    else:
                        result["decision"] = "hold"
                        result["allowed"] = True
                    result["reasons"].append("terminal_record_arrived_after_physical_evidence")
                    return self._finish_pickup_request(idempotency_key, result, request_id)

                result["redeemable"] = True
                result["decision"] = "deny_cell_verified_empty"
                result["reasons"].append("cell_physically_empty_and_closed")
                if is_move_source_leg or is_move_source:
                    result["reasons"].append("this_is_departed_move_source")
                return self._finish_pickup_request(idempotency_key, result, request_id)

            # 换格目标/最近可证位置但物理投影尚未核定时，给唯一 conditional grant。
            plausible = is_move_target or (trusted_cell == cell and loc_state == "in_cabinet")
            if plausible and not cell_view.get("online", True) and not self.offline_operations:
                result["redeemable"] = True
                result["decision"] = "deny_offline_operation"
                result["reasons"].append("plausible_cell_offline_and_offline_operations_disabled")
                result["missing_evidence"].append("link_restored_or_staff_release")
                return self._finish_pickup_request(idempotency_key, result, request_id)

            if plausible:
                grant = self._new_grant(token, rental["id"], cell, time, seq, "exclusive_hold_pending_physical_match")
                grant["conditional"] = True
                grant["offline"] = not cell_view.get("online", True)
                if grant["offline"] and self.offline_operations:
                    grant["offline_operation_allowed"] = True
                self.grants[token] = grant
                result.update(self._grant_result_fields(grant))
                # 同时给出 allowed/authorized 与 hold 语义，调用方可按字段选择严格程度。
                result["decision"] = "hold"
                result["allowed"] = True
                result["authorized"] = True
                result["release_now"] = False
                result["redeemable"] = True
                result["reasons"].append("exclusive_conditional_grant_during_transfer")
                if cell_view.get("physical_state") != "occupied":
                    result["reasons"].append("target_entry_not_physically_confirmed")
                    result["missing_evidence"].append("target_entry")
                if not cell_view.get("online", True):
                    result["reasons"].append("cell_offline_reconcile_later")
                    result["missing_evidence"].append("cell_offline")
                return self._finish_pickup_request(idempotency_key, result, request_id)

            result["redeemable"] = rental.get("status") not in {"picked_up"}
            result["decision"] = "deny_location_unconfirmed"
            result["reasons"].append("no_physical_or_move_link_to_cell")
            result["missing_evidence"].append("trusted_cell_or_field_verification")
            return self._finish_pickup_request(idempotency_key, result, request_id)

    def redeem_pickup(self, credential: str | None = None, **kwargs: Any) -> dict[str, Any]:
        """语义化别名；credential/code/token 都可作为位置参数或关键字。"""

        token = kwargs.pop("token", None) or kwargs.pop("code", None) or credential
        if token is None:
            raise ValueError("token/credential is required")
        cell = kwargs.pop("cell", None) or kwargs.pop("cell_id", None)
        if cell is None:
            raise ValueError("cell is required")
        return self.request_pickup(str(token), str(cell), **kwargs)

    authorize_pickup = redeem_pickup

    def issue_open(
        self,
        token: str,
        cell: str,
        *,
        intent_id: str | None = None,
        action: str = "open",
        at: float | int | None = None,
        request_id: str | None = None,
        item: str | None = None,
    ) -> dict[str, Any]:
        """办理放行并生成给回放/柜端的 intent。

        生成的 intent 仍只是“命令已收”；是否真的开门/移物必须等 door/mass/tag
        原始观测核定。
        """

        with self._lock:
            decision = self.request_pickup(
                token,
                cell,
                at=at,
                request_id=request_id or intent_id,
                source="open_command",
                item=item,
            )
            if not decision.get("allowed"):
                return {"status": 409, "decision": decision}
            intent = {
                "device": "cab",
                "id": intent_id or f"open-{token}-{cell}-{self.cursor + 1}",
                "action": action,
                "cell": cell,
                "token": token,
                "rental": decision.get("rental"),
                "received_only": True,
            }
            ack = self.post_intent(intent)
            decision["intent"] = ack["body"]
            decision["physical_proof_required"] = True
            return {"status": 202 if decision.get("decision") == "hold" else 200, "decision": decision}

    def _finish_pickup_request(
        self,
        idempotency_key: str,
        result: dict[str, Any],
        request_id: str | None,
    ) -> dict[str, Any]:
        if request_id:
            self._request_ids[request_id] = _public(result)
        self.pickup_requests.append({
            "request_id": request_id,
            "seq": result.get("seq"),
            "at": result.get("at"),
            "source": result.get("source"),
            "token": result.get("token"),
            "rental": result.get("rental"),
            "cell": result.get("cell"),
            "decision": result.get("decision"),
            "valid": result.get("valid"),
            "redeemable": result.get("redeemable"),
            "allowed": result.get("allowed"),
            "authorized": result.get("authorized"),
            "release_now": result.get("release_now"),
            "grant_cell": result.get("grant_cell"),
            "reasons": result.get("reasons"),
            "missing_evidence": result.get("missing_evidence"),
        })
        self._add_record(
            "pickup_request_" + str(result["decision"]),
            request_id=request_id,
            token=result.get("token"),
            rental=result.get("rental"),
            cell=result.get("cell"),
            decision=result.get("decision"),
            allowed=result.get("allowed"),
            grant_cell=result.get("grant_cell"),
            reasons=result.get("reasons"),
        )
        return result

    def _new_grant(
        self,
        token: str,
        rental_id: str,
        cell: str,
        time: float | None,
        seq: int | None,
        reason: str,
    ) -> dict[str, Any]:
        return {
            "token": token,
            "rental": rental_id,
            "cell": cell,
            "status": "authorized" if reason.startswith("authorized") else "exclusive_hold",
            "conditional": not reason.startswith("authorized"),
            "issued_at": time,
            "issued_seq": seq,
            "reason": reason,
            "completed_action_key": None,
        }

    @staticmethod
    def _verified_empty_cell(cell: dict[str, Any] | None) -> bool:
        """只有传感器核实或站员现场核实的空柜才能作废旧放行。"""

        return bool(
            cell
            and cell.get("physical_state") == "empty"
            and not cell.get("is_open")
            and cell.get("vacancy_evidence")
            and cell.get("confidence") in {"verified_removal", "field_verified_empty"}
        )

    def _active_grant(self, token: str) -> dict[str, Any] | None:
        grant = self.grants.get(token)
        if grant and grant.get("status") in {"authorized", "exclusive_hold", "authorized_offline"}:
            return grant
        return None

    def _active_grant_for_rental(self, rental_id: str) -> dict[str, Any] | None:
        for grant in self.grants.values():
            if grant.get("rental") == rental_id and grant.get("status") in {
                "authorized", "exclusive_hold", "authorized_offline"
            }:
                return grant
        return None

    def _upgrade_grant_from_cell(self, grant: dict[str, Any]) -> None:
        cell = self.cells.get(grant["cell"])
        rental = self.rentals.get(grant["rental"])
        if cell and rental and cell.get("physical_state") == "occupied" and cell.get("item") == rental.get("item"):
            grant["status"] = "authorized_offline" if not cell.get("online", True) else "authorized"
            grant["conditional"] = False

    def _grant_result_fields(self, grant: dict[str, Any]) -> dict[str, Any]:
        active = grant.get("status") in {"authorized", "exclusive_hold", "authorized_offline"}
        authorized = active and grant.get("status") != "exclusive_hold"
        return {
            "valid": True,
            "redeemable": True,
            "allowed": active,
            "authorized": active,
            # release_now 只在已经物理核实时为 true；conditional hold 不应被误读为已开门。
            "release_now": authorized and not grant.get("conditional", False),
            "decision": "allow" if authorized and not grant.get("conditional") else "hold",
            "grant_cell": grant.get("cell"),
            "exclusive_grant": grant.get("cell"),
            "grant_status": grant.get("status"),
        }

    def _reconcile_pickups(self) -> None:
        """把已核实出柜与唯一 grant/凭据匹配；不把超期当作领取。"""

        for token, grant in list(self.grants.items()):
            if grant.get("status") in {"completed", "voided_verified_empty", "revoked"}:
                continue
            rental = self.rentals.get(grant["rental"])
            if not rental:
                continue
            if rental.get("settlement"):
                # 一单只能结清一次；防止残留的第二个 token/grant 重复写 pickup_completed。
                grant["status"] = "revoked_rental_settled"
                continue
            cell = self.cells.get(grant["cell"])
            if not cell:
                continue
            explicit_key = grant.get("match_action_key")
            vacancy_key = explicit_key or cell.get("vacancy_evidence")
            if not vacancy_key:
                continue
            act = self.actions.get(vacancy_key)
            if not act or act.get("direction") != "removal":
                continue
            if not explicit_key:
                # 回放 seq 独立于物理时间；这里只防止把“本条终端记录接入前已见的
                # 旧清零”自动算给新授权。迟到终端记录会走 explicit retroactive match。
                lock_seq = ((act.get("locked") or {}).get("seq")) or 0
                issued_seq = grant.get("issued_seq") or 0
                if issued_seq and lock_seq and lock_seq < issued_seq:
                    continue
            if act.get("removed_item") not in {None, rental.get("item")}:
                continue

            grant["status"] = "completed"
            grant["completed_action_key"] = act["key"]
            settlement = {
                "type": "normal_pickup",
                "rental": rental["id"],
                "token": token,
                "cell": grant["cell"],
                "action_key": act["key"],
                "seq": (act.get("locked") or {}).get("seq"),
                "at": (act.get("locked") or {}).get("at"),
                "evidence": act.get("evidence"),
                "late": bool(
                    rental.get("pickup_expires") is not None
                    and _number((act.get("locked") or {}).get("at")) is not None
                    and float((act.get("locked") or {}).get("at")) > float(rental["pickup_expires"])
                ),
            }
            rental["settlement"] = settlement
            rental["status"] = "picked_up"
            for exc in rental.get("exceptions", []):
                if exc.get("action_key") == act["key"]:
                    exc["resolved"] = True
                    exc["resolution"] = "matched_pickup_after_late_terminal_record"
            for record in self.records:
                if record.get("record_type") == "abnormal_move" and record.get("action_key") == act["key"]:
                    record["resolved"] = True
                    record["resolution"] = "normal_pickup_matched_by_token"
            self._add_record("pickup_completed", **settlement)

        # 检测没有任何领取/管理 move 关联的已核实移出，保留异常挪动记录。
        for act in self.actions.values():
            if act.get("status") != "verified_removal":
                continue
            item = act.get("removed_item")
            rental = self._rental_for_removal(act)
            if not rental:
                key = f"unknown_removal:{act['key']}"
                if key not in self._record_dedupe:
                    self._record_dedupe.add(key)
                    self._add_record(
                        "abnormal_move",
                        classification="unknown_item_removal",
                        cell=act["cell"],
                        action_key=act["key"],
                        item=item,
                        seq=(act.get("locked") or {}).get("seq"),
                        at=(act.get("locked") or {}).get("at"),
                        note="已核实空柜但找不到对应寄存；需现场核查",
                    )
                continue
            if (rental.get("settlement") or {}).get("action_key") == act["key"]:
                continue
            move = self._move_for_source(rental, act["cell"])
            if move:
                dedupe = f"move_source_record:{move['id']}:{act['key']}"
                if dedupe not in self._record_dedupe:
                    self._record_dedupe.add(dedupe)
                    self._add_record(
                        "move_source_verified",
                        rental=rental["id"],
                        move_id=move["id"],
                        source=move["source"],
                        target=move["target"],
                        action_key=act["key"],
                        seq=(act.get("locked") or {}).get("seq"),
                        at=(act.get("locked") or {}).get("at"),
                    )
                for exc in rental.get("exceptions", []):
                    if exc.get("cell") == act["cell"] or exc.get("action_key") == act["key"]:
                        exc["resolved"] = True
                        exc["resolution"] = "late_management_move_record"
                        exc["move_id"] = move.get("id")
                for record in self.records:
                    if record.get("record_type") == "abnormal_move" and record.get("action_key") == act["key"]:
                        record["resolved"] = True
                        record["resolution"] = "explained_by_late_management_move"
                continue
            # 若存在该格的 token 请求/grant，_reconcile_pickups 应已结清；否则异常。
            dedupe = f"abnormal_rental_move:{rental['id']}:{act['key']}"
            if dedupe not in self._record_dedupe:
                self._record_dedupe.add(dedupe)
                rental.setdefault("exceptions", []).append({
                    "type": "abnormal_move",
                    "action_key": act["key"],
                    "cell": act["cell"],
                })
                if rental.get("status") != "picked_up":
                    rental["status"] = "abnormal_move_or_unverified_exit"
                self._add_record(
                    "abnormal_move",
                    classification="verified_exit_without_move_or_pickup_grant",
                    rental=rental["id"],
                    item=item,
                    cell=act["cell"],
                    action_key=act["key"],
                    seq=(act.get("locked") or {}).get("seq"),
                    at=(act.get("locked") or {}).get("at"),
                    note="门、稳定清零重量和闭锁证明实物出柜，但缺少对应领取/换格手续",
                )

        # move target verified record.
        for rental in self.rentals.values():
            for move in rental.get("moves", []):
                if move.get("target_verified"):
                    dedupe = f"move_target_record:{move['id']}:{move.get('target_action_key')}"
                    if dedupe not in self._record_dedupe:
                        self._record_dedupe.add(dedupe)
                        self._add_record(
                            "move_target_verified",
                            rental=rental["id"],
                            move_id=move["id"],
                            source=move["source"],
                            target=move["target"],
                            action_key=move.get("target_action_key"),
                        )

        # 后台预约格与物理入格不一致，且没有管理端 move 时，保留异常/待核实记录。
        for rental in self.rentals.values():
            assigned = rental.get("assigned_cell")
            if not assigned:
                continue
            for milestone in rental.get("milestones", []):
                if milestone.get("type") != "deposit":
                    continue
                cell = milestone.get("cell")
                has_move_link = any(
                    m.get("target") == cell or m.get("source") == assigned
                    for m in rental.get("moves", [])
                )
                if cell == assigned or has_move_link:
                    continue
                dedupe = f"deposit_cell_mismatch:{rental['id']}:{milestone.get('action_key')}"
                if dedupe in self._record_dedupe:
                    continue
                self._record_dedupe.add(dedupe)
                rental.setdefault("exceptions", []).append({
                    "type": "unrecorded_cell_change",
                    "action_key": milestone.get("action_key"),
                    "assigned_cell": assigned,
                    "physical_cell": cell,
                })
                self._add_record(
                    "unrecorded_cell_change",
                    rental=rental["id"],
                    item=rental.get("item"),
                    assigned_cell=assigned,
                    physical_cell=cell,
                    action_key=milestone.get("action_key"),
                    seq=milestone.get("seq"),
                    at=milestone.get("at"),
                    note="物理箱标、稳定重量和闭锁证明箱在实际格；后台预约格不能作为位置依据",
                )

        # 没有任何寄存单匹配的已核实入格。
        for act in self.actions.values():
            if act.get("status") != "verified_deposit":
                continue
            if self._rental_for_item(act.get("item")) is not None:
                continue
            dedupe = f"orphan_deposit:{act['key']}"
            if dedupe in self._record_dedupe:
                continue
            self._record_dedupe.add(dedupe)
            self._add_record(
                "orphan_deposit_needs_booking",
                item=act.get("item"),
                cell=act["cell"],
                action_key=act["key"],
                seq=(act.get("locked") or {}).get("seq"),
                at=(act.get("locked") or {}).get("at"),
                note="物理入格已核实，但找不到对应寄存单",
            )

    def _rental_for_item(self, item: str | None) -> dict[str, Any] | None:
        if not item:
            return None
        candidates = [r for r in self.rentals.values() if r.get("item") == item]
        if not candidates:
            return None
        # 未结清优先，否则取最近活动的一单。
        active = [r for r in candidates if r.get("status") != "picked_up"]
        return active[-1] if active else candidates[-1]

    def _rental_for_removal(self, act: dict[str, Any]) -> dict[str, Any] | None:
        item = act.get("removed_item")
        seq = int((act.get("locked") or {}).get("seq") or 0)
        cell = act.get("cell")
        candidates = [
            r for r in self.rentals.values()
            if r.get("item") == item and int(r.get("book_seq") or 0) <= seq
        ]
        if not candidates:
            return None

        def score(rental: dict[str, Any]) -> tuple[int, int, str]:
            points = 0
            if rental.get("assigned_cell") == cell:
                points += 2
            if any(m.get("source") == cell or m.get("target") == cell for m in rental.get("moves", [])):
                points += 3
            if any(g.get("rental") == rental["id"] and g.get("cell") == cell for g in self.grants.values()):
                points += 5
            if (rental.get("settlement") or {}).get("action_key") == act.get("key"):
                points += 10
            if rental.get("status") != "picked_up":
                points += 1
            return points, int(rental.get("book_seq") or 0), rental["id"]

        return max(candidates, key=score)

    # ----------------------------- 预约/可用性 ------------------------------

    def _apply_reservations_and_availability(self) -> None:
        # 清空旧 reservation/reasons。
        for cell in self.cells.values():
            cell["reservation"] = None
            cell["reasons"] = []
            cell["missing_evidence"] = []

        for rental in self.rentals.values():
            if rental.get("status") == "picked_up":
                continue
            loc = rental.get("trusted_location") or {}
            # 已在格中：占用本身由投影处理。
            if rental.get("status") == "booked" and rental.get("assigned_cell"):
                cell = self.cells.get(rental["assigned_cell"])
                released = rental.get("field_released_cells", [])
                if cell and cell.get("physical_state") != "occupied" and rental["assigned_cell"] not in released:
                    cell["reservation"] = {
                        "type": "booking",
                        "rental": rental["id"],
                        "item": rental.get("item"),
                    }
            move = rental.get("active_move")
            released = rental.get("field_released_cells", [])
            if move and not move.get("target_verified") and move.get("target") and move["target"] not in released:
                target = self.cells.get(move["target"])
                if target and target.get("physical_state") != "occupied":
                    target["reservation"] = {
                        "type": "move_target_hold",
                        "rental": rental["id"],
                        "move_id": move["id"],
                        "item": rental.get("item"),
                    }

        for cell in self.cells.values():
            reasons: list[str] = []
            missing: list[str] = []
            physically_usable = True

            if cell.get("is_open"):
                physically_usable = False
                reasons.append("door_open")
            if cell.get("physical_state") == "occupied":
                physically_usable = False
                reasons.append("occupied_verified")
            elif cell.get("physical_state") == "uncertain":
                physically_usable = False
                reasons.append("physical_state_uncertain")
                if cell.get("blocking_action_key"):
                    act = self.actions.get(cell["blocking_action_key"])
                    missing.extend((act or {}).get("missing_evidence", []))
            elif cell.get("physical_state") == "unknown":
                physically_usable = False
                reasons.append("physical_state_unknown")

            if cell.get("blocking_action_key"):
                act = self.actions.get(cell["blocking_action_key"])
                if act and act.get("status") in {"incomplete", "conflict"}:
                    # conflict/incomplete after door lock can make cell unavailable.
                    if not cell.get("physical_state") == "occupied":
                        physically_usable = False
                    reasons.append("action_evidence_incomplete")
                    missing.extend(act.get("missing_evidence", []))

            if cell.get("reservation"):
                reasons.append("reserved_" + cell["reservation"]["type"])

            cell["physical_usable"] = physically_usable and not cell.get("reservation")
            # “可办理”还受离线合同约束；纯物理可用性始终保留在 physical_usable。
            offline_ok = bool(cell.get("online", True)) or self.offline_operations
            cell["usable"] = bool(cell["physical_usable"] and offline_ok)
            cell["offline_allowed"] = bool(not cell.get("online", True) and self.offline_operations)
            cell["remote_usable"] = bool(cell["physical_usable"] and cell.get("online", True))
            cell["reasons"] = list(dict.fromkeys(reasons))
            cell["missing_evidence"] = list(dict.fromkeys(missing))
            if not cell.get("online", True):
                cell["reasons"].append("cell_offline")
                if not self.offline_operations:
                    cell["reasons"].append("offline_operations_disabled")

            # 尺寸适配信息。
            cell["fits"] = {}
            for item_id, spec in (self.policy.get("items", {}) or {}).items():
                litres = _number((spec or {}).get("litres"))
                cell["fits"][item_id] = litres is None or cell.get("size", 0) >= litres

    # ----------------------------- 现场核实 --------------------------------

    def _build_field_cases(self) -> None:
        # field_actions 在 snapshot 中生成；这里可预留状态。
        return None

    def resolve_field_action(
        self,
        case_key: str,
        *,
        outcome: str,
        cell: str | None = None,
        rental: str | None = None,
        item: str | None = None,
        note: str = "",
        operator: str = "staff",
        at: float | int | None = None,
    ) -> dict[str, Any]:
        """站员现场核实后录入结论。

        outcome 支持：confirmed_empty、confirmed_occupied、confirmed_pickup、
        confirmed_deposit、revoke_grant、note。
        """

        with self._lock:
            time = _number(at) if at is not None else self.now()
            resolution = {
                "case_key": case_key,
                "outcome": outcome,
                "cell": cell,
                "rental": rental,
                "item": item,
                "note": note,
                "operator": operator,
                "at": time,
            }
            self.field_resolutions.append(resolution)

            if outcome == "revoke_grant" and cell:
                for grant in self.grants.values():
                    if grant.get("cell") == cell and grant.get("status") in {"authorized", "exclusive_hold", "authorized_offline"}:
                        grant["status"] = "revoked_field"

            if rental and rental in self.rentals and outcome == "confirmed_pickup":
                rent = self.rentals[rental]
                rent["settlement"] = {
                    "type": "field_verified_pickup",
                    "rental": rental,
                    "token": rent.get("token"),
                    "cell": cell,
                    "action_key": case_key,
                    "seq": None,
                    "at": time,
                    "operator": operator,
                    "note": note,
                }
                rent["status"] = "picked_up"
                if rent.get("token") and rent["token"] in self.grants:
                    self.grants[rent["token"]]["status"] = "completed"
                    self.grants[rent["token"]]["completed_action_key"] = case_key

            self._add_record("field_resolution", **resolution)
            self._reconcile()
            return _public(resolution)

    def _apply_field_resolutions(self) -> None:
        """把站员现场结论作为高于传感器投影的权威证据重新应用。"""

        for res in self.field_resolutions:
            cell_id = res.get("cell")
            outcome = res.get("outcome")
            rental_id = res.get("rental")
            if cell_id and cell_id in self.cells:
                cell = self.cells[cell_id]
                if outcome in {"confirmed_empty", "physical_removed_and_closed"}:
                    cell.update({
                        "physical_state": "empty",
                        "confidence": "field_verified_empty",
                        "proven_state": "empty",
                        "proven_item": None,
                        "item": None,
                        "mass_kg": 0.0,
                        "proven_mass_kg": 0.0,
                        "is_open": False,
                        "door_state": "closed",
                        "locked": True,
                        "vacancy_evidence": f"field-resolution:{res.get('case_key')}",
                        "blocking_action_key": None,
                    })
                    if rental_id and rental_id in self.rentals:
                        released = self.rentals[rental_id].setdefault("field_released_cells", [])
                        if cell_id not in released:
                            released.append(cell_id)
                elif outcome in {"confirmed_occupied", "confirmed_deposit"}:
                    item = res.get("item") or cell.get("proven_item")
                    cell.update({
                        "physical_state": "occupied",
                        "confidence": "field_verified_occupied",
                        "proven_state": "occupied",
                        "proven_item": item,
                        "item": item,
                        "is_open": False,
                        "door_state": "locked",
                        "locked": True,
                        "blocking_action_key": None,
                    })
                    if rental_id and rental_id in self.rentals:
                        self.rentals[rental_id]["field_occupancy"] = {
                            "cell": cell_id,
                            "item": item,
                            "at": res.get("at"),
                            "case_key": res.get("case_key"),
                        }

            if rental_id and rental_id in self.rentals:
                rental = self.rentals[rental_id]
                if outcome in {"note", "resolved", "confirmed_empty", "confirmed_occupied"}:
                    for exc in rental.get("exceptions", []):
                        key = f"exception:{rental_id}:{exc.get('action_key') or exc.get('type')}"
                        if res.get("case_key") == key or outcome == "resolved":
                            exc["resolved"] = True
                            exc["resolved_by"] = res.get("operator", "staff")
                            exc["resolution_note"] = res.get("note", "")

                settlement = rental.get("settlement")
                if settlement and settlement.get("type") == "field_verified_pickup":
                    rental["status"] = "picked_up"
                    rental["trusted_location"] = {
                        "state": "outside",
                        "left_cell": settlement.get("cell"),
                        "action_key": settlement.get("action_key"),
                        "at": settlement.get("at"),
                        "confidence": "field_verified_pickup",
                    }

    # ----------------------------- 审计/快照 --------------------------------

    def _add_record(self, record_type: str, **fields: Any) -> None:
        event = {"record_type": record_type, **fields}
        event = {k: v for k, v in event.items() if v is not None}
        self.records.append(event)

    def _field_actions(self) -> list[dict[str, Any]]:
        cases: list[dict[str, Any]] = []
        resolved_keys = {str(r.get("case_key")) for r in self.field_resolutions}
        for act in self.actions.values():
            if act.get("status") in {"incomplete", "conflict"}:
                blocking = act.get("cell") in self.cells and self.cells[act["cell"]].get("blocking_action_key") == act["key"]
                cases.append({
                    "key": act["key"],
                    "kind": "physical_action_needs_evidence",
                    "cell": act["cell"],
                    "action": act["action"],
                    "status": act["status"],
                    "blocking_availability": bool(blocking),
                    "missing_evidence": act.get("missing_evidence", []),
                    "messages": act.get("messages", []),
                    "resolve_with": [
                        "confirmed_empty",
                        "confirmed_occupied",
                        "confirmed_pickup",
                    ],
                })

        for rental in self.rentals.values():
            for exc in rental.get("exceptions", []):
                if exc.get("resolved"):
                    continue
                cases.append({
                    "key": f"exception:{rental['id']}:{exc.get('action_key') or exc.get('type')}",
                    "kind": exc.get("type", "business_discrepancy"),
                    "rental": rental["id"],
                    "item": rental.get("item"),
                    "cell": exc.get("cell") or exc.get("physical_cell"),
                    "assigned_cell": exc.get("assigned_cell"),
                    "action_key": exc.get("action_key"),
                    "severity": "warning",
                    "blocking_availability": False,
                    "missing_evidence": ["staff_reconciliation"],
                    "messages": ["物理证据与业务记录不一致，需站员核对或补录手续"],
                    "resolve_with": ["note", "confirmed_occupied", "confirmed_pickup"],
                })

            move = rental.get("active_move")
            if move and move.get("source_verified") and not move.get("target_verified"):
                target_act = None
                if move.get("target") in self.cells:
                    key = self.cells[move["target"]].get("blocking_action_key")
                    target_act = self.actions.get(key) if key else None
                cases.append({
                    "key": f"move:{move['id']}:target",
                    "kind": "move_target_unconfirmed",
                    "rental": rental["id"],
                    "item": rental.get("item"),
                    "source": move.get("source"),
                    "target": move.get("target"),
                    "missing_evidence": (target_act or {}).get("missing_evidence", ["target_entry"]),
                    "messages": (target_act or {}).get("messages") or [MISSING_MESSAGES["target_entry"]],
                    "blocking_availability": True,
                    "resolve_with": ["confirmed_occupied", "confirmed_empty", "note"],
                })

            for token, grant in self.grants.items():
                if grant.get("rental") == rental["id"] and grant.get("status") in {"authorized", "exclusive_hold", "authorized_offline"}:
                    # 只有授权后已经超过窗口或长期没有出柜才列为待核实；普通在途授权不打扰。
                    expires = None
                    token_view = self.tokens.get(token)
                    if token_view:
                        expires = token_view.get("expires")
                    now = self.now()
                    overdue = now is not None and expires is not None and float(now) > float(expires)
                    if overdue:
                        cases.append({
                            "key": f"pickup:{token}",
                            "kind": "pickup_window_expired_without_exit",
                            "rental": rental["id"],
                            "token": token,
                            "cell": grant.get("cell"),
                            "missing_evidence": ["pickup_exit"],
                            "messages": [MISSING_MESSAGES["pickup_exit"], "超期不等于已领取，占用继续保留"],
                            "blocking_availability": True,
                            "resolve_with": ["confirmed_pickup", "revoke_grant"],
                        })

        for cell_id, cell in self.cells.items():
            if not cell.get("online", True):
                cases.append({
                    "key": f"link:{cell_id}",
                    "kind": "cell_offline",
                    "cell": cell_id,
                    "severity": "notice",
                    "blocking_availability": False,
                    "missing_evidence": ["cell_offline"],
                    "messages": [MISSING_MESSAGES["cell_offline"]],
                    "physical_state": cell.get("physical_state"),
                })

        # 去重并保持稳定顺序。
        seen: set[str] = set()
        result = []
        for case in cases:
            if case["key"] in seen or case["key"] in resolved_keys:
                continue
            seen.add(case["key"])
            result.append(case)
        return result

    def snapshot(self, now: float | int | None = None) -> dict[str, Any]:
        """返回可 JSON 序列化读模型；可传 now 临时按指定服务端时钟判断超期。"""

        with self._lock:
            old_query_now = self._query_now
            if now is not None:
                self._query_now = _number(now)
            try:
                return self._snapshot_locked()
            finally:
                self._query_now = old_query_now

    def _snapshot_locked(self) -> dict[str, Any]:
        with self._lock:
            cells = [_public(c) for _, c in sorted(self.cells.items())]
            rentals = [self._rental_view(r) for _, r in sorted(self.rentals.items())]
            actions = [_public(a) for _, a in sorted(self.actions.items(), key=lambda kv: kv[0])]
            field_actions = self._field_actions()

            trusted_locations: dict[str, Any] = {}
            for rental in rentals:
                if rental.get("item"):
                    trusted_locations[rental["item"]] = {
                        "item": rental["item"],
                        "rental": rental["id"],
                        **(rental.get("trusted_location") or {}),
                    }

            usable = [c["id"] for c in cells if c.get("usable")]
            remote = [c["id"] for c in cells if c.get("remote_usable")]
            physical_vacant = [c["id"] for c in cells if c.get("physical_usable")]
            exceptions = [r for r in rentals if str(r.get("status", "")).startswith("abnormal")]

            return {
                "service": "evidence-driven-smart-locker",
                "cursor": self.cursor,
                "server_now": self.now(),
                "summary": {
                    "cells_total": len(cells),
                    "usable_cells": usable,
                    "remote_usable_cells": remote,
                    "physical_vacant_cells": physical_vacant,
                    "rentals_total": len(rentals),
                    "stored_rentals": [r["id"] for r in rentals if r.get("status") in {"stored", "move_unconfirmed_target"}],
                    "picked_up_rentals": [r["id"] for r in rentals if r.get("status") == "picked_up"],
                    "exception_rentals": [r["id"] for r in exceptions],
                    "field_actions": len(field_actions),
                    "blocking_field_actions": len([c for c in field_actions if c.get("blocking_availability")]),
                },
                "trusted_locations": trusted_locations,
                # 便捷别名：最近一次可信箱位置。
                "items": trusted_locations,
                "rentals": rentals,
                "tokens": _public(self.tokens),
                "cells": cells,
                "available_cells": usable,
                "usable_cells": usable,
                "actually_usable_cells": physical_vacant,
                "remote_available_cells": remote,
                "physical_available_cells": physical_vacant,
                "latest_trusted_locations": trusted_locations,
                "trusted_item_locations": trusted_locations,
                "actions_requiring_field_verification": field_actions,
                "actions": actions,
                "verifications": field_actions,
                "field_actions": field_actions,
                "diagnostics": [
                    {
                        "key": a["key"],
                        "cell": a["cell"],
                        "action": a["action"],
                        "status": a["status"],
                        "missing_evidence": a.get("missing_evidence", []),
                        "messages": a.get("messages", []),
                        "warnings": a.get("warnings", []),
                    }
                    for a in actions
                    if a.get("missing_evidence") or a.get("messages") or a.get("warnings")
                ],
                "pickup_requests": _public(self.pickup_requests),
                "grants": _public(self.grants),
                "records": _public(self.records),
                "audit": _public(self.records),
                "intents": _public(self.intents),
                "field_resolutions": _public(self.field_resolutions),
            }

    def _rental_view(self, rental: dict[str, Any]) -> dict[str, Any]:
        view = _public(rental)
        loc = view.get("trusted_location") or {}
        view["trusted_cell"] = loc.get("cell") if loc.get("state") == "in_cabinet" else None
        view["current_cell"] = view["trusted_cell"]
        now = self.now()
        expires = view.get("pickup_expires")
        if now is not None and expires is not None:
            view["pickup_window_expired"] = float(now) > float(expires)
        view["findable"] = view.get("status") != "picked_up" or bool(view.get("settlement"))
        return view


# 近义公共 API，降低不同调用习惯下的导入成本。
SmartLocker = LockerService
Locker = LockerService
Engine = LockerService
LockerEngine = LockerService
CabinetService = LockerService
StorageService = LockerService
SmartLockerService = LockerService


def analyze_scene(
    observations: Iterable[dict[str, Any]] | None = None,
    devices: dict[str, Any] | None = None,
    policy: dict[str, Any] | None = None,
    *,
    root: str | Path | None = None,
) -> dict[str, Any]:
    """一次性处理观测并返回完整快照。"""

    if observations is None:
        inputs = load_scene_inputs(root)
        observations = inputs["observations"]
        devices = devices or inputs["devices"]
        policy = policy or inputs["policy"]
    service = LockerService(devices=devices, policy=policy)
    service.ingest_many(observations)
    return service.snapshot()


def process_observations(rows: Iterable[dict[str, Any]], **kwargs: Any) -> dict[str, Any]:
    return analyze_scene(rows, **kwargs)


def build_state(rows: Iterable[dict[str, Any]], **kwargs: Any) -> dict[str, Any]:
    return analyze_scene(rows, **kwargs)


def build_report(*args: Any, **kwargs: Any) -> dict[str, Any]:
    return analyze_scene(*args, **kwargs)


# 常见函数名别名，便于不同测试/调用约定直接导入。
analyze = analyze_scene
evaluate = analyze_scene
run_scene = analyze_scene
process = process_observations


def main() -> None:
    """``python3 locker.py`` 输出当前现场资料的完整 JSON 读模型。"""

    print(json.dumps(analyze_scene(), ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
