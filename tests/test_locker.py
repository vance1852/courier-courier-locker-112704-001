"""证据驱动寄存柜服务的行为测试。"""

from __future__ import annotations

import json
import threading
import unittest
from pathlib import Path
from urllib.request import Request, urlopen

from locker import LockerService, analyze_scene, load_json, load_observations
from service import create_server

ROOT = Path(__file__).resolve().parent.parent
DEVICES = load_json(ROOT / "devices.json")
POLICY = load_json(ROOT / "policy.json")
ROWS = load_observations(ROOT / "observations.ndjson")


def service(prefix: int | None = None) -> LockerService:
    svc = LockerService(DEVICES, POLICY)
    svc.ingest_many(ROWS if prefix is None else ROWS[:prefix])
    return svc


class FullSceneTest(unittest.TestCase):
    def test_full_scene_trusted_locations_and_normal_pickup(self) -> None:
        snap = analyze_scene(ROWS, DEVICES, POLICY)

        k7 = snap["trusted_locations"]["K7"]
        self.assertEqual(k7["state"], "outside")
        self.assertEqual(k7["left_cell"], "B")
        self.assertEqual(k7["seq"], 26)

        k9 = snap["trusted_locations"]["K9"]
        self.assertEqual(k9["state"], "in_cabinet")
        self.assertEqual(k9["cell"], "A")

        s7 = next(r for r in snap["rentals"] if r["id"] == "S7")
        self.assertEqual(s7["status"], "picked_up")
        self.assertEqual(s7["settlement"]["type"], "normal_pickup")
        self.assertEqual(s7["settlement"]["evidence"]["lock_seq"], 26)
        self.assertFalse(s7["pickup_window_expired"])

        s9 = next(r for r in snap["rentals"] if r["id"] == "S9")
        self.assertEqual(s9["status"], "stored")
        self.assertEqual(s9["trusted_cell"], "A")

    def test_same_action_number_is_scoped_by_cell(self) -> None:
        snap = analyze_scene(ROWS, DEVICES, POLICY)
        a_x2 = next(a for a in snap["actions"] if a["cell"] == "A" and a["action"] == "x2")
        b_x2 = next(a for a in snap["actions"] if a["cell"] == "B" and a["action"] == "x2")
        self.assertEqual(a_x2["status"], "verified_removal")
        self.assertEqual(b_x2["status"], "verified_deposit")
        self.assertEqual(b_x2["item"], "K7")

    def test_source_exit_makes_a_physically_reusable_before_target_entry(self) -> None:
        snap = service(10).snapshot()
        cells = {c["id"]: c for c in snap["cells"]}
        self.assertEqual(cells["A"]["physical_state"], "empty")
        self.assertTrue(cells["A"]["locked"])
        self.assertTrue(cells["A"]["physical_usable"])
        self.assertIn("A", snap["physical_available_cells"])
        # B 是 move 目的格，在核定前暂留。
        self.assertIsNotNone(cells["B"]["reservation"])
        self.assertNotIn("B", snap["usable_cells"])

        # seq14 把 S9 办入 A 后，A 不再可分配。
        snap14 = service(14).snapshot()
        cells14 = {c["id"]: c for c in snap14["cells"]}
        self.assertEqual(cells14["A"]["reservation"]["type"], "booking")
        self.assertNotIn("A", snap14["usable_cells"])

    def test_late_duplicate_tag_does_not_move_location_back_to_a(self) -> None:
        before = service(26).snapshot()
        after = service(27).snapshot()
        self.assertEqual(before["trusted_locations"]["K7"]["state"], "outside")
        self.assertEqual(after["trusted_locations"]["K7"]["state"], "outside")
        a_x2 = next(a for a in after["actions"] if a["cell"] == "A" and a["action"] == "x2")
        self.assertIn("late_duplicate_tag", a_x2["warnings"])
        self.assertEqual(a_x2["missing_evidence"], [])

    def test_pickup_requests_are_not_allowed_in_two_cells(self) -> None:
        snap = service(23).snapshot()
        decisions = {(d["cell"]): d for d in snap["pickup_requests"]}
        self.assertFalse(decisions["A"]["allowed"])
        self.assertEqual(decisions["A"]["decision"], "deny_cell_verified_empty")
        self.assertTrue(decisions["B"]["allowed"])
        self.assertEqual(decisions["B"]["grant_cell"], "B")
        self.assertEqual(snap["grants"]["H2"]["cell"], "B")

        # 对同一 token 再请求 C，必须被独占授权拒绝；基线空柜不能作废旧格授权。
        early = service(13)
        early_c = early.request_pickup("H2", "C", at=24, request_id="c-early")
        self.assertEqual(early_c["decision"], "deny_concurrent_release")
        self.assertEqual(early_c["grant_cell"], "B")
        self.assertEqual(early.grants["H2"]["status"], "exclusive_hold")

        result = service(23).request_pickup("H2", "C", at=40, request_id="c-request")
        self.assertFalse(result["allowed"])
        self.assertEqual(result["decision"], "deny_concurrent_release")
        self.assertEqual(result["grant_cell"], "B")

    def test_expiry_does_not_settle_rental(self) -> None:
        svc = service(22)  # S7 stored B, H2 expires 188
        result = svc.request_pickup("H2", "B", at=189, request_id="late")
        self.assertEqual(result["decision"], "deny_expired")
        snap = svc.snapshot()
        s7 = next(r for r in snap["rentals"] if r["id"] == "S7")
        self.assertIsNone(s7["settlement"])
        self.assertTrue(s7["pickup_window_expired"])
        self.assertEqual(s7["status"], "stored")

    def test_offline_cell_keeps_projection_and_others_continue(self) -> None:
        snap = service(11).snapshot()
        cells = {c["id"]: c for c in snap["cells"]}
        self.assertFalse(cells["B"]["online"])
        self.assertTrue(cells["A"]["physical_usable"])
        self.assertTrue(cells["C"]["usable"])
        self.assertIn("C", snap["remote_available_cells"])

    def test_allocation_uses_physical_availability_size_and_online_filter(self) -> None:
        svc = service(27)
        # A occupied K9; B empty but offline; C empty and online.
        self.assertEqual(svc.select_cell("K9", online=True)["id"], "C")
        online_cells = svc.available_cells("K9", online=True)
        self.assertEqual(online_cells, ["C"])
        all_cells = svc.available_cells("K9")
        self.assertIn("B", all_cells)
        self.assertIn("C", all_cells)


class EvidenceGapTest(unittest.TestCase):
    def setUp(self) -> None:
        self.devices = {
            "cab": {"cells": {"A": {"size": 30}}, "weight_error_kg": 0.15, "hold_s": 2}
        }
        self.policy = {"items": {"K7": {"kg": [3.7, 4.2], "litres": 28}}, "pickup_s": 180}

    def _deposit_rows(self, **overrides) -> list[dict]:
        mass = {"seq": 4, "device": "cab", "kind": "mass", "at": 2, "through": 4,
                "cell": "A", "action": "x", "kg": 4.0}
        mass.update(overrides.pop("mass", {}))
        rows = [
            {"seq": 1, "device": "desk", "kind": "book", "at": 0, "rental": "S", "item": "K7", "cell": "A"},
            {"seq": 2, "device": "cab", "kind": "door", "at": 1, "cell": "A", "action": "x", "state": "open"},
            {"seq": 3, "device": "cab", "kind": "tag", "at": 2, "cell": "A", "action": "x", "item": "K7"},
            mass,
            {"seq": 5, "device": "cab", "kind": "door", "at": 5, "cell": "A", "action": "x", "state": "locked"},
        ]
        rows.extend(overrides.pop("extra", []))
        for key, value in overrides.items():
            if key == "lock_state":
                rows[-1]["state"] = value
        return rows

    def test_tag_and_weight_without_lock_are_not_deposit(self) -> None:
        rows = self._deposit_rows()[:-1]
        for i, row in enumerate(rows, 1):
            row["seq"] = i
        snap = analyze_scene(rows, self.devices, self.policy)
        action = snap["actions"][0]
        self.assertFalse(action["verified"])
        self.assertIn("door_locked", action["missing_evidence"])
        self.assertFalse(snap["cells"][0]["usable"])

    def test_missing_tag_is_reported(self) -> None:
        rows = [r for r in self._deposit_rows() if r.get("kind") != "tag"]
        for i, row in enumerate(rows, 1):
            row["seq"] = i
        snap = analyze_scene(rows, self.devices, self.policy)
        self.assertIn("tag", snap["actions"][0]["missing_evidence"])

    def test_unstable_weight_is_reported(self) -> None:
        rows = self._deposit_rows(mass={"at": 2, "through": 3})
        snap = analyze_scene(rows, self.devices, self.policy)
        self.assertIn("mass_stability", snap["actions"][0]["missing_evidence"])
        self.assertIn("稳定", snap["diagnostics"][0]["messages"][0])

    def test_weight_offset_reports_missing_zero_baseline_on_removal(self) -> None:
        rows = self._deposit_rows()
        rows += [
            {"seq": 6, "device": "cab", "kind": "door", "at": 6, "cell": "A", "action": "y", "state": "open"},
            {"seq": 7, "device": "cab", "kind": "mass", "at": 7, "through": 9, "cell": "A", "action": "y", "kg": 0.4},
            {"seq": 8, "device": "cab", "kind": "door", "at": 10, "cell": "A", "action": "y", "state": "locked"},
        ]
        snap = analyze_scene(rows, self.devices, self.policy)
        y = next(a for a in snap["actions"] if a["action"] == "y")
        self.assertEqual(y["status"], "conflict")
        self.assertIn("zero_mass", y["missing_evidence"])
        cell = snap["cells"][0]
        self.assertEqual(cell["physical_state"], "occupied")
        self.assertFalse(cell["usable"])

    def test_late_terminal_pickup_can_match_verified_exit(self) -> None:
        rows = self._deposit_rows()
        rows += [
            {"seq": 6, "device": "desk", "kind": "ticket", "at": 1, "rental": "S", "token": "T", "expires": 200},
            {"seq": 7, "device": "cab", "kind": "door", "at": 6, "cell": "A", "action": "y", "state": "open"},
            {"seq": 8, "device": "cab", "kind": "mass", "at": 7, "through": 9, "cell": "A", "action": "y", "kg": 0},
            {"seq": 9, "device": "cab", "kind": "door", "at": 10, "cell": "A", "action": "y", "state": "locked"},
            # 终端记录回放更晚，但业务时间在出柜闭锁前后。
            {"seq": 10, "device": "desk", "kind": "pickup", "at": 9, "token": "T", "cell": "A"},
        ]
        snap = analyze_scene(rows, self.devices, self.policy)
        rental = snap["rentals"][0]
        self.assertEqual(rental["status"], "picked_up")
        self.assertEqual(rental["settlement"]["type"], "normal_pickup")
        self.assertTrue(all(e.get("resolved") for e in rental.get("exceptions", [])))

    def test_field_empty_resolution_releases_cell_and_clears_pending_case(self) -> None:
        rows = self._deposit_rows(mass={"kg": 9.0})
        svc = LockerService(self.devices, self.policy)
        svc.ingest_many(rows)
        self.assertTrue(any(a["key"] == "A:x" for a in svc.pending_verifications()))
        svc.resolve_field_action("A:x", outcome="confirmed_empty", cell="A", rental="S")
        snap = svc.snapshot()
        cell = snap["cells"][0]
        self.assertTrue(cell["usable"])
        self.assertEqual(cell["confidence"], "field_verified_empty")
        self.assertFalse(any(a["key"] == "A:x" for a in snap["field_actions"]))

    def test_abnormal_removal_without_business_record_is_distinct(self) -> None:
        rows = self._deposit_rows()
        rows += [
            {"seq": 6, "device": "cab", "kind": "door", "at": 6, "cell": "A", "action": "y", "state": "open"},
            {"seq": 7, "device": "cab", "kind": "mass", "at": 7, "through": 9, "cell": "A", "action": "y", "kg": 0},
            {"seq": 8, "device": "cab", "kind": "door", "at": 10, "cell": "A", "action": "y", "state": "locked"},
        ]
        snap = analyze_scene(rows, self.devices, self.policy)
        self.assertTrue(any(r["record_type"] == "abnormal_move" for r in snap["records"]))
        rental = snap["rentals"][0]
        self.assertNotEqual(rental["status"], "picked_up")
        self.assertTrue(rental["exceptions"])


class HttpServiceTest(unittest.TestCase):
    def test_http_state_and_pickup_flow(self) -> None:
        svc = service(18)  # H2 has conditional B grant only after seq13 request.
        server = create_server(svc, "127.0.0.1", 0)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base = f"http://127.0.0.1:{server.server_port}"
        try:
            with urlopen(base + "/health", timeout=4) as response:
                self.assertEqual(response.status, 200)
            with urlopen(base + "/state", timeout=4) as response:
                state = json.load(response)
                self.assertEqual(state["cursor"], 18)

            body = json.dumps({"token": "H2", "cell": "A", "at": 40}).encode()
            request = Request(base + "/pickups", data=body, headers={"Content-Type": "application/json"}, method="POST")
            # H2 already has B grant from ingested terminal records; A must be 409.
            try:
                urlopen(request, timeout=4)
                self.fail("expected 409")
            except Exception as exc:
                self.assertEqual(getattr(exc, "code", None), 409)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)


if __name__ == "__main__":
    unittest.main()
