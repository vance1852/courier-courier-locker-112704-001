# 寄存柜半程换格与单一领取权

这个项目保存骑手服务站的合成设备资料和本地回放程序，并在原始设备记录之上提供一个证据驱动的智能寄存柜值班服务。设备能力、时钟和物理证据约定见 [protocol.md](protocol.md)。

使用 Python 3.11 标准库。

## 1. 核对资料与回放端

```bash
python3 bench.py
python3 -m unittest discover -s tests -v

# 仅启动资料回放端
python3 bench.py --listen 8765
```

回放接口：

- `GET /devices`
- `GET /observations?after=0&limit=16`
- `POST /intents`：只返回 `202 {"effect":"received-only"}`，不代表门闩动作或物品移动。

`bench.py` 现在也挂载了只读投影和领取判定接口（`/state`、`/cells`、`/rentals`、`/items`、`/field-actions`、`/pickups`、`/open` 等），便于直接用已文档化的回放端口调试。

## 2. 智能值班服务

一次性输出完整 JSON 读模型：

```bash
python3 service.py --report
```

启动本地 HTTP 服务：

```bash
python3 service.py --listen 8800
# 或 --port 8800；默认仅监听 127.0.0.1
```

从 bench 持续同步观测：

```bash
python3 bench.py --listen 8765
python3 service.py --listen 8800 --bench http://127.0.0.1:8765 --poll 1 --sync-once
```

也可以直接在 Python 中使用：

```python
from locker import LockerService, analyze_scene, load_observations

state = analyze_scene()                  # 处理 observations.ndjson
svc = LockerService(devices, policy)
svc.ingest_many(load_observations())
svc.available_cells(item="K9", online=True)
svc.request_pickup("H2", "B", at=40)
```

## 3. 核心判定规则

服务不把后台位置栏、命令 ACK、单独的箱标或重量当作占用结论。

1. **动作边界**：物理记录按 `(cell, action)` 聚合；相同 `action` 出现在不同格时是不同交接腿。只有同一格、同一动作号，且落在 `open -> locked` 区间内的 `tag` / 稳定 `mass` 才计入本次交接。迟到记录（例如带 `arrived`、设备侧 `at` 仍在原窗口内）会回溯关联，但不会按回放顺序把位置“拉回”旧格。
2. **放入核实**：必须同时有开门、之后的闭锁、匹配箱标，以及满足 `hold_s` 稳定时长且落在 `policy.items` 重量范围加 `weight_error_kg` 容差内的重量。
3. **移出/空格核实**：必须有完整开门—闭锁腿和稳定的空柜基准重量（`0 ± weight_error_kg`）。移出腿不要求箱标；移出过程中重复出现的标签只作为迟到/重复标签警告，不能推翻清零重量和闭锁结论。
4. **原格复用**：原格能否分配取决于已核实的 `physical_state=empty`、闭锁/门状态以及是否仍有未核定动作或预约，不取决于后台 `cell` 字段。管理端 `move` 的目的格在动作核定前暂留。
5. **失联隔离**：`link up=false` 只把格标记为离线并产生现场/通信提示，不删除已经核实的占用；其它格继续派格和办理。
6. **单一领取权**：一个 token 同时最多有一个未完成的独占 grant。同格重复请求幂等；请求另一格会得到 `deny_concurrent_release`，除非旧格已被物理证据证明为空并作废。
7. **超期不等于领取**：超过 `expires` / `pickup_s` 只会把寄存标记为领取窗口超期，不会写 settlement，也不会清空占用。
8. **结清条件**：只有匹配凭据/寄存的实际出柜腿被“稳定清零重量 + 闭锁”核实后，才写 `normal_pickup` 结算。没有管理端换格或领取授权关联的已核实出柜写为 `abnormal_move` / 业务差异记录。终端记录迟到时，可回溯匹配已核实出柜并把对应告警标记为已解决。
9. **现场补录**：证据不足时，`field_actions` / `diagnostics` 给出缺失代码和中文说明；站员可通过 `POST /resolve` 录入 `confirmed_empty`、`confirmed_occupied`、`confirmed_pickup` 等现场结论。

## 4. 读回模型

`GET /state` 的主要字段：

- `trusted_locations` / `items`：每个箱号最近一次可信位置，例如 `in_cabinet {cell}`、`in_transfer {source,target,target_confirmed}`、`outside {left_cell}`。
- `cells[*]`：物理状态、门/闩状态、在线状态、预约、尺寸适配、`physical_usable`、`usable`、`remote_usable` 和不可用原因。
- `available_cells` / `usable_cells`：当前可办理且无占用、预约或未核定动作的格（含合同允许的离线可办格，并在 cell 上标明离线）。
- `remote_available_cells`：其中在线、可远程派格的格。
- `physical_available_cells`：物理上已核实空且闭、未被新业务暂留的格。
- `field_actions` / `verifications`：仍需补证据或现场核实的动作、换格目的格、超期未出柜凭据、业务差异和离线格。
- `diagnostics`：每个动作缺哪条证据的代码与中文说明。
- `rentals`、`tokens`、`grants`、`pickup_requests`、`records` / `audit`。

当前合成场景的关键结论：

- S7/K7 先核实存入 A，随后 A/x2 证实移出但 B 入格暂未核实时，S7 仍可追踪为 `in_transfer A -> B`；A 在 seq 10 后物理可复用，之后 S9 办入 A。
- H2 在 A 的领取请求因 A 已核实为空被拒；B 得到唯一条件授权，后续 B/x4 清零并闭锁后正常结清。
- K9/S9 最终可信位置为 A。
- seq 27 的迟到 K7 标签属于 `A/x2` 移出窗口，不会把 K7 位置改回 A。

## 5. 常用 HTTP 端点

```text
GET  /health
GET  /state
GET  /cells
GET  /cells/A
GET  /allocate?item=K9&online=true
GET  /rentals
GET  /rentals/S7
GET  /tokens/H2
GET  /items/K7
GET  /actions
GET  /diagnostics
GET  /field-actions
GET  /audit
GET  /observations?after=0&limit=100

POST /ingest
POST /bookings
POST /moves
POST /tickets
POST /pickups
POST /open
POST /resolve
POST /intents
```

示例：

```bash
curl -s -X POST http://127.0.0.1:8800/pickups \
  -H 'Content-Type: application/json' \
  -d '{"token":"H2","cell":"B","at":40}'

curl -s -X POST http://127.0.0.1:8800/open \
  -H 'Content-Type: application/json' \
  -d '{"token":"H2","cell":"B","id":"terminal-1"}'
```

所有命令 ACK 都不会替代物理观测。接入新柜时扩展 `devices.json` 的 `cab.cells`，新箱型扩展 `policy.json` 的 `items` 即可；核心投影只依赖标准库。
