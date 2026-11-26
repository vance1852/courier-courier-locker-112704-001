# 设备资料

devices.json 是端点及设备能力，policy.json 是现场已有合同，observations.ndjson 每行是一条合成原始记录。seq 连续递增表示回放顺序，独立于实际发生时间。device 表示事件来源，kind 是类型，refs 是先前观测的序号。

回放端只在回环地址侦听。GET /devices 返回设备表。GET /observations?after=0&limit=16 返回游标之后的记录。POST /intents 以 JSON 接收 device、id 和 action。202 表示回放通道收到命令，实际设备动作以原始观测为依据。

柜格的 door、tag、mass 分别记录门和闩锁、箱号和稳定重量。每条物理观察含柜格、动作号 action 与设备侧秒数。同一动作在一次 open 后至 locked 时结束，重复动作号可出现在另一柜格。重量在固定秒数内连续稳定方可证明放入或取走。move 出自管理端，目的格暂留到动作核定。ticket 的 token 仅是合成凭据身份，业务期按寄存身份确定。timeout 指服务端时钟。命令收到不等于发闩或物品实际移动。
