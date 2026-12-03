# 药房智能货架的缺货证据与补货承诺

## 现场资料

这里的设备及业务记录均为合成数据，供本机联调。每个数据流内的来件顺序以文件为准，设备原始读数和不同终端的时序字段各自保留。

`shelves` 给托盘与相邻射频区，`tags` 标注包装、品种和重量区间。网关观测包含该 `window` 内某个读区的标签或托盘的载荷，一个空读数只在同窗覆盖经 `readHealth` 确认时才有缺失含义。拣货员手持机的 `proofs` 标注实物标签与手持事务。补货回执 `moves` 的 `kind` 可为配送或退回，仓口签收只有包装身份和任务联系，不自带成功上架记录。
称重仅约束托盘上所有包装重量之和，未覆盖或未报告的读区一律不能证明标签缺席。`counts` 为清点员记录的现场标签清单，同窗同盘在重新移动前可视为完整。`intake` 是仓口对出库与上架事务的交接来件。

`crossAisle` 中 `layout` 为读头搬移代次，仅在记录的窗口之后增加新覆盖。 `need` 的 `mode` 表示同品种可换封签或限该批次，后者有 `lot`。 `mixedTote` 为补货箱暂收、开箱以及逐件复核，开箱不等于全箱货品到架。 `productLots` 为合成包装标记。

## 运行

使用 Node.js 24 与 npm，无需安装第三方服务或 npm 包。用以下命令查看设备来件并检查资料和联调发送端。

    npm test
    node tools/device-feed.mjs show inputs.json observations

发送端接收 JSON 文件中的对象数组。每次请求向提供的本机地址发送一个 `{stream, record}` JSON。使用 `send` 动作，并在流名后传入本机接收地址，即可将来件依文件顺序逐条送达。接收端的非 2xx 响应会停止发送。

## 本地终端通讯

设备替身监听本机回环地址。可在不同终端分别运行，端口 0 时输出系统分配的端口。

    node tools/fixture-peer.mjs inputs.json

通讯使用 TCP，一行一个 UTF-8 JSON 对象。来件流可按记录偏移读取，相同偏移重复读取得到相同记录。发给替身的请求包含 `op`、`stream`、`offset`、`limit`。读取用 `op=poll`，`offset` 从 0 开始，`limit` 是本次最大记录数。设备逐行返回 `kind=input`、`stream`、`offset` 与原 `record`。一页最后以 `kind=end` 返回 `next` 与 `complete`。偏移只是传输位置，各现场设备的消息身份以资料字段为准。

发出控制或办理送达命令时使用 `op=command`，附请求 `id` 与业务 `data`。终端把收到的原命令写到标准输出，并回复同一 `id` 的 `kind=transport-ack`。该收讫回执仅表示终端收到字节。业务状态、动作结果或实物证明仍以对应现场来件为准。

可把不同时间到达的记录放在一个文件的不同数据流中，也可为各设备进程提供不同资料文件。替身只交换所给来件，不推导设备动作或业务结果。基线测试会启动本机 TCP 及 HTTP。

## 履约服务（本仓库新增）

`server.mjs` 是零第三方依赖的 Node.js 服务：启动时装载 `inputs.json` 作为现场基线，既作为 `device-feed.mjs send` 的 HTTP 接收端（`POST /packets`，收 `{stream, record}`，按记录指纹幂等），也通过 `src/device-client.mjs` 以角色化 TCP 轮询接入读头/手持机替身（`poll` 按偏移取页、`command` 只认 `transport-ack`）。核心规则集中在 `src/domain.mjs`（纯证据与分配计算）与 `src/store.mjs`（事件审计、命令与协调），`src/http-server.mjs` 提供 REST API。

    npm start                       # 默认 127.0.0.1:8787，可用 PORT/HOST/INPUTS_FILE 或 --port/--input 覆盖
    npm run demo                    # 起服务+两个 TCP 替身+HTTP 发送端，跑完 46 项场景断言
    npm test                        # 24 项测试（基线 4 + 领域规则 12 + HTTP API 6 + TCP 联调 2）

启动后 stdout 先打印一行 `{"kind":"server-ready","port":...}`（端口 0 时为系统分配端口）。也可用 `DEVICE_PEERS='[{"name":"reader","role":"reader","port":41000,"streams":["observations","readHealth","crossAisle"]}]'` 在启动时连接设备，或运行中 `POST /api/devices/peers` 动态接入。

### 证据与办理原则

- **身份优先于读数**：占用绑定到具体标签与拣货任务；相邻共享读区的一条读数（如窗口 2 的 z2 上报已被 p4 离线占用的 T1）只追加冲突证据，绝不改派给其他订单。
- **证据分级**：盘点完整清单 / 逐件扫描 / 唯一归属读区为强证明；共享区读数、托盘聚合称重、补货回执、箱申报为弱证据。弱证据库存不用于兑现承诺；位置冲突或无法定位的包装单列 `unresolvedAssets` 与托盘 `unattributed`，**不补进缺货数量**。
- **确认才释放占用**：`POST /api/pick-tasks/:id/confirm` 必须给出属于该任务活跃占用的 `tag` 且能关联现场扫描凭证；错标签 409，占用与任务不变。确认后生成不可变出库凭证与兑现记录，原始手持凭证（如 `proof:scan-5`）始终可查；已取包装被重复上报时保持 `outbound`，不重回待拣。
- **双向不重复计可用**：同一标签同时存在出库凭证与移入/退回/申报证据时记为方向冲突（如 T1 的 `scan-5` 出库与 `put2` 退回、tote-3 申报），移入扫描不会把它重新变成可分配库存。
- **歧义局部化**：周转歧义只影响相关货道组；其余有独立定位证明的库存照常分配（基线中 a8 立即用 tray-2 经清点+逐件扫描双重证明的 T2 兑现）。
- **批号锁定**：`mode:"fixed-lot"` 只接受 `lot` 匹配的封签（a7/A-4 只能用 T1 或后续 A-4 补货 T5），`same-sku` 才可接受同品种其他封签（a8 用 T2/B-4）；试算与下单都不会偷偷替换。
- **空窗与失覆盖**：空读只有在同窗 `readHealth.good:true` 时才有缺席含义；`good:false` 产生覆盖丢失事件并把相关货道置为受阻组。短暂空窗不释放在手任务、不生成补货；覆盖恢复但未提交限定清点前，依赖该货道的补货保持 `waiting-coverage`。
- **清点三段视图**：`POST /api/count-sessions` 开启限定货道清点，返回 `before`（哪些空位已确认、哪些货道仅未知、哪些已承诺拣货受保护）；提交后返回 `after` 与 `diff`。清点结果不自动撤销任何活跃占用。
- **缺货分流**：需求评估后，无强证明库存的独立缺口自动生成可办理补货任务（基线 p5/R → `actionable`）；依赖受阻货道的需求生成 `waiting-coverage` 补货，清点+恢复后自动放行。其他货道的新订单始终可受理（tray-3 不属不确定组）。
- **补货实办入口**：`POST /api/totes`（抵达暂收，声明标签）→ `/:id/open`（开箱）→ `/:id/inspect`（逐件扫描）三步分离；每件扫描入库后立即按货道把包装分配给积欠需求并生成拣货任务；补货任务随需求满足闭环。
- **借库**：`POST /api/borrows` 支持 `basis:"proven-surplus"`（源货道有强证明的自由余量，立即软持有）或 `basis:"count-pending"`（等盘点/扫描证明移到目标货道后 `POST /api/borrows/:id/verify`）。

### 主要 HTTP 路由

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/packets` | 设备来件 `{stream, record}`（device-feed 约定，指纹幂等） |
| GET | `/api/snapshot` | 全量对账报告：包装档案、评估、任务、补货、清点、借库、凭证、歧义组 |
| POST | `/api/evaluate` | 一批需求的纯试算（不落状态） |
| GET/POST | `/api/orders` | 新拣货单（`lines:[{sku,qty,mode,lot,tray}]`）/ 订单与分配视图 |
| GET | `/api/pick-tasks`、`/api/pick-tasks/:id` | 拣货任务与占用/扫描明细 |
| POST | `/api/pick-tasks/:id/claim` | 拣货员接单，返回离线作业包 `occupiedTags`（仅已核实标签+证据） |
| GET | `/api/pick-tasks/:id/bundle` | 离线手持机下载作业包 |
| POST | `/api/pick-tasks/:id/confirm` | 凭明确标签+扫描确认出库，解除对应占用 |
| POST | `/api/handheld/scans` | 手持机扫描来件（同 `proofs` 记录形状） |
| GET | `/api/vouchers?tag=&pick=`、`/api/vouchers/:id` | 出库/交接凭证留存查询 |
| GET/POST | `/api/tags` | 包装主数据查询/登记 |
| GET | `/api/trays`、`/api/trays/:id` | 货道视图：确认空位、在架、无归属计数、受保护承诺 |
| GET | `/api/coverage`、`/api/ambiguity` | 读区健康/搬移代次/失覆盖事件；不确定组与无归属包装 |
| GET | `/api/shortages` | 仍有缺口的需求（含未决资产，不计入缺口数量） |
| GET/POST | `/api/restock-tasks`、`/:id`、`/:id/assign`、`/:id/receipts` | 补货任务与补货回执 |
| GET/POST | `/api/moves` | 配送/退回回执（`kind: delivery|return`） |
| GET/POST | `/api/totes`、`/:id`、`/:id/open`、`/:id/inspect` | 暂收分拣箱三步实办入口 |
| GET/POST | `/api/counts` | 清点记录来件/查询 |
| GET/POST | `/api/count-sessions`、`/:id`、`/:id/submit` | 值班员限定清点会话与前后视图 |
| GET/POST | `/api/borrows`、`/:id/verify` | 换班借库申请与移库核验 |
| GET/POST | `/api/devices/peers`、`POST /api/devices/peers/:name/command` | TCP 设备对端状态/接入/下发命令（transport-ack） |

### 场景与测试对应

`tools/demo.mjs` 用 `inputs.json` 的全部关键关系演完整条故事线并逐项断言：首轮答复（a8→T2、a7 锁批受阻、p5/R 真缺货、tray-2 无归属 T1）→ tray-1 清点前后视图 → 两个 TCP 替身分别联调（新增 scan-9、z1 恢复健康、T4–T7 主数据、命令收讫）→ 清点放行 A-4 补货 → g1 凭 scan-9 完成 p4/T1 且重复读数不入待拣 → tray-3 的 R 箱暂收/开箱/逐件扫描即时服务 p5 与新订单 → A-4 新封签 T5 接续 a7 → tray-2 二次清点保留 T1 裁决项与 scan-5 凭证 → 凭证明借库 T7。`test/engine.test.mjs` 把每条规则固化为独立回归用例，`test/api.test.mjs` 覆盖 HTTP 全链路，`test/device-client.test.mjs` 对真实 `fixture-peer.mjs` 验证偏移分页、命令收讫与轮询入库。
