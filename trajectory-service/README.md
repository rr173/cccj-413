# 实验轨迹可认证发布服务

面向公开运动学课的实验轨迹服务。轨迹只含模拟整数坐标。学生提交的点保留原编号，
导师可接受/撤回单点；每次**发布**把当前获准集合冻结为一个不可变版本。
学生拿到该版**根值**和服务器给的**一份证明**后，可**离线**确认自己选择的
轴对齐闭矩形内的全部获准点（含边界、含同坐标不同点的编号），且：

- 矩形外点的坐标与编号**不出现**在证明里（只出现子树计数与散列，区域由树结构隐式推出）；
- 证明不是逐点成员核验：任何**实际命中点被漏报**都会被识别（完备性）；
- 获准状态变化并发布后，**旧证明仍能用旧根验证**（版本不可变）；
- 区间查询与点号查询出自同一版本根，**同版两种查询不会互相矛盾**。

## 设计：计数绑定的 Merkle 四叉树

```
空间 [0, 2^depth)² （默认 depth=8，即 256×256）
叶子（0 层）  = 单元格：同一坐标下获准点的有序 id 列表
内部节点      = 4 个象限孩子的 (hash, count)
hash          = SHA-256，域分离；计数与层级绑定进内部节点哈希
空子树        = 预计算常量，不落盘
```

- **内容寻址 + 写时复制**：节点以哈希为键存入 SQLite，永不修改/删除。
  接受/撤回只重写根到叶子的路径（depth+1 个新节点），旧版本根因此永远可验证。
- **发布** = 把当前 head 根值记入 versions 表（单行事务）。
- **矩形证明**（三类条目，先序遍历）：
  - `pruned`：与矩形不相交的子树 → 只给 `(hash, count)`；
  - `full`：完全落入矩形的子树 → 其全部点按遍历序进入 `points` 列表；
  - `node`：压在矩形边界上的内部节点 → 递归展开 4 个孩子。
- **完备性**：验证者从根递归走查，整个空间被完整剖分——每个获准点要么落在
  某个 `full` 中（点必须出现在列表里，否则重建的子树哈希与根不符），要么落在
  与矩形不相交的 `pruned` 中（若服务器把界内子树伪装成 pruned，区域相交检查直接拒绝）。
- **点号证明**：根到目标单元格的路径，每层 3 个兄弟槽位 `(hash, count)`，
  末层叶子完整 id 列表 → 可证成员/非成员。与区间证明共用同一版本根，天然一致。

## 限额达成（65,536 网格点，depth=8；实测见 `python3 demo.py`）

| 指标 | 限额 | 实测 |
|---|---|---|
| 撤回单点：读持久记录 | ≤ 512 | 11 |
| 撤回单点：写持久记录 | ≤ 512 | 12 |
| 冷启动 8×8 证明：读取记录 | ≤ 512 + 返回点数 | 91–94 |
| 冷启动 8×8 证明：证明条目 | ≤ 512 + 返回点数 | 21–37 |
| 证明内容 | 不得遍历全量明文 | 仅 64 点 + 剪枝哈希 |

一般地：撤回读写均为 `O(depth)`；矩形证明读取/条目为 `O(depth × 边界宽度 + 命中子树)`。

## 崩溃恢复（两阶段提交 + journal）

接受/撤回分两阶段：**阶段1** 写入新 Merkle 节点 + journal（同一事务）；
**阶段2** 推进 head、更新点状态、清 journal（同一事务）。
进程在任意时刻死亡后，下次启动（或显式 `recover`）按 journal 前滚/回滚，状态始终一致。
`--crash-after {mid1,phase1,phase2}` 与 `publish --crash-after tx` 提供可复跑的故障注入。

## 快速开始

```bash
cd trajectory-service
python3 tests.py       # 轨迹服务单元测试（14 项）
python3 test_lab.py    # 实验单服务单元测试（24 项）
python3 test_retire.py # 在线退役/回收单元测试（14 项）
python3 test_alerts.py # 观察区域预警单元测试（22 项）
python3 demo.py        # 轨迹端到端演示（50 项检查），产物在 demo_out/
python3 lab_demo.py    # 实验单端到端小样（30 项检查，自动起停服务与工作进程）
python3 retire_demo.py # 在线退役/回收端到端小样（29 项检查，自动起停服务与工作进程）
python3 alert_demo.py  # 观察区域预警端到端小样（35 项检查，自动起停服务）
```

### CLI

```bash
python3 cli.py --db data.db init --depth 8
python3 cli.py --db data.db load-grid                 # 65,536 规则网格点
python3 cli.py --db data.db submit --id p --x 3 --y 4 # 学生提交（保留原编号）
python3 cli.py --db data.db accept --id p             # 导师接受
python3 cli.py --db data.db withdraw --id p           # 导师撤回
python3 cli.py --db data.db publish                   # 冻结为新版本
python3 cli.py --db data.db query-rect --x0 100 --y0 100 --x1 107 --y1 107 --out proof.json
python3 cli.py --db data.db query-id --id p --out idproof.json
python3 cli.py --db data.db version-info --out v.json # 发布通道：版本根值
python3 cli.py --db data.db cross-check --x0 100 --y0 100 --x1 107 --y1 107
python3 cli.py --db data.db recover                   # 崩溃恢复（启动时也会自动执行）

# 离线验证（学生侧，无需数据库）
python3 cli.py verify-rect --proof proof.json --version-info v.json
python3 cli.py verify-id   --proof idproof.json --root <hex>
```

### HTTP API

```bash
# 启动时可预配置各组机时额度：--group 组名:机时数（可重复）
python3 service.py --db data.db --port 8080 --lease-seconds 30 --group A:10 --group B:10
```

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/status` `/versions` `/version?v=N` | 状态与版本公开参数 |
| POST | `/submit` `/accept` `/withdraw` `/publish` | 维护与发布（JSON body） |
| GET | `/query/rect?x0&y0&x1&y1&version` | 区间查询 + 完备性证明 |
| GET | `/query/id?id&version` | 点号查询 + 成员/非成员证明 |

## 实验单服务（观察窗口与最大平方位移）

各小组对**已发布版本**提交实验单：指定一个版本和一组互不重复的轴对齐闭矩形
（观察窗口），后台计算每个窗口内两点间的**最大平方位移**及代表点对。

- 点按原编号区分；编号不同但坐标相同可以成对；平局时先给每对编号排序，
  再取字典序最小的一对；不足两点结果为空（`msd/pair` 为 `null`）。
- 窗口身份为 `(版本, 矩形)`，可被多张实验单共用；每次成功计算只向
  **仍在等待且最早提交**的实验单所属小组收一格机时，其余小组免费复用。
- 机时账本：`used`（已结算）、`reserved`（本组仍在等待的不同窗口数，
  同组多单重复等待只预留一次）、`available = quota - used - reserved`；
  余额不足时**整单拒绝**，不占任何机时；已完成窗口复用不预留、不收费。
- 取消未完成单：其他单仍等待则当前工作进程可继续计算；最后一张等待单取消时
  凭据立即失效，迟到回报不得入账、结果不可复用；重新提交同一窗口可重新领取。
  取消单保留此前结果，之后的结果不补写；已结算机时不退。
- 幂等：同组同单号同版本同一组窗口返回原单，其他内容拒绝（HTTP 409）。
- 领取凭据带租约，过期可另领，旧凭据不得回报；已接受回报用原凭据原结果重送
  （响应丢失）时返回原落账结果，不重复收费。
- 计算严格读取提交时锁定的发布版，处理中导师另发新版不影响在途作业。
- 所有写操作在单事务内完成并全部落盘；重启后实验单、机时与领取进度均可查询。

### 实验单 HTTP 端点

| 方法 | 路径 | 说明 |
|---|---|---|
| POST | `/lab/groups` `{"group","quota"}` | 配置/调整小组机时额度 |
| GET | `/lab/quotas` `/lab/quota?group=G` | 已用 / 已预留 / 可用机时 |
| POST | `/lab/submit` `{"group","sheet_id","version","rects":[[x0,y0,x1,y1],...]}` | 提交（幂等） |
| POST | `/lab/cancel` `{"group","sheet_id"}` | 取消未完成实验单 |
| GET | `/lab/sheet?group=G&sheet_id=S` | 整单状态与已完成窗口 |
| GET | `/lab/sheets?group=G` `/lab/jobs` | 单据列表 / 作业领取进度 |
| POST | `/lab/claim` `{"worker_id"?}` | 工作进程领取有期限作业 |
| POST | `/lab/report` `{"token","result"}` | 工作进程回报（支持丢响应重放） |

### 独立工作进程

```bash
python3 worker.py --url http://127.0.0.1:8080            # 常驻轮询
python3 worker.py --url http://127.0.0.1:8080 --once     # 做一个作业即退出
python3 worker.py --url ... --hold-seconds 1.5           # 模拟长计算（演示取消/过期并发）
python3 worker.py --url ... --verify-proof               # 回报前用版本根值核验矩形证明
python3 worker.py --db data.db --once                    # 离线模式：直接操作本地 SQLite
```

工作进程只依赖 HTTP 接口：`/lab/claim` 领取 → 按作业版本调 `/query/rect`
取点 → `kinematics.max_squared_displacement` 计算 → `/lab/report` 回报；
凭据被拒时丢弃结果并在下一轮重新领取。

### 实验单 CLI

```bash
python3 cli.py --db data.db lab-group  --group A --quota 10
python3 cli.py --db data.db lab-submit --group A --sheet-id s1 --version 1 \
                --rect 0,0,15,15 --rect 20,20,25,25   # --rect 可重复，单内不得重复
python3 cli.py --db data.db lab-quotas
python3 cli.py --db data.db lab-sheet  --group A --sheet-id s1
python3 cli.py --db data.db lab-cancel --group A --sheet-id s1
python3 cli.py --db data.db lab-sheets
python3 cli.py --db data.db lab-jobs
```

### 可复跑小样

```bash
python3 lab_demo.py    # 30 项检查，自动起服务与工作进程，结束清理临时库
```

覆盖：两组共用正在计算的窗口（仅最早组付费）；一组取消后另一组结算；
最后等待单取消后迟到回报被拒；重新提交后重新领取；租约过期另领与旧凭据拒绝；
丢响应重放不重复收费；重启后状态完整；在途作业锁定旧版本。

## 可复跑输入

`python3 demo.py` 生成 `demo_out/`：

- `proof8x8-*.json`、`pq-v1.json`、`pq-v2.json`、`outside-rect.json`、`id-p-*.json` —— 正常证明；
- `roots.json` —— 各版本根值（发布通道）；
- `tamper/*.json` —— 9 种篡改样本（删点/加点/改坐标/改哈希/改计数/藏子树/错根/缩矩形/改叶子），
  逐条复跑均应拒绝，例如：

```bash
python3 cli.py verify-rect --proof demo_out/tamper/hide-subtree.json --root $(python3 -c "import json;print(json.load(open('demo_out/roots.json'))['v1']['root'])")
# -> {"valid": false, "message": "pruned subtree region intersects the rectangle"}，退出码 2
```

- 崩溃复跑（exit 3 模拟进程死亡，随后任意命令自动恢复）：

```bash
python3 cli.py --db demo_out/small.db withdraw --id q --crash-after phase1   # 崩溃
python3 cli.py --db demo_out/small.db recover                                # 前滚该撤回
```

## 在线退役与分批回收（学期末停用旧版本并回收节点）

管理员对指定**已发布版本**受理退役，服务在现有 SQLite 库上分批回收只为退役版本
保留的 Merkle 节点；退役是在线操作，回收全程与正常业务交错进行。

### 语义保证

- **版本状态化**：`versions` 增加 `status`（`open`/`retired`）。受理退役后该版本的
  普通区间查询、点号查询与**新实验单**一律拒绝（HTTP 410）；但根值、计数与状态
  永久保留，**版本号不复用**，已发出的离线证明仍可用原根值离线验证。
- **默认版本**：省略版本号的查询改用“最近仍开放的版本”；没有任何开放版本时明确
  返回 409，而不是落到退役版本。
- **退役与新单互斥**：退役受理与实验单提交都在写事务内串行化，先提交成功者为准。
- **已接实验单不受影响**：退役前已接的单照常查询、取消、结算；原样重送仍返回原单。
  其未完成窗口即使从未领取、或原领取已过期，也能重新领取，并用**当时锁定的发布版**
  完成计算（即使该版本已退役）。
- **凭据门控取点**：工作进程只能用**当前有效领取凭据**读取对应版本的对应窗口
  （`POST /lab/points`）。从未签发、已过期、被换领、最后等待单取消（作业 dead）、
  已结算（done）的凭据都取点失败（403）。
- **保留集合**：仍开放的发布版、当前 head（待发布点变更）、实验单 waiting 作业锁定
  的版本根，以及可恢复的未完成点变更（journal）所触及的节点一律保留。最后一份等待
  需求消失后，不再为历史实验单保留轨迹节点。
- **真删除可复用**：无任何剩余用途的节点最终从 `nodes` 表物理 `DELETE`，腾出的空间
  可被后续写复用；任何正常查询、工作点读取或恢复都不会遇到被提前删掉的节点。
- **可中断续跑**：每个回收批次是单事务；进程被强杀后用同一个库再次推进即可从
  `gc_walk`/`gc_work`/`gc_state` 续跑，不丢状态、不重复计数。
- **重复请求**：重复退役同一版本返回其当前回收进度，不重复入队。

### 引用计数 + 有界走查（为什么不会误删共享节点）

- `node_refs(hash, refs)` 记录每个物理节点当前被多少个**保留根**引用。
- head 走写时复制的 **O(depth) 路径增量**（接受/撤回只重写根到叶子路径）。
- 发布版根、退役版本根、实验单 waiting 作业根这类“整棵树保留根”各开一次
  **走查（gc_walk）**：入队根节点，回收批次按 FIFO 展开孩子并逐节点 `+1/-1`；
  同一次走查内内容寻址重复的子树由 `UNIQUE(walk_id,hash)` 去重，不同保留根对
  共享节点各自贡献一次引用。只有当某节点全部保留根都消失（`refs<=0`）时，
  扫掠阶段才物理删除它。
- **退役版本必须等所有相关走查（含等待作业的 inc 走查）完成后才可判定回收完成**，
  因此作业仍需要的版本节点绝不会被提前删除；作业结算/取消产生 dec 走查后才释放。
- 旧库（升级前没有 `node_refs` 表）首次回收时按当时保留根集合做一次性、可分批的
  bootstrap 播种；期间业务写路径的净增量先入 `gc_pending`，并入初始计数，杜绝负计数。

### 限额（65,536 网格 depth=8）

退役受理与每个回收批次，读+写持久业务/回收记录**合计 ≤ 512 条**（响应中的
`records_read`/`records_written`/`records_total` 可核），全程不做全库扫描后按返回行
数计量：走查与扫掠都按主键/走查游标分批，每批固定上限。

### 端点与命令

| 方法 | 路径 / 命令 | 说明 |
|---|---|---|
| POST | `/retire` `{"version"}` | 受理退役（重复请求返回当前进度） |
| GET | `/retire?v=N` | 单版本退役/回收进度（含原根值、状态、剩余走查） |
| GET | `/retirements` | 全部退役版本台账 |
| POST | `/recycle` | 推进一个回收批次（可反复复跑；支持崩溃续跑） |
| GET | `/gc` | 回收状态机总览（走查/工作队列/零引用/批次台账） |
| POST | `/lab/points` `{"token"}` | 凭据授权读取对应窗口点 + 完备性证明 |

```bash
python3 cli.py --db data.db retire   --version 1      # 受理退役
python3 cli.py --db data.db recycle                  # 推进一个批次（可反复跑）
python3 cli.py --db data.db retirement --version 1   # 查该版本回收进度
python3 cli.py --db data.db retirements              # 全部退役台账
python3 cli.py --db data.db gc                       # 回收状态机总览
python3 cli.py --db data.db lab-points --token <凭据>  # 凭据门控取点
```

### 可复跑小样

```bash
python3 retire_demo.py   # 29 项检查，自动起停服务与工作进程，结束清理临时库
```

覆盖：两版本共享节点时的回收（独有节点物理删除、共享节点保留）；退役后原实验单
凭有效凭据做完、各类失效凭据取点被拒；回收批次中途强杀服务后用同一库重启续跑；
无开放版本时的明确报错；回收后仍可接受点变更并发布号段不复用的新版本。

## 观察区域预警（订阅、状态机、服务端收件箱与积压批处理）

助教对**观察区域**登记预警订阅：一个轴对齐闭矩形 + 触发上限 + 恢复下限
（整数，`0 ≤ 下限 < 上限`）。后台对每个**成功发布版**统计矩形内的获准点数
（不同编号各计一次，同坐标不同编号分别计数），按状态机把预警/恢复通知投递到
该助教的服务端收件箱。

### 状态机（同一订阅严格按发布版本顺序判定）

- 订阅登记后的**首个发布版只建立初始状态**：点数 `≥ 上限` 进入 `alarm`，否则
  `normal`，首版不发任何通知。
- `normal` 下点数 `≥ 上限` → 发 **alarm** 并进入 `alarm`；
  `alarm` 下点数 `≤ 下限` → 发 **recovery** 并回到 `normal`；
  两条阈值线之间保持原状态。

### 规则快照与完整先后顺序

- 登记/改规则/停用/发布都只往只增的 `alert_events` 追加一条事件，事件序号即该库
  写事务的完整先后顺序（所有写者 `BEGIN IMMEDIATE` 串行化，并发发布与改规则的结果
  必对应某一种完整先后顺序）。
- **一条新规则从登记/修改成功后的首个发布版起生效**：发布本身只写 O(1) 条
  fan-out 行，后台批处理再分页把“发布时刻有效”的规则快照成
  `alert_pending(订阅, 版本, rule_seq)`。改规则或停用**之前**已发布但尚未判定的
  版本，其 pending 仍指向旧 `rule_seq`，永远按旧规则做完。
- 待发布的点变更不属于任何版本；发布事务回滚（含故障注入）不会留下版本或 fan-out，
  故只有**成功发布**的版本才参与预警。

### 不重不漏的后台批处理

- `POST /alerts/evaluate {"max_items": N}` 是可反复调用的批处理入口，一次最多
  判定调用方指定数量的（订阅 × 发布版）组合；先做一页有界 fan-out（每页 64 个
  订阅），再领取无有效租约的 pending 组合逐组合单事务判定，批与批之间服务照常
  发布、改规则、受理退役。
- 每个组合先写带过期时间的**租约**（同订阅旧版本未处理完时绝不预租新版本，
  保证通知与进度按发布顺序产生），再在单事务内完成状态推进、通知落库与
  pending/租约删除。进程中断后租约到期可重新领取；已完成组合的 pending 已不存在，
  因此后台重复处理或重启后收件箱**不重复、不漏掉**任何一次状态变化。

### 收件箱

- 通知带**稳定自增编号**，标明订阅、当时的规则快照（矩形/上下限/rule_seq）、
  发布版本、点数与 alarm/recovery 类型，**不含点坐标或编号**。
- `GET /alerts/notifications?ta=...&filter=all|acknowledged|unacknowledged`
  可包含或筛掉已确认项；`POST /alerts/ack {"n_id":...}` 幂等，重复确认同一条
  返回相同结果。`GET /alerts/subscription?sub_id=...` 可查该订阅已处理到哪个版本
  及当前状态。

### 与退役/回收的配合（有界、不阻塞）

- 发布与退役受理都**不遍历订阅**。发布时刻若存在有效订阅，为该版开一次
  `alert:vN` 的 inc 保留根走查；fan-out 完成且该版全部 pending 判定完后开匹配的
  dec 走查。于是即使某版在后台判定之前退役，也必须先得到当时应得的通知；预警
  处理完后不再为它保留任何可回收的轨迹节点，回收随即继续。
- 发布时刻没有任何有效订阅时，该版本与预警无关，不留 fan-out 也不增加保留根。

### 端点与命令

| 方法 | 路径 / 命令 | 说明 |
|---|---|---|
| POST | `/alerts/subscribe` `{"ta","rect","upper","lower","sub_id"?}` | 登记订阅（可自定义编号） |
| POST | `/alerts/modify` `{"sub_id","rect"?,"upper"?,"lower"?}` | 改规则（未给字段保持不变） |
| POST | `/alerts/disable` `{"sub_id"}` | 停用（新发布版不再判定） |
| POST | `/alerts/evaluate` `{"max_items","lease_seconds"?,"crash_after_lease"?}` | 后台批处理入口（可反复复跑） |
| GET | `/alerts/subscriptions?ta=&status=` `/alerts/subscription?sub_id=` | 订阅列表 / 单订阅（含处理进度） |
| GET | `/alerts/notifications?ta=&filter=&sub_id=` `/alerts/notification?n_id=` | 收件箱 / 单条通知 |
| POST | `/alerts/ack` `{"n_id"}` | 确认通知（幂等） |
| GET | `/alerts/overview` | 预警状态机总览（积压、租约、收件箱计数、保留版本） |

```bash
python3 cli.py --db data.db alert-subscribe --ta alice --rect 0,0,9,9 --upper 3 --lower 1
python3 cli.py --db data.db alert-evaluate  --max-items 50      # 反复调用直到 idle
python3 cli.py --db data.db alert-notifications --ta alice --filter unacknowledged
python3 cli.py --db data.db alert-ack --n-id 1
python3 cli.py --db data.db alert-subscription --sub-id sub-1   # 已处理到哪个版本
```

### 可复跑小样

```bash
python3 alert_demo.py    # 35 项检查，自动起停服务，结束清理临时库
```

覆盖：首版只建状态与完整 alarm/recovery 滞回；积压期间连续发布、改规则与退役，
旧 pending 按旧规则快照做完、退役版仍产生应得通知；批处理租约落盘后强杀、重启
到期补齐且通知不重不漏；确认幂等与收件箱过滤；预警完成后释放保留根、退役版本
独有节点被物理删除；150 个订阅时发布仍只动有界条数记录。

## 文件

| 文件 | 说明 |
|---|---|
| `mqt.py` | 纯函数核心：哈希、证明生成约定、离线验证（无 I/O，便于审计） |
| `kinematics.py` | 纯函数核心：最大平方位移与平局代表点对规则（无 I/O） |
| `app.py` | SQLite 持久化、写时复制树、两阶段提交与恢复、查询、退役与分批回收状态机 |
| `lab.py` | 实验单服务：单据、机时账本、窗口作业、领取凭据、凭据门控取点（单事务串行化） |
| `alerts.py` | 观察区域预警：订阅与规则快照、只增事件日志、积压 fan-out、租约批处理、状态机与收件箱 |
| `cli.py` | 命令行：维护/发布/查询/离线验证/故障注入/实验单/退役回收/预警 |
| `service.py` | HTTP JSON API（仅标准库，含轨迹、实验单、退役回收、预警四组端点） |
| `worker.py` | 可独立运行的工作进程（HTTP 凭据取点或本地库离线模式） |
| `demo.py` | 轨迹端到端可复跑演示（50 项检查） |
| `lab_demo.py` | 实验单端到端可复跑小样（30 项检查） |
| `retire_demo.py` | 在线退役/回收端到端可复跑小样（29 项检查） |
| `alert_demo.py` | 观察区域预警端到端可复跑小样（35 项检查） |
| `tests.py` / `test_lab.py` / `test_retire.py` / `test_alerts.py` | 轨迹 / 实验单 / 退役回收 / 预警单元测试 |

## 备注

- 点号证明会暴露同单元格内其他获准点的编号（非成员证明所需）；矩形证明不暴露任何界外点信息。
- 验证时若未通过 `--root`/`--version-info` 提供可信根值，CLI 会警告"使用证明自声明根值"。
- 空间大小在 `init --depth` 时确定（1–24）；点坐标必须在空间内，矩形可任意（含完全落在空间外，此时正确证明为空）。
