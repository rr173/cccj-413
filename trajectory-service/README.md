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
python3 tests.py     # 单元测试（14 项）
python3 demo.py      # 端到端演示（50 项检查），产物在 demo_out/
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
python3 service.py --db data.db --port 8080
```

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/status` `/versions` `/version?v=N` | 状态与版本公开参数 |
| POST | `/submit` `/accept` `/withdraw` `/publish` | 维护与发布（JSON body） |
| GET | `/query/rect?x0&y0&x1&y1&version` | 区间查询 + 完备性证明 |
| GET | `/query/id?id&version` | 点号查询 + 成员/非成员证明 |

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

## 文件

| 文件 | 说明 |
|---|---|
| `mqt.py` | 纯函数核心：哈希、证明生成约定、离线验证（无 I/O，便于审计） |
| `app.py` | SQLite 持久化、写时复制树、两阶段提交与恢复、查询、交叉核验 |
| `cli.py` | 命令行：维护/发布/查询/离线验证/故障注入 |
| `service.py` | HTTP JSON API（仅标准库） |
| `demo.py` | 端到端可复跑演示（50 项检查） |
| `tests.py` | 单元测试（14 项） |

## 备注

- 点号证明会暴露同单元格内其他获准点的编号（非成员证明所需）；矩形证明不暴露任何界外点信息。
- 验证时若未通过 `--root`/`--version-info` 提供可信根值，CLI 会警告"使用证明自声明根值"。
- 空间大小在 `init --depth` 时确定（1–24）；点坐标必须在空间内，矩形可任意（含完全落在空间外，此时正确证明为空）。
