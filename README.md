# kubernetes-ingressclass-migration-validator

IngressClass 迁移状态机与对账器（Python 3.8.2）。

集群从旧 IngressClass / 旧控制器分批迁移到新控制器时，常见三类问题：

- 旧控制器仍通过尚未更新（或被回退）的 Ingress 接收部分 host；
- 新控制器缺少 TLS Secret / 证书 SAN 不覆盖域名；
- 默认 IngressClass 切换后，未显式指定 `ingressClassName` 的对象静默改挂新控制器。

本工具把 **IngressClass、Controller、Ingress、TLS Secret、发布批次、事件流**
作为声明式输入，回放事件生成每个**时间片**的世界状态，计算每个时间片的
**有效控制器与路由**，并输出：

- **冲突路由**：同一域名（及同路径）被两个有效控制器同时承载；
- **阻塞 Ingress**：类/控制器无法解析、控制器未就绪、证书缺失或错误、卷入冲突；
- **回滚顺序**：按批次逆序、批内按风险优先级生成的回滚计划，以及时间线中
  已发生回滚事件的实际顺序。

> **不连接 Kubernetes**：这是一个纯离线、确定性的分析/仿真工具。它不依赖
> `kubernetes` 客户端，不读取集群，也不发起任何网络请求；所有结论都来自你
> 提供的 JSON 场景输入（或 Python 对象）。证书判断基于输入中声明的
> `domains`（SAN）、`valid`、`not_after`，不会真的校验 TLS 握手。

## 快速开始

```bash
# 运行自带的完整示例场景（双控制器 + 默认类切换 + 证书错误 + 批次回滚）
python -m ingress_migration.cli examples/scenario.json

# 输出完整 JSON 报告
python -m ingress_migration.cli examples/scenario.json --json

# 最终时间片存在 critical 冲突/阻塞时以退出码 3 失败（便于接入 CI）
python -m ingress_migration.cli examples/scenario.json --fail-on-critical

# 运行全部单元测试（Python 3.8.2+，仅标准库）
python -m unittest
```

示例报告的时间片总览（`examples/scenario.json`）：

```
  slice time       default_class    serving_routes controllers conflicts  blocked
  #0   baseline   ingress-old      7/7            1        0          0
  #1   t1         ingress-new      7/7            2        0          0
  #2   t2         ingress-new      7/7            2        0          0
  #3   t3         ingress-new      7/7            2        0          0
  #4   t4         ingress-new      7/7            2        1          2
  #5   t5         ingress-new      7/7            2        1          4
  #6   t6         ingress-new      7/7            2        1          4
  #7   t7         ingress-new      7/7            2        1          2
```

`t4` 起 `api.example.com` 同时由 `nginx-new-controller`（`app/api-v2`，
后端 `api-v2-svc`、证书缺失）与 `nginx-old-controller`（`app/api-legacy`，
后端 `api-old-svc`、证书正常）承载，形成 critical 双控制器冲突；`t7` 回滚
`b3-shop` 批次后，推荐回滚链为 `b2-api -> b1-core`（`app/api-v2` 因冲突
与证书问题排在第 1 步）。

## 目录结构

```
ingress_migration/
  models.py        # 数据模型、JSON 解析/校验、枚举与原因码、时间/通配符工具
  state_machine.py # 事件溯源状态机：事件回放、时间片快照、Ingress 生命周期
  reconciler.py    # 对账器：有效控制器/路由、冲突、阻塞、回滚计划
  report.py         # 文本报告渲染与 JSON 序列化
  loader.py         # 从 JSON 文件加载场景
  cli.py            # python -m ingress_migration.cli
examples/
  scenario.json    # 覆盖全部关键情形的端到端示例
tests/
  factories.py              # 测试构造工具（非 test_ 前缀，不会被收集为用例）
  test_state_machine.py     # 状态机：批次生命周期、事件排序分组、回滚记录
  test_reconciler.py        # 双控制器、默认类切换、证书错误、回滚排序
  test_example_scenario.py  # 示例场景端到端断言
  test_cli.py               # CLI 进程内与子进程调用
  test_validation.py        # 输入校验与时间/证书匹配工具
```

## 输入格式

场景是一个 JSON 对象，包含六类输入（均可通过 Python API 直接构造）：

| 输入 | 关键字段 | 说明 |
| --- | --- | --- |
| `classes` | `name`, `controller`, `is_default` | IngressClass；`controller` 对应 Controller 名称；`is_default` 等价 `ingressclass.kubernetes.io/is-default-class` |
| `controllers` | `name`, `ingress_class`, `ready`, `active`, `replicas` | 控制器；`ready=false` 或 `active=false` 时其路由不算 serving |
| `ingresses` | `namespace`, `name`, `ingress_class`, `rules`, `tls` | `ingress_class` 为 `null`/省略时使用当前默认类；`rules[].paths[].backend` 支持 `"svc:80"` 或 `{"service": "svc", "port": 80}` |
| `secrets` | `namespace`, `name`, `domains`, `valid`, `not_after` | TLS Secret；`domains` 为证书 SAN，支持 `*.example.com` 单层通配 |
| `batches` | `id`, `order`, `ingresses`, `target_class`, `source_class` | 发布批次；`ingresses` 用 `namespace/name` 引用；`order` 越大越新 |
| `events` | `time`, `type`, `payload`（或扁平字段） | 事件流；`time` 支持整数逻辑刻度、`"t3"`、ISO-8601（含尾部 `Z`） |

顶层可选 `source_class` / `target_class`；缺省时目标类取批次 `target_class`
众数，源类取批次 `source_class` 或初始默认类。

### 事件类型

- IngressClass：`class_added`、`class_updated`、`class_deleted`、
  `default_class_changed`
- Controller：`controller_added`、`controller_updated`、`controller_removed`、
  `controller_status`（更新 `ready`/`active`/`replicas`）
- TLS Secret：`secret_added`、`secret_updated`、`secret_deleted`
- 批次：`batch_started`、`batch_completed`、`batch_failed`、`batch_paused`
- Ingress 对象：`ingress_updated`（可改 `ingress_class`、`rules`、`tls`）
- 回滚：`rollback`，`scope` 为 `batch` / `ingress` / `all`，可带
  `batch`、`ingress`、`to_class`

同一 `time` 的事件归入同一个时间片，并按输入顺序依次应用；`time` 不同的
事件先按时间排序。时间片 `#0` 是应用任何事件之前的初始基线。

## 状态机

每个 Ingress 的迁移阶段：

```
on_old -> batch_pending -> batch_running -> migrated
   ^                                   |
   |                                   +--> rollback -> rolled_back
   +---- ingress_updated 把 class 改回源类（旧对象回退）同样进入 rolled_back
```

- 初始时显式绑定源类、或默认类为源类且属于某批次的对象为 `batch_pending`；
- `batch_started` 使批次成员进入 `batch_running`；
- `ingress_updated` 把 `ingress_class` 改为目标类后进入 `migrated`；
- `rollback` 事件（或把 class 改回源类的对象更新）使其回到 `rolled_back`，
  并在报告中按发生顺序记录 `RollbackEventRecord`。

默认类切换会重新计算所有**未显式指定 class** 的 Ingress 阶段与有效控制器，
因此“默认类改变导致的静默改挂”会在相邻时间片的路由表中直接体现。

## 对账规则

1. **有效类**：显式 `ingressClassName` 优先；否则取当前默认 IngressClass；
   两者都没有则 `no_default_class` 阻塞。
2. **有效控制器**：`IngressClass.controller -> Controller.name` 解析
   （找不到时回退匹配 `Controller.ingress_class`）；类/控制器缺失、控制器
   `not ready` 或 `inactive` 分别产生阻塞原因，且该路由 `serving=false`。
3. **证书评估**（按主机匹配 TLS 块引用的 Secret）：
   - Secret 不存在 → `tls_secret_missing`（新控制器缺证书）；
   - `valid=false` → `tls_cert_invalid`；
   - SAN 不覆盖主机（支持 `*.example.com`）→ `tls_host_mismatch`（证书错误）；
   - 时间片与 `not_after` 均为绝对时间且已过期 → `tls_expired`。
   - 未声明 `domains` 时不做覆盖判定，视为可用。
4. **冲突检测**：对 `serving` 路由按 `host` 分组，若同一域名存在 ≥2 个不同
   控制器即生成 `Conflict`；同时按 `(host, path)` 给出路径级明细。若两侧
   后端集合不同或 TLS 一好一坏，严重度为 `critical`，否则为 `high`。
5. **阻塞 Ingress**：携带任一 blocker 级原因的 Ingress 进入 `blocked` 列表
   （原因含稳定代码与中文说明）；卷入跨控制器冲突的两侧对象都会被标记。
6. **回滚计划**：取最终时间片中有效类仍为目标类的 Ingress 为候选；按批次
   `order` 降序（最新批次先回滚，即迁移逆序），批内按风险排序
   `critical`（证书错误/冲突）> `high`（类/控制器故障）> `normal`，
   同级按 `namespace/name` 确定性排序；未纳入批次的对象排在最后。
   已经被回滚事件改回源类的对象不再出现在计划中；实际回滚事件顺序单独输出。

## Python API

```python
from ingress_migration import load_scenario, analyze, render_text

scenario = load_scenario("examples/scenario.json")
report = analyze(scenario)          # 回放 + 逐片对账 + 回滚计划

print(render_text(report))          # 中文文本报告

for slc in report.slices:
    print(slc.index, slc.time,
          "conflicts=", [(c.host, c.controllers) for c in slc.conflicts],
          "blocked=", [b.ref for b in slc.blocked])

print([s.ingress for s in report.rollback_plan.steps])
```

也可以直接用 `scenario_from_dict({...})` 从内存字典构造场景，或用
`report_to_json(report)` 得到可序列化的 JSON。

## 测试覆盖

`python -m unittest` 共 45 个用例，关键覆盖：

- **双控制器**：同域名同路径被 old/new 两个控制器承载 → critical 冲突、
  路径级控制器/后端明细、两侧 Ingress 均阻塞；不同域名不冲突；
  迁移前基线无冲突、更新后出现冲突的时间片变化。
- **默认类切换**：无 `ingressClassName` 的对象随默认类从 old 切到 new 而
  改挂新控制器；显式指定旧类的对象不受影响；默认类唯一；无默认类时阻塞。
- **证书错误**：Secret 缺失、证书材料无效、SAN 不匹配、`*.example.com`
  通配覆盖、有效证书放行、`secret_added` 事件使证书状态随时间片恢复。
- **状态机与回滚**：批次阶段流转、事件排序/同时间分组、显式批次回滚记录、
  对象直接改回旧类视为回滚、回滚事件顺序、计划的批次逆序与批内优先级、
  已回滚对象排除。
- **CLI 与输入校验**：文本/JSON 输出、缺文件退出码、`python -m` 子进程、
  `--fail-on-critical` 退出码；未知事件/重复默认类/悬空引用/非法时间拒绝。

## 环境与约束

- 目标运行时：**Python 3.8.2+**，仅使用标准库；代码避免 3.9+ 语法
  （已在 Python 3.8.x 与 3.14 下运行全部测试）。
- 本工具只做声明式推演，不连接 Kubernetes、不读取集群状态、不执行变更；
  真实迁移执行仍需在集群中按批次更新 IngressClass、同步 TLS Secret 并验证。
