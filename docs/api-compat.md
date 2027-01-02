# API 兼容策略与生命周期分级

> **口径单源**：三档分级、breaking 定义、`since` 复算公式、嵌套模块边界与 `symbols` `remove` 纪律统一见 [`oekit/matrix-tools/docs/api-lifecycle-guide.md`](https://github.com/oekit/matrix-tools/blob/main/docs/api-lifecycle-guide.md)。
>
> 写给两拨人：**消费方开发者**——升级 concurrency 前想知道「哪些包敢随便升、哪些要读
> CHANGELOG」；**改本仓的 AI 代理与维护者**——想改一个包之前先知道「这个级别允许我改什么」。
>
> 本文件是 `api-lifecycle.yaml` 清单的**口径书**：分级的语义在这里定义，清单登记事实，
> 机器门禁保证两边不漂。三者缺一不可——只有文档没有清单，分级半年后漂移；只有清单没有
> 文档，「什么算 breaking」没有裁决依据。

## 为什么要机器可判

本仓发版历史里已有多轮 BREAKING：`ratelimit` 的 `Wait(ctx)` 接口启用与 `Close(ctx) error`
对齐、`async` 的 `PanicHandler` 签名统一、`async` 的 `PanicError.Error()` 补 %T 类型段（v0.49.0，旧形态的兼容期出口 `ErrorLegacy` 已于 v0.51.0 删除）、`fanout` 的 `Option` 更名 `MapOption`、
`retry` 的 `Config.Delay` 负值 panic、`syncx` 的 `Slot.Panicked` 字段删除……
每次都靠单篇 CHANGELOG 承担全部迁移说明——**没有机器可判的机制**，意味着
「文档里写了但代码里没改」没有任何信号。

机制面因此由三件东西组成，各管一段漂移：

| 件 | 管什么漂移 |
|---|---|
| 包注释标记（`// 生命周期: <级别>`） | 分级跟着包走（godoc、代码评审现场都看得见） |
| `api-lifecycle.yaml` 清单 | 全仓一张总表：定级 + 理由 + 定级版本，机器可读 |
| 门禁（判据脚本住治理仓 matrix-tools） | 清单 ↔ 包注释 ↔ 生产包集合，三处一致才绿 |

## 三档分级

| 级别 | 承诺什么 | 消费方该怎么用 |
|---|---|---|
| **Stable** | 同一 minor 线内只允许 additive（新增导出符号、新增方法且给零值默认实现、新增错误值）；跨 minor 需要破坏性变更时，先走降级流程（降为 Experimental + 公告）再改 | 可以直接升级；真要升 minor 时读 CHANGELOG 的 BREAKING 段 |
| **Experimental** | 可随时改、删、拆，不承诺任何兼容；升级风险自负 | 锁版本；用到就包一层自己的适配层 |
| **Deprecated** | 本身仍按 Stable 兼容，但必须给替代符号与迁移路径；删除只发生在 minor 版本边界，且 CHANGELOG 必须带 BREAKING 段 | 立刻迁到 replacement，别等删 |

**降级是承诺的兑现方式，不是违约**：一个 Stable 包要改坏行为时，正确做法是
先降为 Experimental 并在 CHANGELOG 公告，而不是直接改——直接改才是违约。

## 什么算 breaking

```
breaking = 改已有导出符号的签名 / 改可观测语义 / 改默认值 / 删导出符号
```

不算 breaking 的（additive 允许）：

- 新增导出符号、新增方法（且新方法给零值默认实现，零值调用方不受影响）；
- 新增错误值（调用方按 `errors.Is` 判定，未识别的错误值走默认分支）；
- 内部实现替换（等价的、不改变可观测行为的重写）；
- 性能优化（可观测语义不变）。

算 breaking 的：

- 已有导出符号改签名（哪怕参数可选化）；
- 改可观测语义（错误分类、并发序、重试次数、限流窗口的默认值等）；
- 删导出符号；
- 改默认值（调用方不传就走的那个值——**默认值是对外承诺的一部分**）。

## 本仓的定级依据

定级不靠拍脑袋，逐包核两把尺：**实测下游消费方** + **历史 breaking 次数**。

- 消费方为零且无既有承诺的包一律 Experimental——「已上架待取货」的件先标明不承诺兼容，
  有下游接手时再转 Stable；
- 消费面广且判据面已定型（破坏性变更已完成对外公告、此后未再动判据面）的包转 Stable。

各包的实测消费方数字与定级理由逐条写在 `api-lifecycle.yaml` 的 `reason` 字段里，
可复算（口径见该文件头部）。

## 移除纪律

符号退役（`// Deprecated:` 标记）必须在 `api-lifecycle.yaml` 的 `symbols` 段登记四件套：
`since` / `remove` / `reason` / `replacement`。

- `remove` = **承诺删除的最晚版本**（vX.Y.Z）：最新顶层 tag ≥ `remove` 而符号仍在 ⇒
  门禁判红（到期未删即违约）；提前删合法；
- 删除动作本身必须走 BREAKING + CHANGELOG；
- 退出路径 = 删符号 + 同步移除登记，**不允许只改 `remove` 续期**。

本仓当前**零条**符号级退役登记：`async.PanicError.ErrorLegacy`（`since: v0.49.0` / `remove: v0.50.0`）的退役登记已随 **v0.51.0** 的删除动作同步移除（concurrency#504）——v0.49.0 的 `Error()` 文案补 %T 类型段是 Stable 包的跨 minor 可观测语义变更，旧文案形态以该符号保留**一个 minor 的兼容期**，到期（v0.50.0）随删除动作走 BREAKING + CHANGELOG；退出路径 = 删符号 + 同步移除登记。下次有退役时按四件套重新登记。

## timertask 并回（2027-01-02 · concurrency#608）

原顶层模块 `github.com/oekit/timertask` 并回本仓：根包与 `cron/`、`local/`、
`internal/gosafe/`、`internal/reconcile/` 成为 `timertask/` 子包（import 前缀
`github.com/oekit/concurrency/timertask`），在 `api-lifecycle.yaml` 登记为
Experimental（`since: v0.56.0`——新 import 路径首次落地发布版；旧顶层模块冻结
v0.6.11）；`timertask/redis` 仍是独立嵌套模块（module
`github.com/oekit/concurrency/timertask/redis`，tag 线
`timertask/redis/vX.Y.Z`），独立成册于 `timertask/redis/api-lifecycle.yaml`，
不登记在根清单。

## 门禁怎么跑

```bash
# 从治理仓取判据脚本并跑（CI 同款）
cd matrix-tools && python3 scripts/api_lifecycle_gate.py --repo ../concurrency
```

本仓 CI 的 `api-lifecycle` job 按 `data/matrix_tools_ref` 声明的**不可变 SHA**取判据
脚本（与伞仓 `oekit/oekit`、站点 `oekit.github.io` 同一套范式）——判据源不随
matrix-tools 的 main 漂移，同一轮 CI 里各仓验的是同一版本的判据。
