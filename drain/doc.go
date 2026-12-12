// Package drain 优雅排水：计划内重启的零孤儿收刀。
//
// 生命周期: Experimental（v0.47.0 定级）——本包仍会改、删、拆，不承诺任何
// 兼容，升级风险自负。
//
// 自 goagent-kernel 的 drain 包整体上抛归位（concurrency#476 / kernel#662；
// 在 kernel 侧自 v0.33.0 起定级 Stable，判据面已冻结——本仓初值如实记为
// Experimental，晋级按 api-compat 惯例走）。概念域是「停机路径上对**调用方
// 自有的在途集合**做收敛」，与 loop（周期循环骨架）/ async.DetachedContext
// （带 enricher 的脱钩单件）/ budget（记账配额）同仓为邻但互不覆盖；
// 进程级组合根（信号 / 关闭序 / closers）归 core/lifecycle，本包只认
// Turns 能力面注入的计数与取消。
//
// # 问题形态
//
// 进程收到终止信号时立即取消根 ctx 并逆序关资源 —— 在途轮瞬时被杀，
// 用户侧表现为「问题问到一半没了」，而这在每次计划内重启、滚动更新、
// 容器停止时都会复现。
//
// 双件配合把「被杀」变成「自然收敛」：
//   - 轮 ctx 与根 ctx **取消脱钩**（取消与值保留，取消传播切断）：根 ctx 死不再
//     即时杀轮，轮内的用户取消 / 接管语义原样保留（取消源仍挂在脱钩后的基座上）；
//     **入参 Deadline 不保留**（context.WithoutCancel 契约：返回 no Deadline）——
//     需要超时请在脱钩后用 context.WithTimeout 重建；
//   - 本包 Drain 是唯一收刀点：轮询等在途轮收敛，预算耗尽才强制取消遗留轮。
//
// 收尾语义：强制路径按宿主的「进程停机」分支处理（不写终态，留给启动对账）。
// **排水失败不阻断关停链** —— Drain 无返回值：排水结果不进返回面，失败经
// 日志 / cause 留痕，最坏情况是「和没排水一样」，不会更坏：ctx 没有期限时
// 由 budget 自建兜底期限（kernel#206），「永不返回、停机链卡死、最终靠外层
// SIGKILL」不是本包的形态。
//
// 本包不关心「轮」是什么，只认 Turns 提供的在途计数与批量取消能力。
//
// # 两个排水档位共用同一份收敛循环
//
// 全局（Drain）与会话级（DrainSession，见 session.go）只差「问哪个计数」与
// 「怎么取消」，循环本身在 converge.go——停机路径上的并发控制不该有两份。
//
// # 日志：走 logx.Delegating，不回收调
//
// 留痕一律经 oekit/logx 的包级 Delegating logger（懒解析宿主后端）。宿主用
// logx.SetDefault 换后端即可，**不需要把日志函数传进来**——kernel 旧版
// Drain 曾带 logf func(string, ...any) 参数，把 printf 风格焊进了公开 API
// 签名：宿主每次调用都要包一层 adapter，且无法统一日志级别与 kv 结构。
// 现签名只收三参。
package drain
