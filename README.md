# Kubernetes Vertical Pod Autoscaler Validator

零第三方依赖、Python 3.10+ 可离线运行的 VPA 一致性参考模型与确定性验收器。它把题目中的事故建成同一进程内的离散事件状态机：滞后指标、旧建议、旧 Pod/节点容量、两个控制器的下限竞争、容器级 resize 失败、驱逐重建和高频缩容振荡都会被复现；随后用单写者建议权威、CAS/epoch 围栏、原子 resize 事务和 make-before-break 迁移证明修复后的系统满足全部一致性与 SLO。

本项目不连接真实 Kubernetes、不访问网络、不依赖 root 或容器运行时。所有时间来自虚拟时钟，所有随机数来自固定种子；`run_checks.sh` 会编译代码、运行 20 个 `unittest`，并生成 `artifacts/acceptance-report.json` 与 `artifacts/trace.jsonl`。

## 复现的事故

- **旧状态覆盖当前状态**：旧 leader epoch、旧节点容量 epoch、旧指标 observation epoch 和旧 CAS base 的建议均被拒绝。
- **两个控制器提交不同下限**：建议权威在锁内执行 compare-and-swap；并发提交只有一个修订版本胜出，失败方读取当前版本后可重新协调。
- **容器半更新**：遗留顺序执行器逐容器修改，注入第二个容器失败后会留下新/旧 revision 混合；安全路径使用全有或全无的 resize 事务，失败时不提交任何容器 request 或节点记账。
- **无替代副本驱逐**：遗留路径先终止旧 Pod；安全迁移先预留容量、创建并预热替代 Pod，只有替代 Pod Ready/serving 后才在同一状态转换中切换并终止旧 Pod。
- **高频缩容振荡**：窗口峰值、10% 滞回、500ms 稳定窗口和 700ms 冷却抑制逐拍追指标；交替高低样本只产生一个稳定目标和有限迁移。
- **无界内存**：建议、Pod 资源、等待队列、指标历史均有条目数和字节数双重硬上限；soak 场景持续写入并验证 peak/limit。

## 正确性模型

- 每个工作负载在 `RecommendationAuthority` 中只有一个当前 `Recommendation`；修订单调递增，目标必须覆盖全部容器并被钳制到该工作负载的 `minAllowed/maxAllowed`。
- 每条建议携带 `authority_epoch`、`metric_window_id`、`observation_epoch`、`capacity_epoch` 和 `base_revision`；延迟旧提案不能覆盖当前状态。
- `ResizeTransaction` 先计算带符号 CPU/内存 delta 并校验正向增量容量；提交时一次性更新节点记账和所有容器 request。注入失败或提交前容量变化时不产生半提交。
- 迁移使用有界优先级/合并等待队列和全局并发预算；每个工作负载同时只有一个操作。队列项按 workload 合并，新建议只更新最新意图，不创建并发操作。
- 节点容量按 epoch 更新；Pod 删除按创建/提交时记录的 `reserved_requests` 释放，避免半更新或旧请求导致错误记账。
- `InvariantMonitor` 在每个虚拟事件后检查唯一建议、min/max、容器 revision 一致、节点不超卖、每个工作负载 serving 副本数、残留 Pending 和未受影响工作负载。

## 项目布局

```text
vpa_validator/
  quantities.py     整数 CPU millicores / MiB 资源值与约束
  config.py         时序、并发和内存硬上限
  clock.py          确定性虚拟时钟与事件堆
  bounded.py        有界 Dict/History/CoalescingQueue 和字节记账
  models.py         Workload、Recommendation、Proposal、Pod、Node、Operation
  authority.py      单写者建议权威、epoch 围栏、CAS、线程锁
  cluster.py        集群、节点记账、原子 resize 事务、Pod 生命周期
  controller.py     防抖推荐、队列调度、原子 resize、make-before-break 迁移
  invariants.py     每事件不变量监控
  performance.py    确定性调度吞吐/P99 worker 队列模型
  legacy.py         故意不安全的遗留控制器和事故复现
  scenario.py       16 工作负载混沌场景、30s soak、端到端编排
  acceptance.py     报告汇总与总验收
  cli.py            acceptance/race/soak/baseline 命令
tests/              20 个 unittest，覆盖单元、并发、事务、迁移、振荡和 CLI
run_checks.sh       编译 + unittest + 确定性验收
```

## 运行方式

```bash
./run_checks.sh

# 或分步运行
python3 -m compileall -q vpa_validator tests
python3 -m unittest discover -s tests -v
python3 -m vpa_validator acceptance \
  --seed 81725 \
  --json artifacts/acceptance-report.json \
  --trace artifacts/trace.jsonl

python3 -m vpa_validator race      # 只复现遗留事故
python3 -m vpa_validator soak      # 只运行有界内存 soak
python3 -m vpa_validator baseline # 输出基线/混沌调度性能模型
```

CLI 在所有检查通过时输出 `RESULT: PASS` 并以退出码 0 结束；任何不变量、SLO 或内存上限失败时退出码非 0。

## 最新确定性结果（seed=81725）

| 验收项 | 目标 | 实测 |
| --- | --- | --- |
| 事故后收敛 | `<= 5000 ms` | `2375 ms` |
| 迁移期可用容量下降 | `<= 10%` | `5.2122%`（min ratio `0.947878`） |
| 调度吞吐 | `>= 80%` 基线 | `0.9615`（164.78 → 158.43 pods/s） |
| P99 调度延迟增长 | `<= 15%` | `1.0511x`（1718.895 → 1806.774 ms） |
| 不变量违规 | `0` | `0` |
| 未受影响工作负载 | 持续运行且配置不变 | 4/4 健康，revision 保持 1 |
| 内存硬上限 | 全部集合不超限 | recommendations/pods/queue/history/nodes 均 `within_budget=true` |
| 遗留事故复现 | 全部故障类别 | stale overwrite、2 个竞争下限、partial resize、7 次无保护驱逐、8 次振荡提交 |
| Soak | 35.5s 虚拟时间内收敛且无违规 | 24 workloads、5760 个保留样本、94 个成功操作、0 违规 |

报告中的 `chaos.checks`、`legacy`、`soak` 和 `memory` 保存完整机器可读细节；`artifacts/trace.jsonl` 保存逐事件 JSONL 轨迹。调度 SLO 使用与主状态机同种子的确定性 worker-queue 剖面，用于稳定比较迁移控制面开销；实际迁移 Pod 的调度延迟也记录在报告 `chaos.slo.observed_migration_scheduling` 中。

## 设计边界

该验证器建模 VPA 一致性协议和调度/迁移时序，不实现完整 Kubernetes API server、kubelet、CRD 或真实 cgroup 执行。资源量使用整数 millicore/MiB；虚拟时间和固定种子保证回归可重复。需要验证真实集群行为时，可将 `authority`、`ResizeTransaction` 和迁移状态机映射到 VPA recommender/updater、Kubernetes API CAS、Pod resize 条件和 Deployment/ReplicaSet 滚动接口。
