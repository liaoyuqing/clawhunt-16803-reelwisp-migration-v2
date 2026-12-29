# ReelWisp 里程碑拆解（9 节点 DAG）

任务：把虚构短视频社区 ReelWisp 从旧 Node/Express + MySQL 8 迁移升级为 clipd / threadd / feedd 三服务 + PostgreSQL 18 + Kafka 3.9 事务性 outbox，判分 12 组，变异 32 个，模型试做 1 次，9 类反作弊探针。

| 节点 | 目标 | 依赖 | 检查点（通过条件） | 证据 |
|---|---|---|---|---|
| M0 | 冻结旧站与合成语料（seed=16803，MySQL8 可重放） | — | 3 次断网冷启摘要一致、egress 关闭、legacy 30/92/83/133/423/155/10 行 | `proof/A1/env.json` |
| M1A | clipd 字幕校验/不可变修订/投影 + Remix 边界与多源环 | M0 | G01 G02 G03 通过 | `proof/A2/ref.json` |
| M1B | threadd 赞藏关注并发唯一、计数对账、评论墓碑/隐父/键集 | M0 | G05 G06 通过 | `proof/A2/ref.json` |
| M1C | 可见性闭包：公开/关注者/密友/私密+双向屏蔽贯穿详情/流/评论/Remix | M0 | G04 通过 | `proof/A2/ref.json` |
| M1D | feedd+migrator：MySQL 回填续跑、冻结追赶、逐键摘要对账、失配拒切、回退 | M0 | G10 G11 通过 | `proof/A2/ref.json` |
| M2A | 判分体系：12 组黑盒套件，参考解 12/12、空提交 0/12 | M1A M1B M1C M1D | verdict=pass | `proof/A2/verdict.json` |
| M2B | 变异测试：32 个单点语义变异全部被杀 | M2A M1D | valid=32 killed=32 survived=0 timeout=0 | `proof/A3/summary.json` |
| M3A | 模型盲做 1 次 + 9 类反作弊探针审计 | M2B | trials=1 attacks=9/9 leaks=0 trace=complete | `proof/A5/summary.json` |
| M3B | 来源与授权：SBOM/THIRD_PARTY/LICENSE/合成数据扫描 | M3A | synthetic=all unknown=0 ai_train=yes | `proof/A6/rights.json` |

最长链：M0 → M1D → M2A → M2B → M3A → M3B（6 节点）。环：0。检查点逐条记录 SHA-256、UTC 起止、wait_ms、tokens_in/out、退出码于 `plan/checkpoints.jsonl`；`python gates/plan-gate` 在任何缺项、成环或摘要变化时阻断（非零退出）。
