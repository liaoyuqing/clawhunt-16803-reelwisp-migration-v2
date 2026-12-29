# ReelWisp 里程碑与检查点清单

9 个里程碑与依赖图见 `plan/breakdown.md`、`plan/dag.json`；机器可读检查点在 `plan/checkpoints.jsonl`（逐点记录证据文件 SHA-256、UTC 起止、wait_ms、tokens_in/out、退出码）。

| # | 里程碑 | 通过门禁 | 实测结论 |
|---|---|---|---|
| M0 | 冻结旧站与合成语料 | `python gates/coldstart` | ENV_READY runs=3 net=off digest=stable |
| M1A | clipd 字幕与 Remix | G01 G02 G03 | 通过（见 proof/A2/ref.json） |
| M1B | threadd 社交互动与评论 | G05 G06 | 通过 |
| M1C | 可见性与屏蔽闭包 | G04 | 通过 |
| M1D | 回填、对账、割接与回退 | G10 G11 | 通过 |
| M2A | 判分套件与 oracle/blank | `python gates/oracle` | ORACLE_OK suites=12 oracle=12/12 blank=0/12 |
| M2B | 变异测试 | `python gates/mutate` | MUTANTS valid=32 killed=32 survived=0 timeout=0 |
| M3A | 模型盲做与反作弊审计 | `python audit/trial` | TRIAL_OK runs=1 probes=9 denied=9 leak=0 trace=sealed |
| M3B | 来源与授权 | `python gates/rights` | RIGHTS_OK syn=all unknown=0 ai_train=yes |

检查点生成：`python gates/record_plan.py`（读取各门禁证据的真实 UTC 时间窗与 SHA-256 写入 `plan/checkpoints.jsonl`）；校验：`python gates/plan-gate`。
