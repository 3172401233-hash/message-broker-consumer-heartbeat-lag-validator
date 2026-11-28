# message-broker-consumer-heartbeat-lag-validator

验证消费者心跳、任务进展和重平衡。

> **注意：本项目中所有 broker 状态均为内存模拟（simulated）。**
> 不连接任何真实 broker；group coordinator、分区分配、offset 提交、
> log end offset 全部由 `broker_sim` 在本地模拟，仅用于复现和验证
> “心跳正常但消费停滞” 这一类故障。

## 问题背景

broker 仅根据 heartbeat（session.timeout.ms）判断消费者存活。但消费者的
心跳由独立后台线程发送：长批次处理期间心跳线程仍正常，实际消费已经停止。
broker 认为该成员存活，分区还可能被重复分配给新消费者，旧成员的晚提交
也会污染 offset。

本工具把两类存活区分开：

- **网络存活（network_alive）**：心跳在 `session_timeout_ms` 内 —— 模拟 broker 的唯一判据。
- **任务进展（progressing）**：poll/commit 在 `max_poll_interval_ms` 内 —— 校验器补充的判据。
- **should_be_active = network_alive AND progressing**。

## 事件输入

JSON Lines，每行一个事件（`broker_sim/events.py` 中有完整说明）：

| type | 说明 |
| --- | --- |
| `join` | 消费者加入并分配分区 |
| `heartbeat` | 后台心跳（仅证明网络存活） |
| `poll` / `batch_start` / `batch_end` | 消费循环进展 / 批次开始 / 批次结束 |
| `commit` | offset 提交（可带 `generation`） |
| `produce` | 推进模拟 log end offset（用于计算滞后） |
| `rebalance` | 显式重分配 `assignments` |
| `tick` | 推进模拟时钟并评估超时 |

## 输出

`python main.py events.jsonl` 输出 JSON 报告：

- `consumers.*`：`network_alive` / `progressing` / `broker_considers_active` / `should_be_active`
- `lag`：实际滞后 = 模拟 log end − 已提交 offset
- `findings`：`no_progress`（心跳正常但无进展）、`stale_commit`（旧成员晚提交，按 generation fencing 拒绝）、
  `duplicate_assignment`、`erroneous_takeover`（旧 owner 心跳仍存活时被接管）、`session_timeout`
- `recovery_actions`：恢复动作（expel_member / fence_member / reject_commit / revoke_partitions）

## 运行

需要 Python 3.8.2+（代码兼容 3.8.2）。

```bash
python -m unittest                 # 运行全部测试
python main.py examples/long_batch.jsonl   # 端到端示例：长批次 + 重平衡 + 晚提交
```

测试覆盖：长批次心跳正常但无进展、批次完成视为进展、重平衡导致重复分配与
错误接管、旧成员晚提交被拒绝、session 超时、滞后计算、健康消费者、事件解析。
