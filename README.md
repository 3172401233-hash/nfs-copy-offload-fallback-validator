# NFS Copy Offload Fallback Validator

面向 NFS `COPY` / server-side copy offload 与客户端普通读写回退的确定性验证器。
它在内存中建模源/目标服务器、不可变源快照、复制 token、区间进度、目录 lease、
range lock、等待队列、私有目标版本和故障时钟，并提供一个强制安全语义的权威编排
引擎与 pytest 故障套件。

这不是内核 NFS 实现补丁，而是可重复执行的参考状态机和回归验证器：所有原始故障
序列都被固化为测试，正确实现必须满足同一组提交、取消、fencing、资源释放和 SLO
约束。

## 保证的语义

- 每个复制任务只有一个权威执行路径和一个明确的 `target_version_id`；同一任务最多
  一次成功提交。
- 服务端 offload 与客户端回退不会同时提交。旧 attempt 必须先收到取消确认，或在
  grace 后被 epoch fencing；之后才允许启动唯一一次客户端回退。
- 所有数据先写入任务私有 `StagingVersion`；只有 chunk digest、长度、顺序、文件
  属性和 ACL 全部与固定源快照一致时，才原子发布为可见目标版本。
- 回退从新的私有 staging 的偏移零开始，不覆盖、不复用旧 offload 的部分块；因此
  不会产生新旧内容混合或重复块。
- token 绑定 `(job_id, snapshot_id, target_version_id, epoch)`。另一任务复用
  token 会抛出 `TokenReused`；过期/已消费 token 和错误 epoch 同样被拒绝。
- 取消和超时会向远端复制句柄传播取消；取消不会立即释放任务级 lease/range lock，
  只有远端终止或 fence、且任务进入终态后才统一释放。错误 owner 不能释放锁。
- 源或目标切换必须呈现相同 `snapshot_id` 和 `manifest_hash`；源切换最多触发一次
  明确重试，随后才允许一次客户端回退。
- token、进度区间、lease、range lock、waiter 和控制内存均有硬上限与字节记账；
  任务结束后其控制状态全部移除。
- 目标路径的 range lock 只覆盖该文件区间；其他文件和 `/mnt/dst/unrelated.txt`
  在复制期间保持可读。
- 内置 120 任务韧性负载包含源超时、目标超时、二次源故障、token 复用和无关文件
  访问；默认配置下成功率为 100%，相对无故障基线吞吐比率约 `0.97`（门槛 `0.75`），
  每个任务源切换次数不超过 1。

## 目录结构

- `nfs_copy_validator/model.py` — 任务、attempt、token、快照、chunk、lease、
  range lock、waiter、事件和结果模型。
- `nfs_copy_validator/limits.py` — `ResourceLimits` 与带条目数/字节上限的
  `BoundedRegistry`。
- `nfs_copy_validator/snapshot.py` — 不可变快照构造、源服务器集群和一致性切换选择。
- `nfs_copy_validator/destination.py` — 私有 staging、校验和原子版本发布。
- `nfs_copy_validator/resources.py` — token、进度、lease、锁和等待队列注册表。
- `nfs_copy_validator/transport.py` — 虚拟时钟、脚本化 chunk 故障和远端复制句柄。
- `nfs_copy_validator/engine.py` — 权威状态机、超时/取消/fencing、一次切换重试
  和唯一客户端回退。
- `nfs_copy_validator/validator.py` — 对完成任务的事件顺序、最终文件、ACL、资源
  清理和重试边界做独立检查。
- `nfs_copy_validator/scenarios.py` — 确定性世界和端到端混乱场景。
- `nfs_copy_validator/benchmark.py` — 完成率、吞吐比率、重试和内存峰值基准。
- `tests/` — 36 个 pytest 用例，按需求场景组织。

## 运行测试

```bash
python3 -m venv .venv
.venv/bin/pip install pytest
.venv/bin/pytest -q
```

当前环境验证结果：

```text
..................................                                       [100%]
36 passed
```

## 运行内置场景

端到端混乱场景会依次注入源服务器超时、目标服务器超时和 token 复用尝试，然后通过
已退役的服务端路径启动客户端回退：

```bash
.venv/bin/python -m nfs_copy_validator
```

退出码为 `0` 表示场景、独立校验、token 拒绝和无关文件访问全部通过；输出为 JSON
报告，包含结果、校验 checks 和完整事件序列。

运行 SLO 基准：

```bash
.venv/bin/python -m nfs_copy_validator --benchmark --jobs 120
```

关键输出示例（确定性模拟，虚拟传输时间）：

```text
overall=true
throughput_ratio=0.9699
resilient.success_rate=1.0
resilient.max_source_switches_per_job=1
resilient.token_reuse_blocked=8
resilient.current_registry_entries={tokens:0, progress_intervals:0, leases:0, range_locks:0, waiters:0}
```

## 需求到测试映射

- 正常一次提交、数据/属性/ACL 一致：`tests/test_normal_offload.py`
- 私有 staging、原子发布、旧版本不混合：`tests/test_normal_offload.py`、
  `tests/test_authority_atomicity.py`
- 唯一权威、陈旧 epoch/fence 写入拒绝、重复提交拒绝：
  `tests/test_authority_atomicity.py`、`tests/test_token_fencing.py`
- 源/目标超时、取消传播、显式取消、取消确认、客户端超时回退：
  `tests/test_timeouts_cancellation.py`
- token 复用、错误任务、退休 token、epoch mismatch 和容量上限：
  `tests/test_token_fencing.py`
- lease/range lock 持有、错误 owner 释放、权威轮换不丢失锁、锁区间冲突和 waiter
  上限：`tests/test_locks_leases_waiters.py`
- 源/目标切换同一快照、manifest 不一致拒绝、源切换一次预算和元数据一致：
  `tests/test_snapshot_failover.py`
- 控制结构硬上限、内存记账、无关文件访问和 SLO：
  `tests/test_bounds_isolation_slo.py`
- 原始故障交织端到端场景和独立 validator：`tests/test_end_to_end_chaos.py`、
  `tests/test_cli_and_validator.py`

## 设计要点

时间和故障全部由 `SimulationClock` 与 `ChunkFault` 显式驱动，测试不依赖真实线程、
网络或 NFS 内核。引擎采用单线程状态机，但事件和资源所有权对应真实分布式协议中的
权威 epoch、fencing token、取消确认和原子版本切换。若要接入真实 NFS 实现，可将
`RemoteCopyHandle` 替换为 `COPY`/`COPY_NOTIFY` 客户端，将 `TargetFileSystem`
替换为实际临时文件与 `renameat2(RENAME_EXCHANGE)`/原子发布调用，同时保留
`CopyCoordinator` 的状态转移、资源边界和 `validate_completed_job` 检查。
