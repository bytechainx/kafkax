# kafkax 事项 26 实现仓验收记录

## 范围与提交

- 基线 `5e9e85ec683442f0516a97ae12e63ac42d363f2c`，来自共享检出的 `origin/main`。
- 代码冻结 `6a705e2874a884826b9f75998244f69b7a5ec7c0`，分支 `fix/acceptance-readiness-20261204`。隔离树位于 `.worktrees/kafkax/fix-acceptance-readiness-20261204`。
- 最终冻结 HEAD 是更新本记录的提交。用 `git log -1 --format=%H -- docs/goal-acceptance-2026-12-04.md` 解析其完整 SHA，用 `git rev-parse HEAD^` 核对代码冻结 SHA。此处用路径解析，避免文档内容改变自身提交的 SHA。最终提交的复核读数与完整 SHA 随回执提供。
- 本轮代码冻结提交与最终 HEAD 之间只有本记录的变更。用 `git diff 5e9e85e..HEAD` 审阅完整交付差异。
- `docs/标准.md` 与 `docs/API.md`、源码共同界定现行行为。TDD 登记三个新增离线入口，SDD 映射六个二级章节，E2E 新增九条公开项并实读配置、批量写入和回读。Rust 1.88 的 `const_is_empty` 仅在清单良构断言处改用已校验的集合。
- 本记录限实现仓候选及本机单节点 Kafka 证据。整仓 GO、生产发布、合入、独立包稳定性均须各自取得明确裁定。跨家族盲审和元仓库规格同步由后续步骤执行。

第 2 步元仓库同步清单包括两处正本变化。§2 已纠正配置优先级的表述，源码的三个配置入口各自读取或构造，没有 TOML、环境变量和 builder 的分层合并。原 §5「验收」移为 §6，§5 现为「批量读写与记录维护」。同步时核对旧章节引用及配置来源说明。

特性 002 的 `public-api-contract.md` 在 `### kafkax` 节新增三个离线入口，即 `KafkaProducer::publish_batch`、`KafkaPool::delete_records` 和 `KafkaConfigBuilder::batch_max_records`。`KafkaConsumer::recv_batch` 由 `live_kafka` 验证零上限拒绝及单条上限接收，由 `e2e_kafka` 验证实际回读。离线 TDD 仅登记可离线执行的入口，符合 C8。

## 离线门禁

默认 Rust 为 1.99.0。CI Clippy 和 MSRV 编译使用 1.88.0，交叉 Clippy 使用 1.100.0-nightly。本表执行 SHA 为 `6a705e2874a884826b9f75998244f69b7a5ec7c0`。

| 命令 | 退出码 | 读数 |
| --- | ---: | --- |
| `cargo fmt --all -- --check` | 0 | 格式通过 |
| `cargo +1.88.0 clippy --all-targets --all-features -- -D warnings` | 0 | CI 工具链严格 lint 通过 |
| `cargo +nightly clippy --all-targets --all-features -- -D warnings` | 0 | 交叉检查通过 |
| `cargo +1.88.0 build --all-targets --locked --offline` | 0 | 全目标编译通过 |
| `cargo test --all-targets --locked --offline` | 0 | 116 通过，0 失败，4 个真连用例默认忽略。另行显式执行 benchmark |
| `cargo test --doc --locked --offline` | 0 | 2 通过 |
| `cargo rustdoc --lib -- -D warnings` | 0 | 生成 API 文档 |
| `cargo package --no-verify --locked --offline` | 0 | 代码冻结包 46 个文件。提示 `pin-project-lite v0.2.17` 被 yank |
| `cargo deny check` | 0 | advisories、bans、licenses、sources 均为 ok。有重复依赖和 yank 告警 |
| `cargo test --bench hot_path --locked --offline` | 0 | 50,000 次 |
| `cargo test --bench hot_path --locked --offline -- --quick` | 0 | 1,000 次 |

元仓静态合规检查使用以下命令。

```bash
node /home/workspace/bytechainx/scripts/check-compliance-score.mjs --static --root /home/workspace/bytechainx --crate-dir "kafkax=$PWD"
```

在上述隔离树根执行，退出 0，汇总 0 失败。 `kafkax` 的 C2 覆盖元仓正本登记的全部 12 个入口，C8 确认三类测试离线且带豁免属性。

## 六层测试

本表执行 SHA 为 `6a705e2874a884826b9f75998244f69b7a5ec7c0`。

| 层 | 证据来源 | 读数 |
| --- | --- | --- |
| TDD | `tdd_contracts` | 离线 15/15 通过，0 失败，0 忽略。文件中共有 15 条 `TDD-PROBE`，无 `#[ignore]` |
| SDD | `sdd_spec` | 6 通过，逐一对应 `标准.md` 的六个 `##` |
| Unit | `src/` 单元测试 | 60 通过 |
| Integration | `api_surface`、`config`、`offline_failure`、`pure_functions` | 分别 5、9、5、7 通过。另有 AIDD 9 通过 |
| Benchmark | `hot_path` | 全量与 `--quick` 均退出 0 |
| E2E | `e2e_kafka` | 真连 1 通过。交错分区写入、确认顺序、按分区回读与空尾批均有断言 |

## 公开面与真连

本表执行 SHA 为 `6a705e2874a884826b9f75998244f69b7a5ec7c0`。

核对器命令为 `node /home/workspace/bytechainx/scripts/verify-e2e-coverage.mjs kafkax --crate-dir "$PWD" --json`。在隔离树根执行，`"$PWD"` 展开为上述工作树绝对路径。

| 命令 | 退出码 | 读数 |
| --- | ---: | --- |
| 核对器加 `--no-coverage` | 0 | 权威 155，声明 155，缺失 0，多余 0，`ok=true` |
| 核对器含 `cargo-llvm-cov` 和 `rustfilt` 执行层 | 0 | 76/76 公开函数实际执行 |
| `cargo test --test live_kafka -- --ignored --test-threads=1` | 0 | 2 通过，含迁入的 `recv_batch` 契约 |
| `cargo test --test live_kafka_auto_batch -- --ignored --test-threads=1` | 0 | 1 通过 |
| `cargo test --test e2e_kafka -- --include-ignored --test-threads=1` | 0 | 1 通过 |
| `cargo test --test tdd_contracts -- --test-threads=1` | 0 | 15 通过，0 失败，0 忽略 |

执行层和真连命令在子 shell 注入工作区 `.config/kafkax.env`，凭据仅在进程环境中使用。测试 topic 唯一命名。E2E 验证 DeleteRecords 请求成功及统计递增。

## INV 适用性

- INV-KX-001 现行。TDD 和 E2E 验证 ack 才推进位点及未 ack 重投。
- INV-KX-002 现行。TDD 验证非法形状先于 I/O。本轮增加整批预校验、删除记录负分区和负 offset，未执行 `i64::MAX` 专测。
- INV-KX-003 现行。离线测试验证远程强制 TLS 和回环明文规则。真连范围为回环 SASL/PLAIN。
- INV-KX-004 现行。配置测试验证 TOML 拒绝凭据、Debug 和错误输出脱敏。
- INV-KX-005 不适用。历史 produce-then-checkpoint 入口已移除。应用位点的 at-least-once 按 INV-KX-001 验收。

## 测试分层与语义变异

`tdd_contracts` 使用互斥锁串行访问环境变量，夹具退出时恢复 12 个原值。
`live_kafka` 单独加载真连配置，复用唯一 topic 生成逻辑，在清理后断言 `max=0` 返回
`Config`，`max=1` 在首条超时后返回空批。

本表执行基线 SHA 为 `6a705e2874a884826b9f75998244f69b7a5ec7c0`。从该提交导出
`/tmp/mut-kafkax-item26-c8`，用 `cargo +1.88.0 test --locked --offline --test tdd_contracts <用例> -- --exact` 执行离线变异。
`recv_batch` 使用 `--test live_kafka`，并追加 `--ignored --test-threads=1`。该用例在子 shell 注入真连配置。

| 入口 | 最小变异 | 用例 | 退出码与断言 |
| --- | --- | --- | --- |
| `publish_batch` 空白 topic | 仅删除批量方法内的 topic 预校验 | `publish_batch_checks_shape_before_io` | 101，U+3000 空白 topic 子例变红 |
| `publish_batch` 负分区 | 仅删除批量方法内的负分区预校验 | `publish_batch_checks_shape_before_io` | 101，`partition=-1` 子例变红 |
| `recv_batch` | `max == 0` 改为 `max <= 1` | `recv_batch_accepts_one_and_rejects_zero` | 101，`max=1` 被错误拒绝 |
| `delete_records` | `offset < 0` 改为 `offset <= 0` | `delete_records_checks_shape_before_io` | 101，有效的零 offset 未通过预期的未连接错误断言 |
| 自动攒批上限 | `batch_max_records > HARD_MAX_BATCH_RECORDS` 改为 `>=` | `auto_batch_accepts_inclusive_limit` | 101，等于上限时被错误拒绝 |

每个变异单独执行并因目标断言退出 101。每次恢复对应源文件后，同一用例均退出 0。临时副本及其内部 target 已删除。

## 未验证的直接行为

- 未验证 `publish_batch` 在 broker 返回 offset 数量不符时返回 `Backend`、分组投递超时和关闭取消，以及后续分组失败时保留先前提交。
- 未验证 `recv_batch` 在就绪队列条数超过 `max` 时保留余量、首条前后遇到拉取错误时的映射、同一会话不会重新交付本批丢弃的记录，以及关闭池上的零上限校验顺序。
- 未验证 `delete_records` 的请求超时、在途关闭取消、broker 拒绝的直接分类，以及实际截断非空前缀后的低水位变化和 offset 不复用。
- 未验证 `from_env` 的自动攒批字段解析失败及记录数超过硬上限时返回 `Config`。构建器的上限和等待边界有直接测试。
- 未验证自动攒批下两个便利发布入口的独立往返、跨分组阈值触发及超时后已入队记录的延迟交付。

## 遗留与边界
- 默认 stable 1.99.0 的严格 Clippy 退出 101，报 `queries overflow the depth limit!`。严格 Clippy 门禁采用表中已通过的 Rust 1.88.0 和 nightly。

- 从独立仓运行 `node /home/workspace/bytechainx/scripts/documentation/check.mjs --json docs/goal-acceptance-2026-12-04.md` 退出 2。独立仓缺少特性 024 的规则文件。本记录按源码、断言、实际输出和 UTF-8 编码人工核对。

- 本记录不构成整仓 GO、`scoped INTERNAL_PRODUCTION_RELEASED`、package stable 或合入权。
- 本验收记录随 `docs/**/*` 进入 `cargo package`。是否排除该文件列为 P1，由 Owner 裁定。

- P1 由 Owner 裁定。评估替换被 yank 的 `pin-project-lite v0.2.17`，复查 2026-12-31 到期的 `RUSTSEC-2025-0134` 和 `RUSTSEC-2026-0543` 两条例外，并决定是否启用 `#![deny(unreachable_pub)]`。
- Git 交付为本地冻结分支。变更限标准、三层测试与本记录，`src/`、`Cargo.lock`、共享主检出和元仓库均保持原状。
