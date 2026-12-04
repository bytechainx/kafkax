# kafkax 事项 26 实现仓验收记录

## 范围与提交

- 基线 `5e9e85ec683442f0516a97ae12e63ac42d363f2c`，来自共享检出的 `origin/main`。
- 代码冻结 `b1f95da08e695e54d986ae24f6a24ae03a886df7`，分支 `fix/acceptance-readiness-20261204`。隔离树位于 `.worktrees/kafkax/fix-acceptance-readiness-20261204`。
- 最终冻结 HEAD 是更新本记录的提交。用 `git log -1 --format=%H -- docs/goal-acceptance-2026-12-04.md` 解析其完整 SHA，用 `git rev-parse HEAD^` 核对代码冻结 SHA。此处用路径解析，避免文档内容改变自身提交的 SHA。最终提交的复核读数与完整 SHA 随回执提供。
- 本轮代码冻结提交与最终 HEAD 之间只有本记录的变更。用 `git diff 5e9e85e..HEAD` 审阅完整交付差异。
- `docs/标准.md` 与 `docs/API.md`、源码共同界定现行行为。TDD 登记四类新增行为，SDD 映射六个二级章节，E2E 新增九条公开项并实读配置、批量写入和回读。Rust 1.88 的 `const_is_empty` 仅在清单良构断言处改用已校验的集合。
- 本记录限实现仓候选及本机单节点 Kafka 证据。整仓 GO、生产发布、合入、独立包稳定性均须各自取得明确裁定。跨家族盲审和元仓库规格同步由后续步骤执行。

第 2 步元仓库同步清单包括两处正本变化。§2 已纠正配置优先级的表述，源码的三个配置入口各自读取或构造，没有 TOML、环境变量和 builder 的分层合并。原 §5「验收」移为 §6，§5 现为「批量读写与记录维护」。同步时核对旧章节引用及配置来源说明。

## 离线门禁

默认 Rust 为 1.99.0。CI Clippy 和 MSRV 编译使用 1.88.0，交叉 Clippy 使用 1.100.0-nightly。本表执行 SHA 为 `b1f95da08e695e54d986ae24f6a24ae03a886df7`。

| 命令 | 退出码 | 读数 |
| --- | ---: | --- |
| `cargo fmt --all -- --check` | 0 | 格式通过 |
| `cargo +1.88.0 clippy --all-targets --all-features -- -D warnings` | 0 | CI 工具链严格 lint 通过 |
| `cargo +nightly clippy --all-targets --all-features -- -D warnings` | 0 | 交叉检查通过 |
| `cargo +1.88.0 build --all-targets --locked --offline` | 0 | 全目标编译通过 |
| `cargo test --all-targets --locked --offline` | 0 | 116 通过，0 失败，4 默认忽略。benchmark 另行执行 |
| `cargo test --doc --locked --offline` | 0 | 2 通过 |
| `cargo rustdoc --lib -- -D warnings` | 0 | 生成 API 文档 |
| `cargo package --no-verify --locked --offline` | 0 | 代码冻结包 46 个文件。提示 `pin-project-lite v0.2.17` 被 yank |
| `cargo deny check` | 0 | advisories、bans、licenses、sources 均为 ok。有重复依赖和 yank 告警 |
| `cargo test --bench hot_path --locked --offline` | 0 | 50,000 次 |
| `cargo test --bench hot_path --locked --offline -- --quick` | 0 | 1,000 次 |

## 六层测试

本表执行 SHA 为 `b1f95da08e695e54d986ae24f6a24ae03a886df7`。

| 层 | 证据来源 | 读数 |
| --- | --- | --- |
| TDD | `tdd_contracts` | 离线 15 通过，1 忽略。注入真连配置后同进程运行 16 通过、0 忽略 |
| SDD | `sdd_spec` | 6 通过，逐一对应 `标准.md` 的六个 `##` |
| Unit | `src/` 单元测试 | 60 通过 |
| Integration | `api_surface`、`config`、`offline_failure`、`pure_functions` | 分别 5、9、5、7 通过。另有 AIDD 9 通过 |
| Benchmark | `hot_path` | 全量与 `--quick` 均退出 0 |
| E2E | `e2e_kafka` | 真连 1 通过。交错分区写入、确认顺序、按分区回读与空尾批均有断言 |

## 公开面与真连

本表执行 SHA 为 `b1f95da08e695e54d986ae24f6a24ae03a886df7`。

核对器命令为 `node /home/workspace/bytechainx/scripts/verify-e2e-coverage.mjs kafkax --crate-dir "$PWD" --json`。在隔离树根执行，`"$PWD"` 展开为上述工作树绝对路径。

| 命令 | 退出码 | 读数 |
| --- | ---: | --- |
| 核对器加 `--no-coverage` | 0 | 权威 155，声明 155，缺失 0，多余 0，`ok=true` |
| 核对器含 `cargo-llvm-cov` 和 `rustfilt` 执行层 | 0 | 76/76 公开函数实际执行 |
| `cargo test --test live_kafka -- --ignored --test-threads=1` | 0 | 1 通过 |
| `cargo test --test live_kafka_auto_batch -- --ignored --test-threads=1` | 0 | 1 通过 |
| `cargo test --test e2e_kafka -- --include-ignored --test-threads=1` | 0 | 1 通过 |
| `cargo test --test tdd_contracts -- --include-ignored --test-threads=1` | 0 | 同进程 16 通过，0 失败，0 忽略 |

执行层和真连命令分别在子 shell 注入工作区 `.config/kafkax.env`，凭据仅在进程环境中使用。测试 topic 唯一命名。E2E 验证 DeleteRecords 请求成功及统计递增。

## INV 适用性

- INV-KX-001 现行。TDD 和 E2E 验证 ack 才推进位点及未 ack 重投。
- INV-KX-002 现行。TDD 验证非法形状先于 I/O。本轮增加整批预校验、删除记录负分区和负 offset，未执行 `i64::MAX` 专测。
- INV-KX-003 现行。离线测试验证远程强制 TLS 和回环明文规则。真连范围为回环 SASL/PLAIN。
- INV-KX-004 现行。配置测试验证 TOML 拒绝凭据、Debug 和错误输出脱敏。
- INV-KX-005 不适用。历史 produce-then-checkpoint 入口已移除。应用位点的 at-least-once 按 INV-KX-001 验收。

## TDD 同进程回归与语义变异

在上一轮最终 HEAD `a280716b88d5e168a68c9cef687a41ddab6119bc` 复现
`cargo test --test tdd_contracts -- --include-ignored --test-threads=1` 退出 101，
15 通过、1 失败。离线夹具清除了进程启动时注入的 Kafka 配置，随后真连用例建连超时。
返工后，离线夹具持有互斥锁，按原值恢复 12 个环境变量。真连用例在同一把锁下读取配置，
随后释放锁并建立连接。新冻结 SHA 上同一命令退出 0，16 个用例均通过。

本表执行基线 SHA 为 `b1f95da08e695e54d986ae24f6a24ae03a886df7`。从该提交导出临时副本
`/tmp/mut-kafkax-item26`，执行 `cargo +1.88.0 test --locked --offline --test tdd_contracts <用例> -- --exact`。
`recv_batch` 额外传入 `--ignored --test-threads=1`，并在子 shell 注入真连配置。

| 入口 | 最小变异 | 用例 | 退出码与断言 |
| --- | --- | --- | --- |
| `publish_batch` 空白 topic | 仅删除批量方法内的 topic 预校验 | `publish_batch_checks_shape_before_io` | 101，U+3000 空白 topic 子例变红 |
| `publish_batch` 负分区 | 仅删除批量方法内的负分区预校验 | `publish_batch_checks_shape_before_io` | 101，`partition=-1` 子例变红 |
| `recv_batch` | `max == 0` 改为 `max <= 1` | `recv_batch_accepts_one_and_rejects_zero` | 101，`max=1` 被错误拒绝 |
| `delete_records` | `offset < 0` 改为 `offset <= 0` | `delete_records_checks_shape_before_io` | 101，有效的零 offset 未通过预期的未连接错误断言 |
| 自动攒批上限 | `batch_max_records > HARD_MAX_BATCH_RECORDS` 改为 `>=` | `auto_batch_accepts_inclusive_limit` | 101，等于上限时被错误拒绝 |

每个变异独立生效，恢复源文件后更新时间戳。恢复后执行
`cargo +1.88.0 test --locked --offline --test tdd_contracts`，退出 0，15 通过、1 忽略。
在子 shell 注入真连配置后执行
`cargo +1.88.0 test --locked --offline --test tdd_contracts -- --include-ignored --test-threads=1`，
退出 0，16 通过、0 忽略。副本及其内部 target 已删除。

## 未验证的直接行为

- 未验证 `publish_batch` 在 broker 返回 offset 数量不符时返回 `Backend`、分组投递超时和关闭取消，以及后续分组失败时保留先前提交。
- 未验证 `recv_batch` 在就绪队列条数超过 `max` 时保留余量、首条前后遇到拉取错误时的映射、同一会话不会重新交付本批丢弃的记录，以及关闭池上的零上限校验顺序。
- 未验证 `delete_records` 的请求超时、在途关闭取消、broker 拒绝的直接分类，以及实际截断非空前缀后的低水位变化和 offset 不复用。
- 未验证 `from_env` 的自动攒批字段解析失败及记录数超过硬上限时返回 `Config`。构建器的上限和等待边界有直接测试。
- 未验证自动攒批下两个便利发布入口的独立往返、跨分组阈值触发及超时后已入队记录的延迟交付。

## 遗留与边界

- 本记录不构成整仓 GO、`scoped INTERNAL_PRODUCTION_RELEASED`、package stable 或合入权。
- `recv_batch` 的公开会话 TDD 用例带有 `#[ignore]`。默认离线 CI 跳过该契约，必须显式加入真连运行才能验证。
- 本验收记录随 `docs/**/*` 进入 `cargo package`。是否排除该文件列为 P1，由 Owner 裁定。

- P1 由 Owner 裁定。评估替换被 yank 的 `pin-project-lite v0.2.17`，复查 2026-12-31 到期的 `RUSTSEC-2025-0134` 和 `RUSTSEC-2026-0543` 两条例外，并决定是否启用 `#![deny(unreachable_pub)]`。
- Git 交付为本地冻结分支。变更限标准、三层测试与本记录，`src/`、`Cargo.lock`、共享主检出和元仓库均保持原状。
