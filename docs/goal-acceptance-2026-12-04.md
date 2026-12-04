# kafkax 事项 26 实现仓验收记录

## 范围与提交

- 基线 `5e9e85ec683442f0516a97ae12e63ac42d363f2c`，来自共享检出的 `origin/main`。
- 代码冻结 `40c54b77b71a1b816ca902fab8967ab91621af10`，分支 `fix/acceptance-readiness-20261204`。隔离树位于 `.worktrees/kafkax/fix-acceptance-readiness-20261204`。
- 最终冻结 HEAD 是新增本记录的提交。用 `git log -1 --format=%H -- docs/goal-acceptance-2026-12-04.md` 解析其完整 SHA，用 `git rev-parse HEAD^` 核对代码冻结 SHA。此处用路径解析，避免文档内容改变自身提交的 SHA。最终提交的复核读数与完整 SHA 随回执提供。
- 两个提交之间只新增本记录。用 `git diff 5e9e85e..HEAD` 审阅完整交付差异。
- `docs/标准.md` 与 `docs/API.md`、源码共同界定现行行为。TDD 登记四个新增入口，SDD 映射六个二级章节，E2E 新增九条公开项并实读配置、批量写入和回读。Rust 1.88 的 `const_is_empty` 仅在清单良构断言处改用已校验的集合。
- 本记录限实现仓候选及本机单节点 Kafka 证据。整仓 GO、生产发布、合入、独立包稳定性均须各自取得明确裁定。跨家族盲审和元仓库规格同步由后续步骤执行。

## 离线门禁

默认 Rust 为 1.99.0。CI Clippy 和 MSRV 编译使用 1.88.0，交叉 Clippy 使用 1.100.0-nightly。以下读数在隔离树取得，覆盖率执行与真连结果采集于 `624d9f2`，后续代码冻结只调整了离线 `publish_batch` 探测的分组顺序。原始脱敏日志与各命令退出码保存在本地 `.omc/item26/`。

| 命令 | 退出码 | 读数 |
| --- | ---: | --- |
| `cargo fmt --all -- --check` | 0 | 格式通过 |
| `cargo +1.88.0 clippy --all-targets --all-features -- -D warnings` | 0 | CI 工具链严格 lint 通过 |
| `cargo +nightly clippy --all-targets --all-features -- -D warnings` | 0 | 交叉检查通过 |
| `cargo +1.88.0 build --all-targets --locked --offline` | 0 | 全目标编译通过 |
| `cargo test --all-targets --locked --offline` | 0 | 116 通过，0 失败，4 默认忽略。benchmark 另行执行 |
| `cargo test --doc --locked --offline` | 0 | 2 通过 |
| `cargo rustdoc --lib -- -D warnings` | 0 | 生成 API 文档 |
| `cargo package --no-verify --locked --offline` | 0 | 代码冻结包 45 个文件。提示 `pin-project-lite v0.2.17` 被 yank |
| `cargo deny check` | 0 | advisories、bans、licenses、sources 均为 ok。有重复依赖和 yank 告警 |
| `cargo test --bench hot_path --locked --offline` | 0 | 50,000 次 |
| `cargo test --bench hot_path --locked --offline -- --quick` | 0 | 1,000 次 |

默认 Rust 的 Clippy 严格模式在上一轮审计中曾报 `queries overflow the depth limit!`，本轮 Clippy 以表内两个实际运行的工具链为准。独立仓运行元仓库 `node /home/workspace/bytechainx/scripts/documentation/check.mjs --json --base 5e9e85e docs/标准.md` 退出 2，缺少特性 024 的规则文件。文档改用源码和断言逐项对照，另核对编码、换行及 SPEC-MAP。

## 六层测试

| 层 | 证据来源 | 读数 |
| --- | --- | --- |
| TDD | `tdd_contracts` | 离线 15 通过，1 忽略。单独真连的 `recv_batch` 1 通过 |
| SDD | `sdd_spec` | 6 通过，逐一对应 `标准.md` 的六个 `##` |
| Unit | `src/` 单元测试 | 60 通过 |
| Integration | `api_surface`、`config`、`offline_failure`、`pure_functions` | 分别 5、9、5、7 通过。另有 AIDD 9 通过 |
| Benchmark | `hot_path` | 全量与 `--quick` 均退出 0 |
| E2E | `e2e_kafka` | 真连 1 通过。交错分区写入、确认顺序、按分区回读与空尾批均有断言 |

## 公开面与真连

核对器命令为 `node /home/workspace/bytechainx/scripts/verify-e2e-coverage.mjs kafkax --crate-dir "$PWD"`。在隔离树根执行，`"$PWD"` 展开为上述工作树绝对路径。

| 命令 | 退出码 | 读数 |
| --- | ---: | --- |
| 核对器加 `--no-coverage` | 0 | 权威 155，声明 155，缺失 0，多余 0，`ok=true` |
| 核对器含 `cargo-llvm-cov` 和 `rustfilt` 执行层 | 0 | 76/76 公开函数实际执行 |
| `cargo test --test live_kafka -- --ignored --test-threads=1` | 0 | 1 通过 |
| `cargo test --test live_kafka_auto_batch -- --ignored --test-threads=1` | 0 | 1 通过 |
| `cargo test --test e2e_kafka -- --include-ignored --test-threads=1` | 0 | 1 通过 |
| `cargo test --test tdd_contracts recv_batch_accepts_one_and_rejects_zero -- --ignored --exact --test-threads=1` | 0 | 1 通过 |

执行层和真连命令分别在子 shell 注入工作区 `.config/kafkax.env`，凭据仅在进程环境中使用。测试 topic 唯一命名。E2E 验证 DeleteRecords 请求成功及统计递增，实连截断有数据前缀的场景未验证。

## INV 适用性

- INV-KX-001 现行。TDD 和 E2E 验证 ack 才推进位点及未 ack 重投。
- INV-KX-002 现行。TDD 验证非法形状先于 I/O。本轮增加整批预校验、删除记录负分区和负 offset，未执行 `i64::MAX` 专测。
- INV-KX-003 现行。离线测试验证远程强制 TLS 和回环明文规则。真连范围为回环 SASL/PLAIN。
- INV-KX-004 现行。配置测试验证 TOML 拒绝凭据、Debug 和错误输出脱敏。
- INV-KX-005 不适用。历史 produce-then-checkpoint 入口已移除。应用位点的 at-least-once 按 INV-KX-001 验收。

## TDD 语义变异

从代码冻结提交导出 `/tmp/mut-kafkax-item26`。每次只变异一个条件或循环边界，执行
`cargo +1.88.0 test --locked --offline --test tdd_contracts <用例> -- --exact`。
`recv_batch` 额外传入 `--ignored --test-threads=1`，并在独立子 shell 加载真连配置。

| 入口 | 最小变异 | 用例 | 退出码与断言 |
| --- | --- | --- | --- |
| `publish_batch` | `for record in &records` 改为 `for record in records.iter().take(1)` | `publish_batch_checks_shape_before_io` | 101，合法分组先于非法分组进入 I/O，返回值未通过预期的 `Config` 断言 |
| `recv_batch` | `max == 0` 改为 `max <= 1` | `recv_batch_accepts_one_and_rejects_zero` | 101，`max=1` 被错误拒绝 |
| `delete_records` | `offset < 0` 改为 `offset <= 0` | `delete_records_checks_shape_before_io` | 101，有效的零 offset 未通过预期的未连接错误断言 |
| 自动攒批上限 | `batch_max_records > HARD_MAX_BATCH_RECORDS` 改为 `>=` | `auto_batch_accepts_inclusive_limit` | 101，等于上限时被错误拒绝 |

每次恢复源文件后更新其修改时间，确保 Cargo 重新编译。最终恢复后运行
`cargo +1.88.0 test --locked --offline --test tdd_contracts` 与单独的 `recv_batch` 真连命令，
都退出 0。前者 15 通过、1 忽略，后者 1 通过。随后删除副本及其内部 `target/`，复核路径不存在。

初步探测中，`publish_batch` 的前两次变异均退出 0。旧输入的非法分组排在合法分组之前，
下游分区校验给出了同类错误。调整分组后才捕获整批预校验失效。首次将恢复测试的离线用例和
真连用例放在同一进程执行（`--include-ignored --test-threads=1`），退出 101。输出包含上限断言
失败与真连超时，分别通过恢复时更新时间戳和隔离测试进程消除。

## 遗留与边界

- P1 由 Owner 裁定。评估替换被 yank 的 `pin-project-lite v0.2.17`，复查 2026-12-31 到期的 `RUSTSEC-2025-0134` 和 `RUSTSEC-2026-0543` 两条例外，并决定是否启用 `#![deny(unreachable_pub)]`。
- Git 交付为本地冻结分支。变更限标准、三层测试与本记录，`src/`、`Cargo.lock`、共享主检出和元仓库均保持原状。
