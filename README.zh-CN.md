# ShapeFlux

ShapeFlux 是一个 Rust 同步运行时，面向需要“中心权威源 + 选择性复制 + 可恢复增量同步”的应用场景。

`ShapeFlux` 是项目/产品名；内部 crate 与二进制名（`sync-core`、`sync-server`、`sync-cli`）保持不变。

## 语言版本

[![English](https://img.shields.io/badge/English-README-1f6feb?style=for-the-badge)](./README.md)
[![简体中文](https://img.shields.io/badge/%E7%AE%80%E4%BD%93%E4%B8%AD%E6%96%87-%E8%AF%B4%E6%98%8E-2da44e?style=for-the-badge)](./README.zh-CN.md)
[![日本語](https://img.shields.io/badge/%E6%97%A5%E6%9C%AC%E8%AA%9E-README-d97706?style=for-the-badge)](./README.ja.md)
[![Español](https://img.shields.io/badge/Espa%C3%B1ol-README-b42318?style=for-the-badge)](./README.es.md)

翻译索引: `i18n/languages.md`

## 目录

- [为什么选择 ShapeFlux](#为什么选择-shapeflux)
- [核心能力](#核心能力)
- [架构速览](#架构速览)
- [安装](#安装)
- [快速开始](#快速开始)
- [CLI 易用参数](#cli-易用参数)
- [HTTP 接口](#http-接口)
- [访问控制](#访问控制)
- [PostgreSQL 复制](#postgresql-复制)
- [质量门禁](#质量门禁)
- [性能基线](#性能基线)
- [仓库结构](#仓库结构)
- [当前边界](#当前边界)
- [文档与翻译流程](#文档与翻译流程)
- [贡献](#贡献)
- [许可证](#许可证)

## 为什么选择 ShapeFlux

ShapeFlux 聚焦产品团队最常见的同步主链路：

- 服务端权威状态
- 基于 `ShapeSpec` 的部分复制
- 快照 + 增量 delta
- 可回放事件历史
- 基于 checkpoint 的断线续传
- 可选 PostgreSQL 逻辑复制接入

## 核心能力

- 集中式变更管线（含幂等与并发控制钩子）
- 可预测、可重放的 shape-aware diff
- 持久化事件日志抽象（`jsonl` / `sqlite`）
- WebSocket 同步服务 + HTTP 状态/控制接口
- 形状注册与客户端级访问控制
- LSN + 本地 checkpoint 复制进度持久化
- Prometheus 指标与最近 trace 导出

## 架构速览

1. `sync-core` 处理变更并产出 `RecordChange`
2. `sync-log` 持久化 `ChangeEnvelope` 以支持回放
3. `sync-server` 提供快照/增量并持久化客户端 checkpoint
4. 可选 `pg-cdc`/`pg-replication` 接入外部行级变更

详见 `docs/mvp-architecture.md`。

## 安装

### 方式 A：npm 启动器（推荐）

```bash
npm install -g @shapeflux/sflux
sflux --help
```

说明：

- 当前 npm 流程会在安装期构建 Rust 原生二进制。
- 如需跳过安装期构建，可设置 `SFLUX_SKIP_BUILD=1`。
- 之后可手动执行 `cargo build -p sync-server --bin sflux --release`。

### 方式 B：Cargo 别名（仓库开发）

仓库内置 `.cargo/config.toml`：

- `cargo sflux ...` -> 运行 `sync-server`（debug）
- `cargo sflux-release ...` -> 运行 `sync-server`（release）
- `cargo sflux-cli ...` -> 运行 `sync-cli`

## 快速开始

在仓库根目录执行：

1. 运行端到端 demo：

```bash
cargo sflux-cli demo
cargo sflux-cli demo-log
cargo sflux-cli demo-cdc
```

2. 启动服务：

```bash
sflux --demo --status 127.0.0.1:7001
```

3. 探活与观测：

```bash
curl http://127.0.0.1:7001/healthz
curl http://127.0.0.1:7001/readyz
curl http://127.0.0.1:7001/metrics
curl http://127.0.0.1:7001/traces
```

通过 Cargo 运行可用：

```bash
cargo sflux --demo --status 127.0.0.1:7001
```

## CLI 易用参数

主参数命名空间是 `--sflux-*`，并提供兼容别名。

常用简写：

- `-d` / `--demo`
- `-s` / `--status`
- `-c` / `--control`
- `-t` / `--token`
- `-a` / `--acl`
- `-e` / `--log`
- `-r` / `--replication`
- `--table`

示例：

```bash
sflux --demo --status 127.0.0.1:7001
sflux --demo --status 127.0.0.1:7001 --control --token shapeflux-secret
sflux --replication --table public.issues --status 127.0.0.1:7001
```

## HTTP 接口

| 接口 | 说明 |
| --- | --- |
| `GET /healthz` | 存活检查 |
| `GET /readyz` | 就绪检查 |
| `GET /replication/status` | 复制状态 |
| `GET /metrics` | Prometheus 指标 |
| `GET /traces` | 最近 trace 事件 |
| `GET /control/summary` | 运行时汇总 |
| `GET /control/access-control` | 当前访问控制配置 |
| `PUT /control/access-control` | 校验 + 持久化 + 热更新 |
| `GET /control/principals` | principal 策略 |
| `GET /control/shapes` | 已注册 shape |
| `GET /control/checkpoints` | 客户端续传 checkpoint |
| `GET /control/events?from=<checkpoint>&limit=<n>` | 事件回放分页 |

## 访问控制

启用访问控制：

```bash
sflux --demo --status 127.0.0.1:7001 --acl ./docs/examples/access-control.json
```

启用带 token 的控制面：

```bash
sflux --demo --status 127.0.0.1:7001 --control --token shapeflux-secret
```

启用 token 后，`/control/*` 支持：

- `Authorization: Bearer <secret>`
- `X-ShapeFlux-Control-Token: <secret>`

详见 `docs/access-control.md`。

## PostgreSQL 复制

```bash
sflux \
  --replication \
  --ensure-control-plane \
  --table public.issues \
  --progress ./target/replication-progress.json \
  --status 127.0.0.1:7001
```

说明：

- 持久化复制进度（LSN + 本地 checkpoint）
- 重启后从最新持久位点续跑
- 可通过 `--reconnect-base-ms` / `--reconnect-max-ms` 调整重连退避

## 质量门禁

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-targets --all-features
```

## 性能基线

```bash
cargo run -p sync-cli --release -- bench --records 50000 --changes 10000 --log-events 1500 --samples 3 --warmup 1
```

该命令用于本地性能回归基线，不代表通用生产 SLO。

## 仓库结构

| 路径 | 作用 |
| --- | --- |
| `crates/sync-core` | 领域模型、过滤、变更与副本逻辑 |
| `crates/sync-log` | 事件日志实现 |
| `crates/pg-cdc` | CDC 映射与导入 |
| `crates/pg-replication` | PostgreSQL 逻辑复制解码 |
| `crates/sync-protocol` | 协议类型 |
| `apps/sync-cli` | demo 与 benchmark |
| `apps/sync-server` | WebSocket 服务与状态/控制接口 |
| `docs/` | 架构与访问控制文档 |

## 当前边界

当前版本暂未包含：

- 多节点 fan-out / 分布式会话层
- 行列级策略编译器
- 访问控制管理之外的广泛写控制面 API

## 文档与翻译流程

- 英文 README 为主版本
- 翻译文件采用 `README.<locale>.md` 命名
- 语言状态见 `i18n/languages.md`
- 新增语言请基于 `i18n/README.template.md`

翻译规范：

- 保持与英文版一致的章节顺序
- 命令代码块保持原样
- 可翻译说明文字，不翻译参数名与 API 路径

## 贡献

欢迎提交 Issue 和 PR。  
较大改动建议先开 Issue 对齐范围与设计。

## 许可证

双许可证：`MIT OR Apache-2.0`。

详见：

- `LICENSE`
- `LICENSE-MIT`
- `LICENSE-APACHE`
