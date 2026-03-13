# ShapeFlux

ShapeFlux は、選択的レプリケーション、決定論的な差分配信、永続的な再開セマンティクスを必要とする中央集約型アプリケーション向けの Rust 同期ランタイムです。

`ShapeFlux` はプロジェクト/製品名です。内部 crate とバイナリ名（`sync-core`、`sync-server`、`sync-cli`）は変更していません。

## 言語

[![English](https://img.shields.io/badge/English-README-1f6feb?style=for-the-badge)](./README.md)
[![简体中文](https://img.shields.io/badge/%E7%AE%80%E4%BD%93%E4%B8%AD%E6%96%87-%E8%AF%B4%E6%98%8E-2da44e?style=for-the-badge)](./README.zh-CN.md)
[![日本語](https://img.shields.io/badge/%E6%97%A5%E6%9C%AC%E8%AA%9E-README-d97706?style=for-the-badge)](./README.ja.md)
[![Español](https://img.shields.io/badge/Espa%C3%B1ol-README-b42318?style=for-the-badge)](./README.es.md)

翻訳インデックス: `i18n/languages.md`

## 目次

- [ShapeFlux を選ぶ理由](#shapeflux-を選ぶ理由)
- [主要機能](#主要機能)
- [アーキテクチャ概要](#アーキテクチャ概要)
- [インストール](#インストール)
- [クイックスタート](#クイックスタート)
- [CLI の使いやすさ](#cli-の使いやすさ)
- [HTTP エンドポイント](#http-エンドポイント)
- [アクセス制御](#アクセス制御)
- [PostgreSQL レプリケーション](#postgresql-レプリケーション)
- [品質ゲート](#品質ゲート)
- [性能ベースライン](#性能ベースライン)
- [リポジトリ構成](#リポジトリ構成)
- [現在の境界](#現在の境界)
- [ドキュメントと翻訳ワークフロー](#ドキュメントと翻訳ワークフロー)
- [コントリビュート](#コントリビュート)
- [ライセンス](#ライセンス)

## ShapeFlux を選ぶ理由

ShapeFlux は、プロダクトチームが実運用で必要とする同期パスに集中しています。

- サーバー権威の状態管理
- `ShapeSpec` によるスコープ付きレプリケーション
- スナップショット + 増分デルタ配信
- リプレイ可能なイベント履歴
- チェックポイント付きの再接続/再開
- 任意で PostgreSQL 論理レプリケーション取り込み

中央ポリシー、テナント制御、運用可視性を重視する CRDT 代替の同期方式を提供します。

## 主要機能

- 冪等性と楽観的並行制御フックを持つ集中型ミューテーションパイプライン
- 決定論的で shape-aware な差分生成
- 耐久性イベントログ抽象（`jsonl` と `sqlite`）
- WebSocket 同期サーバー + ステータス/コントロール HTTP API
- Shape レジストリとクライアント単位のアクセス制御
- レプリケーション進捗の永続化（LSN + ローカル checkpoint）
- Prometheus 向けメトリクスと上限付き trace 出力

## アーキテクチャ概要

1. `sync-core` がミューテーションを適用し `RecordChange` を生成
2. `sync-log` が `ChangeEnvelope` を永続化してリプレイを可能化
3. `sync-server` がスナップショット/デルタを配信しクライアント checkpoint を保存
4. 任意で `pg-cdc`/`pg-replication` が外部の行変更を取り込み

詳細は `docs/mvp-architecture.md` を参照してください。

## インストール

### Option A: npm launcher（推奨 CLI UX）

```bash
npm install -g @shapeflux/sflux
sflux --help
```

メモ:

- 現在の npm フローでは、インストール時に Rust ネイティブバイナリをビルドします。
- 必要であれば `SFLUX_SKIP_BUILD=1` で postinstall ビルドをスキップできます。
- 後から `cargo build -p sync-server --bin sflux --release` でビルドできます。

### Option B: Cargo aliases（リポジトリ開発フロー）

このリポジトリには `.cargo/config.toml` のエイリアスが含まれます。

- `cargo sflux ...` -> `sync-server` を実行（`sflux` バイナリ、debug）
- `cargo sflux-release ...` -> `sync-server` を実行（`sflux` バイナリ、release）
- `cargo sflux-cli ...` -> `sync-cli` を実行

## クイックスタート

リポジトリのルートで実行します。

1. エンドツーエンドデモを実行:

```bash
cargo sflux-cli demo
cargo sflux-cli demo-log
cargo sflux-cli demo-cdc
```

2. デモデータ付きでサーバー起動:

```bash
sflux --demo --status 127.0.0.1:7001
```

3. ヘルスと可観測性を確認:

```bash
curl http://127.0.0.1:7001/healthz
curl http://127.0.0.1:7001/readyz
curl http://127.0.0.1:7001/metrics
curl http://127.0.0.1:7001/traces
```

Cargo 経由で起動する場合:

```bash
cargo sflux --demo --status 127.0.0.1:7001
```

## CLI の使いやすさ

主なフラグ命名空間は `--sflux-*` で、互換エイリアスも提供します。

よく使う短縮/エイリアス:

- `-d` / `--demo`
- `-s` / `--status`
- `-c` / `--control`
- `-t` / `--token`
- `-a` / `--acl`
- `-e` / `--log`
- `-r` / `--replication`
- `--table`

例:

```bash
sflux --demo --status 127.0.0.1:7001
sflux --demo --status 127.0.0.1:7001 --control --token shapeflux-secret
sflux --replication --table public.issues --status 127.0.0.1:7001
```

## HTTP エンドポイント

| Endpoint | Purpose |
| --- | --- |
| `GET /healthz` | Liveness |
| `GET /readyz` | Readiness |
| `GET /replication/status` | Replication worker state |
| `GET /metrics` | Prometheus exposition |
| `GET /traces` | Recent trace events |
| `GET /control/summary` | Runtime summary |
| `GET /control/access-control` | Active access-control snapshot |
| `PUT /control/access-control` | Validate + persist + hot-reload config |
| `GET /control/principals` | Registered principal policies |
| `GET /control/shapes` | Registered canonical shapes |
| `GET /control/checkpoints` | Persisted client resume checkpoints |
| `GET /control/events?from=<checkpoint>&limit=<n>` | Replayable events page |

## アクセス制御

サーバー権威の shape と principal policy で起動:

```bash
sflux --demo --status 127.0.0.1:7001 --acl ./docs/examples/access-control.json
```

保護付きコントロールプレーンを有効化:

```bash
sflux --demo --status 127.0.0.1:7001 --control --token shapeflux-secret
```

トークン認証を有効にすると、`/control/*` は以下のいずれかを受け付けます。

- `Authorization: Bearer <secret>`
- `X-ShapeFlux-Control-Token: <secret>`

`docs/access-control.md` を参照してください。

## PostgreSQL レプリケーション

レプリケーションワーカー付きでサーバー起動:

```bash
sflux \
  --replication \
  --ensure-control-plane \
  --table public.issues \
  --progress ./target/replication-progress.json \
  --status 127.0.0.1:7001
```

運用メモ:

- レプリケーション進捗は LSN とローカル checkpoint の両方を保存します。
- 再起動時は最新の永続位置から再開します。
- 再接続バックオフは `--reconnect-base-ms` と `--reconnect-max-ms` で調整できます。

## 品質ゲート

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-targets --all-features
```

## 性能ベースライン

Release ベンチマークコマンド:

```bash
cargo run -p sync-cli --release -- bench --records 50000 --changes 10000 --log-events 1500 --samples 3 --warmup 1
```

このベンチマークはローカル基準および回帰検知向けであり、汎用的な本番 SLO を示すものではありません。

## リポジトリ構成

| Path | Purpose |
| --- | --- |
| `crates/sync-core` | ドメインモデル、shape フィルタ、ミューテーション/レプリカロジック |
| `crates/sync-log` | 耐久イベントログ実装 |
| `crates/pg-cdc` | CDC 形状の変更マッパーと取り込み |
| `crates/pg-replication` | PostgreSQL 論理レプリケーションのデコード/橋渡し |
| `crates/sync-protocol` | Wire プロトコル型 |
| `apps/sync-cli` | デモ/ベンチマークコマンド |
| `apps/sync-server` | WebSocket サーバーと status/control API |
| `docs/` | アーキテクチャとアクセス制御ドキュメント |

## 現在の境界

現在の実装には意図的に以下を含めていません:

- マルチノード fan-out / 分散セッション層
- 行/列ポリシーコンパイラ
- アクセス制御管理以外の広範な書き込み管理 API

## ドキュメントと翻訳ワークフロー

README を翻訳しやすく機械変換しやすく保つため:

- 英語 README を正本とします。
- 翻訳は兄弟 markdown ファイル（`README.<locale>.md`）として管理します。
- 言語ステータスは `i18n/languages.md` で管理します。
- 新しい翻訳作成時は `i18n/README.template.md` を使用します。

翻訳ルール:

- `README.md` と同じセクション順序と見出し階層を維持する
- コマンドスニペットは変更しない
- CLI フラグや API パスではなく、説明文を翻訳する

## コントリビュート

Issue と Pull Request を歓迎します。

大きな変更は、まず Issue でスコープと設計をすり合わせてください。

## ライセンス

`MIT OR Apache-2.0` のデュアルライセンスです。

詳細:

- `LICENSE`
- `LICENSE-MIT`
- `LICENSE-APACHE`
