# DynamoDB ドライバーとサーバーレス化 — 設計ドキュメント

## 概要

本ドキュメントは `store/db/dynamodb/` に実装した DynamoDB ドライバーの設計判断・トレードオフ・
運用上の懸念点を記述する。SQL を使わずに memos を AWS Lambda / Cloud Run などのサーバーレス
プラットフォームで動かすことを主目的とする。

---

## 1. ドライバーインターフェース

`Driver` インターフェース (`store/driver.go`) は SQL/NoSQL 共通のメソッドを定義する。

```go
type Driver interface {
    GetDB() *sql.DB   // SQL ドライバーは *sql.DB を返す。DynamoDB は nil を返す
    Close() error
    IsInitialized(ctx) (bool, error)
    // ... CRUD メソッド
}
```

**`GetDB()` が nil を返す意味**:
`store.Migrate()` は `GetDB() == nil` のドライバーに対してエラーを返す。
ファイルベースの SQL マイグレーションは SQL ドライバー専用であり、DynamoDB では呼び出してはならない。

**DynamoDB のテーブル初期化**:
SQL ドライバーの初期化が `Migrate()` → `preMigrate()` → LATEST.sql 適用という流れで行われるのに対し、
DynamoDB は `NewDB()` 内で `createAllTables()` を呼び出す。
接続確立と同時にテーブルが作成されるため、`Migrate()` を呼ぶ必要がない。

---

## 2. テーブル設計

### テーブル一覧

| テーブル | PK | SK | 主な GSI |
|---------|----|----|---------|
| `id_counter` | `entity_name` (S) | — | — |
| `memo` | `id` (N) | — | `uid-index`, `creator_created-index`, `creator_updated-index`, `visibility-index` |
| `user` | `id` (N) | — | `username-index`, `email-index`, `role-index`, `nickname-index` |
| `user_setting` | `user_id` (N) | `key` (S) | `key-index` |
| `system_setting` | `name` (S) | — | — |
| `activity` | `id` (N) | — | `type-index` |
| `attachment` | `id` (N) | — | `uid-index`, `creator_updated-index`, `memo_id-index`, `storage_type-index` |
| `memo_relation` | `memo_id` (N) | `related_memo_id_type` (S) | `related_memo_id-index` |
| `inbox` | `id` (N) | — | `receiver-index`, `sender-index` |
| `reaction` | `creator_id` (N) | `content_id_reaction_type` (S) | `id-index`, `content_id-index` |
| `idp` | `id` (N) | — | — |

全テーブルとも `PAY_PER_REQUEST`（オンデマンド）課金モード。
キャパシティプランニング不要で、スパイクにも自動追従する。

### 複合ソートキーの採用箇所

- **memo_relation**: SK = `"{related_memo_id}#{type}"` — 1 つのアイテムで
  `(memo_id, related_memo_id, type)` の一意性を表現。
- **reaction**: PK = `creator_id`, SK = `"{content_id}#{reaction_type}"` — 同一ユーザーが
  同一コンテンツに同一リアクションを二重登録しないことを SK で保証。

### parent_uid 非正規化

コメントメモは `parent_uid` 属性を memo アイテムに直接保持する。
SQL 版では `memo_relation` を JOIN して `parent_uid` を導出していたが、
DynamoDB には JOIN がない。

```
UpsertMemoRelation(type=COMMENT) → child memo の parent_uid を UpdateItem でセット
DeleteMemoRelation(type=COMMENT) → child memo の parent_uid を REMOVE で消去
```

**デメリット**: 二重書き込みになるため、どちらか一方が失敗すると整合性が崩れる。
DynamoDB の TransactWriteItems（最大 100 アイテム）で原子化できるが、現実装は最適化していない。

### 自動採番 (id_counter テーブル)

```
UpdateItem ADD #counter :inc=1, ReturnValues=UPDATED_NEW
```

DynamoDB の `ADD` 操作は原子的なのでレースコンディションは起きない。
ただし連続番号に「穴」が生じる可能性がある（ロールバック概念がないため）。
SQL の `AUTO_INCREMENT` と同様に、削除後に番号は再利用されない。

---

## 3. フィルター評価 (CEL → Go インメモリ)

SQL ドライバーは CEL フィルター式を SQL の `WHERE` 句に変換して DB 側で評価するが、
DynamoDB にはその手段がない。全アイテムを取得してから Go 側で評価する。

```
fetch (GSI / Scan) → unmarshal → evalCondition() → ページネーション
```

### 対応している条件型

| 型 | 例 |
|----|---|
| `LogicalCondition` | `A && B`, `A \|\| B` |
| `NotCondition` | `!pinned` |
| `FieldPredicateCondition` | `pinned`, `has_task_list` |
| `ComparisonCondition` | `visibility == "PUBLIC"`, `created_ts > now() - 86400` |
| `ContainsCondition` | `content.contains("foo")` (unicode 大文字小文字無視) |
| `InCondition` (tag 系) | `tag in ["book"]` (階層マッチ `book/fiction` も含む) |
| `InCondition` (スカラー) | `mime_type in ["image/png", "image/jpeg"]` |
| `ElementInCondition` | `"project" in tags` |
| `ListComprehensionCondition` | `tags.exists(t, t.startsWith("arch"))` |

### パフォーマンス上の懸念

- フィルターをかける前に全件を DynamoDB から取得するため、メモ数が多くなると
  **レイテンシとコストが線形に増加する**。
- 典型的な個人利用・小チーム利用（数千件）では問題ないが、大規模運用には向かない。
- 将来改善するなら DynamoDB Streams + OpenSearch で全文検索インデックスを別途構築する方法がある。

---

## 4. クレデンシャル管理

### 本番環境 (Lambda / Cloud Run)

IAM ロールをアタッチするだけで動作する。コードにキーをハードコードしない。
AWS SDK v2 の標準チェーンが環境変数 → `~/.aws/` → IMDS の順で探索する。

### ローカル開発・テスト

DynamoDB Local (Docker) を使う場合、IMDS へのアクセスがタイムアウトする問題がある。
DSN に `endpoint=http://...` が含まれているとき、自動的にダミーの静的クレデンシャルを注入する:

```go
if endpoint != "" {
    opts = append(opts, config.WithCredentialsProvider(
        credentials.NewStaticCredentialsProvider("local", "local", "local"),
    ))
}
```

---

## 5. スキーマ管理とマイグレーション

### 初期化フロー

`NewDB()` 内で `createAllTables()` を呼び出し、全テーブルを一括作成する。
テーブルが既に存在する場合は `ResourceInUseException` を無視してスキップする。
SQL ドライバーの `Migrate()` → `preMigrate()` → LATEST.sql という流れは
DynamoDB では不要であり、`store.Migrate()` は `GetDB() == nil` を検出して
即座にエラーを返すため呼び出してはならない。

スキーマバージョンは DynamoDB では管理しない。
SQL ドライバー専用の `system_setting.schema_version` に相当する値は記録されない。

### スキーマ変更

DynamoDB はスキーマレスなので、カラム追加・削除などの DDL 変更は不要。
テーブル追加や GSI 追加が必要な場合は `createAllTables()` を直接修正する。

---

## 6. DSN フォーマット

```
dynamodb://REGION[?endpoint=URL&table_prefix=PREFIX]
```

| パラメーター | 説明 | デフォルト |
|-------------|------|-----------|
| `REGION` | AWS リージョン (e.g. `us-east-1`) | 必須 |
| `endpoint` | カスタムエンドポイント (DynamoDB Local など) | — (本番 AWS エンドポイント) |
| `table_prefix` | テーブル名プレフィックス | `memos_` |

**設定例**

```bash
# 本番
MEMOS_DRIVER=dynamodb
MEMOS_DSN=dynamodb://ap-northeast-1

# ローカル開発
MEMOS_DSN=dynamodb://us-east-1?endpoint=http://localhost:8000&table_prefix=dev_

# テスト (Go テスト自動付与)
MEMOS_DSN=dynamodb://us-east-1?endpoint=http://localhost:PORT&table_prefix=test42_
```

---

## 7. サーバーレスデプロイ構成

### 想定構成

```
CloudFront / ALB
       │
  Lambda / Cloud Run (memos バイナリ)
       │                    │
  DynamoDB           S3 (添付ファイル)
```

**添付ファイル**: DynamoDB ドライバーは **S3 のみ**をサポートする。
`StorageType != S3` の場合、`CreateAttachment` はエラーを返す。
DynamoDB のアイテムサイズ上限は 400 KB であり、バイナリを直接格納することは意図していない。
`attachment` アイテムの `blob` フィールドは DynamoDB では常に空のまま運用する。

### コールドスタート対策

DynamoDB クライアント（`*dynamodb.Client`）は `NewDB()` 内で一度だけ生成され、
`store.Store` 構造体が生きている間は再利用される。Lambda のウォームインスタンスでも
HTTP コネクションプールが引き継がれるため、コールドスタート以外ではオーバーヘッドが小さい。

```go
// Close() は no-op — HTTP クライアントには持続的 TCP コネクションがない
func (d *DB) Close() error { return nil }
```

### IAM ポリシー (最小権限の例)

```json
{
  "Effect": "Allow",
  "Action": [
    "dynamodb:GetItem",
    "dynamodb:PutItem",
    "dynamodb:UpdateItem",
    "dynamodb:DeleteItem",
    "dynamodb:Query",
    "dynamodb:Scan",
    "dynamodb:DescribeTable",
    "dynamodb:CreateTable"
  ],
  "Resource": [
    "arn:aws:dynamodb:REGION:ACCOUNT:table/memos_*"
  ]
}
```

テーブル作成権限 (`CreateTable`) は初回起動時のみ必要。
運用が安定したらポリシーから外すことも検討できる。

---

## 8. 既知の制約・懸念点

### 8-1. トランザクション非サポート

現実装はトランザクションを使っていない。SQL ドライバーでは `BEGIN/COMMIT` で
複数テーブルの書き込みをアトミックにしていた操作が、DynamoDB では個別の API 呼び出しになる。

**特にリスクがある操作**:
- `UpsertMemoRelation(COMMENT)` → `memo_relation` 書き込み + `memo.parent_uid` 更新の 2 回
- `DeleteMemoRelation(COMMENT)` → 同上

障害時に片方だけ成功すると `parent_uid` 不整合が生じる。
`TransactWriteItems`（最大 25 アイテム / 1 リクエスト、4 MB 上限）で原子化できる。

### 8-2. オフセットページネーション

DynamoDB にはカーソルベースのページネーション (`LastEvaluatedKey`) しかない。
SQL の `OFFSET N` に相当する機能がないため、全件取得後に Go 側でスライスしている:

```go
func applyOffsetLimit[T any](items []T, offset, limit *int) []T { ... }
```

`Offset` が大きいほど無駄な読み取りが増え、コストもレイテンシも増大する。
UI が「次ページ」ボタン式であれば `LastEvaluatedKey` ベースの実装に切り替えられるが、
現状の API インターフェースが `Offset int` を要求しているため変更が必要。

### 8-3. テーブルスキャン (フルスキャン)

適切な GSI がない場合は `Scan` にフォールバックする。
例: 全メモを取得する場合（`CreatorID` 未指定の `ListMemos`）。

DynamoDB の `Scan` はテーブル全体を読むため、データ量が多いとコスト・レイテンシが大きい。
可能な限り `CreatorID` を絞り込み条件として渡すことが重要。

### 8-4. 一貫性モデル

DynamoDB のデフォルト読み取りは「結果整合性 (Eventually Consistent)」。
書き込み直後に別のプロセスが読んだ場合、古いデータを返すことがある。

Lambda のコンカレント実行や Cloud Run の複数インスタンスでは
まれに読み取りがステールになりうる。重要な操作は `ConsistentRead: true` を付けることで
強整合性に切り替えられる（読み取りコスト 2 倍）。現実装は全て Eventually Consistent。

### 8-5. GSI のプロジェクション

全 GSI に `ProjectionType: All` を設定しているため、
全属性が GSI にも複製される。書き込みコストと追加ストレージコストが増えるが、
GSI Query で全フィールドを追加読み取り (GetItem) なしに取得できる。
アイテムサイズが大きくなる場合は `KEYS_ONLY` + 追加 GetItem に切り替えることでコストを削減できる。

### 8-6. DynamoDB 固有のスキーマ変更戦略

SQL ドライバーは `ALTER TABLE` などでスキーマを変更できるが、DynamoDB にはない。
テーブル・GSI の追加は `createAllTables()` を直接修正して対応する。
マイグレーションファイルによる段階的変更はサポートしない。

**既存 GSI の削除・変更は無停止で行えない**。GSI を変更するには:
1. 新しい名前で GSI を追加 (`UpdateTable`)
2. コードを両方の GSI に対応させたバージョンにデプロイ
3. 古い GSI を削除

### 8-7. id_counter の連番保証

`getNextID` は単調増加するが、SQL の `AUTO_INCREMENT` と同様に「連続」は保証しない。
失敗した書き込みが途中でカウンターをインクリメントした場合、番号が飛ぶ。
これはビジネスロジック上の問題ではないが、テスト時に ID の連続性を期待してはならない。

### 8-8. コスト見積もり

個人利用・小チーム想定（メモ 10,000 件、月間 100 万リクエスト）の場合、
DynamoDB On-Demand の料金は概ね **$1〜5 / 月**程度。
フルスキャンが多発したり、大量の添付ファイル参照が起きると跳ね上がる可能性がある。

### 8-9. UpdateUser の nil 返却バグ

`UpdateUser` に渡した `UpdateUser` 構造体の更新フィールドがすべて nil の場合、
`setExprs` が空になり「現在のユーザーをそのまま返す」パスを通る。
このとき対象ユーザーが存在しないと `return nil, nil` を返してしまう（`user.go:138-139`）。

```go
if err != nil || len(users) == 0 {
    return nil, err  // err == nil かつ users が空なら (nil, nil) を返す
}
```

呼び出し側が戻り値の nil チェックをしていなければパニックになる。
`len(users) == 0` の場合は明示的にエラーを返すべき。

### 8-10. IDList/UIDList の N+1 API 呼び出し

`ListMemos` に `IDList` または `UIDList` を渡すと、1 ID あたり 1 回ずつ
`GetItem`/`QueryIndex` を個別に呼び出す（`memo.go:257-290`）。

```go
for _, id := range find.IDList {
    out, err := d.client.GetItem(...)  // N 回の API 呼び出し
}
```

`BatchGetItem`（最大 100 アイテム / 1 リクエスト）に切り替えることで
API 呼び出し回数と待機時間を大幅に削減できる。

### 8-11. O(n²) ソートとデッドコード

`sortUsersByCreatedDesc`（`user.go:261`）と添付ファイルの更新日時ソート
（`attachment.go:267`）が O(n²) の selection sort で実装されている。
同じファイル内の `sortItemsByInt64Desc`（`common.go:206`）は `sort.Slice` を
正しく使っており、結果ソートでも同様に切り替えるべき。

また `deduplicateByID`（`common.go:188`）が定義されているが呼び出し箇所がない
デッドコードになっている。将来の複数 GSI クエリで使うか、削除する。

---

## 9. テスト戦略

### ローカルテスト (DynamoDB Local)

`amazon/dynamodb-local:latest` コンテナを testcontainers で自動起動する。
各テストは一意のテーブルプレフィックスを使うことで完全に隔離される。

```bash
# DynamoDB ドライバーのみ
DRIVER=dynamodb go test -v -count=1 -timeout=300s ./store/test/...

# 全ドライバー一括 (SQLite / MySQL / PostgreSQL / DynamoDB)
go test -v -count=1 -timeout=600s ./store/test/...
```

### 実 AWS へのテスト

`MEMOS_DSN` 環境変数に実際の DSN を設定すれば、本番相当の DynamoDB に対してテストを実行できる。
テーブルプレフィックスを `ci_` などに設定し、テスト後にテーブルを削除するクリーンアップが必要。

---

## 10. 今後の改善候補

| 優先度 | 改善内容 |
|--------|---------|
| 高 | `UpdateUser` の nil 返却バグ修正 (`len(users) == 0` 時に明示エラーを返す) |
| 高 | `UpsertMemoRelation`/`DeleteMemoRelation` の `TransactWriteItems` 化 |
| 高 | `IDList`/`UIDList` の N+1 呼び出しを `BatchGetItem` に変更 |
| 高 | `ListMemos` のカーソルページネーション対応 (API インターフェース変更が必要) |
| 中 | O(n²) ソートを `sort.Slice` に統一 (`user.go`, `attachment.go`) |
| 中 | `deduplicateByID` を使用箇所に組み込むか削除 |
| 中 | 重要な読み取り操作への `ConsistentRead: true` 適用 |
| 中 | `Scan` が走るパスを GSI 追加で減らす |
| 低 | GSI を `KEYS_ONLY` に変更してストレージコストを削減 |
| 低 | DynamoDB Streams + OpenSearch による全文検索 |
