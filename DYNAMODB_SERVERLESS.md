# DynamoDB ドライバーとサーバーレス化 — 設計ドキュメント

## 概要

本ドキュメントは `store/db/dynamodb/` に実装した DynamoDB ドライバーの設計判断・トレードオフ・
運用上の懸念点を記述する。SQL を使わずに memos を AWS Lambda / Cloud Run などのサーバーレス
プラットフォームで動かすことを主目的とする。

---

## 変更履歴

| 日付 | 変更内容 |
|------|---------|
| 2026-03-03 | 8-1: `UpsertMemoRelation`/`DeleteMemoRelation` を `TransactWriteItems` で原子化 |
| 2026-03-03 | 8-4a: プライマリキー `GetItem` / `BatchGetItem` 全箇所に `ConsistentRead: true` を追加 |
| 2026-03-03 | 8-4b: `user_by_username` / `user_by_email` ルックアップテーブルを追加し認証パスを強整合性化 |
| 2026-03-03 | 8-6: `ensureGSIs()` 実装 — 起動時に欠損 GSI を自動追加 |
| 2026-03-03 | 8-9: `UpdateUser`/`UpdateIdentityProvider`/`UpdateInbox` の nil 返却バグを修正 |
| 2026-03-03 | 8-10: `IDList` を `BatchGetItem` に変更、`UIDList` を並列クエリに変更 |
| 2026-03-03 | 8-11: O(n²) ソートを `sort.Slice` に統一 (`user`, `attachment`, `reaction`, `inbox`)、`deduplicateByID` デッドコード削除 |
| 2026-03-03 | 8-3a: 管理機能のみが使う `List*` default スキャンをエラー化 (7 関数)、`DeleteMemoRelation` スキャンを PK Query に変更 |
| 2026-03-03 | 8-3b: `fetchMemoItems` に `visibility-index` クエリを追加、未認証アクセスのフルスキャンを解消 |
| 2026-03-03 | 8-3c: `visibility-index` に SK=`created_ts` を追加、`FindMemo.ViewerID` を追加、ホームフィードを 3 並列クエリに変更しフルスキャンを解消 |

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
| `user` | `id` (N) | — | `role-index`, `nickname-index` |
| `user_by_username` | `username` (S) | — | — |
| `user_by_email` | `email` (S) | — | — |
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

### 8-1. トランザクション非サポート ✅ 修正済み

~~現実装はトランザクションを使っていない。SQL ドライバーでは `BEGIN/COMMIT` で
複数テーブルの書き込みをアトミックにしていた操作が、DynamoDB では個別の API 呼び出しになる。~~

**修正内容** (`memo_relation.go`):
`UpsertMemoRelation(COMMENT)` と `DeleteMemoRelation(COMMENT)` の exact-match パスを
`TransactWriteItems` で原子化した。

```
UpsertMemoRelation(COMMENT):
  1. GetItem(parent memo) — 読み取りはトランザクション外 (DynamoDB の仕様)
  2. TransactWriteItems([Put memo_relation, Update memo.parent_uid])

DeleteMemoRelation(COMMENT) — exact-match パス:
  TransactWriteItems([Delete memo_relation, Update REMOVE parent_uid])
```

**残存制限**:
- `DeleteMemoRelation` のスキャン→複数削除パス（MemoID/RelatedMemoID/Type が一部 nil）は
  依然として逐次 DeleteItem。このパスは実運用でほぼ呼ばれない（呼び出し元は常に全キーを渡す）。
- `TransactWriteItems` は通常書き込みの **2倍の WCU** を消費する。

### 8-2. オフセットページネーション

DynamoDB にはカーソルベースのページネーション (`LastEvaluatedKey`) しかない。
SQL の `OFFSET N` に相当する機能がないため、全件取得後に Go 側でスライスしている:

```go
func applyOffsetLimit[T any](items []T, offset, limit *int) []T { ... }
```

`Offset` が大きいほど無駄な読み取りが増え、コストもレイテンシも増大する。
UI が「次ページ」ボタン式であれば `LastEvaluatedKey` ベースの実装に切り替えられるが、
現状の API インターフェースが `Offset int` を要求しているため変更が必要。

### 8-3. テーブルスキャン (フルスキャン) — 部分対応済み

✅ **管理機能のみの List* スキャンをエラー化** (`user.go`, `activity.go`, `attachment.go`, `reaction.go`, `memo_relation.go`, `inbox.go`, `user_setting.go`)

フィルタなしで呼ばれた場合にフルスキャンしていた 7 つの `List*` 関数の `default` ケースを、
`errors.New("unsupported: ...")` を返すように変更した。

| 関数 | 理由 |
|------|------|
| `ListUsers` default | 管理者専用エンドポイント |
| `ListActivities` default | 管理者専用エンドポイント |
| `ListAttachments` default | サービス層の呼び出し元は常にフィルタを渡す |
| `ListReactions` default | サービス層の呼び出し元は常に `ContentID/ContentIDList` を渡す |
| `ListMemoRelations` default | サービス層の呼び出し元は常に `MemoID/RelatedMemoID` を渡す |
| `ListInboxes` default | サービス層の呼び出し元は常に `ReceiverID/SenderID` を渡す |
| `ListUserSettings` default | サービス層の呼び出し元は常に `UserID` を渡す |

✅ **`DeleteMemoRelation` のスキャンを PK Query に変更** (`memo_relation.go`)

`MemoID + Type`（`RelatedMemoID` なし）での削除呼び出し（`memo_relation_service.go` から）が
フルテーブルスキャンを引き起こしていた。`memo_id` (PK) によるクエリに変更し、
結果をメモリ内でフィルタリングした後に削除する方式に変更。
COMMENT 型の削除も `TransactWriteItems` を維持。

✅ **`fetchMemoItems` に `visibility-index` クエリを追加** (`memo.go`)

`VisibilityList` が指定されかつ `CreatorID` が nil の場合、`visibility-index` GSI を使って
visibility 値ごとに並列クエリを実行してマージする。スキャンを回避できるパターン:

| 呼び出しパターン | 発生元 | 旧動作 | 新動作 |
|----------------|--------|--------|--------|
| `VisibilityList=[Public]` | 未認証ユーザーの公開メモ一覧 | フルスキャン | `visibility-index` クエリ（PUBLIC のみ取得） |
| `VisibilityList=[Public, Protected]` | 他ユーザーの公開メモ閲覧 | フルスキャン | `visibility-index` を PUBLIC/PROTECTED で並列クエリ |

**残存スキャン（構造的制約）:**

ログイン済みユーザーのホームフィードは `memo_service.go` が以下の CEL フィルタを渡す:
```
creator_id == X || visibility in ["PUBLIC", "PROTECTED"]
```
`VisibilityList` も `CreatorID` も設定されないため `fetchMemoItems` は依然としてスキャンにフォールバックする。
テーブル設計で解消できるか否かの詳細分析は以下の 8-3-2 節を参照。

**維持中のスキャン（意図的）:**
- `ListIdentityProviders`: IDP テーブルは設定数が固定・微小のため許容（コンフィグ化で廃止予定）
- `instance_setting.go`: システム設定テーブルは行数が固定・微小のため許容（コンフィグ化で廃止予定）

---

### 8-3-2. ホームフィードスキャンのテーブル設計による解消可能性（詳細分析）

#### ホームフィードが OR クエリである理由

`memo_service.go` のホームフィードロジック:

```go
// ログイン済みユーザー、CreatorID 未指定（= 全員のメモを見る）
filter := fmt.Sprintf(`creator_id == %d || visibility in ["PUBLIC", "PROTECTED"]`, currentUser.ID)
memoFind.Filters = append(memoFind.Filters, filter)
```

必要なメモの集合:

```
ホームフィード(ユーザー X) =
    {visibility = PUBLIC  (全ユーザー)}
  ∪ {visibility = PROTECTED (全ユーザー)}
  ∪ {creator_id = X  AND  visibility = PRIVATE (自分のプライベートのみ)}
```

DynamoDB は異なるパーティションキーをまたぐ OR を単一クエリで表現できない。
**この OR は構造的に複数クエリ + マージを要求する。**

---

#### 検討した設計オプションと評価

##### オプション A: `visibility-index` にソートキー追加（推奨）

変更前: `visibility-index` PK=visibility（SK なし）
変更後: `visibility-index` PK=visibility, SK=created_ts

```
visibility=PUBLIC → created_ts=1000 (memo A)
visibility=PUBLIC → created_ts=999  (memo B)
visibility=PUBLIC → created_ts=850  (memo C)
                    ...
```

**得られる効果:**
- DynamoDB が時刻順に返す（現在は返却順が不定）
- `LIMIT N + LastEvaluatedKey` による DynamoDB 側ページネーションが可能
- 「最新 N 件の PUBLIC メモ」が全件ロードなしで取得できる
- 8-2 （ページネーション問題）の部分解決にも直結

**限界:** SK を追加してもホームフィードの OR を単一クエリにはできない。

---

##### オプション B: `is_shared` スパース属性 + GSI（採用しない）

PUBLIC/PROTECTED のメモのみ `is_shared = "1"` を持つスパース属性を追加。
`is_shared-index` (PK=is_shared) でまとめて取得できる。

```
ホームフィード = 1クエリ(is_shared-index WHERE is_shared="1") + 1クエリ(creator-index WHERE creator_id=X)
              = 2クエリ (現在の実装案の 3 クエリから 1 削減)
```

**採用しない理由:**
- メモの作成・更新・削除すべてで `is_shared` の書き込みが追加（write amplification）
- 3 クエリ → 2 クエリの削減効果は並列実行時にほぼゼロ（壁時計時間は変わらない）
- 維持コストに見合わない

---

##### オプション C: `feed_partition` 複合属性 + GSI（採用しない）

各メモに属性を付与:
- PUBLIC/PROTECTED → `feed_partition = "shared"`
- PRIVATE → `feed_partition = "user:{creator_id}"`（例: `"user:42"`）

`feed-index`: PK=feed_partition, SK=created_ts

```
ホームフィード = クエリ(feed_partition="shared") + クエリ(feed_partition="user:42")
              = 2クエリ、両方が created_ts 順 → マージソートでページネーション可
```

**一見魅力的だが採用しない理由:**
- `feed_partition` 変更が必要な操作: Create/Update visibility/Delete → write amplification
- "shared" パーティション = 全インスタンスの PUBLIC+PROTECTED メモが集中 → ホットパーティション候補
- `creator_id = X` のプライベートメモには `ViewerID` が依然として必要
- 既存 `visibility-index` + `creator_created-index` の 3 クエリ並列で同等の結果が得られる

---

##### オプション D: `visibility-index` SK 追加 + `ViewerID` フィールド（推奨実装案）

テーブル設計変更とコード変更を最小限に組み合わせる。

**テーブル設計変更:**
`visibility-index` に `created_ts` をソートキーとして追加（オプション A）

**コード変更（`store.FindMemo` に追加）:**

```go
type FindMemo struct {
    // ... 既存フィールド ...
    ViewerID *int32  // ホームフィード用：閲覧者の creatorID。設定されると
                     // visibility-index(PUBLIC+PROTECTED) + creator-index(PRIVATE) の
                     // 3 並列クエリを実行し、SQL ドライバーは無視する。
}
```

**サービス層変更（後方互換）:**

```go
// memo_service.go の既存 CEL フィルタ行はそのまま残す（SQL ドライバー用）
// DynamoDB ドライバー向けに ViewerID を追加するだけ
filter := fmt.Sprintf(`creator_id == %d || visibility in ["PUBLIC", "PROTECTED"]`, currentUser.ID)
memoFind.Filters = append(memoFind.Filters, filter)
memoFind.ViewerID = &currentUser.ID  // ← 追加するのみ
```

**DynamoDB ドライバー (`fetchMemoItems`) の変更:**

```go
// ViewerID が設定されているとき = ホームフィード
if find.ViewerID != nil && find.CreatorID == nil {
    type result struct { items []map[string]types.AttributeValue; err error }
    ch := make([]result, 3)
    var wg sync.WaitGroup

    // ① PUBLIC メモ
    wg.Add(1)
    go func() { defer wg.Done()
        ch[0].items, ch[0].err = d.queryIndex(ctx, tableName, "visibility-index",
            "#v = :v", map[string]string{"#v":"visibility"},
            map[string]types.AttributeValue{":v": &types.AttributeValueMemberS{Value:"PUBLIC"}})
    }()

    // ② PROTECTED メモ
    wg.Add(1)
    go func() { defer wg.Done()
        ch[1].items, ch[1].err = d.queryIndex(ctx, tableName, "visibility-index",
            "#v = :v", map[string]string{"#v":"visibility"},
            map[string]types.AttributeValue{":v": &types.AttributeValueMemberS{Value:"PROTECTED"}})
    }()

    // ③ 自分のメモ（PRIVATE が含まれる。PUBLIC/PROTECTED の重複は後段でフィルタされる）
    wg.Add(1)
    go func() { defer wg.Done()
        ch[2].items, ch[2].err = d.queryIndex(ctx, tableName, "creator_created-index",
            "creator_id = :cid", nil,
            map[string]types.AttributeValue{":cid": &types.AttributeValueMemberN{Value:numStr(*find.ViewerID)}})
    }()

    wg.Wait()
    // merge + dedup by id, 重複は ListMemos の CEL フィルタが後段で排除する
    // ...
}
```

**評価:**
- スキャンを 3 クエリ並列に変換（壁時計時間はほぼ変わらない）
- `store.FindMemo` への変更は追加フィールドのみ（後方互換、SQL ドライバーは無視）
- `visibility-index` SK 追加と組み合わせると将来のページネーション改善にも対応
- write amplification なし、ホットパーティションリスクなし

---

#### 結論

| 問い | 答え |
|------|------|
| テーブル設計だけでスキャンを完全に解消できるか | **否** — OR クエリの性質上、ViewerID の受け渡しというコード変更が必須 |
| テーブル設計変更が有効か | **有効（オプション A）** — `visibility-index` に SK=created_ts を追加することで、各 visibility クエリが DynamoDB 側でソート・ページネーション可能になる |
| 推奨アクション | **オプション D**（`visibility-index` SK 追加 + `FindMemo.ViewerID` 追加）で実装 |

**実装難易度の見通し:**
- `visibility-index` SK 追加: 未稼働のため `createMemoTable` を変更するだけ（`ensureGSIs` は既存 GSI のキースキーマ変更に非対応だが、初期デプロイ前の変更なので問題なし）
- `FindMemo.ViewerID` 追加: 全ドライバーに影響するが追加フィールドのみ（非破壊的）
- `fetchMemoItems` の 3 クエリ並列: `VisibilityList` 並列化と同じパターン、実装は単純

### 8-4. 一貫性モデル ✅ 修正済み

~~現実装は全て Eventually Consistent。~~

**修正内容 (a): GetItem/BatchGetItem の強整合性化**
プライマリキーによる `GetItem` と `BatchGetItem` の全箇所に `ConsistentRead: true` を追加。
- `ListUsers` (by ID)、`ListMemos` (by ID / IDList)、`ListAttachments` (by ID)
- `ListActivities` (by ID)、`ListInboxes` (by ID)、`ListIdentityProviders` (by ID)
- `ListMemoRelations` (exact PK)、`UpsertMemoRelation` (parent memo 取得)

**修正内容 (b): 認証パスのルックアップテーブル化** (`tables.go`, `user.go`)

`username-index` / `email-index` GSI を廃止し、独立したルックアップテーブルに置き換え:

| テーブル | PK | 属性 |
|---------|-----|------|
| `user_by_username` | `username` (S) | `user_id` (N) |
| `user_by_email` | `email` (S) | `user_id` (N) |

```
ListUsers(username):
  GetItem(user_by_username, ConsistentRead) → user_id
  GetItem(user, ConsistentRead) → 強整合性で最新データを返す

CreateUser:
  TransactWriteItems([Put user, Put user_by_username, Put user_by_email])

UpdateUser (username/email 変更時):
  ListUsers(ID) → 旧値取得
  TransactWriteItems([Update user, Delete 旧 lookup, Put 新 lookup])

UpdateUser (username/email 変更なし):
  UpdateItem(ReturnValues: AllNew) — fast path を維持

DeleteUser:
  ListUsers(ID) → username/email 取得
  TransactWriteItems([Delete user, Delete user_by_username, Delete user_by_email])
```

**残存制限**:
- `role-index` / `nickname-index` は引き続き GSI (Eventually Consistent)。
  これらは表示用途のみで認証に使われないため問題なし。

### 8-5. GSI のプロジェクション

全 GSI に `ProjectionType: All` を設定しているため、
全属性が GSI にも複製される。書き込みコストと追加ストレージコストが増えるが、
GSI Query で全フィールドを追加読み取り (GetItem) なしに取得できる。
アイテムサイズが大きくなる場合は `KEYS_ONLY` + 追加 GetItem に切り替えることでコストを削減できる。

### 8-6. DynamoDB 固有のスキーマ変更戦略 ✅ 修正済み（GSI 追加のみ）

SQL ドライバーは `ALTER TABLE` などでスキーマを変更できるが、DynamoDB にはない。
マイグレーションファイルによる段階的変更はサポートしない。

**修正内容** (`tables.go`):
`ensureGSIs()` を実装し、`NewDB()` 起動時に各テーブルの実際の GSI と
`tableGSISpecs()` で定義した期待 GSI を比較、不足分を自動追加する。

```
起動フロー:
  createAllTables() → 新規テーブルを作成（既存はスキップ）
  ensureGSIs()      → 既存テーブルに不足 GSI があれば UpdateTable で追加
                      → waitAllGSIsActive() でポーリング（最大 3 分）
```

**新しい GSI の追加手順**:
1. `tableGSISpecs()` に新しいエントリを追加
2. 新コードをデプロイ → 起動時に `ensureGSIs()` が自動追加

**残存制限**:
- **既存 GSI の削除・変更は無停止で行えない**。変更するには:
  1. 新しい名前で GSI を `tableGSISpecs()` に追加 → デプロイ
  2. 古い GSI を使うコードを削除 → デプロイ
  3. 古い GSI を AWS コンソール / CLI で手動削除
- GSI 作成は大きなテーブルで数分〜数十分かかる。その間サーバー起動がブロックされる。

### 8-7. id_counter の連番保証

`getNextID` は単調増加するが、SQL の `AUTO_INCREMENT` と同様に「連続」は保証しない。
失敗した書き込みが途中でカウンターをインクリメントした場合、番号が飛ぶ。
これはビジネスロジック上の問題ではないが、テスト時に ID の連続性を期待してはならない。

### 8-8. コスト見積もり

個人利用・小チーム想定（メモ 10,000 件、月間 100 万リクエスト）の場合、
DynamoDB On-Demand の料金は概ね **$1〜5 / 月**程度。
フルスキャンが多発したり、大量の添付ファイル参照が起きると跳ね上がる可能性がある。

### 8-9. UpdateUser の nil 返却バグ ✅ 修正済み

~~`UpdateUser` に渡した `UpdateUser` 構造体の更新フィールドがすべて nil の場合、
`setExprs` が空になり「現在のユーザーをそのまま返す」パスを通る。
このとき対象ユーザーが存在しないと `return nil, nil` を返してしまう（`user.go:138-139`）。~~

**修正内容** (`user.go`):
```go
// 修正後
if err != nil {
    return nil, err
}
if len(users) == 0 {
    return nil, errors.Errorf("user not found: id=%d", update.ID)
}
```

### 8-10. IDList/UIDList の N+1 API 呼び出し ✅ 修正済み

~~`ListMemos` に `IDList` または `UIDList` を渡すと、1 ID あたり 1 回ずつ
`GetItem`/`QueryIndex` を個別に呼び出す。~~

**修正内容** (`memo.go`):
- `IDList`: `BatchGetItem`（最大 100 アイテム/リクエスト）に変更。N 回 → ceil(N/100) 回。
  `UnprocessedKeys` のリトライループ込みで実装。
- `UIDList`: `sync.WaitGroup` による並列 Query に変更。各 UID の round trip が重ならず、
  合計レイテンシが最大 1 クエリ分に近づく。

**残存制限**:
- `UIDList` は GSI に対する Query のため `BatchGetItem` は使えない（DynamoDB の仕様）。
  並列化で latency は改善するが、クエリ数自体は変わらない。

### 8-11. O(n²) ソートとデッドコード ✅ 修正済み

~~`sortUsersByCreatedDesc` と添付ファイルのインラインソートが O(n²) の selection sort。
`deduplicateByID` がデッドコード。~~

**修正内容**:
- `sortUsersByCreatedDesc` (`user.go`) → `sort.Slice` に置き換え O(n log n)
- `ListAttachments` のインラインソート (`attachment.go`) → `sort.Slice` に置き換え
- `deduplicateByID` (`common.go`) → 削除（呼び出し箇所なし、かつ数値 ID 処理に潜在バグあり）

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

| 優先度 | 改善内容 | 状態 |
|--------|---------|------|
| ~~高~~ | ~~`UpdateUser`/`UpdateIdentityProvider`/`UpdateInbox` の nil 返却バグ修正~~ | ✅ 修正済み |
| ~~高~~ | ~~`UpsertMemoRelation`/`DeleteMemoRelation` の `TransactWriteItems` 化~~ | ✅ 修正済み |
| ~~高~~ | ~~`IDList`/`UIDList` の N+1 呼び出しを `BatchGetItem` + 並列クエリに変更~~ | ✅ 修正済み |
| ~~中~~ | ~~`ConsistentRead: true` をプライマリキー GetItem / BatchGetItem 全箇所に適用~~ | ✅ 修正済み |
| ~~中~~ | ~~認証パス (`username`/`email` 検索) の強整合性~~ | ✅ ルックアップテーブルで解決 |
| ~~中~~ | ~~`createAllTables` に `ensureGSIs` を追加してスキーマ変更を管理~~ | ✅ 修正済み |
| ~~中~~ | ~~O(n²) ソートを `sort.Slice` に統一 (`user`, `attachment`, `reaction`, `inbox`)~~ | ✅ 修正済み |
| ~~中~~ | ~~`deduplicateByID` を使用箇所に組み込むか削除~~ | ✅ 削除済み |
| 高 | `ListMemos` のカーソルページネーション対応 (API インターフェース変更が必要) | 未着手 |
| ~~中~~ | ~~管理機能限定の `List*` フルスキャンをエラー化、`DeleteMemoRelation` を PK Query に変更~~ | ✅ 修正済み |
| ~~中~~ | ~~`ListMemos` (VisibilityList 指定・CreatorID なし) の `Scan` を `visibility-index` GSI クエリで解消~~ | ✅ 修正済み |
| ~~中~~ | ~~`visibility-index` にソートキー `created_ts` を追加（オプション A / D の前提）~~ | ✅ 修正済み |
| ~~中~~ | ~~`ListMemos` ログイン済みホームフィードの `Scan` を解消（`FindMemo.ViewerID` + 3並列クエリ、オプション D）~~ | ✅ 修正済み |
| 低 | GSI を `KEYS_ONLY` に変更してストレージコストを削減 | **採用しない** — 読み取りが書き込みより多い memos では、GSI クエリ後の BatchGetItem 追加によるレイテンシ増加とコード複雑化が節約効果を上回る |
| 低 | DynamoDB Streams + OpenSearch による全文検索 | 未着手 |
| 高 | インスタンス設定・IdP 設定のコンフィグファイル化 (→ 11 節参照) | 設計完了・未実装 |

---

## 11. インスタンス設定・IdP 設定のコンフィグファイル化（設計提案）

### 動機

現在、インスタンス設定（`system_setting` テーブル）と OAuth プロバイダー設定（`idp` テーブル）は
DynamoDB に保存されており、管理 UI から変更できる。しかしサーバーレス環境では以下の問題がある:

1. **起動時 DB スキャン**: `ListInstanceSettings` はサーバー起動のたびに `Scan` を実行する
2. **ログインページで毎回 Scan**: `ListIdentityProviders` は未認証ユーザーのアクセスごとに実行される
3. **マルチインスタンス一貫性**: Lambda / Cloud Run では複数インスタンスが同時起動するが、
   設定が DB 更新中に読まれると一時的に不整合が生じる
4. **シークレット管理**: OAuth の `client_secret` や `secret_key` が DynamoDB に平文で保存される。
   サーバーレス環境では Secrets Manager / Secret Manager による管理が標準的

**前提**: 「ランタイムで設定変更できる必要はない」— デプロイ時に設定を確定するモデルで十分。

---

### 移行対象データの分析

#### `system_setting` テーブル（4 キー）

| キー | フィールド | コンフィグ化 | 備考 |
|------|-----------|------------|------|
| `BASIC.secret_key` | JWT セッション署名鍵 | ✅ 環境変数 | 現在は初回起動時に UUID 自動生成して保存。複数インスタンスが同じ鍵を使う必要があるため、**コンフィグ化の方が安全**（明示的設定を強制できる） |
| `BASIC.schema_version` | SQL マイグレーションバージョン | ❌ DynamoDB 不要 | DynamoDB はマイグレーターを使わないため不要。ドライバー固有に除外できる |
| `GENERAL.*` | 登録可否・パスワード認証可否・カスタムプロファイル・スクリプト等 | ✅ コンフィグファイル | デプロイ時決定事項。`additional_script`/`additional_style` は複数行になるためファイル向き |
| `STORAGE.*` | ストレージ種別・S3 設定 | ✅ 環境変数 | アクセスキー等のシークレットを含む。既に `AWS_*` 環境変数で IAM ロールから取得できる |
| `MEMO_RELATED.*` | 更新時刻表示等の表示設定 | ✅ コンフィグファイル | デプロイ時決定事項 |

#### `idp` テーブル

| フィールド | コンフィグ化 | 備考 |
|-----------|------------|------|
| `type` (OAUTH2) | ✅ コンフィグファイル | |
| `client_id` | ✅ コンフィグファイル | |
| `client_secret` | ✅ 環境変数 | シークレット。AWS Secrets Manager / Parameter Store から参照 |
| `auth_url` / `token_url` / `user_info_url` | ✅ コンフィグファイル | |
| `scopes` / `field_mapping` | ✅ コンフィグファイル | |

---

### 設定ファイル設計案

DSN に `config` パラメータを追加:
```
dynamodb://us-east-1?config=/etc/memos/config.yaml
```

**config.yaml フォーマット（案）:**
```yaml
# インスタンス基本設定
secret_key: ${MEMOS_SECRET_KEY}          # 環境変数参照（必須）

general:
  disallow_user_registration: false
  disallow_password_auth: false
  disallow_change_username: false
  disallow_change_nickname: false
  week_start_day_offset: 0               # 0=日曜, 1=月曜
  custom_profile:
    title: "My Memos"
    description: ""
    logo_url: ""
  additional_script: ""
  additional_style: ""

memo_related:
  display_with_update_time: false

# ストレージ設定（S3 使用時）
storage:
  type: S3
  s3:
    endpoint: ""
    region: ${AWS_REGION}
    bucket: ${MEMOS_S3_BUCKET}
    access_key_id: ${AWS_ACCESS_KEY_ID}       # IAM ロール使用時は不要
    access_key_secret: ${AWS_SECRET_ACCESS_KEY}

# OAuth プロバイダー（0 件以上）
identity_providers:
  - name: Google
    type: OAUTH2
    identifier_filter: ""
    config:
      client_id: ${GOOGLE_CLIENT_ID}
      client_secret: ${GOOGLE_CLIENT_SECRET}  # 環境変数参照
      auth_url: https://accounts.google.com/o/oauth2/auth
      token_url: https://oauth2.googleapis.com/token
      user_info_url: https://openidconnect.googleapis.com/v1/userinfo
      scopes: [openid, email, profile]
      field_mapping:
        identifier: sub
        display_name: name
        email: email
```

環境変数参照（`${VAR_NAME}` 形式）はロード時に展開する。
AWS 環境では Secrets Manager の ARN を参照する仕組みとも組み合わせ可能。

---

### 実装方針（DynamoDB ドライバー）

#### DB 構造体にコンフィグを保持

```go
type DB struct {
    client      *dynamodb.Client
    tablePrefix string
    cfg         *instanceConfig   // 起動時にファイル/環境変数からロード
}

type instanceConfig struct {
    SecretKey         string
    General           *storepb.InstanceGeneralSetting
    Storage           *storepb.InstanceStorageSetting
    MemoRelated       *storepb.InstanceMemoRelatedSetting
    IdentityProviders []*storepb.IdentityProvider
}
```

#### Read 操作: メモリ返却（DB アクセスなし）

```go
func (d *DB) ListInstanceSettings(ctx, find) ([]*store.InstanceSetting, error) {
    return d.cfg.toInstanceSettings(find), nil   // DB 不使用
}

func (d *DB) ListIdentityProviders(ctx, find) ([]*store.IdentityProvider, error) {
    return d.cfg.toIdentityProviders(find), nil  // DB 不使用
}
```

#### Write 操作: 明示的エラー

```go
func (d *DB) UpsertInstanceSetting(ctx, upsert) (*store.InstanceSetting, error) {
    return nil, errors.New("instance settings are read-only: managed via config file")
}

func (d *DB) CreateIdentityProvider(ctx, create) (*store.IdentityProvider, error) {
    return nil, errors.New("identity providers are read-only: managed via config file")
}
```

#### テーブル削除

`tables.go` から `createSystemSettingTable()` と `createIDPTable()` を削除。
2 テーブル・2 インデックス分のコストと管理コストが消える。

---

### 影響範囲

| 箇所 | 変更 |
|------|------|
| `dynamodb/tables.go` | `system_setting`・`idp` テーブル作成コードを削除 |
| `dynamodb/instance_setting.go` | Read をメモリ返却、Write をエラー返却に変更 |
| `dynamodb/idp.go` | Read をメモリ返却、Write をエラー返却に変更 |
| `dynamodb/dynamodb.go` | `NewDB()` でコンフィグファイルのロード追加 |
| Admin UI | `UpdateInstanceSetting` / `CreateIdentityProvider` 等がエラーを返すようになる |
| テスト (`store/test/`) | DynamoDB の初期化時にコンフィグ渡しが必要 |

SQL ドライバー（SQLite / MySQL / PostgreSQL）への影響は**ゼロ**。
`store.Driver` インターフェースのシグネチャは変わらない。

---

### 懸念点・注意事項

#### 1. `secret_key` の自動生成廃止

現在の動作: 初回起動時に UUID を自動生成して DB に保存。設定漏れがない。

コンフィグ化後: **オペレーターが明示的に設定する必要がある**。
未設定の場合はサーバー起動エラーにする（無音のフォールバックは禁止）。

```
Error: secret_key is required in DynamoDB config. Generate with:
  openssl rand -base64 32
```

セキュリティ的にはこちらが望ましい（鍵の所在が明確になる）。

#### 2. `schema_version` の扱い

DynamoDB ドライバーでは SQL マイグレーションを使わないため `schema_version` は不要。
`UpsertInstanceSetting(BASIC)` が呼ばれた場合（`server.go:getOrUpsertInstanceBasicSetting`）、
`secret_key` と `schema_version` の両方を無視してエラーを返すのではなく、
`secret_key` の取得経路を DynamoDB 向けに別途実装する必要がある。

**対処案**: `server.go` の `getOrUpsertInstanceBasicSetting` を
ドライバーが `ErrReadOnly` を返した場合でも `SecretKey` をコンフィグから取得できるよう修正するか、
`GetInstanceBasicSetting` のみコンフィグ読み込みで実装して `UpsertInstanceSetting` を no-op にする。

#### 3. Admin UI の動作変化

設定・IdP 管理ページが書き込みエラーを返すようになる。
フロントエンドは現状エラーを表示するだけで機能停止しないが、UX が悪い。

**中長期対策**: DynamoDB ドライバーを使用している場合、Admin UI 側で
「設定はコンフィグファイルで管理されています」と表示し編集フォームを非表示にする。
ドライバー種別を API で返すエンドポイントが必要。

#### 4. `additional_script` / `additional_style` の扱い

これらは任意の HTML/JS/CSS を埋め込むフィールドであり、複数行・特殊文字を含む。
環境変数での管理は困難なため、**コンフィグファイル必須**。
Lambda の場合は設定ファイルをコンテナイメージに含めるか S3 からマウントする。

#### 5. 既存 DynamoDB デプロイの移行

`system_setting` テーブルに保存された設定値をコンフィグファイルに書き出す
ワンショットマイグレーションスクリプトが必要。
特に `secret_key` は**変更すると全ユーザーのセッションが無効化**されるため、
既存値をそのままコンフィグに転記することが重要。

---

### まとめ

| 観点 | 現状 | コンフィグ化後 |
|------|------|--------------|
| 起動時 DB アクセス | `system_setting` テーブルを Scan | なし（メモリ） |
| ログインページ | `idp` テーブルを Scan（毎回） | なし（メモリ） |
| シークレット管理 | DynamoDB に平文 | 環境変数 / Secrets Manager |
| マルチインスタンス一貫性 | DB 参照で一致 | デプロイ設定で一致（より強固） |
| ランタイム変更 | 管理 UI から変更可 | **不可**（再デプロイが必要） |
| DynamoDB テーブル数 | 11 | **9**（`system_setting`・`idp` 削除） |
| 実装複雑度 | 単純 | コンフィグパーサー追加が必要 |
