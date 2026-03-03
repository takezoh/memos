package dynamodb

import (
	"context"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/pkg/errors"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/usememos/memos/plugin/filter"
	storepb "github.com/usememos/memos/proto/gen/store"
	"github.com/usememos/memos/store"
)

// memoItem is the DynamoDB representation of a memo.
type memoItem struct {
	ID         int32  `dynamodbav:"id"`
	UID        string `dynamodbav:"uid"`
	CreatorID  int32  `dynamodbav:"creator_id"`
	CreatedTs  int64  `dynamodbav:"created_ts"`
	UpdatedTs  int64  `dynamodbav:"updated_ts"`
	RowStatus  string `dynamodbav:"row_status"`
	Content    string `dynamodbav:"content"`
	Visibility string `dynamodbav:"visibility"`
	Pinned     bool   `dynamodbav:"pinned"`
	Payload    string `dynamodbav:"payload"` // JSON string
	ParentUID  string `dynamodbav:"parent_uid,omitempty"`
}

func memoFromItem(item map[string]types.AttributeValue) (*store.Memo, error) {
	var m memoItem
	if err := attributevalue.UnmarshalMap(item, &m); err != nil {
		return nil, errors.Wrap(err, "failed to unmarshal memo item")
	}

	memo := &store.Memo{
		ID:         m.ID,
		UID:        m.UID,
		CreatorID:  m.CreatorID,
		CreatedTs:  m.CreatedTs,
		UpdatedTs:  m.UpdatedTs,
		RowStatus:  store.RowStatus(m.RowStatus),
		Content:    m.Content,
		Visibility: store.Visibility(m.Visibility),
		Pinned:     m.Pinned,
	}

	if m.ParentUID != "" {
		uid := m.ParentUID
		memo.ParentUID = &uid
	}

	payload := &storepb.MemoPayload{}
	if m.Payload != "" {
		if err := protojsonUnmarshaler.Unmarshal([]byte(m.Payload), payload); err != nil {
			return nil, errors.Wrap(err, "failed to unmarshal memo payload")
		}
	}
	memo.Payload = payload

	return memo, nil
}

func (d *DB) CreateMemo(ctx context.Context, create *store.Memo) (*store.Memo, error) {
	id, err := d.getNextID(ctx, "memo")
	if err != nil {
		return nil, err
	}
	create.ID = id

	now := time.Now().Unix()
	if create.CreatedTs == 0 {
		create.CreatedTs = now
	}
	if create.UpdatedTs == 0 {
		create.UpdatedTs = now
	}
	if create.RowStatus == "" {
		create.RowStatus = store.Normal
	}

	payloadStr := "{}"
	if create.Payload != nil {
		b, err := protojson.Marshal(create.Payload)
		if err != nil {
			return nil, errors.Wrap(err, "failed to marshal memo payload")
		}
		payloadStr = string(b)
	}

	parentUID := ""
	if create.ParentUID != nil {
		parentUID = *create.ParentUID
	}

	item, err := attributevalue.MarshalMap(memoItem{
		ID:         create.ID,
		UID:        create.UID,
		CreatorID:  create.CreatorID,
		CreatedTs:  create.CreatedTs,
		UpdatedTs:  create.UpdatedTs,
		RowStatus:  string(create.RowStatus),
		Content:    create.Content,
		Visibility: string(create.Visibility),
		Pinned:     create.Pinned,
		Payload:    payloadStr,
		ParentUID:  parentUID,
	})
	if err != nil {
		return nil, errors.Wrap(err, "failed to marshal memo")
	}

	_, err = d.client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String(d.tableName("memo")),
		Item:      item,
	})
	if err != nil {
		return nil, errors.Wrap(err, "failed to put memo")
	}

	return create, nil
}

func (d *DB) ListMemos(ctx context.Context, find *store.FindMemo) ([]*store.Memo, error) {
	items, err := d.fetchMemoItems(ctx, find)
	if err != nil {
		return nil, err
	}

	// Convert to store.Memo objects.
	memos := make([]*store.Memo, 0, len(items))
	for _, item := range items {
		memo, err := memoFromItem(item)
		if err != nil {
			return nil, err
		}
		memos = append(memos, memo)
	}

	// Apply Go-level filters (CEL expressions).
	if len(find.Filters) > 0 {
		engine, err := filter.DefaultEngine()
		if err != nil {
			return nil, err
		}
		filtered := memos[:0]
		for _, memo := range memos {
			match, err := matchMemoFilters(ctx, engine, memo, find.Filters)
			if err != nil {
				return nil, err
			}
			if match {
				filtered = append(filtered, memo)
			}
		}
		memos = filtered
	}

	// Apply ExcludeComments filter.
	if find.ExcludeComments {
		filtered := memos[:0]
		for _, memo := range memos {
			if memo.ParentUID == nil {
				filtered = append(filtered, memo)
			}
		}
		memos = filtered
	}

	// Apply VisibilityList filter.
	if len(find.VisibilityList) > 0 {
		visSet := make(map[store.Visibility]bool, len(find.VisibilityList))
		for _, v := range find.VisibilityList {
			visSet[v] = true
		}
		filtered := memos[:0]
		for _, memo := range memos {
			if visSet[memo.Visibility] {
				filtered = append(filtered, memo)
			}
		}
		memos = filtered
	}

	// Apply RowStatus filter.
	if find.RowStatus != nil {
		filtered := memos[:0]
		for _, memo := range memos {
			if memo.RowStatus == *find.RowStatus {
				filtered = append(filtered, memo)
			}
		}
		memos = filtered
	}

	// Sort.
	order := "desc"
	if find.OrderByTimeAsc {
		order = "asc"
	}
	sortMemos(memos, find.OrderByPinned, find.OrderByUpdatedTs, order)

	// ExcludeContent.
	if find.ExcludeContent {
		for _, memo := range memos {
			memo.Content = ""
		}
	}

	// Pagination.
	memos = applyOffsetLimit(memos, find.Offset, find.Limit)

	return memos, nil
}

// fetchMemoItems fetches raw DynamoDB items using the most selective index available.
func (d *DB) fetchMemoItems(ctx context.Context, find *store.FindMemo) ([]map[string]types.AttributeValue, error) {
	tableName := d.tableName("memo")

	// Single ID lookup.
	if find.ID != nil {
		out, err := d.client.GetItem(ctx, &dynamodb.GetItemInput{
			TableName:      aws.String(tableName),
			ConsistentRead: aws.Bool(true),
			Key: map[string]types.AttributeValue{
				"id": &types.AttributeValueMemberN{Value: numStr(*find.ID)},
			},
		})
		if err != nil {
			return nil, errors.Wrap(err, "failed to get memo by id")
		}
		if out.Item == nil {
			return nil, nil
		}
		return []map[string]types.AttributeValue{out.Item}, nil
	}

	// Single UID lookup.
	if find.UID != nil {
		items, err := d.queryIndex(ctx, tableName, "uid-index",
			"#uid = :uid",
			map[string]string{"#uid": "uid"},
			map[string]types.AttributeValue{":uid": &types.AttributeValueMemberS{Value: *find.UID}},
		)
		if err != nil {
			return nil, err
		}
		return items, nil
	}

	// List of IDs — use BatchGetItem to reduce N round trips to ceil(N/100).
	if len(find.IDList) > 0 {
		var items []map[string]types.AttributeValue
		const batchSize = 100
		for i := 0; i < len(find.IDList); i += batchSize {
			end := i + batchSize
			if end > len(find.IDList) {
				end = len(find.IDList)
			}
			chunk := find.IDList[i:end]

			keys := make([]map[string]types.AttributeValue, 0, len(chunk))
			for _, id := range chunk {
				keys = append(keys, map[string]types.AttributeValue{
					"id": &types.AttributeValueMemberN{Value: numStr(id)},
				})
			}

			requestItems := map[string]types.KeysAndAttributes{
				tableName: {Keys: keys, ConsistentRead: aws.Bool(true)},
			}
			for len(requestItems) > 0 {
				out, err := d.client.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{
					RequestItems: requestItems,
				})
				if err != nil {
					return nil, errors.Wrap(err, "failed to batch get memos by id list")
				}
				items = append(items, out.Responses[tableName]...)
				requestItems = out.UnprocessedKeys
			}
		}
		return items, nil
	}

	// List of UIDs — query uid-index in parallel to reduce total latency.
	if len(find.UIDList) > 0 {
		type uidResult struct {
			items []map[string]types.AttributeValue
			err   error
		}
		results := make([]uidResult, len(find.UIDList))
		var wg sync.WaitGroup
		for i, uid := range find.UIDList {
			wg.Add(1)
			go func(idx int, u string) {
				defer wg.Done()
				fetched, err := d.queryIndex(ctx, tableName, "uid-index",
					"#uid = :uid",
					map[string]string{"#uid": "uid"},
					map[string]types.AttributeValue{":uid": &types.AttributeValueMemberS{Value: u}},
				)
				results[idx] = uidResult{items: fetched, err: err}
			}(i, uid)
		}
		wg.Wait()

		var items []map[string]types.AttributeValue
		for _, r := range results {
			if r.err != nil {
				return nil, r.err
			}
			items = append(items, r.items...)
		}
		return items, nil
	}

	// Query by creator ID.
	if find.CreatorID != nil {
		indexName := "creator_created-index"
		if find.OrderByUpdatedTs {
			indexName = "creator_updated-index"
		}
		items, err := d.queryIndex(ctx, tableName, indexName,
			"creator_id = :cid",
			nil,
			map[string]types.AttributeValue{":cid": &types.AttributeValueMemberN{Value: numStr(*find.CreatorID)}},
		)
		return items, err
	}

	// Home-feed query: ViewerID is set with no specific CreatorID.
	// Fetches PUBLIC + PROTECTED (all) + creator's own memos (all visibilities) in
	// parallel, then deduplicates by ID. The CEL filter applied later in ListMemos
	// handles the final per-memo visibility check (kept for SQL driver compatibility).
	if find.ViewerID != nil && find.CreatorID == nil {
		type result struct {
			items []map[string]types.AttributeValue
			err   error
		}
		ch := make([]result, 3)
		var wg sync.WaitGroup

		// ① All PUBLIC memos.
		wg.Add(1)
		go func() {
			defer wg.Done()
			ch[0].items, ch[0].err = d.queryIndex(ctx, tableName, "visibility-index",
				"#v = :v",
				map[string]string{"#v": "visibility"},
				map[string]types.AttributeValue{":v": &types.AttributeValueMemberS{Value: "PUBLIC"}},
			)
		}()

		// ② All PROTECTED memos.
		wg.Add(1)
		go func() {
			defer wg.Done()
			ch[1].items, ch[1].err = d.queryIndex(ctx, tableName, "visibility-index",
				"#v = :v",
				map[string]string{"#v": "visibility"},
				map[string]types.AttributeValue{":v": &types.AttributeValueMemberS{Value: "PROTECTED"}},
			)
		}()

		// ③ All memos by the viewer (includes PRIVATE; PUBLIC/PROTECTED by viewer are deduped below).
		wg.Add(1)
		go func() {
			defer wg.Done()
			indexName := "creator_created-index"
			if find.OrderByUpdatedTs {
				indexName = "creator_updated-index"
			}
			ch[2].items, ch[2].err = d.queryIndex(ctx, tableName, indexName,
				"creator_id = :cid", nil,
				map[string]types.AttributeValue{":cid": &types.AttributeValueMemberN{Value: numStr(*find.ViewerID)}},
			)
		}()

		wg.Wait()

		// Merge with deduplication by numeric ID.
		seen := make(map[string]bool)
		var items []map[string]types.AttributeValue
		for _, r := range ch {
			if r.err != nil {
				return nil, r.err
			}
			for _, item := range r.items {
				idAttr, ok := item["id"]
				if !ok {
					continue
				}
				idN, ok := idAttr.(*types.AttributeValueMemberN)
				if !ok {
					continue
				}
				if seen[idN.Value] {
					continue
				}
				seen[idN.Value] = true
				items = append(items, item)
			}
		}
		return items, nil
	}

	// Query by visibility list — each value is a separate partition in visibility-index.
	// Handles unauthenticated public access (VisibilityList=[Public]) and any multi-visibility
	// query that has no creator constraint.
	if len(find.VisibilityList) > 0 {
		type visResult struct {
			items []map[string]types.AttributeValue
			err   error
		}
		results := make([]visResult, len(find.VisibilityList))
		var wg sync.WaitGroup
		for i, vis := range find.VisibilityList {
			wg.Add(1)
			go func(idx int, v store.Visibility) {
				defer wg.Done()
				fetched, err := d.queryIndex(ctx, tableName, "visibility-index",
					"#v = :v",
					map[string]string{"#v": "visibility"},
					map[string]types.AttributeValue{":v": &types.AttributeValueMemberS{Value: string(v)}},
				)
				results[idx] = visResult{items: fetched, err: err}
			}(i, vis)
		}
		wg.Wait()

		var items []map[string]types.AttributeValue
		for _, r := range results {
			if r.err != nil {
				return nil, r.err
			}
			items = append(items, r.items...)
		}
		return items, nil
	}

	// Full scan (fallback — only reached by the logged-in home feed pattern where
	// the service layer emits a CEL filter "creator_id==X || visibility in [...]"
	// instead of setting VisibilityList/CreatorID directly).
	return d.scanAll(ctx, tableName)
}

func sortMemos(memos []*store.Memo, byPinned, byUpdatedTs bool, order string) {
	sort.SliceStable(memos, func(i, j int) bool {
		if byPinned && memos[i].Pinned != memos[j].Pinned {
			return memos[i].Pinned
		}
		var ti, tj int64
		if byUpdatedTs {
			ti, tj = memos[i].UpdatedTs, memos[j].UpdatedTs
		} else {
			ti, tj = memos[i].CreatedTs, memos[j].CreatedTs
		}
		if order == "asc" {
			if ti != tj {
				return ti < tj
			}
		} else {
			if ti != tj {
				return ti > tj
			}
		}
		return memos[i].ID > memos[j].ID
	})
}

func matchMemoFilters(ctx context.Context, engine *filter.Engine, memo *store.Memo, filters []string) (bool, error) {
	for _, f := range filters {
		program, err := engine.Compile(ctx, f)
		if err != nil {
			return false, errors.Wrapf(err, "failed to compile filter: %s", f)
		}
		ok, err := evalCondition(program.ConditionTree(), memo)
		if err != nil {
			return false, errors.Wrapf(err, "failed to evaluate filter: %s", f)
		}
		if !ok {
			return false, nil
		}
	}
	return true, nil
}

// evalCondition evaluates a filter.Condition against a memo in memory.
func evalCondition(cond filter.Condition, memo *store.Memo) (bool, error) {
	switch c := cond.(type) {
	case *filter.ConstantCondition:
		return c.Value, nil

	case *filter.LogicalCondition:
		left, err := evalCondition(c.Left, memo)
		if err != nil {
			return false, err
		}
		switch c.Operator {
		case filter.LogicalAnd:
			if !left {
				return false, nil
			}
			return evalCondition(c.Right, memo)
		case filter.LogicalOr:
			if left {
				return true, nil
			}
			return evalCondition(c.Right, memo)
		}
		return false, nil

	case *filter.NotCondition:
		v, err := evalCondition(c.Expr, memo)
		return !v, err

	case *filter.FieldPredicateCondition:
		val, err := getMemoFieldBool(c.Field, memo)
		return val, err

	case *filter.ContainsCondition:
		s, err := getMemoFieldString(c.Field, memo)
		if err != nil {
			return false, err
		}
		// Case-insensitive unicode match (mirrors SQLite memos_unicode_lower and PostgreSQL ILIKE).
		return strings.Contains(strings.ToLower(s), strings.ToLower(c.Value)), nil

	case *filter.ComparisonCondition:
		left, err := evalValueExpr(c.Left, memo)
		if err != nil {
			return false, err
		}
		right, err := evalValueExpr(c.Right, memo)
		if err != nil {
			return false, err
		}
		return evalComparison(left, c.Operator, right)

	case *filter.ElementInCondition:
		elem, err := evalValueExpr(c.Element, memo)
		if err != nil {
			return false, err
		}
		return memoFieldListContains(c.Field, memo, elem)

	case *filter.InCondition:
		// "tag in [...]" — check whether any memo tag matches any value in the list.
		// Hierarchical: "book/fiction" also matches the prefix "book".
		if fieldRef, ok := c.Left.(*filter.FieldRef); ok && (fieldRef.Name == "tag" || fieldRef.Name == "tags") {
			var tags []string
			if memo.Payload != nil {
				tags = memo.Payload.Tags
			}
			for _, v := range c.Values {
				rv, err := evalValueExpr(v, memo)
				if err != nil {
					return false, err
				}
				target, ok := rv.(string)
				if !ok {
					continue
				}
				for _, tag := range tags {
					if tag == target || strings.HasPrefix(tag, target+"/") {
						return true, nil
					}
				}
			}
			return false, nil
		}
		// Regular scalar InCondition.
		leftVal, err := evalValueExpr(c.Left, memo)
		if err != nil {
			return false, err
		}
		for _, v := range c.Values {
			rv, err := evalValueExpr(v, memo)
			if err != nil {
				return false, err
			}
			eq, err := evalComparison(leftVal, filter.CompareEq, rv)
			if err != nil {
				return false, err
			}
			if eq {
				return true, nil
			}
		}
		return false, nil

	case *filter.ListComprehensionCondition:
		return evalListComprehension(c, memo)

	default:
		return true, nil // Unknown condition type: pass through.
	}
}

func getMemoFieldBool(field string, memo *store.Memo) (bool, error) {
	switch field {
	case "pinned":
		return memo.Pinned, nil
	case "has_task_list":
		if memo.Payload != nil && memo.Payload.Property != nil {
			return memo.Payload.Property.HasTaskList, nil
		}
		return false, nil
	case "has_link":
		if memo.Payload != nil && memo.Payload.Property != nil {
			return memo.Payload.Property.HasLink, nil
		}
		return false, nil
	case "has_code":
		if memo.Payload != nil && memo.Payload.Property != nil {
			return memo.Payload.Property.HasCode, nil
		}
		return false, nil
	case "has_incomplete_tasks":
		if memo.Payload != nil && memo.Payload.Property != nil {
			return memo.Payload.Property.HasIncompleteTasks, nil
		}
		return false, nil
	default:
		return false, errors.Errorf("unknown bool field: %s", field)
	}
}

func getMemoFieldString(field string, memo *store.Memo) (string, error) {
	switch field {
	case "content":
		return memo.Content, nil
	case "visibility":
		return string(memo.Visibility), nil
	default:
		return "", errors.Errorf("unknown string field: %s", field)
	}
}

func getMemoFieldValue(field string, memo *store.Memo) (interface{}, error) {
	switch field {
	case "content":
		return memo.Content, nil
	case "visibility":
		return string(memo.Visibility), nil
	case "creator_id":
		return int64(memo.CreatorID), nil
	case "created_ts":
		return memo.CreatedTs, nil
	case "updated_ts":
		return memo.UpdatedTs, nil
	case "pinned":
		return memo.Pinned, nil
	case "tags", "tag":
		if memo.Payload != nil {
			return memo.Payload.Tags, nil
		}
		return []string{}, nil
	case "has_task_list":
		if memo.Payload != nil && memo.Payload.Property != nil {
			return memo.Payload.Property.HasTaskList, nil
		}
		return false, nil
	case "has_link":
		if memo.Payload != nil && memo.Payload.Property != nil {
			return memo.Payload.Property.HasLink, nil
		}
		return false, nil
	case "has_code":
		if memo.Payload != nil && memo.Payload.Property != nil {
			return memo.Payload.Property.HasCode, nil
		}
		return false, nil
	case "has_incomplete_tasks":
		if memo.Payload != nil && memo.Payload.Property != nil {
			return memo.Payload.Property.HasIncompleteTasks, nil
		}
		return false, nil
	default:
		return nil, errors.Errorf("unknown field: %s", field)
	}
}

func evalValueExpr(expr filter.ValueExpr, memo *store.Memo) (interface{}, error) {
	switch e := expr.(type) {
	case *filter.FieldRef:
		return getMemoFieldValue(e.Name, memo)
	case *filter.LiteralValue:
		return e.Value, nil
	case *filter.FunctionValue:
		if e.Name == "now" {
			return time.Now().Unix(), nil
		}
		return nil, errors.Errorf("unknown function: %s", e.Name)
	default:
		return nil, errors.New("unknown value expression type")
	}
}

func evalComparison(left interface{}, op filter.ComparisonOperator, right interface{}) (bool, error) {
	// Normalize numeric types to int64.
	l, r := toComparable(left), toComparable(right)

	switch op {
	case filter.CompareEq:
		return l == r, nil
	case filter.CompareNeq:
		return l != r, nil
	case filter.CompareLt:
		return compareOrdered(l, r) < 0, nil
	case filter.CompareLte:
		return compareOrdered(l, r) <= 0, nil
	case filter.CompareGt:
		return compareOrdered(l, r) > 0, nil
	case filter.CompareGte:
		return compareOrdered(l, r) >= 0, nil
	default:
		return false, errors.Errorf("unknown comparison operator: %s", op)
	}
}

func toComparable(v interface{}) interface{} {
	switch n := v.(type) {
	case int:
		return int64(n)
	case int32:
		return int64(n)
	case int64:
		return n
	case float64:
		return int64(n)
	default:
		return v
	}
}

func compareOrdered(left, right interface{}) int {
	switch l := left.(type) {
	case int64:
		r, ok := right.(int64)
		if !ok {
			return 0
		}
		if l < r {
			return -1
		} else if l > r {
			return 1
		}
		return 0
	case string:
		r, ok := right.(string)
		if !ok {
			return 0
		}
		if l < r {
			return -1
		} else if l > r {
			return 1
		}
		return 0
	}
	return 0
}

func memoFieldListContains(field string, memo *store.Memo, element interface{}) (bool, error) {
	val, err := getMemoFieldValue(field, memo)
	if err != nil {
		return false, err
	}
	switch list := val.(type) {
	case []string:
		s, ok := element.(string)
		if !ok {
			return false, nil
		}
		for _, t := range list {
			if t == s {
				return true, nil
			}
		}
		return false, nil
	default:
		return false, nil
	}
}

func evalListComprehension(c *filter.ListComprehensionCondition, memo *store.Memo) (bool, error) {
	val, err := getMemoFieldValue(c.Field, memo)
	if err != nil {
		return false, err
	}

	list, ok := val.([]string)
	if !ok {
		return false, nil
	}

	switch c.Kind {
	case filter.ComprehensionExists:
		for _, elem := range list {
			ok, err := evalPredicate(c.Predicate, elem)
			if err != nil {
				return false, err
			}
			if ok {
				return true, nil
			}
		}
		return false, nil
	default:
		return false, nil
	}
}

func evalPredicate(pred filter.PredicateExpr, elem string) (bool, error) {
	switch p := pred.(type) {
	case *filter.StartsWithPredicate:
		return strings.HasPrefix(elem, p.Prefix), nil
	case *filter.EndsWithPredicate:
		return strings.HasSuffix(elem, p.Suffix), nil
	case *filter.ContainsPredicate:
		return strings.Contains(elem, p.Substring), nil
	default:
		return false, nil
	}
}

func (d *DB) UpdateMemo(ctx context.Context, update *store.UpdateMemo) error {
	// Build update expression.
	var setExprs []string
	exprNames := map[string]string{}
	exprValues := map[string]types.AttributeValue{}

	addUpdate := func(name, placeholder string, val types.AttributeValue) {
		setExprs = append(setExprs, "#"+name+" = :"+placeholder)
		exprNames["#"+name] = name
		exprValues[":"+placeholder] = val
	}

	if v := update.UID; v != nil {
		addUpdate("uid", "uid", &types.AttributeValueMemberS{Value: *v})
	}
	if v := update.CreatedTs; v != nil {
		addUpdate("created_ts", "created_ts", &types.AttributeValueMemberN{Value: num64Str(*v)})
	}
	if v := update.UpdatedTs; v != nil {
		addUpdate("updated_ts", "updated_ts", &types.AttributeValueMemberN{Value: num64Str(*v)})
	}
	if v := update.RowStatus; v != nil {
		addUpdate("row_status", "row_status", &types.AttributeValueMemberS{Value: string(*v)})
	}
	if v := update.Content; v != nil {
		addUpdate("content", "content", &types.AttributeValueMemberS{Value: *v})
	}
	if v := update.Visibility; v != nil {
		addUpdate("visibility", "visibility", &types.AttributeValueMemberS{Value: string(*v)})
	}
	if v := update.Pinned; v != nil {
		addUpdate("pinned", "pinned", &types.AttributeValueMemberBOOL{Value: *v})
	}
	if v := update.Payload; v != nil {
		b, err := protojson.Marshal(v)
		if err != nil {
			return errors.Wrap(err, "failed to marshal memo payload")
		}
		addUpdate("payload", "payload", &types.AttributeValueMemberS{Value: string(b)})
	}

	if len(setExprs) == 0 {
		return nil
	}

	expr := "SET "
	for i, e := range setExprs {
		if i > 0 {
			expr += ", "
		}
		expr += e
	}

	_, err := d.client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String(d.tableName("memo")),
		Key: map[string]types.AttributeValue{
			"id": &types.AttributeValueMemberN{Value: numStr(update.ID)},
		},
		UpdateExpression:          aws.String(expr),
		ExpressionAttributeNames:  exprNames,
		ExpressionAttributeValues: exprValues,
	})
	if err != nil {
		return errors.Wrap(err, "failed to update memo")
	}
	return nil
}

func (d *DB) DeleteMemo(ctx context.Context, delete *store.DeleteMemo) error {
	_, err := d.client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
		TableName: aws.String(d.tableName("memo")),
		Key: map[string]types.AttributeValue{
			"id": &types.AttributeValueMemberN{Value: numStr(delete.ID)},
		},
	})
	if err != nil {
		return errors.Wrap(err, "failed to delete memo")
	}
	return nil
}
