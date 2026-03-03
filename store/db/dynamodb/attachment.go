package dynamodb

import (
	"context"
	"sort"
	"strings"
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

type attachmentItem struct {
	ID          int32  `dynamodbav:"id"`
	UID         string `dynamodbav:"uid"`
	CreatorID   int32  `dynamodbav:"creator_id"`
	CreatedTs   int64  `dynamodbav:"created_ts"`
	UpdatedTs   int64  `dynamodbav:"updated_ts"`
	Filename    string `dynamodbav:"filename"`
	Type        string `dynamodbav:"type"`
	Size        int64  `dynamodbav:"size"`
	StorageType string `dynamodbav:"storage_type"`
	Reference   string `dynamodbav:"reference"`
	Payload     string `dynamodbav:"payload"`
	MemoID      int32  `dynamodbav:"memo_id,omitempty"`
}

func attachmentFromItem(item map[string]types.AttributeValue) (*store.Attachment, error) {
	var a attachmentItem
	if err := attributevalue.UnmarshalMap(item, &a); err != nil {
		return nil, errors.Wrap(err, "failed to unmarshal attachment item")
	}

	attachment := &store.Attachment{
		ID:          a.ID,
		UID:         a.UID,
		CreatorID:   a.CreatorID,
		CreatedTs:   a.CreatedTs,
		UpdatedTs:   a.UpdatedTs,
		Filename:    a.Filename,
		Type:        a.Type,
		Size:        a.Size,
		StorageType: storepb.AttachmentStorageType(storepb.AttachmentStorageType_value[a.StorageType]),
		Reference:   a.Reference,
	}

	if a.MemoID != 0 {
		memoID := a.MemoID
		attachment.MemoID = &memoID
	}

	payload := &storepb.AttachmentPayload{}
	if a.Payload != "" {
		if err := protojsonUnmarshaler.Unmarshal([]byte(a.Payload), payload); err != nil {
			return nil, errors.Wrap(err, "failed to unmarshal attachment payload")
		}
	}
	attachment.Payload = payload

	return attachment, nil
}

func (d *DB) CreateAttachment(ctx context.Context, create *store.Attachment) (*store.Attachment, error) {
	if create.StorageType != storepb.AttachmentStorageType_S3 {
		return nil, errors.Errorf("DynamoDB driver only supports S3 storage, got: %s", create.StorageType)
	}

	id, err := d.getNextID(ctx, "attachment")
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

	payloadStr := "{}"
	if create.Payload != nil {
		b, err := protojson.Marshal(create.Payload)
		if err != nil {
			return nil, errors.Wrap(err, "failed to marshal attachment payload")
		}
		payloadStr = string(b)
	}

	memoID := int32(0)
	if create.MemoID != nil {
		memoID = *create.MemoID
	}

	item, err := attributevalue.MarshalMap(attachmentItem{
		ID:          create.ID,
		UID:         create.UID,
		CreatorID:   create.CreatorID,
		CreatedTs:   create.CreatedTs,
		UpdatedTs:   create.UpdatedTs,
		Filename:    create.Filename,
		Type:        create.Type,
		Size:        create.Size,
		StorageType: create.StorageType.String(),
		Reference:   create.Reference,
		Payload:     payloadStr,
		MemoID:      memoID,
	})
	if err != nil {
		return nil, errors.Wrap(err, "failed to marshal attachment")
	}

	// DynamoDB doesn't store zero-value numbers in sparse indexes well;
	// remove memo_id if it is zero so the GSI won't be populated with 0.
	if memoID == 0 {
		delete(item, "memo_id")
	}

	_, err = d.client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String(d.tableName("attachment")),
		Item:      item,
	})
	if err != nil {
		return nil, errors.Wrap(err, "failed to put attachment")
	}

	return create, nil
}

func (d *DB) ListAttachments(ctx context.Context, find *store.FindAttachment) ([]*store.Attachment, error) {
	tableName := d.tableName("attachment")

	var items []map[string]types.AttributeValue
	var err error

	switch {
	case find.ID != nil:
		out, e := d.client.GetItem(ctx, &dynamodb.GetItemInput{
			TableName:      aws.String(tableName),
			ConsistentRead: aws.Bool(true),
			Key: map[string]types.AttributeValue{
				"id": &types.AttributeValueMemberN{Value: numStr(*find.ID)},
			},
		})
		if e != nil {
			return nil, errors.Wrap(e, "failed to get attachment by id")
		}
		if out.Item != nil {
			items = []map[string]types.AttributeValue{out.Item}
		}

	case find.UID != nil:
		items, err = d.queryIndex(ctx, tableName, "uid-index",
			"#uid = :uid",
			map[string]string{"#uid": "uid"},
			map[string]types.AttributeValue{":uid": &types.AttributeValueMemberS{Value: *find.UID}},
		)
		if err != nil {
			return nil, err
		}

	case find.MemoID != nil:
		items, err = d.queryIndex(ctx, tableName, "memo_id-index",
			"memo_id = :mid",
			nil,
			map[string]types.AttributeValue{":mid": &types.AttributeValueMemberN{Value: numStr(*find.MemoID)}},
		)
		if err != nil {
			return nil, err
		}

	case len(find.MemoIDList) > 0:
		for _, memoID := range find.MemoIDList {
			fetched, e := d.queryIndex(ctx, tableName, "memo_id-index",
				"memo_id = :mid",
				nil,
				map[string]types.AttributeValue{":mid": &types.AttributeValueMemberN{Value: numStr(memoID)}},
			)
			if e != nil {
				return nil, e
			}
			items = append(items, fetched...)
		}

	case find.CreatorID != nil:
		items, err = d.queryIndex(ctx, tableName, "creator_updated-index",
			"creator_id = :cid",
			nil,
			map[string]types.AttributeValue{":cid": &types.AttributeValueMemberN{Value: numStr(*find.CreatorID)}},
		)
		if err != nil {
			return nil, err
		}

	case find.StorageType != nil:
		items, err = d.queryIndex(ctx, tableName, "storage_type-index",
			"storage_type = :st",
			nil,
			map[string]types.AttributeValue{":st": &types.AttributeValueMemberS{Value: find.StorageType.String()}},
		)
		if err != nil {
			return nil, err
		}

	default:
		return nil, errors.New("unsupported: ListAttachments requires at least one filter (ID, MemoIDList, CreatorID, or StorageType)")
	}

	list := make([]*store.Attachment, 0, len(items))
	for _, item := range items {
		attachment, err := attachmentFromItem(item)
		if err != nil {
			return nil, err
		}

		// Apply in-memory filters.
		if find.Filename != nil && attachment.Filename != *find.Filename {
			continue
		}
		if find.FilenameSearch != nil {
			if !containsIgnoreCase(attachment.Filename, *find.FilenameSearch) {
				continue
			}
		}
		if find.HasRelatedMemo && attachment.MemoID == nil {
			continue
		}

		// Don't include blob for DynamoDB attachments (blobs are in S3).
		if !find.GetBlob {
			attachment.Blob = nil
		}

		list = append(list, attachment)
	}

	// Apply CEL filters.
	if len(find.Filters) > 0 {
		engine, err := filter.DefaultAttachmentEngine()
		if err != nil {
			return nil, err
		}
		filtered := list[:0]
		for _, a := range list {
			match, err := matchAttachmentFilters(ctx, engine, a, find.Filters)
			if err != nil {
				return nil, err
			}
			if match {
				filtered = append(filtered, a)
			}
		}
		list = filtered
	}

	// Sort by updated_ts desc.
	sort.Slice(list, func(i, j int) bool {
		return list[i].UpdatedTs > list[j].UpdatedTs
	})

	list = applyOffsetLimit(list, find.Offset, find.Limit)

	return list, nil
}

func matchAttachmentFilters(ctx context.Context, engine *filter.Engine, a *store.Attachment, filters []string) (bool, error) {
	for _, f := range filters {
		program, err := engine.Compile(ctx, f)
		if err != nil {
			return false, errors.Wrapf(err, "failed to compile attachment filter: %s", f)
		}
		ok, err := evalAttachmentCondition(program.ConditionTree(), a)
		if err != nil {
			return false, errors.Wrapf(err, "failed to evaluate attachment filter: %s", f)
		}
		if !ok {
			return false, nil
		}
	}
	return true, nil
}

func evalAttachmentCondition(cond filter.Condition, a *store.Attachment) (bool, error) {
	switch c := cond.(type) {
	case *filter.ConstantCondition:
		return c.Value, nil
	case *filter.LogicalCondition:
		left, err := evalAttachmentCondition(c.Left, a)
		if err != nil {
			return false, err
		}
		switch c.Operator {
		case filter.LogicalAnd:
			if !left {
				return false, nil
			}
			return evalAttachmentCondition(c.Right, a)
		case filter.LogicalOr:
			if left {
				return true, nil
			}
			return evalAttachmentCondition(c.Right, a)
		}
		return false, nil
	case *filter.NotCondition:
		v, err := evalAttachmentCondition(c.Expr, a)
		return !v, err
	case *filter.ContainsCondition:
		val, err := getAttachmentFieldValue(c.Field, a)
		if err != nil {
			return false, err
		}
		s, _ := val.(string)
		return strings.Contains(s, c.Value), nil
	case *filter.ComparisonCondition:
		left, err := evalAttachmentValueExpr(c.Left, a)
		if err != nil {
			return false, err
		}
		right, err := evalAttachmentValueExpr(c.Right, a)
		if err != nil {
			return false, err
		}
		return evalComparison(left, c.Operator, right)
	case *filter.InCondition:
		leftVal, err := evalAttachmentValueExpr(c.Left, a)
		if err != nil {
			return false, err
		}
		for _, v := range c.Values {
			rv, err := evalAttachmentValueExpr(v, a)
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
	default:
		return true, nil
	}
}

func evalAttachmentValueExpr(expr filter.ValueExpr, a *store.Attachment) (interface{}, error) {
	switch e := expr.(type) {
	case *filter.FieldRef:
		return getAttachmentFieldValue(e.Name, a)
	case *filter.LiteralValue:
		return e.Value, nil
	case *filter.FunctionValue:
		if e.Name == "now" {
			return time.Now().Unix(), nil
		}
		return nil, errors.Errorf("unknown function: %s", e.Name)
	default:
		return nil, errors.New("unknown attachment value expression type")
	}
}

func getAttachmentFieldValue(field string, a *store.Attachment) (interface{}, error) {
	switch field {
	case "filename":
		return a.Filename, nil
	case "mime_type":
		return a.Type, nil
	case "create_time":
		return a.CreatedTs, nil
	case "memo_id":
		if a.MemoID == nil {
			return nil, nil
		}
		return int64(*a.MemoID), nil
	default:
		return nil, errors.Errorf("unknown attachment field: %s", field)
	}
}

func containsIgnoreCase(s, substr string) bool {
	if substr == "" {
		return true
	}
	ls := toLower(s)
	lsub := toLower(substr)
	return contains(ls, lsub)
}

func toLower(s string) string {
	b := make([]byte, len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 32
		}
		b[i] = c
	}
	return string(b)
}

func contains(s, substr string) bool {
	if len(substr) == 0 {
		return true
	}
	if len(s) < len(substr) {
		return false
	}
	for i := 0; i <= len(s)-len(substr); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}

func (d *DB) UpdateAttachment(ctx context.Context, update *store.UpdateAttachment) error {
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
	if v := update.UpdatedTs; v != nil {
		addUpdate("updated_ts", "updated_ts", &types.AttributeValueMemberN{Value: num64Str(*v)})
	}
	if v := update.Filename; v != nil {
		addUpdate("filename", "filename", &types.AttributeValueMemberS{Value: *v})
	}
	if v := update.MemoID; v != nil {
		addUpdate("memo_id", "memo_id", &types.AttributeValueMemberN{Value: numStr(*v)})
	}
	if v := update.Reference; v != nil {
		addUpdate("reference", "reference", &types.AttributeValueMemberS{Value: *v})
	}
	if v := update.Payload; v != nil {
		b, err := protojson.Marshal(v)
		if err != nil {
			return errors.Wrap(err, "failed to marshal attachment payload")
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
		TableName: aws.String(d.tableName("attachment")),
		Key: map[string]types.AttributeValue{
			"id": &types.AttributeValueMemberN{Value: numStr(update.ID)},
		},
		UpdateExpression:          aws.String(expr),
		ExpressionAttributeNames:  exprNames,
		ExpressionAttributeValues: exprValues,
	})
	if err != nil {
		return errors.Wrap(err, "failed to update attachment")
	}
	return nil
}

func (d *DB) DeleteAttachment(ctx context.Context, delete *store.DeleteAttachment) error {
	_, err := d.client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
		TableName: aws.String(d.tableName("attachment")),
		Key: map[string]types.AttributeValue{
			"id": &types.AttributeValueMemberN{Value: numStr(delete.ID)},
		},
	})
	if err != nil {
		return errors.Wrap(err, "failed to delete attachment")
	}
	return nil
}
