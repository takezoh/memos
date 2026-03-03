package dynamodb

import (
	"context"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/pkg/errors"
	"google.golang.org/protobuf/encoding/protojson"

	storepb "github.com/usememos/memos/proto/gen/store"
	"github.com/usememos/memos/store"
)

type activityItem struct {
	ID        int32  `dynamodbav:"id"`
	CreatorID int32  `dynamodbav:"creator_id"`
	CreatedTs int64  `dynamodbav:"created_ts"`
	Type      string `dynamodbav:"type"`
	Level     string `dynamodbav:"level"`
	Payload   string `dynamodbav:"payload"`
}

func activityFromItem(item map[string]types.AttributeValue) (*store.Activity, error) {
	var a activityItem
	if err := attributevalue.UnmarshalMap(item, &a); err != nil {
		return nil, errors.Wrap(err, "failed to unmarshal activity item")
	}

	activity := &store.Activity{
		ID:        a.ID,
		CreatorID: a.CreatorID,
		CreatedTs: a.CreatedTs,
		Type:      store.ActivityType(a.Type),
		Level:     store.ActivityLevel(a.Level),
	}

	payload := &storepb.ActivityPayload{}
	if a.Payload != "" {
		if err := protojsonUnmarshaler.Unmarshal([]byte(a.Payload), payload); err != nil {
			return nil, errors.Wrap(err, "failed to unmarshal activity payload")
		}
	}
	activity.Payload = payload

	return activity, nil
}

func (d *DB) CreateActivity(ctx context.Context, create *store.Activity) (*store.Activity, error) {
	id, err := d.getNextID(ctx, "activity")
	if err != nil {
		return nil, err
	}
	create.ID = id

	if create.CreatedTs == 0 {
		create.CreatedTs = time.Now().Unix()
	}

	payloadStr := "{}"
	if create.Payload != nil {
		b, err := protojson.Marshal(create.Payload)
		if err != nil {
			return nil, errors.Wrap(err, "failed to marshal activity payload")
		}
		payloadStr = string(b)
	}

	item, err := attributevalue.MarshalMap(activityItem{
		ID:        create.ID,
		CreatorID: create.CreatorID,
		CreatedTs: create.CreatedTs,
		Type:      string(create.Type),
		Level:     string(create.Level),
		Payload:   payloadStr,
	})
	if err != nil {
		return nil, errors.Wrap(err, "failed to marshal activity")
	}

	_, err = d.client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String(d.tableName("activity")),
		Item:      item,
	})
	if err != nil {
		return nil, errors.Wrap(err, "failed to put activity")
	}

	return create, nil
}

func (d *DB) ListActivities(ctx context.Context, find *store.FindActivity) ([]*store.Activity, error) {
	tableName := d.tableName("activity")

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
			return nil, errors.Wrap(e, "failed to get activity by id")
		}
		if out.Item != nil {
			items = []map[string]types.AttributeValue{out.Item}
		}

	case find.Type != nil:
		items, err = d.queryIndex(ctx, tableName, "type-index",
			"#t = :t",
			map[string]string{"#t": "type"},
			map[string]types.AttributeValue{":t": &types.AttributeValueMemberS{Value: string(*find.Type)}},
		)
		if err != nil {
			return nil, err
		}

	default:
		return nil, errors.New("unsupported: ListActivities requires at least one filter (ID or Type)")
	}

	list := make([]*store.Activity, 0, len(items))
	for _, item := range items {
		activity, err := activityFromItem(item)
		if err != nil {
			return nil, err
		}
		list = append(list, activity)
	}

	return list, nil
}
