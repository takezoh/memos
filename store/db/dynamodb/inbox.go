package dynamodb

import (
	"context"
	"sort"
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

type inboxItem struct {
	ID         int32  `dynamodbav:"id"`
	CreatedTs  int64  `dynamodbav:"created_ts"`
	SenderID   int32  `dynamodbav:"sender_id"`
	ReceiverID int32  `dynamodbav:"receiver_id"`
	Status     string `dynamodbav:"status"`
	Message    string `dynamodbav:"message"`
}

func inboxFromItem(item map[string]types.AttributeValue) (*store.Inbox, error) {
	var ib inboxItem
	if err := attributevalue.UnmarshalMap(item, &ib); err != nil {
		return nil, errors.Wrap(err, "failed to unmarshal inbox item")
	}

	inbox := &store.Inbox{
		ID:         ib.ID,
		CreatedTs:  ib.CreatedTs,
		SenderID:   ib.SenderID,
		ReceiverID: ib.ReceiverID,
		Status:     store.InboxStatus(ib.Status),
	}

	msg := &storepb.InboxMessage{}
	if ib.Message != "" {
		if err := protojsonUnmarshaler.Unmarshal([]byte(ib.Message), msg); err != nil {
			return nil, errors.Wrap(err, "failed to unmarshal inbox message")
		}
	}
	inbox.Message = msg

	return inbox, nil
}

func (d *DB) CreateInbox(ctx context.Context, create *store.Inbox) (*store.Inbox, error) {
	id, err := d.getNextID(ctx, "inbox")
	if err != nil {
		return nil, err
	}
	create.ID = id

	if create.CreatedTs == 0 {
		create.CreatedTs = time.Now().Unix()
	}
	if create.Status == "" {
		create.Status = store.UNREAD
	}

	msgStr := "{}"
	if create.Message != nil {
		b, err := protojson.Marshal(create.Message)
		if err != nil {
			return nil, errors.Wrap(err, "failed to marshal inbox message")
		}
		msgStr = string(b)
	}

	item, err := attributevalue.MarshalMap(inboxItem{
		ID:         create.ID,
		CreatedTs:  create.CreatedTs,
		SenderID:   create.SenderID,
		ReceiverID: create.ReceiverID,
		Status:     string(create.Status),
		Message:    msgStr,
	})
	if err != nil {
		return nil, errors.Wrap(err, "failed to marshal inbox")
	}

	_, err = d.client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String(d.tableName("inbox")),
		Item:      item,
	})
	if err != nil {
		return nil, errors.Wrap(err, "failed to put inbox")
	}

	return create, nil
}

func (d *DB) ListInboxes(ctx context.Context, find *store.FindInbox) ([]*store.Inbox, error) {
	tableName := d.tableName("inbox")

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
			return nil, errors.Wrap(e, "failed to get inbox by id")
		}
		if out.Item != nil {
			items = []map[string]types.AttributeValue{out.Item}
		}

	case find.ReceiverID != nil:
		items, err = d.queryIndex(ctx, tableName, "receiver-index",
			"receiver_id = :rid",
			nil,
			map[string]types.AttributeValue{":rid": &types.AttributeValueMemberN{Value: numStr(*find.ReceiverID)}},
		)
		if err != nil {
			return nil, err
		}

	case find.SenderID != nil:
		items, err = d.queryIndex(ctx, tableName, "sender-index",
			"sender_id = :sid",
			nil,
			map[string]types.AttributeValue{":sid": &types.AttributeValueMemberN{Value: numStr(*find.SenderID)}},
		)
		if err != nil {
			return nil, err
		}

	default:
		return nil, errors.New("unsupported: ListInboxes requires at least one filter (ReceiverID or SenderID)")
	}

	list := make([]*store.Inbox, 0, len(items))
	for _, item := range items {
		inbox, err := inboxFromItem(item)
		if err != nil {
			return nil, err
		}

		// Apply in-memory filters.
		if find.Status != nil && inbox.Status != *find.Status {
			continue
		}
		if find.MessageType != nil && inbox.Message != nil && inbox.Message.Type != *find.MessageType {
			continue
		}

		list = append(list, inbox)
	}

	// Sort by created_ts desc.
	sort.Slice(list, func(i, j int) bool {
		return list[i].CreatedTs > list[j].CreatedTs
	})

	list = applyOffsetLimit(list, find.Offset, find.Limit)

	return list, nil
}

func (d *DB) UpdateInbox(ctx context.Context, update *store.UpdateInbox) (*store.Inbox, error) {
	_, err := d.client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String(d.tableName("inbox")),
		Key: map[string]types.AttributeValue{
			"id": &types.AttributeValueMemberN{Value: numStr(update.ID)},
		},
		UpdateExpression:          aws.String("SET #s = :s"),
		ExpressionAttributeNames:  map[string]string{"#s": "status"},
		ExpressionAttributeValues: map[string]types.AttributeValue{":s": &types.AttributeValueMemberS{Value: string(update.Status)}},
	})
	if err != nil {
		return nil, errors.Wrap(err, "failed to update inbox")
	}

	inboxes, err := d.ListInboxes(ctx, &store.FindInbox{ID: &update.ID})
	if err != nil {
		return nil, err
	}
	if len(inboxes) == 0 {
		return nil, errors.Errorf("inbox not found: id=%d", update.ID)
	}
	return inboxes[0], nil
}

func (d *DB) DeleteInbox(ctx context.Context, delete *store.DeleteInbox) error {
	_, err := d.client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
		TableName: aws.String(d.tableName("inbox")),
		Key: map[string]types.AttributeValue{
			"id": &types.AttributeValueMemberN{Value: numStr(delete.ID)},
		},
	})
	if err != nil {
		return errors.Wrap(err, "failed to delete inbox")
	}
	return nil
}
