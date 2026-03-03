package dynamodb

import (
	"context"
	"fmt"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/pkg/errors"

	"github.com/usememos/memos/store"
)

type memoRelationItem struct {
	MemoID             int32  `dynamodbav:"memo_id"`
	RelatedMemoIDType  string `dynamodbav:"related_memo_id_type"` // SK: "relatedID#type"
	RelatedMemoID      int32  `dynamodbav:"related_memo_id"`
	Type               string `dynamodbav:"type"`
}

func memoRelationSK(relatedMemoID int32, relationType string) string {
	return fmt.Sprintf("%d#%s", relatedMemoID, relationType)
}

func parseMemoRelationSK(sk string) (relatedMemoID int32, relationType string, err error) {
	parts := strings.SplitN(sk, "#", 2)
	if len(parts) != 2 {
		return 0, "", errors.Errorf("invalid memo_relation SK: %s", sk)
	}
	var id int32
	if _, e := fmt.Sscanf(parts[0], "%d", &id); e != nil {
		return 0, "", errors.Wrapf(e, "invalid related_memo_id in SK: %s", sk)
	}
	return id, parts[1], nil
}

func memoRelationFromItem(item map[string]types.AttributeValue) (*store.MemoRelation, error) {
	var r memoRelationItem
	if err := attributevalue.UnmarshalMap(item, &r); err != nil {
		return nil, errors.Wrap(err, "failed to unmarshal memo_relation item")
	}

	relatedMemoID, relationType, err := parseMemoRelationSK(r.RelatedMemoIDType)
	if err != nil {
		return nil, err
	}

	return &store.MemoRelation{
		MemoID:        r.MemoID,
		RelatedMemoID: relatedMemoID,
		Type:          store.MemoRelationType(relationType),
	}, nil
}

func (d *DB) UpsertMemoRelation(ctx context.Context, create *store.MemoRelation) (*store.MemoRelation, error) {
	sk := memoRelationSK(create.RelatedMemoID, string(create.Type))

	relationItem, err := attributevalue.MarshalMap(memoRelationItem{
		MemoID:            create.MemoID,
		RelatedMemoIDType: sk,
		RelatedMemoID:     create.RelatedMemoID,
		Type:              string(create.Type),
	})
	if err != nil {
		return nil, errors.Wrap(err, "failed to marshal memo_relation")
	}

	if create.Type != store.MemoRelationComment {
		// Non-COMMENT: single PutItem is sufficient.
		_, err = d.client.PutItem(ctx, &dynamodb.PutItemInput{
			TableName: aws.String(d.tableName("memo_relation")),
			Item:      relationItem,
		})
		return create, errors.Wrap(err, "failed to put memo_relation")
	}

	// COMMENT: fetch parent UID first (read cannot be part of a transaction),
	// then atomically write memo_relation + child memo.parent_uid together.
	parentOut, err := d.client.GetItem(ctx, &dynamodb.GetItemInput{
		TableName:      aws.String(d.tableName("memo")),
		ConsistentRead: aws.Bool(true),
		Key: map[string]types.AttributeValue{
			"id": &types.AttributeValueMemberN{Value: numStr(create.RelatedMemoID)},
		},
	})
	if err != nil {
		return nil, errors.Wrap(err, "failed to get parent memo")
	}

	transactItems := []types.TransactWriteItem{
		{Put: &types.Put{
			TableName: aws.String(d.tableName("memo_relation")),
			Item:      relationItem,
		}},
	}

	if parentOut.Item != nil {
		if parentUID := strVal(parentOut.Item, "uid"); parentUID != "" {
			transactItems = append(transactItems, types.TransactWriteItem{
				Update: &types.Update{
					TableName: aws.String(d.tableName("memo")),
					Key: map[string]types.AttributeValue{
						"id": &types.AttributeValueMemberN{Value: numStr(create.MemoID)},
					},
					UpdateExpression:          aws.String("SET parent_uid = :puid"),
					ExpressionAttributeValues: map[string]types.AttributeValue{":puid": &types.AttributeValueMemberS{Value: parentUID}},
				},
			})
		}
	}

	_, err = d.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
		TransactItems: transactItems,
	})
	return create, errors.Wrap(err, "failed to transact write memo_relation and parent_uid")
}

// clearMemoParentUID removes the parent_uid from a child memo.
func (d *DB) clearMemoParentUID(ctx context.Context, childMemoID int32) error {
	_, err := d.client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String(d.tableName("memo")),
		Key: map[string]types.AttributeValue{
			"id": &types.AttributeValueMemberN{Value: numStr(childMemoID)},
		},
		UpdateExpression: aws.String("REMOVE parent_uid"),
	})
	return errors.Wrap(err, "failed to clear child memo parent_uid")
}

func (d *DB) ListMemoRelations(ctx context.Context, find *store.FindMemoRelation) ([]*store.MemoRelation, error) {
	tableName := d.tableName("memo_relation")

	var items []map[string]types.AttributeValue
	var err error

	switch {
	case find.MemoID != nil && find.RelatedMemoID != nil && find.Type != nil:
		// Exact primary key lookup.
		sk := memoRelationSK(*find.RelatedMemoID, string(*find.Type))
		out, e := d.client.GetItem(ctx, &dynamodb.GetItemInput{
			TableName:      aws.String(tableName),
			ConsistentRead: aws.Bool(true),
			Key: map[string]types.AttributeValue{
				"memo_id":              &types.AttributeValueMemberN{Value: numStr(*find.MemoID)},
				"related_memo_id_type": &types.AttributeValueMemberS{Value: sk},
			},
		})
		if e != nil {
			return nil, errors.Wrap(e, "failed to get memo_relation")
		}
		if out.Item != nil {
			items = []map[string]types.AttributeValue{out.Item}
		}

	case find.MemoID != nil:
		items, err = d.queryIndex(ctx, tableName, "",
			"memo_id = :mid",
			nil,
			map[string]types.AttributeValue{":mid": &types.AttributeValueMemberN{Value: numStr(*find.MemoID)}},
		)
		if err != nil {
			return nil, err
		}

	case find.RelatedMemoID != nil:
		items, err = d.queryIndex(ctx, tableName, "related_memo_id-index",
			"related_memo_id = :rid",
			nil,
			map[string]types.AttributeValue{":rid": &types.AttributeValueMemberN{Value: numStr(*find.RelatedMemoID)}},
		)
		if err != nil {
			return nil, err
		}

	default:
		return nil, errors.New("unsupported: ListMemoRelations requires at least one filter (MemoID or RelatedMemoID)")
	}

	list := make([]*store.MemoRelation, 0, len(items))
	for _, item := range items {
		rel, err := memoRelationFromItem(item)
		if err != nil {
			return nil, err
		}

		// Apply in-memory type filter.
		if find.Type != nil && rel.Type != *find.Type {
			continue
		}
		// Apply RelatedMemoID filter (when queried by MemoID).
		if find.RelatedMemoID != nil && rel.RelatedMemoID != *find.RelatedMemoID {
			continue
		}

		list = append(list, rel)
	}

	return list, nil
}

func (d *DB) DeleteMemoRelation(ctx context.Context, delete *store.DeleteMemoRelation) error {
	tableName := d.tableName("memo_relation")

	// If all keys are provided, do a direct delete.
	if delete.MemoID != nil && delete.RelatedMemoID != nil && delete.Type != nil {
		sk := memoRelationSK(*delete.RelatedMemoID, string(*delete.Type))

		if *delete.Type != store.MemoRelationComment {
			// Non-COMMENT: single DeleteItem is sufficient.
			_, err := d.client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
				TableName: aws.String(tableName),
				Key: map[string]types.AttributeValue{
					"memo_id":              &types.AttributeValueMemberN{Value: numStr(*delete.MemoID)},
					"related_memo_id_type": &types.AttributeValueMemberS{Value: sk},
				},
			})
			return errors.Wrap(err, "failed to delete memo_relation")
		}

		// COMMENT: atomically delete relation + remove parent_uid from child memo.
		_, err := d.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
			TransactItems: []types.TransactWriteItem{
				{Delete: &types.Delete{
					TableName: aws.String(tableName),
					Key: map[string]types.AttributeValue{
						"memo_id":              &types.AttributeValueMemberN{Value: numStr(*delete.MemoID)},
						"related_memo_id_type": &types.AttributeValueMemberS{Value: sk},
					},
				}},
				{Update: &types.Update{
					TableName: aws.String(d.tableName("memo")),
					Key: map[string]types.AttributeValue{
						"id": &types.AttributeValueMemberN{Value: numStr(*delete.MemoID)},
					},
					UpdateExpression: aws.String("REMOVE parent_uid"),
				}},
			},
		})
		return errors.Wrap(err, "failed to transact delete memo_relation and parent_uid")
	}

	// Partial-key delete: use targeted query to avoid full table scan.
	var items []map[string]types.AttributeValue
	var err error
	if delete.MemoID != nil {
		// Query all relations for this memo by primary key (most common path).
		items, err = d.queryIndex(ctx, tableName, "",
			"memo_id = :mid",
			nil,
			map[string]types.AttributeValue{":mid": &types.AttributeValueMemberN{Value: numStr(*delete.MemoID)}},
		)
	} else if delete.RelatedMemoID != nil {
		// Query by GSI.
		items, err = d.queryIndex(ctx, tableName, "related_memo_id-index",
			"related_memo_id = :rid",
			nil,
			map[string]types.AttributeValue{":rid": &types.AttributeValueMemberN{Value: numStr(*delete.RelatedMemoID)}},
		)
	} else {
		return errors.New("unsupported: DeleteMemoRelation requires at least one of MemoID or RelatedMemoID")
	}
	if err != nil {
		return err
	}

	for _, item := range items {
		rel, err := memoRelationFromItem(item)
		if err != nil {
			return err
		}

		if delete.MemoID != nil && rel.MemoID != *delete.MemoID {
			continue
		}
		if delete.RelatedMemoID != nil && rel.RelatedMemoID != *delete.RelatedMemoID {
			continue
		}
		if delete.Type != nil && rel.Type != *delete.Type {
			continue
		}

		sk := memoRelationSK(rel.RelatedMemoID, string(rel.Type))
		if rel.Type == store.MemoRelationComment {
			// COMMENT: atomically delete relation + remove parent_uid from child memo.
			_, err = d.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
				TransactItems: []types.TransactWriteItem{
					{Delete: &types.Delete{
						TableName: aws.String(tableName),
						Key: map[string]types.AttributeValue{
							"memo_id":              &types.AttributeValueMemberN{Value: numStr(rel.MemoID)},
							"related_memo_id_type": &types.AttributeValueMemberS{Value: sk},
						},
					}},
					{Update: &types.Update{
						TableName: aws.String(d.tableName("memo")),
						Key: map[string]types.AttributeValue{
							"id": &types.AttributeValueMemberN{Value: numStr(rel.MemoID)},
						},
						UpdateExpression: aws.String("REMOVE parent_uid"),
					}},
				},
			})
		} else {
			_, err = d.client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
				TableName: aws.String(tableName),
				Key: map[string]types.AttributeValue{
					"memo_id":              &types.AttributeValueMemberN{Value: numStr(rel.MemoID)},
					"related_memo_id_type": &types.AttributeValueMemberS{Value: sk},
				},
			})
		}
		if err != nil {
			return errors.Wrap(err, "failed to delete memo_relation")
		}
	}

	return nil
}
