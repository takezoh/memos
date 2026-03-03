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

	item, err := attributevalue.MarshalMap(memoRelationItem{
		MemoID:            create.MemoID,
		RelatedMemoIDType: sk,
		RelatedMemoID:     create.RelatedMemoID,
		Type:              string(create.Type),
	})
	if err != nil {
		return nil, errors.Wrap(err, "failed to marshal memo_relation")
	}

	_, err = d.client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String(d.tableName("memo_relation")),
		Item:      item,
	})
	if err != nil {
		return nil, errors.Wrap(err, "failed to put memo_relation")
	}

	// Denormalize parent_uid on the child memo for COMMENT relations.
	if create.Type == store.MemoRelationComment {
		if err := d.setMemoParentUID(ctx, create.MemoID, create.RelatedMemoID); err != nil {
			return nil, errors.Wrap(err, "failed to set parent_uid on child memo")
		}
	}

	return create, nil
}

// setMemoParentUID fetches the parent memo's UID and stores it on the child memo.
func (d *DB) setMemoParentUID(ctx context.Context, childMemoID, parentMemoID int32) error {
	out, err := d.client.GetItem(ctx, &dynamodb.GetItemInput{
		TableName: aws.String(d.tableName("memo")),
		Key: map[string]types.AttributeValue{
			"id": &types.AttributeValueMemberN{Value: numStr(parentMemoID)},
		},
	})
	if err != nil {
		return errors.Wrap(err, "failed to get parent memo")
	}
	if out.Item == nil {
		return nil
	}

	parentUID := strVal(out.Item, "uid")
	if parentUID == "" {
		return nil
	}

	_, err = d.client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String(d.tableName("memo")),
		Key: map[string]types.AttributeValue{
			"id": &types.AttributeValueMemberN{Value: numStr(childMemoID)},
		},
		UpdateExpression:          aws.String("SET parent_uid = :puid"),
		ExpressionAttributeValues: map[string]types.AttributeValue{":puid": &types.AttributeValueMemberS{Value: parentUID}},
	})
	return errors.Wrap(err, "failed to update child memo parent_uid")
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
			TableName: aws.String(tableName),
			Key: map[string]types.AttributeValue{
				"memo_id":            &types.AttributeValueMemberN{Value: numStr(*find.MemoID)},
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
		items, err = d.scanAll(ctx, tableName)
		if err != nil {
			return nil, err
		}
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
		_, err := d.client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
			TableName: aws.String(tableName),
			Key: map[string]types.AttributeValue{
				"memo_id":            &types.AttributeValueMemberN{Value: numStr(*delete.MemoID)},
				"related_memo_id_type": &types.AttributeValueMemberS{Value: sk},
			},
		})
		if err != nil {
			return errors.Wrap(err, "failed to delete memo_relation")
		}

		// Clear parent_uid on child memo for COMMENT relations.
		if *delete.Type == store.MemoRelationComment {
			if err := d.clearMemoParentUID(ctx, *delete.MemoID); err != nil {
				return err
			}
		}
		return nil
	}

	// Scan and delete matching relations.
	items, err := d.scanAll(ctx, tableName)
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
		_, err = d.client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
			TableName: aws.String(tableName),
			Key: map[string]types.AttributeValue{
				"memo_id":            &types.AttributeValueMemberN{Value: numStr(rel.MemoID)},
				"related_memo_id_type": &types.AttributeValueMemberS{Value: sk},
			},
		})
		if err != nil {
			return errors.Wrap(err, "failed to delete memo_relation")
		}

		// Clear parent_uid for COMMENT relations.
		if rel.Type == store.MemoRelationComment {
			if delete.MemoID != nil {
				if err := d.clearMemoParentUID(ctx, rel.MemoID); err != nil {
					return err
				}
			}
		}
	}

	return nil
}
