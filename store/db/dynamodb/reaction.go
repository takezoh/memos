package dynamodb

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/pkg/errors"

	"github.com/usememos/memos/store"
)

type reactionItem struct {
	CreatorID              int32  `dynamodbav:"creator_id"`
	ContentIDReactionType  string `dynamodbav:"content_id_reaction_type"` // SK: "contentID#reactionType"
	ID                     int32  `dynamodbav:"id"`
	CreatedTs              int64  `dynamodbav:"created_ts"`
	ContentID              string `dynamodbav:"content_id"`
	ReactionType           string `dynamodbav:"reaction_type"`
}

func reactionSK(contentID, reactionType string) string {
	return fmt.Sprintf("%s#%s", contentID, reactionType)
}

func parseReactionSK(sk string) (contentID, reactionType string, err error) {
	idx := strings.LastIndex(sk, "#")
	if idx < 0 {
		return "", "", errors.Errorf("invalid reaction SK: %s", sk)
	}
	return sk[:idx], sk[idx+1:], nil
}

func reactionFromItem(item map[string]types.AttributeValue) (*store.Reaction, error) {
	var r reactionItem
	if err := attributevalue.UnmarshalMap(item, &r); err != nil {
		return nil, errors.Wrap(err, "failed to unmarshal reaction item")
	}

	contentID, reactionType, err := parseReactionSK(r.ContentIDReactionType)
	if err != nil {
		return nil, err
	}

	return &store.Reaction{
		ID:           r.ID,
		CreatedTs:    r.CreatedTs,
		CreatorID:    r.CreatorID,
		ContentID:    contentID,
		ReactionType: reactionType,
	}, nil
}

func (d *DB) UpsertReaction(ctx context.Context, upsert *store.Reaction) (*store.Reaction, error) {
	// Check if reaction already exists (same creator, content, type).
	existing, err := d.GetReaction(ctx, &store.FindReaction{
		CreatorID: &upsert.CreatorID,
		ContentID: &upsert.ContentID,
	})
	if err != nil {
		return nil, err
	}
	if existing != nil && existing.ReactionType == upsert.ReactionType {
		return existing, nil
	}

	id, err := d.getNextID(ctx, "reaction")
	if err != nil {
		return nil, err
	}
	upsert.ID = id

	if upsert.CreatedTs == 0 {
		upsert.CreatedTs = time.Now().Unix()
	}

	sk := reactionSK(upsert.ContentID, upsert.ReactionType)

	item, err := attributevalue.MarshalMap(reactionItem{
		CreatorID:             upsert.CreatorID,
		ContentIDReactionType: sk,
		ID:                    upsert.ID,
		CreatedTs:             upsert.CreatedTs,
		ContentID:             upsert.ContentID,
		ReactionType:          upsert.ReactionType,
	})
	if err != nil {
		return nil, errors.Wrap(err, "failed to marshal reaction")
	}

	_, err = d.client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String(d.tableName("reaction")),
		Item:      item,
	})
	if err != nil {
		return nil, errors.Wrap(err, "failed to put reaction")
	}

	return upsert, nil
}

func (d *DB) ListReactions(ctx context.Context, find *store.FindReaction) ([]*store.Reaction, error) {
	tableName := d.tableName("reaction")

	var items []map[string]types.AttributeValue
	var err error

	switch {
	case find.ContentID != nil && find.CreatorID != nil:
		// Query primary table.
		items, err = d.queryIndex(ctx, tableName, "",
			"creator_id = :cid AND begins_with(content_id_reaction_type, :prefix)",
			nil,
			map[string]types.AttributeValue{
				":cid":    &types.AttributeValueMemberN{Value: numStr(*find.CreatorID)},
				":prefix": &types.AttributeValueMemberS{Value: *find.ContentID + "#"},
			},
		)
		if err != nil {
			return nil, err
		}

	case find.ContentID != nil:
		items, err = d.queryIndex(ctx, tableName, "content_id-index",
			"content_id = :cid",
			nil,
			map[string]types.AttributeValue{":cid": &types.AttributeValueMemberS{Value: *find.ContentID}},
		)
		if err != nil {
			return nil, err
		}

	case len(find.ContentIDList) > 0:
		for _, cid := range find.ContentIDList {
			fetched, e := d.queryIndex(ctx, tableName, "content_id-index",
				"content_id = :cid",
				nil,
				map[string]types.AttributeValue{":cid": &types.AttributeValueMemberS{Value: cid}},
			)
			if e != nil {
				return nil, e
			}
			items = append(items, fetched...)
		}

	case find.CreatorID != nil:
		items, err = d.queryIndex(ctx, tableName, "",
			"creator_id = :cid",
			nil,
			map[string]types.AttributeValue{":cid": &types.AttributeValueMemberN{Value: numStr(*find.CreatorID)}},
		)
		if err != nil {
			return nil, err
		}

	case find.ID != nil:
		items, err = d.queryIndex(ctx, tableName, "id-index",
			"id = :id",
			nil,
			map[string]types.AttributeValue{":id": &types.AttributeValueMemberN{Value: numStr(*find.ID)}},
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

	list := make([]*store.Reaction, 0, len(items))
	for _, item := range items {
		reaction, err := reactionFromItem(item)
		if err != nil {
			return nil, err
		}
		list = append(list, reaction)
	}

	// Sort by ID asc.
	for i := 0; i < len(list)-1; i++ {
		for j := i + 1; j < len(list); j++ {
			if list[i].ID > list[j].ID {
				list[i], list[j] = list[j], list[i]
			}
		}
	}

	return list, nil
}

func (d *DB) GetReaction(ctx context.Context, find *store.FindReaction) (*store.Reaction, error) {
	reactions, err := d.ListReactions(ctx, find)
	if err != nil {
		return nil, err
	}
	if len(reactions) == 0 {
		return nil, nil
	}
	return reactions[0], nil
}

func (d *DB) DeleteReaction(ctx context.Context, delete *store.DeleteReaction) error {
	// We need to look up the reaction to get the composite key.
	items, err := d.queryIndex(ctx, d.tableName("reaction"), "id-index",
		"id = :id",
		nil,
		map[string]types.AttributeValue{":id": &types.AttributeValueMemberN{Value: numStr(delete.ID)}},
	)
	if err != nil {
		return err
	}
	if len(items) == 0 {
		return nil
	}

	item := items[0]
	creatorID := int32Val(item, "creator_id")
	sk := strVal(item, "content_id_reaction_type")

	_, err = d.client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
		TableName: aws.String(d.tableName("reaction")),
		Key: map[string]types.AttributeValue{
			"creator_id":             &types.AttributeValueMemberN{Value: numStr(creatorID)},
			"content_id_reaction_type": &types.AttributeValueMemberS{Value: sk},
		},
	})
	if err != nil {
		return errors.Wrap(err, "failed to delete reaction")
	}
	return nil
}
