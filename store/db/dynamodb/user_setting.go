package dynamodb

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/pkg/errors"

	storepb "github.com/usememos/memos/proto/gen/store"
	"github.com/usememos/memos/store"
)

type userSettingItem struct {
	UserID int32  `dynamodbav:"user_id"`
	Key    string `dynamodbav:"key"`
	Value  string `dynamodbav:"value"`
}

func (d *DB) UpsertUserSetting(ctx context.Context, upsert *store.UserSetting) (*store.UserSetting, error) {
	item, err := attributevalue.MarshalMap(userSettingItem{
		UserID: upsert.UserID,
		Key:    upsert.Key.String(),
		Value:  upsert.Value,
	})
	if err != nil {
		return nil, errors.Wrap(err, "failed to marshal user setting")
	}

	_, err = d.client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String(d.tableName("user_setting")),
		Item:      item,
	})
	if err != nil {
		return nil, errors.Wrap(err, "failed to put user setting")
	}

	return upsert, nil
}

func (d *DB) ListUserSettings(ctx context.Context, find *store.FindUserSetting) ([]*store.UserSetting, error) {
	tableName := d.tableName("user_setting")

	var items []map[string]types.AttributeValue
	var err error

	switch {
	case find.UserID != nil && find.Key != storepb.UserSetting_KEY_UNSPECIFIED:
		// Exact lookup by primary key.
		out, e := d.client.GetItem(ctx, &dynamodb.GetItemInput{
			TableName: aws.String(tableName),
			Key: map[string]types.AttributeValue{
				"user_id": &types.AttributeValueMemberN{Value: numStr(*find.UserID)},
				"key":     &types.AttributeValueMemberS{Value: find.Key.String()},
			},
		})
		if e != nil {
			return nil, errors.Wrap(e, "failed to get user setting")
		}
		if out.Item != nil {
			items = []map[string]types.AttributeValue{out.Item}
		}

	case find.UserID != nil:
		// Query all settings for a user.
		items, err = d.queryIndex(ctx, tableName, "",
			"user_id = :uid",
			nil,
			map[string]types.AttributeValue{":uid": &types.AttributeValueMemberN{Value: numStr(*find.UserID)}},
		)
		if err != nil {
			return nil, err
		}

	case find.Key != storepb.UserSetting_KEY_UNSPECIFIED:
		// Query by key using GSI.
		items, err = d.queryIndex(ctx, tableName, "key-index",
			"#k = :k",
			map[string]string{"#k": "key"},
			map[string]types.AttributeValue{":k": &types.AttributeValueMemberS{Value: find.Key.String()}},
		)
		if err != nil {
			return nil, err
		}

	default:
		return nil, errors.New("unsupported: ListUserSettings requires at least one filter (UserID or Key)")
	}

	list := make([]*store.UserSetting, 0, len(items))
	for _, item := range items {
		var u userSettingItem
		if err := attributevalue.UnmarshalMap(item, &u); err != nil {
			return nil, errors.Wrap(err, "failed to unmarshal user setting")
		}
		list = append(list, &store.UserSetting{
			UserID: u.UserID,
			Key:    storepb.UserSetting_Key(storepb.UserSetting_Key_value[u.Key]),
			Value:  u.Value,
		})
	}

	return list, nil
}

// GetUserByPATHash finds a user by their Personal Access Token hash.
// It queries the key-index GSI for PERSONAL_ACCESS_TOKENS settings, then
// searches through the token list in Go.
func (d *DB) GetUserByPATHash(ctx context.Context, tokenHash string) (*store.PATQueryResult, error) {
	items, err := d.queryIndex(ctx, d.tableName("user_setting"), "key-index",
		"#k = :k",
		map[string]string{"#k": "key"},
		map[string]types.AttributeValue{":k": &types.AttributeValueMemberS{Value: storepb.UserSetting_PERSONAL_ACCESS_TOKENS.String()}},
	)
	if err != nil {
		return nil, err
	}

	for _, item := range items {
		var u userSettingItem
		if err := attributevalue.UnmarshalMap(item, &u); err != nil {
			return nil, errors.Wrap(err, "failed to unmarshal user setting")
		}

		pats := &storepb.PersonalAccessTokensUserSetting{}
		if err := protojsonUnmarshaler.Unmarshal([]byte(u.Value), pats); err != nil {
			return nil, errors.Wrap(err, "failed to unmarshal PATs")
		}

		for _, pat := range pats.Tokens {
			if pat.TokenHash == tokenHash {
				return &store.PATQueryResult{
					UserID: u.UserID,
					PAT:    pat,
				}, nil
			}
		}
	}

	return nil, errors.New("PAT not found")
}
