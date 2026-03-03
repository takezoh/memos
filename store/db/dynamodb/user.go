package dynamodb

import (
	"context"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/pkg/errors"

	"github.com/usememos/memos/store"
)

type userItem struct {
	ID           int32  `dynamodbav:"id"`
	RowStatus    string `dynamodbav:"row_status"`
	CreatedTs    int64  `dynamodbav:"created_ts"`
	UpdatedTs    int64  `dynamodbav:"updated_ts"`
	Username     string `dynamodbav:"username"`
	Role         string `dynamodbav:"role"`
	Email        string `dynamodbav:"email"`
	Nickname     string `dynamodbav:"nickname"`
	PasswordHash string `dynamodbav:"password_hash"`
	AvatarURL    string `dynamodbav:"avatar_url"`
	Description  string `dynamodbav:"description"`
}

func userFromItem(item map[string]types.AttributeValue) (*store.User, error) {
	var u userItem
	if err := attributevalue.UnmarshalMap(item, &u); err != nil {
		return nil, errors.Wrap(err, "failed to unmarshal user item")
	}
	return &store.User{
		ID:           u.ID,
		RowStatus:    store.RowStatus(u.RowStatus),
		CreatedTs:    u.CreatedTs,
		UpdatedTs:    u.UpdatedTs,
		Username:     u.Username,
		Role:         store.Role(u.Role),
		Email:        u.Email,
		Nickname:     u.Nickname,
		PasswordHash: u.PasswordHash,
		AvatarURL:    u.AvatarURL,
		Description:  u.Description,
	}, nil
}

func (d *DB) CreateUser(ctx context.Context, create *store.User) (*store.User, error) {
	id, err := d.getNextID(ctx, "user")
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

	item, err := attributevalue.MarshalMap(userItem{
		ID:           create.ID,
		RowStatus:    string(create.RowStatus),
		CreatedTs:    create.CreatedTs,
		UpdatedTs:    create.UpdatedTs,
		Username:     create.Username,
		Role:         string(create.Role),
		Email:        create.Email,
		Nickname:     create.Nickname,
		PasswordHash: create.PasswordHash,
		AvatarURL:    create.AvatarURL,
		Description:  create.Description,
	})
	if err != nil {
		return nil, errors.Wrap(err, "failed to marshal user")
	}

	_, err = d.client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String(d.tableName("user")),
		Item:      item,
	})
	if err != nil {
		return nil, errors.Wrap(err, "failed to put user")
	}

	return create, nil
}

func (d *DB) UpdateUser(ctx context.Context, update *store.UpdateUser) (*store.User, error) {
	var setExprs []string
	exprNames := map[string]string{}
	exprValues := map[string]types.AttributeValue{}

	addUpdate := func(name, placeholder string, val types.AttributeValue) {
		setExprs = append(setExprs, "#"+name+" = :"+placeholder)
		exprNames["#"+name] = name
		exprValues[":"+placeholder] = val
	}

	if v := update.UpdatedTs; v != nil {
		addUpdate("updated_ts", "updated_ts", &types.AttributeValueMemberN{Value: num64Str(*v)})
	}
	if v := update.RowStatus; v != nil {
		addUpdate("row_status", "row_status", &types.AttributeValueMemberS{Value: string(*v)})
	}
	if v := update.Username; v != nil {
		addUpdate("username", "username", &types.AttributeValueMemberS{Value: *v})
	}
	if v := update.Email; v != nil {
		addUpdate("email", "email", &types.AttributeValueMemberS{Value: *v})
	}
	if v := update.Nickname; v != nil {
		addUpdate("nickname", "nickname", &types.AttributeValueMemberS{Value: *v})
	}
	if v := update.AvatarURL; v != nil {
		addUpdate("avatar_url", "avatar_url", &types.AttributeValueMemberS{Value: *v})
	}
	if v := update.PasswordHash; v != nil {
		addUpdate("password_hash", "password_hash", &types.AttributeValueMemberS{Value: *v})
	}
	if v := update.Description; v != nil {
		addUpdate("description", "description", &types.AttributeValueMemberS{Value: *v})
	}
	if v := update.Role; v != nil {
		addUpdate("role", "role", &types.AttributeValueMemberS{Value: string(*v)})
	}

	if len(setExprs) == 0 {
		// Nothing to update; just return the current user.
		users, err := d.ListUsers(ctx, &store.FindUser{ID: &update.ID})
		if err != nil || len(users) == 0 {
			return nil, err
		}
		return users[0], nil
	}

	expr := "SET "
	for i, e := range setExprs {
		if i > 0 {
			expr += ", "
		}
		expr += e
	}

	out, err := d.client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String(d.tableName("user")),
		Key: map[string]types.AttributeValue{
			"id": &types.AttributeValueMemberN{Value: numStr(update.ID)},
		},
		UpdateExpression:          aws.String(expr),
		ExpressionAttributeNames:  exprNames,
		ExpressionAttributeValues: exprValues,
		ReturnValues:              types.ReturnValueAllNew,
	})
	if err != nil {
		return nil, errors.Wrap(err, "failed to update user")
	}

	return userFromItem(out.Attributes)
}

func (d *DB) ListUsers(ctx context.Context, find *store.FindUser) ([]*store.User, error) {
	tableName := d.tableName("user")

	var items []map[string]types.AttributeValue
	var err error

	switch {
	case find.ID != nil:
		out, e := d.client.GetItem(ctx, &dynamodb.GetItemInput{
			TableName: aws.String(tableName),
			Key: map[string]types.AttributeValue{
				"id": &types.AttributeValueMemberN{Value: numStr(*find.ID)},
			},
		})
		if e != nil {
			return nil, errors.Wrap(e, "failed to get user by id")
		}
		if out.Item != nil {
			items = []map[string]types.AttributeValue{out.Item}
		}

	case find.Username != nil:
		items, err = d.queryIndex(ctx, tableName, "username-index",
			"username = :u",
			nil,
			map[string]types.AttributeValue{":u": &types.AttributeValueMemberS{Value: *find.Username}},
		)
		if err != nil {
			return nil, err
		}

	case find.Email != nil:
		items, err = d.queryIndex(ctx, tableName, "email-index",
			"email = :e",
			nil,
			map[string]types.AttributeValue{":e": &types.AttributeValueMemberS{Value: *find.Email}},
		)
		if err != nil {
			return nil, err
		}

	case find.Role != nil:
		items, err = d.queryIndex(ctx, tableName, "role-index",
			"#r = :r",
			map[string]string{"#r": "role"},
			map[string]types.AttributeValue{":r": &types.AttributeValueMemberS{Value: string(*find.Role)}},
		)
		if err != nil {
			return nil, err
		}

	case find.Nickname != nil:
		items, err = d.queryIndex(ctx, tableName, "nickname-index",
			"nickname = :n",
			nil,
			map[string]types.AttributeValue{":n": &types.AttributeValueMemberS{Value: *find.Nickname}},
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

	users := make([]*store.User, 0, len(items))
	for _, item := range items {
		user, err := userFromItem(item)
		if err != nil {
			return nil, err
		}
		// Apply RowStatus filter.
		if find.RowStatus != nil && user.RowStatus != *find.RowStatus {
			continue
		}
		users = append(users, user)
	}

	// Sort by created_ts desc then row_status desc.
	sortUsersByCreatedDesc(users)

	// Apply limit.
	if find.Limit != nil && *find.Limit > 0 && len(users) > *find.Limit {
		users = users[:*find.Limit]
	}

	return users, nil
}

func sortUsersByCreatedDesc(users []*store.User) {
	for i := 0; i < len(users)-1; i++ {
		for j := i + 1; j < len(users); j++ {
			if users[i].CreatedTs < users[j].CreatedTs {
				users[i], users[j] = users[j], users[i]
			}
		}
	}
}

func (d *DB) DeleteUser(ctx context.Context, delete *store.DeleteUser) error {
	_, err := d.client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
		TableName: aws.String(d.tableName("user")),
		Key: map[string]types.AttributeValue{
			"id": &types.AttributeValueMemberN{Value: numStr(delete.ID)},
		},
	})
	if err != nil {
		return errors.Wrap(err, "failed to delete user")
	}
	return nil
}
