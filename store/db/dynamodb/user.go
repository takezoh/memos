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

	// Atomically write the user record and its lookup entries.
	transactItems := []types.TransactWriteItem{
		{Put: &types.Put{
			TableName: aws.String(d.tableName("user")),
			Item:      item,
		}},
	}
	if create.Username != "" {
		transactItems = append(transactItems, d.usernameLookupPut(create.Username, create.ID))
	}
	if create.Email != "" {
		transactItems = append(transactItems, d.emailLookupPut(create.Email, create.ID))
	}

	_, err = d.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
		TransactItems: transactItems,
	})
	if err != nil {
		return nil, errors.Wrap(err, "failed to create user")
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
		// Nothing to update; return the current user.
		users, err := d.ListUsers(ctx, &store.FindUser{ID: &update.ID})
		if err != nil {
			return nil, err
		}
		if len(users) == 0 {
			return nil, errors.Errorf("user not found: id=%d", update.ID)
		}
		return users[0], nil
	}

	expr := "SET " + strings.Join(setExprs, ", ")

	if update.Username == nil && update.Email == nil {
		// Fast path: no lookup table changes. Use UpdateItem with ReturnValues.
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

	// Slow path: username or email is changing — fetch current values first,
	// then atomically update the user record and its lookup entries.
	currentUsers, err := d.ListUsers(ctx, &store.FindUser{ID: &update.ID})
	if err != nil {
		return nil, err
	}
	if len(currentUsers) == 0 {
		return nil, errors.Errorf("user not found: id=%d", update.ID)
	}
	current := currentUsers[0]

	transactItems := []types.TransactWriteItem{
		{Update: &types.Update{
			TableName: aws.String(d.tableName("user")),
			Key: map[string]types.AttributeValue{
				"id": &types.AttributeValueMemberN{Value: numStr(update.ID)},
			},
			UpdateExpression:          aws.String(expr),
			ExpressionAttributeNames:  exprNames,
			ExpressionAttributeValues: exprValues,
		}},
	}

	if update.Username != nil && *update.Username != current.Username {
		if current.Username != "" {
			transactItems = append(transactItems, d.usernameLookupDelete(current.Username))
		}
		if *update.Username != "" {
			transactItems = append(transactItems, d.usernameLookupPut(*update.Username, update.ID))
		}
	}
	if update.Email != nil && *update.Email != current.Email {
		if current.Email != "" {
			transactItems = append(transactItems, d.emailLookupDelete(current.Email))
		}
		if *update.Email != "" {
			transactItems = append(transactItems, d.emailLookupPut(*update.Email, update.ID))
		}
	}

	_, err = d.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
		TransactItems: transactItems,
	})
	if err != nil {
		return nil, errors.Wrap(err, "failed to update user")
	}

	// Fetch and return the updated user.
	users, err := d.ListUsers(ctx, &store.FindUser{ID: &update.ID})
	if err != nil {
		return nil, err
	}
	if len(users) == 0 {
		return nil, errors.Errorf("user not found after update: id=%d", update.ID)
	}
	return users[0], nil
}

func (d *DB) ListUsers(ctx context.Context, find *store.FindUser) ([]*store.User, error) {
	tableName := d.tableName("user")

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
			return nil, errors.Wrap(e, "failed to get user by id")
		}
		if out.Item != nil {
			items = []map[string]types.AttributeValue{out.Item}
		}

	case find.Username != nil:
		// Strongly-consistent 2-step lookup via user_by_username table.
		lookupOut, e := d.client.GetItem(ctx, &dynamodb.GetItemInput{
			TableName:      aws.String(d.tableName("user_by_username")),
			ConsistentRead: aws.Bool(true),
			Key: map[string]types.AttributeValue{
				"username": &types.AttributeValueMemberS{Value: *find.Username},
			},
		})
		if e != nil {
			return nil, errors.Wrap(e, "failed to get user_by_username lookup")
		}
		if lookupOut.Item != nil {
			userID := int32Val(lookupOut.Item, "user_id")
			userOut, e := d.client.GetItem(ctx, &dynamodb.GetItemInput{
				TableName:      aws.String(tableName),
				ConsistentRead: aws.Bool(true),
				Key: map[string]types.AttributeValue{
					"id": &types.AttributeValueMemberN{Value: numStr(userID)},
				},
			})
			if e != nil {
				return nil, errors.Wrap(e, "failed to get user by id from username lookup")
			}
			if userOut.Item != nil {
				items = []map[string]types.AttributeValue{userOut.Item}
			}
		}

	case find.Email != nil:
		// Strongly-consistent 2-step lookup via user_by_email table.
		lookupOut, e := d.client.GetItem(ctx, &dynamodb.GetItemInput{
			TableName:      aws.String(d.tableName("user_by_email")),
			ConsistentRead: aws.Bool(true),
			Key: map[string]types.AttributeValue{
				"email": &types.AttributeValueMemberS{Value: *find.Email},
			},
		})
		if e != nil {
			return nil, errors.Wrap(e, "failed to get user_by_email lookup")
		}
		if lookupOut.Item != nil {
			userID := int32Val(lookupOut.Item, "user_id")
			userOut, e := d.client.GetItem(ctx, &dynamodb.GetItemInput{
				TableName:      aws.String(tableName),
				ConsistentRead: aws.Bool(true),
				Key: map[string]types.AttributeValue{
					"id": &types.AttributeValueMemberN{Value: numStr(userID)},
				},
			})
			if e != nil {
				return nil, errors.Wrap(e, "failed to get user by id from email lookup")
			}
			if userOut.Item != nil {
				items = []map[string]types.AttributeValue{userOut.Item}
			}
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
		return nil, errors.New("unsupported: ListUsers requires at least one filter (ID, Username, Email, Role, or Nickname)")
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

	// Sort by created_ts desc.
	sort.Slice(users, func(i, j int) bool {
		return users[i].CreatedTs > users[j].CreatedTs
	})

	// Apply limit.
	if find.Limit != nil && *find.Limit > 0 && len(users) > *find.Limit {
		users = users[:*find.Limit]
	}

	return users, nil
}

func (d *DB) DeleteUser(ctx context.Context, delete *store.DeleteUser) error {
	// Fetch the user first to get username/email for lookup table cleanup.
	users, err := d.ListUsers(ctx, &store.FindUser{ID: &delete.ID})
	if err != nil {
		return err
	}
	if len(users) == 0 {
		return nil // already deleted
	}
	user := users[0]

	transactItems := []types.TransactWriteItem{
		{Delete: &types.Delete{
			TableName: aws.String(d.tableName("user")),
			Key: map[string]types.AttributeValue{
				"id": &types.AttributeValueMemberN{Value: numStr(delete.ID)},
			},
		}},
	}
	if user.Username != "" {
		transactItems = append(transactItems, d.usernameLookupDelete(user.Username))
	}
	if user.Email != "" {
		transactItems = append(transactItems, d.emailLookupDelete(user.Email))
	}

	_, err = d.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
		TransactItems: transactItems,
	})
	return errors.Wrap(err, "failed to delete user")
}

// ─── lookup table helpers ─────────────────────────────────────────────────────

func (d *DB) usernameLookupPut(username string, userID int32) types.TransactWriteItem {
	return types.TransactWriteItem{Put: &types.Put{
		TableName: aws.String(d.tableName("user_by_username")),
		Item: map[string]types.AttributeValue{
			"username": &types.AttributeValueMemberS{Value: username},
			"user_id":  &types.AttributeValueMemberN{Value: numStr(userID)},
		},
	}}
}

func (d *DB) emailLookupPut(email string, userID int32) types.TransactWriteItem {
	return types.TransactWriteItem{Put: &types.Put{
		TableName: aws.String(d.tableName("user_by_email")),
		Item: map[string]types.AttributeValue{
			"email":   &types.AttributeValueMemberS{Value: email},
			"user_id": &types.AttributeValueMemberN{Value: numStr(userID)},
		},
	}}
}

func (d *DB) usernameLookupDelete(username string) types.TransactWriteItem {
	return types.TransactWriteItem{Delete: &types.Delete{
		TableName: aws.String(d.tableName("user_by_username")),
		Key: map[string]types.AttributeValue{
			"username": &types.AttributeValueMemberS{Value: username},
		},
	}}
}

func (d *DB) emailLookupDelete(email string) types.TransactWriteItem {
	return types.TransactWriteItem{Delete: &types.Delete{
		TableName: aws.String(d.tableName("user_by_email")),
		Key: map[string]types.AttributeValue{
			"email": &types.AttributeValueMemberS{Value: email},
		},
	}}
}
