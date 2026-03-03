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

type idpItem struct {
	ID               int32  `dynamodbav:"id"`
	Name             string `dynamodbav:"name"`
	Type             int32  `dynamodbav:"type"`
	IdentifierFilter string `dynamodbav:"identifier_filter"`
	Config           string `dynamodbav:"config"`
}

func idpFromItem(item map[string]types.AttributeValue) (*store.IdentityProvider, error) {
	var idp idpItem
	if err := attributevalue.UnmarshalMap(item, &idp); err != nil {
		return nil, errors.Wrap(err, "failed to unmarshal idp item")
	}
	return &store.IdentityProvider{
		ID:               idp.ID,
		Name:             idp.Name,
		Type:             storepb.IdentityProvider_Type(idp.Type),
		IdentifierFilter: idp.IdentifierFilter,
		Config:           idp.Config,
	}, nil
}

func (d *DB) CreateIdentityProvider(ctx context.Context, create *store.IdentityProvider) (*store.IdentityProvider, error) {
	id, err := d.getNextID(ctx, "idp")
	if err != nil {
		return nil, err
	}
	create.ID = id

	item, err := attributevalue.MarshalMap(idpItem{
		ID:               create.ID,
		Name:             create.Name,
		Type:             int32(create.Type),
		IdentifierFilter: create.IdentifierFilter,
		Config:           create.Config,
	})
	if err != nil {
		return nil, errors.Wrap(err, "failed to marshal idp")
	}

	_, err = d.client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String(d.tableName("idp")),
		Item:      item,
	})
	if err != nil {
		return nil, errors.Wrap(err, "failed to put idp")
	}

	return create, nil
}

func (d *DB) ListIdentityProviders(ctx context.Context, find *store.FindIdentityProvider) ([]*store.IdentityProvider, error) {
	tableName := d.tableName("idp")

	var items []map[string]types.AttributeValue
	var err error

	if find.ID != nil {
		out, e := d.client.GetItem(ctx, &dynamodb.GetItemInput{
			TableName:      aws.String(tableName),
			ConsistentRead: aws.Bool(true),
			Key: map[string]types.AttributeValue{
				"id": &types.AttributeValueMemberN{Value: numStr(*find.ID)},
			},
		})
		if e != nil {
			return nil, errors.Wrap(e, "failed to get idp by id")
		}
		if out.Item != nil {
			items = []map[string]types.AttributeValue{out.Item}
		}
	} else {
		items, err = d.scanAll(ctx, tableName)
		if err != nil {
			return nil, err
		}
	}

	list := make([]*store.IdentityProvider, 0, len(items))
	for _, item := range items {
		idp, err := idpFromItem(item)
		if err != nil {
			return nil, err
		}
		list = append(list, idp)
	}

	return list, nil
}

func (d *DB) UpdateIdentityProvider(ctx context.Context, update *store.UpdateIdentityProvider) (*store.IdentityProvider, error) {
	var setExprs []string
	exprNames := map[string]string{}
	exprValues := map[string]types.AttributeValue{}

	addUpdate := func(name, placeholder string, val types.AttributeValue) {
		setExprs = append(setExprs, "#"+name+" = :"+placeholder)
		exprNames["#"+name] = name
		exprValues[":"+placeholder] = val
	}

	if v := update.Name; v != nil {
		addUpdate("name", "name", &types.AttributeValueMemberS{Value: *v})
	}
	if v := update.IdentifierFilter; v != nil {
		addUpdate("identifier_filter", "identifier_filter", &types.AttributeValueMemberS{Value: *v})
	}
	if v := update.Config; v != nil {
		addUpdate("config", "config", &types.AttributeValueMemberS{Value: *v})
	}

	if len(setExprs) == 0 {
		idps, err := d.ListIdentityProviders(ctx, &store.FindIdentityProvider{ID: &update.ID})
		if err != nil {
			return nil, err
		}
		if len(idps) == 0 {
			return nil, errors.Errorf("identity provider not found: id=%d", update.ID)
		}
		return idps[0], nil
	}

	expr := "SET "
	for i, e := range setExprs {
		if i > 0 {
			expr += ", "
		}
		expr += e
	}

	out, err := d.client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String(d.tableName("idp")),
		Key: map[string]types.AttributeValue{
			"id": &types.AttributeValueMemberN{Value: numStr(update.ID)},
		},
		UpdateExpression:          aws.String(expr),
		ExpressionAttributeNames:  exprNames,
		ExpressionAttributeValues: exprValues,
		ReturnValues:              types.ReturnValueAllNew,
	})
	if err != nil {
		return nil, errors.Wrap(err, "failed to update idp")
	}

	return idpFromItem(out.Attributes)
}

func (d *DB) DeleteIdentityProvider(ctx context.Context, delete *store.DeleteIdentityProvider) error {
	_, err := d.client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
		TableName: aws.String(d.tableName("idp")),
		Key: map[string]types.AttributeValue{
			"id": &types.AttributeValueMemberN{Value: numStr(delete.ID)},
		},
	})
	if err != nil {
		return errors.Wrap(err, "failed to delete idp")
	}
	return nil
}
