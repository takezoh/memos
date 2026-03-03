package dynamodb

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/pkg/errors"

	"github.com/usememos/memos/store"
)

type systemSettingItem struct {
	Name  string `dynamodbav:"name"`
	Value string `dynamodbav:"value"`
}

func (d *DB) UpsertInstanceSetting(ctx context.Context, upsert *store.InstanceSetting) (*store.InstanceSetting, error) {
	item, err := attributevalue.MarshalMap(systemSettingItem{
		Name:  upsert.Name,
		Value: upsert.Value,
	})
	if err != nil {
		return nil, errors.Wrap(err, "failed to marshal instance setting")
	}

	_, err = d.client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String(d.tableName("system_setting")),
		Item:      item,
	})
	if err != nil {
		return nil, errors.Wrap(err, "failed to put instance setting")
	}

	return upsert, nil
}

func (d *DB) ListInstanceSettings(ctx context.Context, find *store.FindInstanceSetting) ([]*store.InstanceSetting, error) {
	tableName := d.tableName("system_setting")

	var items []map[string]types.AttributeValue

	if find.Name != "" {
		out, err := d.client.GetItem(ctx, &dynamodb.GetItemInput{
			TableName: aws.String(tableName),
			Key: map[string]types.AttributeValue{
				"name": &types.AttributeValueMemberS{Value: find.Name},
			},
		})
		if err != nil {
			return nil, errors.Wrap(err, "failed to get instance setting")
		}
		if out.Item != nil {
			items = []map[string]types.AttributeValue{out.Item}
		}
	} else {
		var err error
		items, err = d.scanAll(ctx, tableName)
		if err != nil {
			return nil, err
		}
	}

	list := make([]*store.InstanceSetting, 0, len(items))
	for _, item := range items {
		var s systemSettingItem
		if err := attributevalue.UnmarshalMap(item, &s); err != nil {
			return nil, errors.Wrap(err, "failed to unmarshal instance setting")
		}
		list = append(list, &store.InstanceSetting{
			Name:  s.Name,
			Value: s.Value,
		})
	}

	return list, nil
}

func (d *DB) DeleteInstanceSetting(ctx context.Context, delete *store.DeleteInstanceSetting) error {
	_, err := d.client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
		TableName: aws.String(d.tableName("system_setting")),
		Key: map[string]types.AttributeValue{
			"name": &types.AttributeValueMemberS{Value: delete.Name},
		},
	})
	if err != nil {
		return errors.Wrap(err, "failed to delete instance setting")
	}
	return nil
}
