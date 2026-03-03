package dynamodb

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/pkg/errors"
)

// createAllTables creates all required DynamoDB tables.
// If a table already exists (ResourceInUseException) it is silently skipped.
func (d *DB) createAllTables(ctx context.Context) error {
	creators := []func(context.Context) error{
		d.createIDCounterTable,
		d.createMemoTable,
		d.createUserTable,
		d.createUserSettingTable,
		d.createSystemSettingTable,
		d.createActivityTable,
		d.createAttachmentTable,
		d.createMemoRelationTable,
		d.createInboxTable,
		d.createReactionTable,
		d.createIDPTable,
	}
	for _, fn := range creators {
		if err := fn(ctx); err != nil {
			return err
		}
	}
	return nil
}

// createTable is a helper that calls CreateTable and ignores ResourceInUseException.
func (d *DB) createTable(ctx context.Context, input *dynamodb.CreateTableInput) error {
	_, err := d.client.CreateTable(ctx, input)
	if err != nil {
		var riu *types.ResourceInUseException
		if errors.As(err, &riu) {
			return nil // table already exists
		}
		return errors.Wrapf(err, "failed to create table %s", *input.TableName)
	}
	// Wait for the table to become ACTIVE.
	waiter := dynamodb.NewTableExistsWaiter(d.client)
	if err := waiter.Wait(ctx, &dynamodb.DescribeTableInput{
		TableName: input.TableName,
	}, tableWaitMaxDuration); err != nil {
		return errors.Wrapf(err, "table %s did not become ACTIVE", *input.TableName)
	}
	return nil
}

func (d *DB) createIDCounterTable(ctx context.Context) error {
	return d.createTable(ctx, &dynamodb.CreateTableInput{
		TableName:   aws.String(d.tableName("id_counter")),
		BillingMode: types.BillingModePayPerRequest,
		AttributeDefinitions: []types.AttributeDefinition{
			{AttributeName: aws.String("entity_name"), AttributeType: types.ScalarAttributeTypeS},
		},
		KeySchema: []types.KeySchemaElement{
			{AttributeName: aws.String("entity_name"), KeyType: types.KeyTypeHash},
		},
	})
}

func (d *DB) createMemoTable(ctx context.Context) error {
	return d.createTable(ctx, &dynamodb.CreateTableInput{
		TableName:   aws.String(d.tableName("memo")),
		BillingMode: types.BillingModePayPerRequest,
		AttributeDefinitions: []types.AttributeDefinition{
			{AttributeName: aws.String("id"), AttributeType: types.ScalarAttributeTypeN},
			{AttributeName: aws.String("uid"), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String("creator_id"), AttributeType: types.ScalarAttributeTypeN},
			{AttributeName: aws.String("created_ts"), AttributeType: types.ScalarAttributeTypeN},
			{AttributeName: aws.String("updated_ts"), AttributeType: types.ScalarAttributeTypeN},
			{AttributeName: aws.String("visibility"), AttributeType: types.ScalarAttributeTypeS},
		},
		KeySchema: []types.KeySchemaElement{
			{AttributeName: aws.String("id"), KeyType: types.KeyTypeHash},
		},
		GlobalSecondaryIndexes: []types.GlobalSecondaryIndex{
			{
				IndexName: aws.String("uid-index"),
				KeySchema: []types.KeySchemaElement{
					{AttributeName: aws.String("uid"), KeyType: types.KeyTypeHash},
				},
				Projection: &types.Projection{ProjectionType: types.ProjectionTypeAll},
			},
			{
				IndexName: aws.String("creator_created-index"),
				KeySchema: []types.KeySchemaElement{
					{AttributeName: aws.String("creator_id"), KeyType: types.KeyTypeHash},
					{AttributeName: aws.String("created_ts"), KeyType: types.KeyTypeRange},
				},
				Projection: &types.Projection{ProjectionType: types.ProjectionTypeAll},
			},
			{
				IndexName: aws.String("creator_updated-index"),
				KeySchema: []types.KeySchemaElement{
					{AttributeName: aws.String("creator_id"), KeyType: types.KeyTypeHash},
					{AttributeName: aws.String("updated_ts"), KeyType: types.KeyTypeRange},
				},
				Projection: &types.Projection{ProjectionType: types.ProjectionTypeAll},
			},
			{
				IndexName: aws.String("visibility-index"),
				KeySchema: []types.KeySchemaElement{
					{AttributeName: aws.String("visibility"), KeyType: types.KeyTypeHash},
				},
				Projection: &types.Projection{ProjectionType: types.ProjectionTypeAll},
			},
		},
	})
}

func (d *DB) createUserTable(ctx context.Context) error {
	return d.createTable(ctx, &dynamodb.CreateTableInput{
		TableName:   aws.String(d.tableName("user")),
		BillingMode: types.BillingModePayPerRequest,
		AttributeDefinitions: []types.AttributeDefinition{
			{AttributeName: aws.String("id"), AttributeType: types.ScalarAttributeTypeN},
			{AttributeName: aws.String("username"), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String("email"), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String("role"), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String("nickname"), AttributeType: types.ScalarAttributeTypeS},
		},
		KeySchema: []types.KeySchemaElement{
			{AttributeName: aws.String("id"), KeyType: types.KeyTypeHash},
		},
		GlobalSecondaryIndexes: []types.GlobalSecondaryIndex{
			{
				IndexName: aws.String("username-index"),
				KeySchema: []types.KeySchemaElement{
					{AttributeName: aws.String("username"), KeyType: types.KeyTypeHash},
				},
				Projection: &types.Projection{ProjectionType: types.ProjectionTypeAll},
			},
			{
				IndexName: aws.String("email-index"),
				KeySchema: []types.KeySchemaElement{
					{AttributeName: aws.String("email"), KeyType: types.KeyTypeHash},
				},
				Projection: &types.Projection{ProjectionType: types.ProjectionTypeAll},
			},
			{
				IndexName: aws.String("role-index"),
				KeySchema: []types.KeySchemaElement{
					{AttributeName: aws.String("role"), KeyType: types.KeyTypeHash},
				},
				Projection: &types.Projection{ProjectionType: types.ProjectionTypeAll},
			},
			{
				IndexName: aws.String("nickname-index"),
				KeySchema: []types.KeySchemaElement{
					{AttributeName: aws.String("nickname"), KeyType: types.KeyTypeHash},
				},
				Projection: &types.Projection{ProjectionType: types.ProjectionTypeAll},
			},
		},
	})
}

func (d *DB) createUserSettingTable(ctx context.Context) error {
	return d.createTable(ctx, &dynamodb.CreateTableInput{
		TableName:   aws.String(d.tableName("user_setting")),
		BillingMode: types.BillingModePayPerRequest,
		AttributeDefinitions: []types.AttributeDefinition{
			{AttributeName: aws.String("user_id"), AttributeType: types.ScalarAttributeTypeN},
			{AttributeName: aws.String("key"), AttributeType: types.ScalarAttributeTypeS},
		},
		KeySchema: []types.KeySchemaElement{
			{AttributeName: aws.String("user_id"), KeyType: types.KeyTypeHash},
			{AttributeName: aws.String("key"), KeyType: types.KeyTypeRange},
		},
		GlobalSecondaryIndexes: []types.GlobalSecondaryIndex{
			{
				IndexName: aws.String("key-index"),
				KeySchema: []types.KeySchemaElement{
					{AttributeName: aws.String("key"), KeyType: types.KeyTypeHash},
				},
				Projection: &types.Projection{ProjectionType: types.ProjectionTypeAll},
			},
		},
	})
}

func (d *DB) createSystemSettingTable(ctx context.Context) error {
	return d.createTable(ctx, &dynamodb.CreateTableInput{
		TableName:   aws.String(d.tableName("system_setting")),
		BillingMode: types.BillingModePayPerRequest,
		AttributeDefinitions: []types.AttributeDefinition{
			{AttributeName: aws.String("name"), AttributeType: types.ScalarAttributeTypeS},
		},
		KeySchema: []types.KeySchemaElement{
			{AttributeName: aws.String("name"), KeyType: types.KeyTypeHash},
		},
	})
}

func (d *DB) createActivityTable(ctx context.Context) error {
	return d.createTable(ctx, &dynamodb.CreateTableInput{
		TableName:   aws.String(d.tableName("activity")),
		BillingMode: types.BillingModePayPerRequest,
		AttributeDefinitions: []types.AttributeDefinition{
			{AttributeName: aws.String("id"), AttributeType: types.ScalarAttributeTypeN},
			{AttributeName: aws.String("type"), AttributeType: types.ScalarAttributeTypeS},
		},
		KeySchema: []types.KeySchemaElement{
			{AttributeName: aws.String("id"), KeyType: types.KeyTypeHash},
		},
		GlobalSecondaryIndexes: []types.GlobalSecondaryIndex{
			{
				IndexName: aws.String("type-index"),
				KeySchema: []types.KeySchemaElement{
					{AttributeName: aws.String("type"), KeyType: types.KeyTypeHash},
				},
				Projection: &types.Projection{ProjectionType: types.ProjectionTypeAll},
			},
		},
	})
}

func (d *DB) createAttachmentTable(ctx context.Context) error {
	return d.createTable(ctx, &dynamodb.CreateTableInput{
		TableName:   aws.String(d.tableName("attachment")),
		BillingMode: types.BillingModePayPerRequest,
		AttributeDefinitions: []types.AttributeDefinition{
			{AttributeName: aws.String("id"), AttributeType: types.ScalarAttributeTypeN},
			{AttributeName: aws.String("uid"), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String("creator_id"), AttributeType: types.ScalarAttributeTypeN},
			{AttributeName: aws.String("updated_ts"), AttributeType: types.ScalarAttributeTypeN},
			{AttributeName: aws.String("memo_id"), AttributeType: types.ScalarAttributeTypeN},
			{AttributeName: aws.String("storage_type"), AttributeType: types.ScalarAttributeTypeS},
		},
		KeySchema: []types.KeySchemaElement{
			{AttributeName: aws.String("id"), KeyType: types.KeyTypeHash},
		},
		GlobalSecondaryIndexes: []types.GlobalSecondaryIndex{
			{
				IndexName: aws.String("uid-index"),
				KeySchema: []types.KeySchemaElement{
					{AttributeName: aws.String("uid"), KeyType: types.KeyTypeHash},
				},
				Projection: &types.Projection{ProjectionType: types.ProjectionTypeAll},
			},
			{
				IndexName: aws.String("creator_updated-index"),
				KeySchema: []types.KeySchemaElement{
					{AttributeName: aws.String("creator_id"), KeyType: types.KeyTypeHash},
					{AttributeName: aws.String("updated_ts"), KeyType: types.KeyTypeRange},
				},
				Projection: &types.Projection{ProjectionType: types.ProjectionTypeAll},
			},
			{
				IndexName: aws.String("memo_id-index"),
				KeySchema: []types.KeySchemaElement{
					{AttributeName: aws.String("memo_id"), KeyType: types.KeyTypeHash},
				},
				Projection: &types.Projection{ProjectionType: types.ProjectionTypeAll},
			},
			{
				IndexName: aws.String("storage_type-index"),
				KeySchema: []types.KeySchemaElement{
					{AttributeName: aws.String("storage_type"), KeyType: types.KeyTypeHash},
				},
				Projection: &types.Projection{ProjectionType: types.ProjectionTypeAll},
			},
		},
	})
}

func (d *DB) createMemoRelationTable(ctx context.Context) error {
	return d.createTable(ctx, &dynamodb.CreateTableInput{
		TableName:   aws.String(d.tableName("memo_relation")),
		BillingMode: types.BillingModePayPerRequest,
		AttributeDefinitions: []types.AttributeDefinition{
			{AttributeName: aws.String("memo_id"), AttributeType: types.ScalarAttributeTypeN},
			{AttributeName: aws.String("related_memo_id_type"), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String("related_memo_id"), AttributeType: types.ScalarAttributeTypeN},
		},
		KeySchema: []types.KeySchemaElement{
			{AttributeName: aws.String("memo_id"), KeyType: types.KeyTypeHash},
			{AttributeName: aws.String("related_memo_id_type"), KeyType: types.KeyTypeRange},
		},
		GlobalSecondaryIndexes: []types.GlobalSecondaryIndex{
			{
				IndexName: aws.String("related_memo_id-index"),
				KeySchema: []types.KeySchemaElement{
					{AttributeName: aws.String("related_memo_id"), KeyType: types.KeyTypeHash},
				},
				Projection: &types.Projection{ProjectionType: types.ProjectionTypeAll},
			},
		},
	})
}

func (d *DB) createInboxTable(ctx context.Context) error {
	return d.createTable(ctx, &dynamodb.CreateTableInput{
		TableName:   aws.String(d.tableName("inbox")),
		BillingMode: types.BillingModePayPerRequest,
		AttributeDefinitions: []types.AttributeDefinition{
			{AttributeName: aws.String("id"), AttributeType: types.ScalarAttributeTypeN},
			{AttributeName: aws.String("receiver_id"), AttributeType: types.ScalarAttributeTypeN},
			{AttributeName: aws.String("sender_id"), AttributeType: types.ScalarAttributeTypeN},
		},
		KeySchema: []types.KeySchemaElement{
			{AttributeName: aws.String("id"), KeyType: types.KeyTypeHash},
		},
		GlobalSecondaryIndexes: []types.GlobalSecondaryIndex{
			{
				IndexName: aws.String("receiver-index"),
				KeySchema: []types.KeySchemaElement{
					{AttributeName: aws.String("receiver_id"), KeyType: types.KeyTypeHash},
				},
				Projection: &types.Projection{ProjectionType: types.ProjectionTypeAll},
			},
			{
				IndexName: aws.String("sender-index"),
				KeySchema: []types.KeySchemaElement{
					{AttributeName: aws.String("sender_id"), KeyType: types.KeyTypeHash},
				},
				Projection: &types.Projection{ProjectionType: types.ProjectionTypeAll},
			},
		},
	})
}

func (d *DB) createReactionTable(ctx context.Context) error {
	return d.createTable(ctx, &dynamodb.CreateTableInput{
		TableName:   aws.String(d.tableName("reaction")),
		BillingMode: types.BillingModePayPerRequest,
		AttributeDefinitions: []types.AttributeDefinition{
			{AttributeName: aws.String("creator_id"), AttributeType: types.ScalarAttributeTypeN},
			{AttributeName: aws.String("content_id_reaction_type"), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String("id"), AttributeType: types.ScalarAttributeTypeN},
			{AttributeName: aws.String("content_id"), AttributeType: types.ScalarAttributeTypeS},
		},
		KeySchema: []types.KeySchemaElement{
			{AttributeName: aws.String("creator_id"), KeyType: types.KeyTypeHash},
			{AttributeName: aws.String("content_id_reaction_type"), KeyType: types.KeyTypeRange},
		},
		GlobalSecondaryIndexes: []types.GlobalSecondaryIndex{
			{
				IndexName: aws.String("id-index"),
				KeySchema: []types.KeySchemaElement{
					{AttributeName: aws.String("id"), KeyType: types.KeyTypeHash},
				},
				Projection: &types.Projection{ProjectionType: types.ProjectionTypeAll},
			},
			{
				IndexName: aws.String("content_id-index"),
				KeySchema: []types.KeySchemaElement{
					{AttributeName: aws.String("content_id"), KeyType: types.KeyTypeHash},
				},
				Projection: &types.Projection{ProjectionType: types.ProjectionTypeAll},
			},
		},
	})
}

func (d *DB) createIDPTable(ctx context.Context) error {
	return d.createTable(ctx, &dynamodb.CreateTableInput{
		TableName:   aws.String(d.tableName("idp")),
		BillingMode: types.BillingModePayPerRequest,
		AttributeDefinitions: []types.AttributeDefinition{
			{AttributeName: aws.String("id"), AttributeType: types.ScalarAttributeTypeN},
		},
		KeySchema: []types.KeySchemaElement{
			{AttributeName: aws.String("id"), KeyType: types.KeyTypeHash},
		},
	})
}
