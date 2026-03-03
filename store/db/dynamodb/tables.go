package dynamodb

import (
	"context"
	"time"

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
		d.createUserByUsernameTable,
		d.createUserByEmailTable,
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
					{AttributeName: aws.String("created_ts"), KeyType: types.KeyTypeRange},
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
			{AttributeName: aws.String("role"), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String("nickname"), AttributeType: types.ScalarAttributeTypeS},
		},
		KeySchema: []types.KeySchemaElement{
			{AttributeName: aws.String("id"), KeyType: types.KeyTypeHash},
		},
		GlobalSecondaryIndexes: []types.GlobalSecondaryIndex{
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

// createUserByUsernameTable creates the lookup table for strongly-consistent username queries.
// username (S) → user_id (N)
func (d *DB) createUserByUsernameTable(ctx context.Context) error {
	return d.createTable(ctx, &dynamodb.CreateTableInput{
		TableName:   aws.String(d.tableName("user_by_username")),
		BillingMode: types.BillingModePayPerRequest,
		AttributeDefinitions: []types.AttributeDefinition{
			{AttributeName: aws.String("username"), AttributeType: types.ScalarAttributeTypeS},
		},
		KeySchema: []types.KeySchemaElement{
			{AttributeName: aws.String("username"), KeyType: types.KeyTypeHash},
		},
	})
}

// createUserByEmailTable creates the lookup table for strongly-consistent email queries.
// email (S) → user_id (N)
func (d *DB) createUserByEmailTable(ctx context.Context) error {
	return d.createTable(ctx, &dynamodb.CreateTableInput{
		TableName:   aws.String(d.tableName("user_by_email")),
		BillingMode: types.BillingModePayPerRequest,
		AttributeDefinitions: []types.AttributeDefinition{
			{AttributeName: aws.String("email"), AttributeType: types.ScalarAttributeTypeS},
		},
		KeySchema: []types.KeySchemaElement{
			{AttributeName: aws.String("email"), KeyType: types.KeyTypeHash},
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

// ─── GSI schema evolution ────────────────────────────────────────────────────

// gsiSpec describes a Global Secondary Index that must exist on a table.
// Used by ensureGSIs to detect and add missing indexes without recreating tables.
type gsiSpec struct {
	IndexName string
	HashAttr  types.AttributeDefinition
	RangeAttr *types.AttributeDefinition // nil = hash-only index
}

// tableGSISpecs returns the canonical set of GSIs expected on each table.
// When a new GSI is needed, add it here; ensureGSIs will create it on next startup.
func (d *DB) tableGSISpecs() map[string][]gsiSpec {
	N := types.ScalarAttributeTypeN
	S := types.ScalarAttributeTypeS

	attr := func(name string, t types.ScalarAttributeType) types.AttributeDefinition {
		return types.AttributeDefinition{AttributeName: aws.String(name), AttributeType: t}
	}
	rattr := func(name string, t types.ScalarAttributeType) *types.AttributeDefinition {
		a := attr(name, t)
		return &a
	}

	return map[string][]gsiSpec{
		d.tableName("memo"): {
			{IndexName: "uid-index", HashAttr: attr("uid", S)},
			{IndexName: "creator_created-index", HashAttr: attr("creator_id", N), RangeAttr: rattr("created_ts", N)},
			{IndexName: "creator_updated-index", HashAttr: attr("creator_id", N), RangeAttr: rattr("updated_ts", N)},
			{IndexName: "visibility-index", HashAttr: attr("visibility", S), RangeAttr: rattr("created_ts", N)},
		},
		d.tableName("user"): {
			{IndexName: "role-index", HashAttr: attr("role", S)},
			{IndexName: "nickname-index", HashAttr: attr("nickname", S)},
		},
		d.tableName("user_setting"): {
			{IndexName: "key-index", HashAttr: attr("key", S)},
		},
		d.tableName("activity"): {
			{IndexName: "type-index", HashAttr: attr("type", S)},
		},
		d.tableName("attachment"): {
			{IndexName: "uid-index", HashAttr: attr("uid", S)},
			{IndexName: "creator_updated-index", HashAttr: attr("creator_id", N), RangeAttr: rattr("updated_ts", N)},
			{IndexName: "memo_id-index", HashAttr: attr("memo_id", N)},
			{IndexName: "storage_type-index", HashAttr: attr("storage_type", S)},
		},
		d.tableName("memo_relation"): {
			{IndexName: "related_memo_id-index", HashAttr: attr("related_memo_id", N)},
		},
		d.tableName("inbox"): {
			{IndexName: "receiver-index", HashAttr: attr("receiver_id", N)},
			{IndexName: "sender-index", HashAttr: attr("sender_id", N)},
		},
		d.tableName("reaction"): {
			{IndexName: "id-index", HashAttr: attr("id", N)},
			{IndexName: "content_id-index", HashAttr: attr("content_id", S)},
		},
	}
}

// ensureGSIs checks each table's GSIs against tableGSISpecs and adds any that are
// missing. This allows schema evolution (new GSIs) without recreating tables.
// Called on every startup; DescribeTable overhead is ~5 ms per table.
func (d *DB) ensureGSIs(ctx context.Context) error {
	for tableName, specs := range d.tableGSISpecs() {
		if err := d.ensureTableGSIs(ctx, tableName, specs); err != nil {
			return err
		}
	}
	return nil
}

// ensureTableGSIs ensures all expected GSIs exist on a single table.
// Missing GSIs are added one at a time (DynamoDB allows only one concurrent
// index modification per table).
func (d *DB) ensureTableGSIs(ctx context.Context, tableName string, specs []gsiSpec) error {
	desc, err := d.client.DescribeTable(ctx, &dynamodb.DescribeTableInput{
		TableName: aws.String(tableName),
	})
	if err != nil {
		return errors.Wrapf(err, "failed to describe table %s", tableName)
	}

	existing := make(map[string]bool, len(desc.Table.GlobalSecondaryIndexes))
	for _, gsi := range desc.Table.GlobalSecondaryIndexes {
		existing[*gsi.IndexName] = true
	}

	for _, spec := range specs {
		if existing[spec.IndexName] {
			continue
		}
		if err := d.addGSI(ctx, tableName, spec); err != nil {
			return errors.Wrapf(err, "failed to add GSI %s to table %s", spec.IndexName, tableName)
		}
	}
	return nil
}

// addGSI issues an UpdateTable request to add a single GSI, then waits for the
// table and all its indexes to return to ACTIVE status.
func (d *DB) addGSI(ctx context.Context, tableName string, spec gsiSpec) error {
	keySchema := []types.KeySchemaElement{
		{AttributeName: spec.HashAttr.AttributeName, KeyType: types.KeyTypeHash},
	}
	attrDefs := []types.AttributeDefinition{spec.HashAttr}
	if spec.RangeAttr != nil {
		keySchema = append(keySchema, types.KeySchemaElement{
			AttributeName: spec.RangeAttr.AttributeName,
			KeyType:       types.KeyTypeRange,
		})
		attrDefs = append(attrDefs, *spec.RangeAttr)
	}

	_, err := d.client.UpdateTable(ctx, &dynamodb.UpdateTableInput{
		TableName:            aws.String(tableName),
		AttributeDefinitions: attrDefs,
		GlobalSecondaryIndexUpdates: []types.GlobalSecondaryIndexUpdate{
			{Create: &types.CreateGlobalSecondaryIndexAction{
				IndexName:  aws.String(spec.IndexName),
				KeySchema:  keySchema,
				Projection: &types.Projection{ProjectionType: types.ProjectionTypeAll},
			}},
		},
	})
	if err != nil {
		return errors.Wrapf(err, "UpdateTable failed for GSI %s on %s", spec.IndexName, tableName)
	}

	return d.waitAllGSIsActive(ctx, tableName)
}

// waitAllGSIsActive polls DescribeTable until the table and every GSI are ACTIVE.
// DynamoDB GSI creation can take several minutes for large tables.
func (d *DB) waitAllGSIsActive(ctx context.Context, tableName string) error {
	deadline := time.Now().Add(tableWaitMaxDuration)
	for time.Now().Before(deadline) {
		desc, err := d.client.DescribeTable(ctx, &dynamodb.DescribeTableInput{
			TableName: aws.String(tableName),
		})
		if err != nil {
			return errors.Wrapf(err, "failed to describe table %s while waiting for GSIs", tableName)
		}
		if desc.Table.TableStatus != types.TableStatusActive {
			time.Sleep(5 * time.Second)
			continue
		}
		allActive := true
		for _, gsi := range desc.Table.GlobalSecondaryIndexes {
			if gsi.IndexStatus != types.IndexStatusActive {
				allActive = false
				break
			}
		}
		if allActive {
			return nil
		}
		time.Sleep(5 * time.Second)
	}
	return errors.Errorf("table %s GSIs did not become ACTIVE within %s", tableName, tableWaitMaxDuration)
}
