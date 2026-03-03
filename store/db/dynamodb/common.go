package dynamodb

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/pkg/errors"
	"google.golang.org/protobuf/encoding/protojson"
)

const tableWaitMaxDuration = 3 * time.Minute

var protojsonUnmarshaler = protojson.UnmarshalOptions{
	AllowPartial:   true,
	DiscardUnknown: true,
}

// getNextID atomically increments and returns the next ID for an entity type.
// It uses a dedicated id_counter table with DynamoDB's ADD operation for atomicity.
func (d *DB) getNextID(ctx context.Context, entityName string) (int32, error) {
	out, err := d.client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String(d.tableName("id_counter")),
		Key: map[string]types.AttributeValue{
			"entity_name": &types.AttributeValueMemberS{Value: entityName},
		},
		UpdateExpression:          aws.String("ADD #counter :inc"),
		ExpressionAttributeNames:  map[string]string{"#counter": "counter"},
		ExpressionAttributeValues: map[string]types.AttributeValue{":inc": &types.AttributeValueMemberN{Value: "1"}},
		ReturnValues:              types.ReturnValueUpdatedNew,
	})
	if err != nil {
		return 0, errors.Wrapf(err, "failed to get next id for %s", entityName)
	}

	var result struct {
		Counter int32 `dynamodbav:"counter"`
	}
	if err := attributevalue.UnmarshalMap(out.Attributes, &result); err != nil {
		return 0, errors.Wrap(err, "failed to unmarshal counter")
	}
	return result.Counter, nil
}

// scanAll performs a full DynamoDB Scan and collects all items.
// Used when there is no suitable index for the query.
func (d *DB) scanAll(ctx context.Context, tableName string) ([]map[string]types.AttributeValue, error) {
	var items []map[string]types.AttributeValue
	var lastKey map[string]types.AttributeValue

	for {
		input := &dynamodb.ScanInput{
			TableName:         aws.String(tableName),
			ExclusiveStartKey: lastKey,
		}
		out, err := d.client.Scan(ctx, input)
		if err != nil {
			return nil, errors.Wrapf(err, "failed to scan table %s", tableName)
		}
		items = append(items, out.Items...)
		if out.LastEvaluatedKey == nil {
			break
		}
		lastKey = out.LastEvaluatedKey
	}
	return items, nil
}

// queryIndex queries a GSI or primary table index and returns all matching items.
func (d *DB) queryIndex(ctx context.Context, tableName, indexName, keyCondition string,
	exprNames map[string]string, exprValues map[string]types.AttributeValue) ([]map[string]types.AttributeValue, error) {

	input := &dynamodb.QueryInput{
		TableName:                 aws.String(tableName),
		KeyConditionExpression:    aws.String(keyCondition),
		ExpressionAttributeNames:  exprNames,
		ExpressionAttributeValues: exprValues,
	}
	if indexName != "" {
		input.IndexName = aws.String(indexName)
	}

	var items []map[string]types.AttributeValue
	var lastKey map[string]types.AttributeValue
	for {
		input.ExclusiveStartKey = lastKey
		out, err := d.client.Query(ctx, input)
		if err != nil {
			return nil, errors.Wrapf(err, "failed to query index %s on table %s", indexName, tableName)
		}
		items = append(items, out.Items...)
		if out.LastEvaluatedKey == nil {
			break
		}
		lastKey = out.LastEvaluatedKey
	}
	return items, nil
}

// applyOffsetLimit applies Go-level offset/limit pagination to a slice.
func applyOffsetLimit[T any](items []T, offset, limit *int) []T {
	start := 0
	if offset != nil && *offset > 0 {
		start = *offset
		if start >= len(items) {
			return nil
		}
	}
	items = items[start:]
	if limit != nil && *limit > 0 && *limit < len(items) {
		items = items[:*limit]
	}
	return items
}

// int32Val safely dereferences an int32 pointer.
func int32Val(m map[string]types.AttributeValue, key string) int32 {
	v, ok := m[key]
	if !ok {
		return 0
	}
	nv, ok := v.(*types.AttributeValueMemberN)
	if !ok {
		return 0
	}
	var n int32
	fmt.Sscanf(nv.Value, "%d", &n)
	return n
}

// int64Val safely dereferences an int64 attribute.
func int64Val(m map[string]types.AttributeValue, key string) int64 {
	v, ok := m[key]
	if !ok {
		return 0
	}
	nv, ok := v.(*types.AttributeValueMemberN)
	if !ok {
		return 0
	}
	var n int64
	fmt.Sscanf(nv.Value, "%d", &n)
	return n
}

// strVal safely dereferences a string attribute.
func strVal(m map[string]types.AttributeValue, key string) string {
	v, ok := m[key]
	if !ok {
		return ""
	}
	sv, ok := v.(*types.AttributeValueMemberS)
	if !ok {
		return ""
	}
	return sv.Value
}

// boolVal safely dereferences a bool attribute.
func boolVal(m map[string]types.AttributeValue, key string) bool {
	v, ok := m[key]
	if !ok {
		return false
	}
	bv, ok := v.(*types.AttributeValueMemberBOOL)
	if !ok {
		return false
	}
	return bv.Value
}

// numStr converts an int32 to its string representation for DynamoDB N attribute.
func numStr(n int32) string {
	return fmt.Sprintf("%d", n)
}

// num64Str converts an int64 to its string representation for DynamoDB N attribute.
func num64Str(n int64) string {
	return fmt.Sprintf("%d", n)
}

// deduplicateItems removes duplicate items from a slice based on a key function.
func deduplicateByID(items []map[string]types.AttributeValue) []map[string]types.AttributeValue {
	seen := make(map[string]bool)
	result := make([]map[string]types.AttributeValue, 0, len(items))
	for _, item := range items {
		id := strVal(item, "id")
		if id == "" {
			// Use numeric id
			id = fmt.Sprintf("n:%d", int32Val(item, "id"))
		}
		if !seen[id] {
			seen[id] = true
			result = append(result, item)
		}
	}
	return result
}

// sortItemsByInt64Desc sorts items by a numeric field descending.
func sortItemsByInt64Desc(items []map[string]types.AttributeValue, field string) {
	sort.Slice(items, func(i, j int) bool {
		return int64Val(items[i], field) > int64Val(items[j], field)
	})
}

// sortItemsByInt64Asc sorts items by a numeric field ascending.
func sortItemsByInt64Asc(items []map[string]types.AttributeValue, field string) {
	sort.Slice(items, func(i, j int) bool {
		return int64Val(items[i], field) < int64Val(items[j], field)
	})
}

// sortItemsByInt32Desc sorts items by a numeric (int32) field descending.
func sortItemsByInt32Desc(items []map[string]types.AttributeValue, field string) {
	sort.Slice(items, func(i, j int) bool {
		return int32Val(items[i], field) > int32Val(items[j], field)
	})
}
