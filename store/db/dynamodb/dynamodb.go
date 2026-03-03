package dynamodb

import (
	"context"
	"database/sql"
	"net/url"
	"strings"


	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/pkg/errors"

	"github.com/usememos/memos/internal/profile"
	"github.com/usememos/memos/store"
)

const defaultTablePrefix = "memos_"

// DB is the DynamoDB driver implementation of store.Driver.
type DB struct {
	client      *dynamodb.Client
	tablePrefix string
}

// NewDB creates a new DynamoDB driver from a profile.
// DSN format: dynamodb://region[?endpoint=URL&table_prefix=PREFIX]
func NewDB(prof *profile.Profile) (store.Driver, error) {
	if prof.DSN == "" {
		return nil, errors.New("dsn required for dynamodb driver")
	}

	region, endpoint, tablePrefix, err := parseDSN(prof.DSN)
	if err != nil {
		return nil, errors.Wrap(err, "failed to parse dynamodb dsn")
	}

	opts := []func(*config.LoadOptions) error{
		config.WithRegion(region),
	}

	// When a custom endpoint is provided (e.g. DynamoDB Local for testing),
	// inject static fake credentials so the SDK does not attempt EC2 IMDS,
	// which would time out in non-AWS environments.
	if endpoint != "" {
		opts = append(opts, config.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider("local", "local", "local"),
		))
	}

	cfg, err := config.LoadDefaultConfig(context.Background(), opts...)
	if err != nil {
		return nil, errors.Wrap(err, "failed to load aws config")
	}

	var clientOpts []func(*dynamodb.Options)
	if endpoint != "" {
		clientOpts = append(clientOpts, func(o *dynamodb.Options) {
			o.BaseEndpoint = aws.String(endpoint)
		})
	}

	client := dynamodb.NewFromConfig(cfg, clientOpts...)

	db := &DB{
		client:      client,
		tablePrefix: tablePrefix,
	}
	if err := db.createAllTables(context.Background()); err != nil {
		return nil, errors.Wrap(err, "failed to create dynamodb tables")
	}
	if err := db.ensureGSIs(context.Background()); err != nil {
		return nil, errors.Wrap(err, "failed to ensure dynamodb gsis")
	}
	return db, nil
}

// parseDSN parses the DynamoDB DSN.
// Format: dynamodb://region[?endpoint=URL&table_prefix=PREFIX]
func parseDSN(dsn string) (region, endpoint, tablePrefix string, err error) {
	u, err := url.Parse(dsn)
	if err != nil {
		return "", "", "", errors.Wrapf(err, "invalid dsn: %s", dsn)
	}
	if u.Scheme != "dynamodb" {
		return "", "", "", errors.Errorf("expected scheme 'dynamodb', got '%s'", u.Scheme)
	}

	region = u.Host
	// region may also be in the path (e.g. dynamodb:///us-east-1)
	if region == "" {
		region = strings.TrimPrefix(u.Path, "/")
	}
	if region == "" {
		return "", "", "", errors.New("region is required in dynamodb dsn")
	}

	q := u.Query()
	endpoint = q.Get("endpoint")
	tablePrefix = q.Get("table_prefix")
	if tablePrefix == "" {
		tablePrefix = defaultTablePrefix
	}

	return region, endpoint, tablePrefix, nil
}

// tableName returns the full table name with prefix.
func (d *DB) tableName(name string) string {
	return d.tablePrefix + name
}

// GetDB returns nil for DynamoDB. migrator.go uses this to detect non-SQL drivers.
func (d *DB) GetDB() *sql.DB {
	return nil
}

// Close is a no-op for DynamoDB (HTTP client has no persistent connections to close).
func (d *DB) Close() error {
	return nil
}

// IsInitialized checks whether the DynamoDB tables have been created by
// probing the memo table with DescribeTable.
func (d *DB) IsInitialized(ctx context.Context) (bool, error) {
	_, err := d.client.DescribeTable(ctx, &dynamodb.DescribeTableInput{
		TableName: aws.String(d.tableName("memo")),
	})
	if err != nil {
		var notFound *types.ResourceNotFoundException
		if errors.As(err, &notFound) {
			return false, nil
		}
		return false, errors.Wrap(err, "failed to describe memo table")
	}
	return true, nil
}


