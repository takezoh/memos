package dynamodb

// DynamoDB does not implement incremental migrations (MigrationDriver interface).
// Schema changes are handled programmatically via createAllTables() called from InitializeSchema.
