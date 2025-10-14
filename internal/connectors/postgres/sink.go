package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/Mohammadreza-Farkhondeh/elrun/internal/connectors"
	_ "github.com/lib/pq"
)

type Sink struct {
	dsn             string
	db              *sql.DB
	table           string
	mode            string
	batchSize       int
	createTable     bool
	truncate        bool
	conflictColumns []string
	recordBatch     []map[string]interface{}
	schema          map[string]string
}

func NewSink(dsn string, args map[string]interface{}) (*Sink, error) {
	sink := &Sink{
		dsn:       dsn,
		mode:      "insert",
		batchSize: 1000,
	}

	if args == nil {
		return nil, fmt.Errorf("postgres sink requires 'table' argument")
	}

	table, ok := args["table"].(string)
	if !ok || table == "" {
		return nil, fmt.Errorf("postgres sink requires 'table' argument")
	}
	sink.table = table

	if mode, ok := args["mode"].(string); ok {
		sink.mode = mode
	}

	if batchSize, ok := args["batch_size"]; ok {
		if bs, ok := batchSize.(int); ok {
			sink.batchSize = bs
		} else if bs, ok := batchSize.(float64); ok {
			sink.batchSize = int(bs)
		}
	}

	if createTable, ok := args["create_table"].(bool); ok {
		sink.createTable = createTable
	}

	if truncate, ok := args["truncate"].(bool); ok {
		sink.truncate = truncate
	}

	if conflictCols, ok := args["conflict_columns"].([]interface{}); ok {
		for _, col := range conflictCols {
			if colStr, ok := col.(string); ok {
				sink.conflictColumns = append(sink.conflictColumns, colStr)
			}
		}
	}

	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to postgres: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to ping postgres: %w", err)
	}

	sink.db = db
	sink.schema = make(map[string]string)

	if sink.truncate {
		if err := sink.truncateTable(ctx); err != nil {
			return nil, fmt.Errorf("failed to truncate table: %w", err)
		}
	}

	return sink, nil
}

func (s *Sink) Write(ctx context.Context, chunk connectors.Chunk) error {
	var records []map[string]interface{}
	if err := json.Unmarshal(chunk.Data, &records); err != nil {
		return fmt.Errorf("failed to unmarshal chunk data: %w", err)
	}

	s.recordBatch = append(s.recordBatch, records...)

	if len(s.recordBatch) >= s.batchSize {
		return s.flushBatch(ctx)
	}

	return nil
}

func (s *Sink) flushBatch(ctx context.Context) error {
	if len(s.recordBatch) == 0 {
		return nil
	}

	// Auto-create table if needed
	if s.createTable && len(s.schema) == 0 {
		if err := s.inferAndCreateTable(ctx, s.recordBatch[0]); err != nil {
			return fmt.Errorf("failed to create table: %w", err)
		}
	}

	switch s.mode {
	case "insert":
		return s.insertBatch(ctx)
	case "upsert":
		return s.upsertBatch(ctx)
	case "replace":
		return s.replaceBatch(ctx)
	default:
		return fmt.Errorf("unsupported mode: %s", s.mode)
	}
}

func (s *Sink) insertBatch(ctx context.Context) error {
	if len(s.recordBatch) == 0 {
		return nil
	}

	columns := s.getColumns(s.recordBatch[0])
	placeholders := s.buildPlaceholders(len(columns), len(s.recordBatch))

	query := fmt.Sprintf("INSERT INTO %s (%s) VALUES %s",
		s.table, strings.Join(columns, ", "), placeholders)

	values := s.flattenValues(s.recordBatch, columns)

	_, err := s.db.ExecContext(ctx, query, values...)
	if err != nil {
		return fmt.Errorf("batch insert failed: %w", err)
	}

	s.recordBatch = nil
	return nil
}

func (s *Sink) upsertBatch(ctx context.Context) error {
	if len(s.recordBatch) == 0 {
		return nil
	}

	if len(s.conflictColumns) == 0 {
		return fmt.Errorf("upsert mode requires conflict_columns")
	}

	columns := s.getColumns(s.recordBatch[0])
	placeholders := s.buildPlaceholders(len(columns), len(s.recordBatch))

	updateClauses := make([]string, 0, len(columns))
	for _, col := range columns {
		updateClauses = append(updateClauses, fmt.Sprintf("%s = EXCLUDED.%s", col, col))
	}

	query := fmt.Sprintf(`INSERT INTO %s (%s) VALUES %s 
		ON CONFLICT (%s) DO UPDATE SET %s`,
		s.table,
		strings.Join(columns, ", "),
		placeholders,
		strings.Join(s.conflictColumns, ", "),
		strings.Join(updateClauses, ", "))

	values := s.flattenValues(s.recordBatch, columns)

	_, err := s.db.ExecContext(ctx, query, values...)
	if err != nil {
		return fmt.Errorf("batch upsert failed: %w", err)
	}

	s.recordBatch = nil
	return nil
}

func (s *Sink) replaceBatch(ctx context.Context) error {
	// For replace mode, we delete and then insert
	if err := s.truncateTable(ctx); err != nil {
		return err
	}
	return s.insertBatch(ctx)
}

func (s *Sink) getColumns(record map[string]interface{}) []string {
	columns := make([]string, 0, len(record))
	for col := range record {
		columns = append(columns, col)
	}
	return columns
}

func (s *Sink) buildPlaceholders(colCount, rowCount int) string {
	var placeholders []string
	placeholder := 1

	for i := 0; i < rowCount; i++ {
		var rowPlaceholders []string
		for j := 0; j < colCount; j++ {
			rowPlaceholders = append(rowPlaceholders, fmt.Sprintf("$%d", placeholder))
			placeholder++
		}
		placeholders = append(placeholders, "("+strings.Join(rowPlaceholders, ", ")+")")
	}

	return strings.Join(placeholders, ", ")
}

func (s *Sink) flattenValues(records []map[string]interface{}, columns []string) []interface{} {
	values := make([]interface{}, 0, len(records)*len(columns))

	for _, record := range records {
		for _, col := range columns {
			values = append(values, record[col])
		}
	}

	return values
}

func (s *Sink) inferAndCreateTable(ctx context.Context, sample map[string]interface{}) error {
	var columns []string

	for col, value := range sample {
		pgType := s.inferPostgresType(value)
		s.schema[col] = pgType
		columns = append(columns, fmt.Sprintf("%s %s", col, pgType))
	}

	query := fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s (%s)", s.table, strings.Join(columns, ", "))

	_, err := s.db.ExecContext(ctx, query)
	return err
}

func (s *Sink) inferPostgresType(value interface{}) string {
	if value == nil {
		return "TEXT"
	}

	switch value.(type) {
	case bool:
		return "BOOLEAN"
	case int, int8, int16, int32, int64:
		return "BIGINT"
	case float32, float64:
		return "DOUBLE PRECISION"
	case string:
		return "TEXT"
	default:
		return "JSONB"
	}
}

func (s *Sink) truncateTable(ctx context.Context) error {
	query := fmt.Sprintf("TRUNCATE TABLE %s", s.table)
	_, err := s.db.ExecContext(ctx, query)
	return err
}

func (s *Sink) Info(ctx context.Context) (*connectors.SinkInfo, error) {
	return &connectors.SinkInfo{
		SupportsResume:   false,
		SupportsChecksum: false,
		Metadata: map[string]string{
			"type":       "postgres",
			"table":      s.table,
			"mode":       s.mode,
			"batch_size": fmt.Sprintf("%d", s.batchSize),
		},
	}, nil
}

func (s *Sink) Close() error {
	if len(s.recordBatch) > 0 {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := s.flushBatch(ctx); err != nil {
			return err
		}
	}

	if s.db != nil {
		return s.db.Close()
	}
	return nil
}
