package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"github.com/Mohammadreza-Farkhondeh/elrun/internal/connectors"
	_ "github.com/lib/pq"
)

type Source struct {
	dsn       string
	db        *sql.DB
	query     string
	batchSize int
	timeout   time.Duration
}

func NewSource(dsn string, args map[string]interface{}) (*Source, error) {
	source := &Source{
		dsn:       dsn,
		batchSize: 1000,
		timeout:   5 * time.Minute,
	}

	if args != nil {
		if query, ok := args["query"].(string); ok {
			source.query = query
		} else if table, ok := args["table"].(string); ok {
			source.query = fmt.Sprintf("SELECT * FROM %s", table)
		} else {
			return nil, fmt.Errorf("either 'query' or 'table' must be specified")
		}

		if batchSize, ok := args["batch_size"]; ok {
			if bs, ok := batchSize.(int); ok {
				source.batchSize = bs
			} else if bs, ok := batchSize.(float64); ok {
				source.batchSize = int(bs)
			}
		}

		if timeout, ok := args["timeout"]; ok {
			if t, ok := timeout.(int); ok {
				source.timeout = time.Duration(t) * time.Second
			} else if t, ok := timeout.(float64); ok {
				source.timeout = time.Duration(t) * time.Second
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

	source.db = db
	return source, nil
}

func (s *Source) Read(ctx context.Context, chunkSize int64) (<-chan connectors.Chunk, <-chan error) {
	chunkCh := make(chan connectors.Chunk, 10)
	errCh := make(chan error, 1)

	go func() {
		defer close(chunkCh)
		defer close(errCh)

		queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
		defer cancel()

		rows, err := s.db.QueryContext(queryCtx, s.query)
		if err != nil {
			errCh <- fmt.Errorf("query execution failed: %w", err)
			return
		}
		defer rows.Close()

		columns, err := rows.Columns()
		if err != nil {
			errCh <- fmt.Errorf("failed to get columns: %w", err)
			return
		}

		columnTypes, err := rows.ColumnTypes()
		if err != nil {
			errCh <- fmt.Errorf("failed to get column types: %w", err)
			return
		}

		var records []map[string]interface{}
		var currentSize int64
		chunkID := 0

		for rows.Next() {
			select {
			case <-ctx.Done():
				errCh <- ctx.Err()
				return
			default:
			}

			record, err := s.scanRow(rows, columns, columnTypes)
			if err != nil {
				errCh <- fmt.Errorf("failed to scan row: %w", err)
				return
			}

			records = append(records, record)
			currentSize += int64(len(fmt.Sprintf("%v", record)))

			if len(records) >= s.batchSize || currentSize >= chunkSize {
				chunk, err := s.createChunk(records, chunkID)
				if err != nil {
					errCh <- fmt.Errorf("failed to create chunk: %w", err)
					return
				}

				select {
				case chunkCh <- chunk:
					chunkID++
					records = nil
					currentSize = 0
				case <-ctx.Done():
					errCh <- ctx.Err()
					return
				}
			}
		}

		if err := rows.Err(); err != nil {
			errCh <- fmt.Errorf("row iteration error: %w", err)
			return
		}

		if len(records) > 0 {
			chunk, err := s.createChunk(records, chunkID)
			if err != nil {
				errCh <- fmt.Errorf("failed to create final chunk: %w", err)
				return
			}

			select {
			case chunkCh <- chunk:
			case <-ctx.Done():
				errCh <- ctx.Err()
				return
			}
		}
	}()

	return chunkCh, errCh
}

func (s *Source) scanRow(rows *sql.Rows, columns []string, columnTypes []*sql.ColumnType) (map[string]interface{}, error) {
	values := make([]interface{}, len(columns))
	valuePtrs := make([]interface{}, len(columns))

	for i := range values {
		valuePtrs[i] = &values[i]
	}

	if err := rows.Scan(valuePtrs...); err != nil {
		return nil, err
	}

	record := make(map[string]interface{})
	for i, column := range columns {
		value := values[i]

		if value == nil {
			record[column] = nil
			continue
		}

		switch columnTypes[i].DatabaseTypeName() {
		case "VARCHAR", "TEXT", "CHAR":
			if b, ok := value.([]byte); ok {
				record[column] = string(b)
			} else {
				record[column] = value
			}
		case "INT2", "INT4", "INT8":
			if str, ok := value.(string); ok {
				if i, err := strconv.ParseInt(str, 10, 64); err == nil {
					record[column] = i
				} else {
					record[column] = value
				}
			} else {
				record[column] = value
			}
		case "FLOAT4", "FLOAT8", "NUMERIC":
			if str, ok := value.(string); ok {
				if f, err := strconv.ParseFloat(str, 64); err == nil {
					record[column] = f
				} else {
					record[column] = value
				}
			} else {
				record[column] = value
			}
		case "BOOL":
			record[column] = value
		case "TIMESTAMP", "TIMESTAMPTZ", "DATE", "TIME":
			if t, ok := value.(time.Time); ok {
				record[column] = t.Format(time.RFC3339)
			} else {
				record[column] = value
			}
		default:
			record[column] = value
		}
	}

	return record, nil
}

func (s *Source) createChunk(records []map[string]interface{}, chunkID int) (connectors.Chunk, error) {
	data, err := json.Marshal(records)
	if err != nil {
		return connectors.Chunk{}, err
	}

	return connectors.Chunk{
		ID:     fmt.Sprintf("postgres-chunk-%d", chunkID),
		Data:   data,
		Offset: int64(chunkID),
		Size:   int64(len(data)),
		Metadata: map[string]string{
			"source":       "postgres",
			"record_count": strconv.Itoa(len(records)),
		},
	}, nil
}

func (s *Source) Size() int64 {
	// PostgreSQL doesn't provide exact row count without expensive operations
	return -1
}

func (s *Source) Info(ctx context.Context) (*connectors.SourceInfo, error) {
	return &connectors.SourceInfo{
		Size: -1,
		Metadata: map[string]string{
			"type":       "postgres",
			"query":      s.query,
			"batch_size": strconv.Itoa(s.batchSize),
			"timeout":    s.timeout.String(),
		},
	}, nil
}

func (s *Source) Close() error {
	if s.db != nil {
		return s.db.Close()
	}
	return nil
}
