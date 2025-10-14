package formats

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"
)

type JSONFactory struct{}

func (f *JSONFactory) Type() string {
	return "json"
}

func (f *JSONFactory) NewReader(config map[string]interface{}) (Reader, error) {
	reader := &JSONReader{
		isArray: false,
	}

	if isArray, ok := config["is_array"].(bool); ok {
		reader.isArray = isArray
	}

	return reader, nil
}

func (f *JSONFactory) NewWriter(config map[string]interface{}) (Writer, error) {
	writer := &JSONWriter{
		asArray: false,
	}

	if asArray, ok := config["as_array"].(bool); ok {
		writer.asArray = asArray
	}

	return writer, nil
}

func (f *JSONFactory) ValidateConfig(config map[string]interface{}) error {
	return nil
}

type JSONReader struct {
	isArray bool
}

func (r *JSONReader) Read(ctx context.Context, reader io.Reader) (<-chan Record, <-chan error) {
	recordCh := make(chan Record, 100)
	errCh := make(chan error, 1)

	go func() {
		defer close(recordCh)
		defer close(errCh)

		if r.isArray {
			r.readJSONArray(ctx, reader, recordCh, errCh)
		} else {
			r.readJSONLines(ctx, reader, recordCh, errCh)
		}
	}()

	return recordCh, errCh
}

func (r *JSONReader) readJSONArray(ctx context.Context, reader io.Reader, recordCh chan<- Record, errCh chan<- error) {
	decoder := json.NewDecoder(reader)

	token, err := decoder.Token()
	if err != nil {
		errCh <- fmt.Errorf("expected JSON array: %w", err)
		return
	}

	if delim, ok := token.(json.Delim); !ok || delim != '[' {
		errCh <- fmt.Errorf("expected JSON array, got %v", token)
		return
	}

	for decoder.More() {
		select {
		case <-ctx.Done():
			errCh <- ctx.Err()
			return
		default:
		}

		var record Record
		if err := decoder.Decode(&record); err != nil {
			errCh <- fmt.Errorf("failed to decode JSON record: %w", err)
			return
		}

		select {
		case recordCh <- record:
		case <-ctx.Done():
			errCh <- ctx.Err()
			return
		}
	}
}

func (r *JSONReader) readJSONLines(ctx context.Context, reader io.Reader, recordCh chan<- Record, errCh chan<- error) {
	scanner := bufio.NewScanner(reader)
	lineNum := 0

	for scanner.Scan() {
		select {
		case <-ctx.Done():
			errCh <- ctx.Err()
			return
		default:
		}

		lineNum++
		line := scanner.Text()

		if len(strings.TrimSpace(line)) == 0 {
			continue
		}

		var record Record
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			errCh <- fmt.Errorf("failed to parse JSON at line %d: %w", lineNum, err)
			return
		}

		select {
		case recordCh <- record:
		case <-ctx.Done():
			errCh <- ctx.Err()
			return
		}
	}

	if err := scanner.Err(); err != nil {
		errCh <- fmt.Errorf("scanner error: %w", err)
	}
}

func (r *JSONReader) Close() error {
	return nil
}

type JSONWriter struct {
	asArray     bool
	firstRecord bool
	writer      io.Writer
}

func (w *JSONWriter) Write(ctx context.Context, writer io.Writer, records <-chan Record) error {
	w.writer = writer
	w.firstRecord = true

	if w.asArray {
		if _, err := writer.Write([]byte("[\n")); err != nil {
			return err
		}
		defer writer.Write([]byte("\n]"))
	}

	for {
		select {
		case record, ok := <-records:
			if !ok {
				return nil
			}

			if w.asArray && !w.firstRecord {
				if _, err := writer.Write([]byte(",\n")); err != nil {
					return err
				}
			}

			data, err := json.Marshal(record)
			if err != nil {
				return fmt.Errorf("failed to marshal JSON record: %w", err)
			}

			if w.asArray {
				if _, err := writer.Write([]byte("  ")); err != nil {
					return err
				}
			}

			if _, err := writer.Write(data); err != nil {
				return err
			}

			if !w.asArray {
				if _, err := writer.Write([]byte("\n")); err != nil {
					return err
				}
			}

			w.firstRecord = false

		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (w *JSONWriter) Close() error {
	return nil
}
