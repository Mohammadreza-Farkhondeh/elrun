package formats

import (
	"context"
	"encoding/csv"
	"fmt"
	"io"
	"strconv"
	"strings"
)

type CSVFactory struct{}

func (f *CSVFactory) Type() string {
	return "csv"
}

func (f *CSVFactory) NewReader(config map[string]interface{}) (Reader, error) {
	reader := &CSVReader{
		delimiter: ',',
		hasHeader: true,
	}

	if delim, ok := config["delimiter"].(string); ok && len(delim) > 0 {
		reader.delimiter = rune(delim[0])
	}

	if header, ok := config["has_header"].(bool); ok {
		reader.hasHeader = header
	}

	return reader, nil
}

func (f *CSVFactory) NewWriter(config map[string]interface{}) (Writer, error) {
	writer := &CSVWriter{
		delimiter:   ',',
		writeHeader: true,
	}

	if delim, ok := config["delimiter"].(string); ok && len(delim) > 0 {
		writer.delimiter = rune(delim[0])
	}

	if header, ok := config["write_header"].(bool); ok {
		writer.writeHeader = header
	}

	return writer, nil
}

func (f *CSVFactory) ValidateConfig(config map[string]interface{}) error {
	return nil
}

type CSVReader struct {
	delimiter rune
	hasHeader bool
	headers   []string
}

func (r *CSVReader) Read(ctx context.Context, reader io.Reader) (<-chan Record, <-chan error) {
	recordCh := make(chan Record, 100)
	errCh := make(chan error, 1)

	go func() {
		defer close(recordCh)
		defer close(errCh)

		csvReader := csv.NewReader(reader)
		csvReader.Comma = r.delimiter

		var headers []string
		lineNum := 0

		for {
			select {
			case <-ctx.Done():
				errCh <- ctx.Err()
				return
			default:
			}

			record, err := csvReader.Read()
			if err == io.EOF {
				return
			}
			if err != nil {
				errCh <- fmt.Errorf("CSV read error at line %d: %w", lineNum+1, err)
				return
			}

			lineNum++

			if lineNum == 1 && r.hasHeader {
				headers = make([]string, len(record))
				copy(headers, record)
				continue
			}

			if headers == nil {
				headers = make([]string, len(record))
				for i := range headers {
					headers[i] = fmt.Sprintf("col_%d", i+1)
				}
			}

			recordMap := make(Record)
			for i, value := range record {
				if i < len(headers) {
					recordMap[headers[i]] = r.parseValue(value)
				}
			}

			select {
			case recordCh <- recordMap:
			case <-ctx.Done():
				errCh <- ctx.Err()
				return
			}
		}
	}()

	return recordCh, errCh
}

func (r *CSVReader) parseValue(value string) interface{} {
	value = strings.TrimSpace(value)

	if intVal, err := strconv.ParseInt(value, 10, 64); err == nil {
		return intVal
	}

	if floatVal, err := strconv.ParseFloat(value, 64); err == nil {
		return floatVal
	}

	if boolVal, err := strconv.ParseBool(value); err == nil {
		return boolVal
	}

	return value
}

func (r *CSVReader) Close() error {
	return nil
}

type CSVWriter struct {
	delimiter   rune
	writeHeader bool
	headers     []string
	writer      *csv.Writer
}

func (w *CSVWriter) Write(ctx context.Context, writer io.Writer, records <-chan Record) error {
	w.writer = csv.NewWriter(writer)
	w.writer.Comma = w.delimiter
	defer w.writer.Flush()

	headerWritten := false

	for {
		select {
		case record, ok := <-records:
			if !ok {
				return nil
			}

			if !headerWritten {
				if w.writeHeader {
					w.headers = w.extractHeaders(record)
					if err := w.writer.Write(w.headers); err != nil {
						return fmt.Errorf("failed to write CSV header: %w", err)
					}
				} else {
					w.headers = w.extractHeaders(record)
				}
				headerWritten = true
			}

			row := make([]string, len(w.headers))
			for i, header := range w.headers {
				if value, exists := record[header]; exists {
					row[i] = fmt.Sprintf("%v", value)
				}
			}

			if err := w.writer.Write(row); err != nil {
				return fmt.Errorf("failed to write CSV row: %w", err)
			}

		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (w *CSVWriter) extractHeaders(record Record) []string {
	headers := make([]string, 0, len(record))
	for key := range record {
		headers = append(headers, key)
	}
	return headers
}

func (w *CSVWriter) Close() error {
	if w.writer != nil {
		w.writer.Flush()
	}
	return nil
}
