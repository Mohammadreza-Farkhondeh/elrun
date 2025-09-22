package file

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"os"

	"github.com/Mohammadreza-Farkhondeh/elrun/internal/connectors"
	"github.com/Mohammadreza-Farkhondeh/elrun/internal/connectors/file/formats"
)

type Source struct {
	path       string
	file       *os.File
	size       int64
	format     string
	formatArgs map[string]interface{}
	mode       string
}

func NewSource(path string, args map[string]interface{}) (*Source, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("failed to open file %s: %w", path, err)
	}

	stat, err := file.Stat()
	if err != nil {
		file.Close()
		return nil, fmt.Errorf("failed to stat file %s: %w", path, err)
	}

	source := &Source{
		path:       path,
		file:       file,
		size:       stat.Size(),
		mode:       "raw",
		formatArgs: make(map[string]interface{}),
	}

	if format, ok := args["format"].(string); ok {
		source.format = format
		source.mode = "structured"
	} else {
		detected := formats.DetectFormat(path)
		if detected != "raw" {
			source.format = detected
			source.mode = "structured"
		}
	}

	if formatArgs, ok := args["format_args"].(map[string]interface{}); ok {
		source.formatArgs = formatArgs
	}

	return source, nil
}

func (s *Source) Read(ctx context.Context, chunkSize int64) (<-chan connectors.Chunk, <-chan error) {
	if s.mode == "structured" {
		return s.readStructured(ctx, chunkSize)
	}
	return s.readRaw(ctx, chunkSize)
}

func (s *Source) readRaw(ctx context.Context, chunkSize int64) (<-chan connectors.Chunk, <-chan error) {
	chunkCh := make(chan connectors.Chunk)
	errCh := make(chan error, 1)

	go func() {
		defer close(chunkCh)
		defer close(errCh)

		var offset int64
		chunkID := 0

		for {
			select {
			case <-ctx.Done():
				errCh <- ctx.Err()
				return
			default:
			}

			buffer := make([]byte, chunkSize)
			n, err := s.file.Read(buffer)
			if err != nil {
				if err == io.EOF {
					return
				}
				errCh <- fmt.Errorf("read error at offset %d: %w", offset, err)
				return
			}

			if n == 0 {
				return
			}

			data := make([]byte, n)
			copy(data, buffer[:n])

			hash := sha256.Sum256(data)
			checksum := fmt.Sprintf("sha256:%x", hash)

			chunk := connectors.Chunk{
				ID:       fmt.Sprintf("chunk-%d", chunkID),
				Data:     data,
				Offset:   offset,
				Size:     int64(n),
				Checksum: checksum,
			}

			select {
			case chunkCh <- chunk:
				offset += int64(n)
				chunkID++
			case <-ctx.Done():
				errCh <- ctx.Err()
				return
			}
		}
	}()

	return chunkCh, errCh
}

func (s *Source) readStructured(ctx context.Context, chunkSize int64) (<-chan connectors.Chunk, <-chan error) {
	chunkCh := make(chan connectors.Chunk, 10)
	errCh := make(chan error, 1)

	go func() {
		defer close(chunkCh)
		defer close(errCh)

		if _, err := s.file.Seek(0, io.SeekStart); err != nil {
			errCh <- fmt.Errorf("failed to reset file position: %w", err)
			return
		}

		registry := formats.GetRegistry()
		factory, err := registry.GetFactory(s.format)
		if err != nil {
			errCh <- fmt.Errorf("unsupported format %s: %w", s.format, err)
			return
		}

		reader, err := factory.NewReader(s.formatArgs)
		if err != nil {
			errCh <- fmt.Errorf("failed to create format reader: %w", err)
			return
		}
		defer reader.Close()

		recordCh, readerErrCh := reader.Read(ctx, s.file)

		var recordBatch []formats.Record
		var batchSize int64
		chunkID := 0

		flushBatch := func() error {
			if len(recordBatch) == 0 {
				return nil
			}

			data, err := s.serializeRecords(recordBatch)
			if err != nil {
				return fmt.Errorf("failed to serialize records: %w", err)
			}

			hash := sha256.Sum256(data)
			checksum := fmt.Sprintf("sha256:%x", hash)

			chunk := connectors.Chunk{
				ID:       fmt.Sprintf("structured-chunk-%d", chunkID),
				Data:     data,
				Offset:   int64(chunkID) * chunkSize,
				Size:     int64(len(data)),
				Checksum: checksum,
				Metadata: map[string]string{
					"format":       s.format,
					"record_count": fmt.Sprintf("%d", len(recordBatch)),
				},
			}

			select {
			case chunkCh <- chunk:
				chunkID++
				recordBatch = nil
				batchSize = 0
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}

		for {
			select {
			case record, ok := <-recordCh:
				if !ok {
					if err := flushBatch(); err != nil {
						errCh <- err
					}
					return
				}

				recordBatch = append(recordBatch, record)
				batchSize += int64(len(fmt.Sprintf("%v", record)))

				if batchSize >= chunkSize {
					if err := flushBatch(); err != nil {
						errCh <- err
						return
					}
				}

			case err := <-readerErrCh:
				if err != nil {
					errCh <- err
					return
				}

			case <-ctx.Done():
				errCh <- ctx.Err()
				return
			}
		}
	}()

	return chunkCh, errCh
}

func (s *Source) serializeRecords(records []formats.Record) ([]byte, error) {
	// For now, serialize as JSON lines
	// This could be made configurable based on target format
	var result []byte
	for _, record := range records {
		data, err := json.Marshal(record)
		if err != nil {
			return nil, err
		}
		result = append(result, data...)
		result = append(result, '\n')
	}
	return result, nil
}

func (s *Source) Size() int64 {
	return s.size
}

func (s *Source) Info(ctx context.Context) (*connectors.SourceInfo, error) {
	stat, err := s.file.Stat()
	if err != nil {
		return nil, err
	}

	metadata := map[string]string{
		"file_path": s.path,
		"file_name": stat.Name(),
		"mod_time":  stat.ModTime().Format("2006-01-02T15:04:05Z07:00"),
		"file_mode": stat.Mode().String(),
		"mode":      s.mode,
	}

	if s.mode == "structured" {
		metadata["format"] = s.format
	}

	return &connectors.SourceInfo{
		Size:     s.size,
		Metadata: metadata,
	}, nil
}

func (s *Source) Close() error {
	if s.file != nil {
		return s.file.Close()
	}
	return nil
}
