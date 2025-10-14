package file

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/Mohammadreza-Farkhondeh/elrun/internal/connectors"
	"github.com/Mohammadreza-Farkhondeh/elrun/internal/connectors/file/formats"
)

type Sink struct {
	path       string
	file       *os.File
	syncWrites bool
	format     string
	formatArgs map[string]interface{}
	mode       string
	writer     formats.Writer
	recordCh   chan formats.Record
	writerDone chan error
}

func NewSink(path string, args map[string]interface{}) (*Sink, error) {
	syncWrites := true
	createDirs := true

	if args != nil {
		if sync, ok := args["sync"]; ok {
			if syncBool, ok := sync.(bool); ok {
				syncWrites = syncBool
			}
		}
		if create, ok := args["create_dirs"]; ok {
			if createBool, ok := create.(bool); ok {
				createDirs = createBool
			}
		}
	}

	if createDirs {
		if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
			return nil, fmt.Errorf("failed to create directories: %w", err)
		}
	}

	file, err := os.Create(path)
	if err != nil {
		return nil, fmt.Errorf("failed to create file %s: %w", path, err)
	}

	sink := &Sink{
		path:       path,
		file:       file,
		syncWrites: syncWrites,
		mode:       "raw",
		formatArgs: make(map[string]interface{}),
	}

	if format, ok := args["format"].(string); ok {
		sink.format = format
		sink.mode = "structured"
	} else {
		detected := formats.DetectFormat(path)
		if detected != "raw" {
			sink.format = detected
			sink.mode = "structured"
		}
	}

	if formatArgs, ok := args["format_args"].(map[string]interface{}); ok {
		sink.formatArgs = formatArgs
	}

	if sink.mode == "structured" {
		if err := sink.initStructuredWriter(); err != nil {
			file.Close()
			return nil, fmt.Errorf("failed to initialize structured writer: %w", err)
		}
	}

	return sink, nil
}

func (s *Sink) initStructuredWriter() error {
	registry := formats.GetRegistry()
	factory, err := registry.GetFactory(s.format)
	if err != nil {
		return fmt.Errorf("unsupported format %s: %w", s.format, err)
	}

	writer, err := factory.NewWriter(s.formatArgs)
	if err != nil {
		return fmt.Errorf("failed to create format writer: %w", err)
	}

	s.writer = writer
	s.recordCh = make(chan formats.Record, 100)
	s.writerDone = make(chan error, 1)

	go func() {
		s.writerDone <- s.writer.Write(context.Background(), s.file, s.recordCh)
	}()

	return nil
}

func (s *Sink) Write(ctx context.Context, chunk connectors.Chunk) error {
	if s.mode == "structured" {
		return s.writeStructured(ctx, chunk)
	}
	return s.writeRaw(ctx, chunk)
}

func (s *Sink) writeRaw(ctx context.Context, chunk connectors.Chunk) error {
	if _, err := s.file.Seek(chunk.Offset, io.SeekStart); err != nil {
		return fmt.Errorf("seek to offset %d failed: %w", chunk.Offset, err)
	}

	written, err := s.file.Write(chunk.Data)
	if err != nil {
		return fmt.Errorf("write chunk %s failed: %w", chunk.ID, err)
	}

	if written != len(chunk.Data) {
		return fmt.Errorf("partial write: expected %d, wrote %d", len(chunk.Data), written)
	}

	if s.syncWrites {
		if err := s.file.Sync(); err != nil {
			return fmt.Errorf("sync after write failed: %w", err)
		}
	}

	return nil
}

func (s *Sink) writeStructured(ctx context.Context, chunk connectors.Chunk) error {
	records, err := s.deserializeRecords(chunk.Data)
	if err != nil {
		return fmt.Errorf("failed to deserialize records: %w", err)
	}

	for _, record := range records {
		select {
		case s.recordCh <- record:
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	return nil
}

func (s *Sink) deserializeRecords(data []byte) ([]formats.Record, error) {
	lines := strings.Split(string(data), "\n")
	var records []formats.Record

	for _, line := range lines {
		line = strings.TrimSpace(line)
		if len(line) == 0 {
			continue
		}

		var record formats.Record
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			return nil, fmt.Errorf("failed to unmarshal record: %w", err)
		}
		records = append(records, record)
	}

	return records, nil
}

func (s *Sink) Info(ctx context.Context) (*connectors.SinkInfo, error) {
	metadata := map[string]string{
		"file_path":   s.path,
		"sync_writes": strconv.FormatBool(s.syncWrites),
		"mode":        s.mode,
	}

	if s.mode == "structured" {
		metadata["format"] = s.format
	}

	return &connectors.SinkInfo{
		SupportsResume:   s.mode == "raw",
		SupportsChecksum: true,
		Metadata:         metadata,
	}, nil
}

func (s *Sink) Close() error {
	if s.mode == "structured" && s.recordCh != nil {
		close(s.recordCh)

		if err := <-s.writerDone; err != nil {
			return fmt.Errorf("writer error: %w", err)
		}

		if s.writer != nil {
			if err := s.writer.Close(); err != nil {
				return fmt.Errorf("failed to close format writer: %w", err)
			}
		}
	}

	if s.file != nil {
		if err := s.file.Sync(); err != nil {
			return err
		}
		return s.file.Close()
	}
	return nil
}
