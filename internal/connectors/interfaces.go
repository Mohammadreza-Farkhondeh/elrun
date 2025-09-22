package connectors

import (
	"context"
	"github.com/Mohammadreza-Farkhondeh/elrun/internal/config"
)

type Chunk struct {
	ID       string
	Data     []byte
	Offset   int64
	Size     int64
	Checksum string
	Metadata map[string]string
}

type SourceInfo struct {
	Size     int64
	Checksum string
	Metadata map[string]string
}

type SinkInfo struct {
	SupportsResume   bool
	SupportsChecksum bool
	Metadata         map[string]string
}

type Source interface {
	Read(ctx context.Context, chunkSize int64) (<-chan Chunk, <-chan error)
	Size() int64
	Info(ctx context.Context) (*SourceInfo, error)
	Close() error
}

type Sink interface {
	Write(ctx context.Context, chunk Chunk) error
	Info(ctx context.Context) (*SinkInfo, error)
	Close() error
}

type Factory interface {
	Type() string
	CreateSource(cfg config.SourceConfig) (Source, error)
	CreateSink(cfg config.SinkConfig) (Sink, error)
	ValidateSource(cfg config.SourceConfig) error
	ValidateSink(cfg config.SinkConfig) error
	SourceSchema() map[string]interface{}
	SinkSchema() map[string]interface{}
}
