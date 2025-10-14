package formats

import (
	"context"
	"io"
)

type Record map[string]interface{}

type Reader interface {
	Read(ctx context.Context, reader io.Reader) (<-chan Record, <-chan error)
	Close() error
}

type Writer interface {
	Write(ctx context.Context, writer io.Writer, records <-chan Record) error
	Close() error
}

type Factory interface {
	Type() string
	NewReader(config map[string]interface{}) (Reader, error)
	NewWriter(config map[string]interface{}) (Writer, error)
	ValidateConfig(config map[string]interface{}) error
}
