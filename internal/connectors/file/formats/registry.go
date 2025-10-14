package formats

import (
	"fmt"
	"path/filepath"
	"strings"
	"sync"
)

var (
	defaultRegistry = NewRegistry()
	once            sync.Once
)

type Registry struct {
	factories map[string]Factory
	mutex     sync.RWMutex
}

func NewRegistry() *Registry {
	return &Registry{
		factories: make(map[string]Factory),
	}
}

func (r *Registry) Register(factory Factory) error {
	if factory == nil {
		return fmt.Errorf("factory cannot be nil")
	}

	r.mutex.Lock()
	defer r.mutex.Unlock()

	formatType := factory.Type()
	if _, exists := r.factories[formatType]; exists {
		return fmt.Errorf("format %s already registered", formatType)
	}

	r.factories[formatType] = factory
	return nil
}

func (r *Registry) GetFactory(formatType string) (Factory, error) {
	r.mutex.RLock()
	defer r.mutex.RUnlock()

	factory, exists := r.factories[formatType]
	if !exists {
		return nil, fmt.Errorf("unknown format: %s", formatType)
	}

	return factory, nil
}

func GetRegistry() *Registry {
	once.Do(func() {
		defaultRegistry.Register(&CSVFactory{})
		defaultRegistry.Register(&JSONFactory{})
	})
	return defaultRegistry
}

func DetectFormat(filename string) string {
	ext := strings.ToLower(strings.TrimPrefix(filepath.Ext(filename), "."))
	switch ext {
	case "csv":
		return "csv"
	case "json", "jsonl", "ndjson":
		return "json"
	case "xml":
		return "xml"
	case "parquet":
		return "parquet"
	default:
		return "raw"
	}
}
