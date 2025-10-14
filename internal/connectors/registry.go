package connectors

import (
	"fmt"
	"sync"

	"github.com/Mohammadreza-Farkhondeh/elrun/internal/config"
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

	connectorType := factory.Type()
	if connectorType == "" {
		return fmt.Errorf("factory type cannot be empty")
	}

	r.mutex.Lock()
	defer r.mutex.Unlock()

	if _, exists := r.factories[connectorType]; exists {
		return fmt.Errorf("connector type %s already registered", connectorType)
	}

	r.factories[connectorType] = factory
	return nil
}

func (r *Registry) MustRegister(factory Factory) {
	if err := r.Register(factory); err != nil {
		panic(fmt.Sprintf("failed to register factory: %v", err))
	}
}

func (r *Registry) GetFactory(connectorType string) (Factory, error) {
	r.mutex.RLock()
	defer r.mutex.RUnlock()

	factory, exists := r.factories[connectorType]
	if !exists {
		return nil, fmt.Errorf("unknown connector type: %s", connectorType)
	}
	return factory, nil
}

func (r *Registry) ListTypes() []string {
	r.mutex.RLock()
	defer r.mutex.RUnlock()

	types := make([]string, 0, len(r.factories))
	for t := range r.factories {
		types = append(types, t)
	}
	return types
}

func (r *Registry) NewSource(cfg config.SourceConfig) (Source, error) {
	factory, err := r.GetFactory(cfg.Type)
	if err != nil {
		return nil, err
	}

	if err := factory.ValidateSource(cfg); err != nil {
		return nil, fmt.Errorf("invalid source config: %w", err)
	}

	return factory.CreateSource(cfg)
}

func (r *Registry) NewSink(cfg config.SinkConfig) (Sink, error) {
	factory, err := r.GetFactory(cfg.Type)
	if err != nil {
		return nil, err
	}

	if err := factory.ValidateSink(cfg); err != nil {
		return nil, fmt.Errorf("invalid sink config: %w", err)
	}

	return factory.CreateSink(cfg)
}

var (
	defaultRegistry = NewRegistry()
	once            sync.Once
)

func GetRegistry() *Registry {
	once.Do(func() {
		if defaultRegistry == nil {
			defaultRegistry = NewRegistry()
		}
	})
	return defaultRegistry
}

func Register(factory Factory) error {
	return GetRegistry().Register(factory)
}

func MustRegister(factory Factory) {
	GetRegistry().MustRegister(factory)
}

func NewSource(cfg config.SourceConfig) (Source, error) {
	return GetRegistry().NewSource(cfg)
}

func NewSink(cfg config.SinkConfig) (Sink, error) {
	return GetRegistry().NewSink(cfg)
}

func ListTypes() []string {
	return GetRegistry().ListTypes()
}
