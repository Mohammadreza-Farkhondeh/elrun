package resume

import (
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"time"
)

type State struct {
	JobID           string               `json:"job_id"`
	SourceURI       string               `json:"source_uri"`
	SinkURI         string               `json:"sink_uri"`
	StartTime       time.Time            `json:"start_time"`
	UpdateTime      time.Time            `json:"update_time"`
	TotalSize       int64                `json:"total_size,omitempty"`
	CompletedChunks map[string]ChunkInfo `json:"completed_chunks"`
	Status          string               `json:"status"` // running, paused, completed, failed
}

type ChunkInfo struct {
	Offset   int64  `json:"offset"`
	Size     int64  `json:"size"`
	Checksum string `json:"checksum"`
}

type Manager struct {
	path  string
	state *State
	mutex sync.RWMutex
}

func NewManager(path string, sourceURI, sinkURI string) (*Manager, error) {
	m := &Manager{
		path: path,
		state: &State{
			JobID:           generateJobID(sourceURI, sinkURI),
			SourceURI:       sourceURI,
			SinkURI:         sinkURI,
			StartTime:       time.Now(),
			UpdateTime:      time.Now(),
			CompletedChunks: make(map[string]ChunkInfo),
			Status:          "running",
		},
	}

	if err := m.Load(); err != nil {
		if !os.IsNotExist(err) {
			return nil, fmt.Errorf("failed to load resume state: %w", err)
		}
	}

	return m, nil
}

func (m *Manager) Load() error {
	m.mutex.Lock()
	defer m.mutex.Unlock()

	data, err := os.ReadFile(m.path)
	if err != nil {
		return err
	}

	var state State
	if err := json.Unmarshal(data, &state); err != nil {
		return fmt.Errorf("failed to parse resume state: %w", err)
	}

	expectedJobID := generateJobID(m.state.SourceURI, m.state.SinkURI)
	if state.JobID != expectedJobID {
		return fmt.Errorf("resume state job ID mismatch: expected %s, got %s",
			expectedJobID, state.JobID)
	}

	m.state = &state
	return nil
}

func (m *Manager) Save() error {
	m.mutex.Lock()
	defer m.mutex.Unlock()

	m.state.UpdateTime = time.Now()

	data, err := json.MarshalIndent(m.state, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal resume state: %w", err)
	}

	tmpPath := m.path + ".tmp"
	if err := os.WriteFile(tmpPath, data, 0644); err != nil {
		return fmt.Errorf("failed to write resume state: %w", err)
	}

	if err := os.Rename(tmpPath, m.path); err != nil {
		return fmt.Errorf("failed to rename resume state: %w", err)
	}

	return nil
}

func (m *Manager) MarkChunkComplete(offset int64, size int64, checksum string) error {
	m.mutex.Lock()
	defer m.mutex.Unlock()

	key := fmt.Sprintf("%d", offset)
	m.state.CompletedChunks[key] = ChunkInfo{
		Offset:   offset,
		Size:     size,
		Checksum: checksum,
	}

	return m.Save()
}

func (m *Manager) IsChunkComplete(offset int64) bool {
	m.mutex.RLock()
	defer m.mutex.RUnlock()

	key := fmt.Sprintf("%d", offset)
	_, exists := m.state.CompletedChunks[key]
	return exists
}

func (m *Manager) GetCompletedBytes() int64 {
	m.mutex.RLock()
	defer m.mutex.RUnlock()

	var total int64
	for _, chunk := range m.state.CompletedChunks {
		total += chunk.Size
	}
	return total
}

func (m *Manager) SetStatus(status string) error {
	m.mutex.Lock()
	m.state.Status = status
	m.mutex.Unlock()

	return m.Save()
}

func (m *Manager) SetTotalSize(size int64) {
	m.mutex.Lock()
	m.state.TotalSize = size
	m.mutex.Unlock()
}

func generateJobID(sourceURI, sinkURI string) string {
	return fmt.Sprintf("%x", sourceURI+"|"+sinkURI)[:8]
}
