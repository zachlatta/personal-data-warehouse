package mcpproxy

import (
	"bytes"
	"context"
	"encoding/json"
	"sync"
	"time"
)

// memoryStore keeps connections in this process, unsealed. Production uses
// PostgresStore; this one is for tests, here and in the packages that serve a
// Service's tools.
type memoryStore struct {
	mu   sync.Mutex
	data map[string][]byte
}

// NewMemoryStore is an empty in-process Store for tests.
func NewMemoryStore() Store { return newMemoryStore() }

func newMemoryStore() *memoryStore { return &memoryStore{data: map[string][]byte{}} }
func (s *memoryStore) List(context.Context) ([]record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := []record{}
	for _, raw := range s.data {
		var c record
		_ = json.Unmarshal(raw, &c)
		if !c.Deleted {
			out = append(out, c)
		}
	}
	return out, nil
}
func (s *memoryStore) Update(ctx context.Context, id string, fn func(*record) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	c := record{Name: id}
	if raw := s.data[id]; raw != nil {
		_ = json.Unmarshal(raw, &c)
	}
	before, _ := json.Marshal(c)
	beforeConfig, _ := json.Marshal(c.configuration())
	if err := fn(&c); err != nil {
		return err
	}
	after, _ := json.Marshal(c)
	if bytes.Equal(before, after) && s.data[id] != nil {
		return nil
	}
	afterConfig, _ := json.Marshal(c.configuration())
	if s.data[id] == nil || !bytes.Equal(beforeConfig, afterConfig) {
		c.Version++
	}
	c.UpdatedAt = time.Now()
	raw, err := json.Marshal(c)
	if err == nil {
		s.data[id] = raw
	}
	return err
}
