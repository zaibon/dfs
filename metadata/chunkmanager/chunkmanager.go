package chunkmanager

import (
	"errors"
	"sync"

	"github.com/zaibon/dfs/metadata/types"
)

type ServerID string

type Manager struct {
	locations map[types.ChunkID]*serverSet // chunkID -> set of dataServerIDs
	lock      sync.RWMutex
}

// NewManager initializes a new chunk manager
func NewManager() *Manager {
	return &Manager{
		locations: make(map[types.ChunkID]*serverSet),
	}
}

// GetLocations returns a slice of DataServerIDs for a chunkID
func (m *Manager) GetLocations(chunkID types.ChunkID) ([]ServerID, error) {
	m.lock.RLock()
	defer m.lock.RUnlock()

	serverSet, ok := m.locations[chunkID]
	if !ok {
		return nil, errors.New("chunkID not found")
	}

	ids := serverSet.Members()[:]

	return ids, nil
}

// RegisterChunks registers a set of chunkIDs as being present on a data server
func (m *Manager) RegisterChunks(serverID ServerID, chunkIDs []types.ChunkID) {
	m.lock.Lock()
	defer m.lock.Unlock()

	for _, chunkID := range chunkIDs {
		if m.locations[chunkID] == nil {
			m.locations[chunkID] = newServerSet()
		}
		m.locations[chunkID].Add(serverID)
	}
}

// UnregisterChunks removes a set of chunkIDs from a data server
func (m *Manager) UnregisterChunks(chunkIDs []types.ChunkID) {
	m.lock.Lock()
	defer m.lock.Unlock()

	for _, chunkID := range chunkIDs {
		delete(m.locations, chunkID)
	}
}
