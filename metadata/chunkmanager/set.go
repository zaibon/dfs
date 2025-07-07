package chunkmanager

// serverSet is a non-thread-safe set of ServerID values.
// The parent Manager is responsible for locking.
type serverSet struct {
	members map[ServerID]struct{}
}

func newServerSet() *serverSet {
	return &serverSet{
		members: make(map[ServerID]struct{}),
	}
}

// Add adds a serverID to the set.
func (s *serverSet) Add(serverID ServerID) {
	s.members[serverID] = struct{}{}
}

// Remove removes a serverID from the set.
func (s *serverSet) Remove(serverID ServerID) {
	delete(s.members, serverID)
}

// Contains checks if a serverID is present in the set.
func (s *serverSet) Contains(serverID ServerID) bool {
	_, ok := s.members[serverID]
	return ok
}

// Members returns a slice of all serverIDs in the set.
func (s *serverSet) Members() []ServerID {
	m := make([]ServerID, 0, len(s.members))
	for id := range s.members {
		m = append(m, id)
	}
	return m
}

// Size returns the number of members in the set.
func (s *serverSet) Size() int {
	return len(s.members)
}

func (s *serverSet) IsEmpty() bool {
	return len(s.members) == 0
}
