package store

import (
	//"fmt"

	"sync"
	"sync/atomic"

	"github.com/v9shal/scoop/internal/clock"
	"github.com/v9shal/scoop/internal/mvcc"
	//"sync/atomic"
	//	appclock "github.com/v9shal/scoop/internal/clock"
	//
	// "github.com/v9shal/scoop/internal/mvcc"
)

type Store struct {
	data        map[string]*KeyEntry
	mu          sync.RWMutex
	clock       clock.Clock
	maxVersions int
	nextID      atomic.Uint64
}

func NewStore() *Store {
	return &Store{
		data:        make(map[string]*KeyEntry),
		clock:       clock.RealClock{},
		maxVersions: 5,
	}
}

type KeyEntry struct {
	Versions []mvcc.Version
}

func (s *Store) Set(key string, val string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, exist := s.data[key]
	if !exist {
		entry = &KeyEntry{
			Versions: make([]mvcc.Version, 0, s.maxVersions),
		}
		s.data[key] = entry
	}

	id := s.nextID.Add(1)
	ts := s.clock.Now().UnixNano()
	if len(entry.Versions) > 0 {
		lastTs := entry.Versions[len(entry.Versions)-1].Timestamp
		if lastTs >= ts {
			ts = lastTs + 1
		}
	}
	ver := mvcc.Version{
		VersionID:   id,
		Timestamp:   ts,
		IsTombstone: false,
		Value:       val,
	}
	entry.Versions = mvcc.AddVersion(entry.Versions, ver, s.maxVersions)
	return true
}
func (s *Store) Get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	val, exist := s.data[key]
	if !exist || val == nil || len(val.Versions) == 0 {
		return "", false
	}
	if val.Versions[len(val.Versions)-1].IsTombstone {
		return "", false
	}
	//now := s.clock.Now().UnixNano()
	// if lastestVersion.Timestamp < now {
	// 	return "", false
	// }
	return val.Versions[len(val.Versions)-1].Value, true
}

func (s *Store) History(key string) ([]mvcc.Version, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	entry, exist := s.data[key]
	if !exist || entry == nil || len(entry.Versions) == 0 {
		return []mvcc.Version{}, false
	}
	copied := append([]mvcc.Version(nil), entry.Versions...)
	return copied, true
}

func (s *Store) Del(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, exist := s.data[key]
	if !exist || entry == nil || len(entry.Versions) == 0 {
		return false
	}
	if entry.Versions[len(entry.Versions)-1].IsTombstone {
		return false
	}
	id := s.nextID.Add(1)
	ts := s.clock.Now().UnixNano()
	if len(entry.Versions) > 0 {
		lastTs := entry.Versions[len(entry.Versions)-1].Timestamp
		if lastTs >= ts {
			ts = lastTs + 1
		}
	}
	ver := mvcc.Version{
		VersionID:   id,
		Value:       "",
		IsTombstone: true,
		Timestamp:   ts,
	}
	entry.Versions = mvcc.AddVersion(entry.Versions, ver, s.maxVersions)
	return true
}
func (s *Store) Rollback(key string, targetVersionID uint64) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, exist := s.data[key]
	if !exist || entry == nil || len(entry.Versions) == 0 {
		return "", false
	}
	for _, ver := range entry.Versions {
		if ver.VersionID == targetVersionID {
			if ver.IsTombstone {
				return "", false
			}
			id := s.nextID.Add(1)
			ts := s.clock.Now().UnixNano()
			if len(entry.Versions) > 0 {
				lastTs := entry.Versions[len(entry.Versions)-1].Timestamp
				if lastTs >= ts {
					ts = lastTs + 1
				}
			}
			newver := mvcc.Version{
				VersionID:   id,
				Value:       ver.Value,
				IsTombstone: false,
				Timestamp:   ts,
			}
			entry.Versions = mvcc.AddVersion(entry.Versions, newver, s.maxVersions)
			return entry.Versions[len(entry.Versions)-1].Value, true
		}
	}
	return "", false
}
