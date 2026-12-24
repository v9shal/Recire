package store

import (
	//"fmt"

	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/v9shal/scoop/internal/clock"
	"github.com/v9shal/scoop/internal/mvcc"
	//"sync/atomic"
	//	appclock "github.com/v9shal/scoop/internal/clock"
	//
	// "github.com/v9shal/scoop/internal/mvcc"
)

type Config struct {
	NumShards   int
	MaxVersions int
	Clock       clock.Clock
}
type shard struct {
	mu   sync.RWMutex
	data map[string]*KeyEntry
}
type Store struct {
	conf        Config
	shards      []shard
	mask        uint32
	maxVersions int
	nextID      atomic.Uint64
}

func NewStore(cfg Config) *Store {
	if cfg.NumShards == 0 {
		cfg.NumShards = 32
	}
	if cfg.MaxVersions == 0 {
		cfg.MaxVersions = 5
	}
	if cfg.Clock == nil {
		cfg.Clock = clock.RealClock{}
	}
	if cfg.NumShards < 0 || cfg.NumShards&(cfg.NumShards-1) != 0 || cfg.MaxVersions < 0 {
		return nil
	}
	shards := make([]shard, cfg.NumShards)
	for i := range cfg.NumShards {
		shards[i].data = make(map[string]*KeyEntry)
	}
	return &Store{
		conf:        cfg,
		shards:      shards,
		maxVersions: cfg.MaxVersions,
		mask:        uint32(cfg.NumShards - 1),
	}
}
func (s *Store) fnvHash(key string) int {
	var hash uint32 = 2166136261

	for i := 0; i < len(key); i++ {
		hash ^= uint32(key[i])
		hash *= 16777619
	}

	return int(hash & (uint32(s.conf.NumShards) - 1))
}

func (s *Store) shardFor(key string) *shard {
	return &s.shards[s.fnvHash(key)]
}

type KeyEntry struct {
	Versions []mvcc.Version
}

func (s *Store) Set(key string, val string) (uint64, bool) {
	sh := s.shardFor(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	entry, exist := sh.data[key]
	if !exist {
		entry = &KeyEntry{
			Versions: make([]mvcc.Version, 0, s.maxVersions),
		}
		sh.data[key] = entry
	}

	id := s.nextID.Add(1)
	ts := s.conf.Clock.Now().UnixNano()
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
	return ver.VersionID, true
}
func (s *Store) Get(key string) (string, bool) {
	sh := s.shardFor(key)
	sh.mu.RLock()
	defer sh.mu.RUnlock()
	val, exist := sh.data[key]
	if !exist || val == nil || len(val.Versions) == 0 {
		return "", false
	}
	if val.Versions[len(val.Versions)-1].IsTombstone {
		return "", false
	}
	now := s.conf.Clock.Now().UnixNano()
	expired := isExpiredAt(val.Versions[len(val.Versions)-1], now)
	if expired {
		return "", false
	}
	return val.Versions[len(val.Versions)-1].Value, true
}

func (s *Store) History(key string) ([]mvcc.Version, bool) {
	sh := s.shardFor(key)
	sh.mu.RLock()
	defer sh.mu.RUnlock()
	entry, exist := sh.data[key]
	if !exist || entry == nil || len(entry.Versions) == 0 {
		return nil, false
	}
	copied := append([]mvcc.Version(nil), entry.Versions...)
	return copied, true
}

func (s *Store) Del(key string) bool {
	sh := s.shardFor(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	entry, exist := sh.data[key]
	if !exist || entry == nil || len(entry.Versions) == 0 {
		return false
	}
	if entry.Versions[len(entry.Versions)-1].IsTombstone {
		return false
	}
	now := s.conf.Clock.Now().UnixNano()
	expired := isExpiredAt(entry.Versions[len(entry.Versions)-1], now)
	if expired {
		return false
	}
	id := s.nextID.Add(1)

	if len(entry.Versions) > 0 {
		lastTs := entry.Versions[len(entry.Versions)-1].Timestamp
		if lastTs >= now {
			now = lastTs + 1
		}
	}
	ver := mvcc.Version{
		VersionID:   id,
		Value:       "",
		IsTombstone: true,
		Timestamp:   now,
	}
	entry.Versions = mvcc.AddVersion(entry.Versions, ver, s.maxVersions)
	return true
}
func (s *Store) Rollback(key string, targetVersionID uint64) (string, bool) {
	sh := s.shardFor(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	entry, exist := sh.data[key]
	if !exist || entry == nil || len(entry.Versions) == 0 {
		return "", false
	}
	for _, ver := range entry.Versions {
		if ver.VersionID == targetVersionID {
			if ver.IsTombstone {
				return "", false
			}
			id := s.nextID.Add(1)
			ts := s.conf.Clock.Now().UnixNano()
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
func (s *Store) AsOf(key string, targetTime int64) (string, bool) {
	sh := s.shardFor(key)
	sh.mu.RLock()
	defer sh.mu.RUnlock()
	entry, exist := sh.data[key]
	if !exist || entry == nil || len(entry.Versions) == 0 {
		return "", false
	}
	idx := sort.Search(len(entry.Versions), func(i int) bool {
		return entry.Versions[i].Timestamp > targetTime
	})
	if idx == 0 {
		return "", false
	}
	idx--
	version := entry.Versions[idx]
	if version.IsTombstone {
		return "", false
	}
	expired := isExpiredAt(version, targetTime)
	if expired {
		return "", false
	}
	return version.Value, true
}

func isExpiredAt(v mvcc.Version, targetTimeNano int64) bool {
	if v.ExpiresAt == 0 {
		return false
	}

	return targetTimeNano >= v.ExpiresAt
}

func (s *Store) Expire(key string, seconds int) bool {
	sh := s.shardFor(key)
	if seconds <= 0 {
		return false
	}
	sh.mu.Lock()
	defer sh.mu.Unlock()
	entry, exist := sh.data[key]
	if !exist || entry == nil || len(entry.Versions) == 0 {
		return false
	}
	now := s.conf.Clock.Now()
	val := &entry.Versions[len(entry.Versions)-1]
	if val.IsTombstone || isExpiredAt(*val, now.UnixNano()) {
		return false
	}
	val.ExpiresAt = s.conf.Clock.Now().Add(time.Duration(seconds) * time.Second).UnixNano()
	return true
}
func (s *Store) TTL(key string) int64 {
	sh := s.shardFor(key)
	sh.mu.RLock()
	defer sh.mu.RUnlock()
	entry, exist := sh.data[key]
	if !exist || entry == nil || len(entry.Versions) == 0 {
		return -2
	}
	now := s.conf.Clock.Now()
	val := entry.Versions[len(entry.Versions)-1]
	if val.IsTombstone || isExpiredAt(val, now.UnixNano()) {
		return -2
	}
	if val.ExpiresAt == 0 {
		return -1
	}
	return (val.ExpiresAt - now.UnixNano()) / int64(time.Second)
}
