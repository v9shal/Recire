package store

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/v9shal/scoop/internal/clock"
	"github.com/v9shal/scoop/internal/mvcc"
)

func newTestStore() (*Store, *clock.FakeClock) {
	fakeClock := clock.NewFakeClock(time.Unix(1_700_000_000, 0).UTC())
	store := NewStore(Config{Clock: fakeClock})
	return store, fakeClock
}

func TestSetGetHistoryAndOverwrite(t *testing.T) {
	store, fakeClock := newTestStore()
	if got, ok := store.Get("missing"); ok || got != "" {
		t.Fatalf("Get(missing) = %q, %v, want empty, false", got, ok)
	}

	firstID, ok := store.Set("name", "first")
	if !ok || firstID == 0 {
		t.Fatalf("Set first value = %d, %v", firstID, ok)
	}
	fakeClock.Advance(time.Second)
	secondID, ok := store.Set("name", "second")
	if !ok || secondID <= firstID {
		t.Fatalf("Set second value = %d, %v; want a larger version ID", secondID, ok)
	}
	if got, ok := store.Get("name"); !ok || got != "second" {
		t.Fatalf("Get(name) = %q, %v, want second, true", got, ok)
	}

	history, ok := store.History("name")
	if !ok || len(history) != 2 {
		t.Fatalf("History(name) = %v, %v; want two versions", history, ok)
	}
	if history[0].Value != "first" || history[1].Value != "second" {
		t.Fatalf("History values = %q, %q; want first, second", history[0].Value, history[1].Value)
	}
	history[1].Value = "mutated copy"
	if got, _ := store.Get("name"); got != "second" {
		t.Fatalf("mutating returned history changed stored value to %q", got)
	}
}

func TestHistoryMissingKey(t *testing.T) {
	store, _ := newTestStore()
	if history, ok := store.History("missing"); ok || history != nil {
		t.Fatalf("History(missing) = %v, %v; want nil, false", history, ok)
	}
}

func TestDeleteAndSetAfterDelete(t *testing.T) {
	store, _ := newTestStore()
	if store.Del("missing") {
		t.Fatal("Del(missing) = true, want false")
	}
	store.Set("key", "value")
	if !store.Del("key") {
		t.Fatal("Del(key) = false, want true")
	}
	if got, ok := store.Get("key"); ok || got != "" {
		t.Fatalf("Get after delete = %q, %v; want empty, false", got, ok)
	}
	if store.Del("key") {
		t.Fatal("second Del(key) = true, want false")
	}
	history, ok := store.History("key")
	if !ok || !history[len(history)-1].IsTombstone {
		t.Fatalf("History after delete = %v, %v; want latest version to be tombstone", history, ok)
	}
	store.Set("key", "new value")
	if got, ok := store.Get("key"); !ok || got != "new value" {
		t.Fatalf("Get after setting deleted key = %q, %v", got, ok)
	}
}

func TestRollback(t *testing.T) {
	store, fakeClock := newTestStore()
	firstID, _ := store.Set("key", "first")
	fakeClock.Advance(time.Second)
	secondID, _ := store.Set("key", "second")

	got, ok := store.Rollback("key", firstID)
	if !ok || got != "first" {
		t.Fatalf("Rollback(key, %d) = %q, %v; want first, true", firstID, got, ok)
	}
	if latest, ok := store.Get("key"); !ok || latest != "first" {
		t.Fatalf("Get after rollback = %q, %v; want first, true", latest, ok)
	}
	if _, ok := store.Rollback("key", secondID+100); ok {
		t.Fatal("Rollback with unknown version ID succeeded")
	}
	if _, ok := store.Rollback("missing", firstID); ok {
		t.Fatal("Rollback on missing key succeeded")
	}

	store.Del("key")
	history, _ := store.History("key")
	tombstoneID := history[len(history)-1].VersionID
	if _, ok := store.Rollback("key", tombstoneID); ok {
		t.Fatal("Rollback to tombstone succeeded")
	}
}

func TestAsOf(t *testing.T) {
	store, fakeClock := newTestStore()
	store.Set("key", "first")
	firstHistory, _ := store.History("key")
	firstTimestamp := firstHistory[0].Timestamp

	fakeClock.Advance(time.Second)
	store.Set("key", "second")
	secondHistory, _ := store.History("key")
	secondTimestamp := secondHistory[1].Timestamp

	if got, ok := store.AsOf("key", firstTimestamp); !ok || got != "first" {
		t.Fatalf("AsOf first timestamp = %q, %v; want first, true", got, ok)
	}
	if got, ok := store.AsOf("key", secondTimestamp); !ok || got != "second" {
		t.Fatalf("AsOf second timestamp = %q, %v; want second, true", got, ok)
	}
	if _, ok := store.AsOf("key", firstTimestamp-1); ok {
		t.Fatal("AsOf before first version succeeded")
	}
	if _, ok := store.AsOf("missing", secondTimestamp); ok {
		t.Fatal("AsOf on missing key succeeded")
	}

	fakeClock.Advance(time.Second)
	store.Del("key")
	tombstoneHistory, _ := store.History("key")
	if _, ok := store.AsOf("key", tombstoneHistory[2].Timestamp); ok {
		t.Fatal("AsOf at tombstone timestamp returned a value")
	}
}

func TestVersionHistoryIsLimited(t *testing.T) {
	store, _ := newTestStore()
	for i := 0; i < store.maxVersions+2; i++ {
		store.Set("key", fmt.Sprintf("value-%d", i))
	}
	history, ok := store.History("key")
	if !ok || len(history) != store.maxVersions {
		t.Fatalf("History length = %d, %v; want %d versions", len(history), ok, store.maxVersions)
	}
	if history[0].Value != "value-2" || history[len(history)-1].Value != "value-6" {
		t.Fatalf("retained history = %q through %q; want value-2 through value-6", history[0].Value, history[len(history)-1].Value)
	}
}

func TestExpireAndTTL(t *testing.T) {
	store, fakeClock := newTestStore()
	if got := store.TTL("missing"); got != -2 {
		t.Fatalf("TTL(missing) = %d, want -2", got)
	}
	if store.Expire("missing", 10) {
		t.Fatal("Expire(missing) = true, want false")
	}

	store.Set("persistent", "value")
	if got := store.TTL("persistent"); got != -1 {
		t.Fatalf("TTL(persistent) = %d, want -1", got)
	}
	if !store.Expire("persistent", 10) {
		t.Fatal("Expire(persistent) = false, want true")
	}
	if got := store.TTL("persistent"); got != 10 {
		t.Fatalf("TTL immediately after Expire = %d, want 10", got)
	}
	if got, ok := store.Get("persistent"); !ok || got != "value" {
		t.Fatalf("Get before expiration = %q, %v; want value, true", got, ok)
	}

	fakeClock.Advance(5 * time.Second)
	if got := store.TTL("persistent"); got != 5 {
		t.Fatalf("TTL after five seconds = %d, want 5", got)
	}

	fakeClock.Advance(5 * time.Second)
	if got := store.TTL("persistent"); got != -2 {
		t.Fatalf("TTL at expiration = %d, want -2", got)
	}
	if got, ok := store.Get("persistent"); ok || got != "" {
		t.Fatalf("Get after expiration = %q, %v; want empty, false", got, ok)
	}
}

func TestExpireRejectsDeletedKey(t *testing.T) {
	store, _ := newTestStore()
	store.Set("key", "value")
	store.Del("key")
	if store.Expire("key", 10) {
		t.Fatal("Expire on tombstone = true, want false")
	}
	if got := store.TTL("key"); got != -2 {
		t.Fatalf("TTL(tombstone) = %d, want -2", got)
	}
}

func TestMVCCAddVersion(t *testing.T) {
	versions := []mvcc.Version{{VersionID: 1}, {VersionID: 2}}
	versions = mvcc.AddVersion(versions, mvcc.Version{VersionID: 3}, 2)
	if len(versions) != 2 || versions[0].VersionID != 2 || versions[1].VersionID != 3 {
		t.Fatalf("AddVersion retained IDs %v; want [2 3]", []uint64{versions[0].VersionID, versions[1].VersionID})
	}
	if got := mvcc.AddVersion(versions, mvcc.Version{VersionID: 4}, 0); got != nil {
		t.Fatalf("AddVersion with zero capacity = %v, want nil", got)
	}
}

func TestConcurrentSetGetAndDelete(t *testing.T) {
	store := NewStore(Config{})
	var wg sync.WaitGroup
	for goroutine := 0; goroutine < 32; goroutine++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 1000; i++ {
				key := fmt.Sprintf("key-%d", (id+i)%128)
				switch i % 3 {
				case 0:
					store.Set(key, fmt.Sprintf("value-%d", id+i))
				case 1:
					store.Get(key)
				default:
					store.Del(key)
				}
			}
		}(goroutine)
	}
	wg.Wait()
}
