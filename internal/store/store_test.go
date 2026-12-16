package store

import (
	"fmt"
	"sync"
	"testing"
)

// func TestNewStoreDefaultsAndRejectsBadShardCounts(t *testing.T) {
// 	store, err := NewStore()
// 	if err != nil {
// 		t.Fatalf("NewStore() returned error: %v", err)
// 	}
// 	if store.Config.NumShards != DefaultNumShards {
// 		t.Fatalf("default NumShards = %d, want %d", store.Config.NumShards, DefaultNumShards)
// 	}
// 	if store.Mask != uint32(DefaultNumShards-1) {
// 		t.Fatalf("mask = %d, want %d", store.Mask, DefaultNumShards-1)
// 	}

// 	for _, count := range []int32{12, 3, -2} {
// 		if _, err := NewStore(Config{NumShards: count}); err == nil {
// 			t.Errorf("NewStore(NumShards: %d) succeeded, want error", count)
// 		}
// 	}
// }

// func TestSameKeyAlwaysMapsToSameShard(t *testing.T) {
// 	store, err := NewStore(Config{NumShards: 32})
// 	if err != nil {
// 		t.Fatal(err)
// 	}

// 	first := store.ShardIndex("consistent-key")
// 	for i := 0; i < 100; i++ {
// 		if got := store.ShardIndex("consistent-key"); got != first {
// 			t.Fatalf("shard changed: got %d, want %d", got, first)
// 		}
// 	}
// }

// func TestSetGetOverwriteAndMissingKey(t *testing.T) {
// 	store, err := NewStore(Config{NumShards: 8})
// 	if err != nil {
// 		t.Fatal(err)
// 	}

// 	if _, ok := store.Get("missing"); ok {
// 		t.Fatal("missing key unexpectedly returned a value")
// 	}

// 	store.Set("name", "first")
// 	if got, ok := store.Get("name"); !ok || got != "first" {
// 		t.Fatalf("Get(name) = %q, %v, want first, true", got, ok)
// 	}

// 	store.Set("name", "second")
// 	if got, ok := store.Get("name"); !ok || got != "second" {
// 		t.Fatalf("overwrite Get(name) = %q, %v, want second, true", got, ok)
// 	}
// }

func TestConcurrentSetAndGet(t *testing.T) {
	store := NewStore()

	var wg sync.WaitGroup
	for goroutine := 0; goroutine < 32; goroutine++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 1000; i++ {
				key := fmt.Sprintf("key-%d", (id+i)%128)
				if i%2 == 0 {
					store.Set(key, fmt.Sprintf("value-%d", id+i))
				} else {
					_, _ = store.Get(key)
				}
			}
		}(goroutine)
	}
	wg.Wait()
}
