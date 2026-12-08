package util

import (
	"testing"
	"time"
)

func TestCacheExpiresAtDeadline(t *testing.T) {
	now := time.Unix(100, 0)
	cache := NewExpirableLruCache(2, time.Second, func() time.Time { return now })
	cache.Add("key", "old")
	now = now.Add(time.Second)
	if _, expired, found := cache.GetWithoutExp("key"); !found || !expired {
		t.Fatalf("at deadline: found=%v expired=%v", found, expired)
	}
	value, err := cache.GetOrUpdate("key", func() (interface{}, error) { return "new", nil })
	if err != nil || value != "new" {
		t.Fatalf("refresh at deadline: value=%v err=%v", value, err)
	}
	now = now.Add(time.Second)
	if value, found := cache.Get("key"); found || value != nil {
		t.Fatalf("Get at deadline: value=%v found=%v", value, found)
	}
}
