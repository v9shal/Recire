package clock

import (
	"sync"
	"time"
)

type Clock interface {
	Now() time.Time
}

type RealClock struct{}

func (RealClock) Now() time.Time {
	return time.Now()
}

type FakeClock struct {
	mu  sync.RWMutex
	now time.Time
}

func NewFakeClock(initialTime ...time.Time) *FakeClock {
	initial := time.Unix(0, 0).UTC()
	if len(initialTime) > 0 {
		initial = initialTime[0]
	}
	return &FakeClock{now: initial}
}

func (c *FakeClock) Now() time.Time {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.now
}

func (c *FakeClock) SetTime(t time.Time) {
	c.mu.Lock()
	c.now = t
	c.mu.Unlock()
}
func (c *FakeClock) Set(t time.Time) {
	c.SetTime(t)
}

func (c *FakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func (c *FakeClock) Jump(t time.Time) {
	c.SetTime(t)
}
