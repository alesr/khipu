package series

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestCache_Behavior(t *testing.T) {
	t.Parallel()

	id1 := makeID(t, 1)
	id2 := makeID(t, 2)

	tests := []struct {
		name         string
		capacity     int
		adds         []ID
		wantLen      int
		wantContains []ID
		wantAbsent   []ID
	}{
		{
			name:         "add and contains",
			capacity:     10,
			adds:         []ID{id1},
			wantLen:      1,
			wantContains: []ID{id1},
			wantAbsent:   []ID{id2},
		},
		{
			name:         "duplicate add does not grow",
			capacity:     10,
			adds:         []ID{id1, id1},
			wantLen:      1,
			wantContains: []ID{id1},
		},
		{
			name:     "bounded size",
			capacity: 5,
			adds:     makeIDs(t, 10),
			wantLen:  5,
		},
		{
			name:         "eviction makes room",
			capacity:     1,
			adds:         []ID{id1, id2},
			wantLen:      1,
			wantContains: []ID{id2},
			wantAbsent:   []ID{id1},
		},
		{
			name:       "zero capacity stores nothing",
			capacity:   0,
			adds:       []ID{id1, id2},
			wantLen:    0,
			wantAbsent: []ID{id1, id2},
		},
		{
			name:       "negative capacity treated as zero",
			capacity:   -1,
			adds:       []ID{id1},
			wantLen:    0,
			wantAbsent: []ID{id1},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			c := NewCache(tt.capacity)
			for _, id := range tt.adds {
				c.Add(id)
			}

			assert.Equal(t, tt.wantLen, c.Len())

			for _, id := range tt.wantContains {
				assert.True(t, c.Contains(id))
			}

			for _, id := range tt.wantAbsent {
				assert.False(t, c.Contains(id))
			}
		})
	}
}

func TestCache_ConcurrentAccess(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		capacity int
		workers  int
	}{
		{name: "bounded cache", capacity: 100, workers: 200},
		{name: "zero capacity cache", capacity: 0, workers: 200},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			c := NewCache(tt.capacity)
			var wg sync.WaitGroup

			for i := range tt.workers {
				id := makeID(t, uint64(i+1))
				wg.Add(2)

				go func(id ID) {
					defer wg.Done()
					c.Add(id)
				}(id)

				go func(id ID) {
					defer wg.Done()
					_ = c.Contains(id)
				}(id)
			}

			wg.Wait()

			expectedMax := max(tt.capacity, 0)
			assert.LessOrEqual(t, c.Len(), expectedMax)
		})
	}
}

func makeID(t *testing.T, low uint64) ID {
	t.Helper()
	return ID{Low: low, High: 0}
}

func makeIDs(t *testing.T, n int) []ID {
	t.Helper()
	ids := make([]ID, 0, n)
	for i := range n {
		ids = append(ids, makeID(t, uint64(i+1)))
	}
	return ids
}
