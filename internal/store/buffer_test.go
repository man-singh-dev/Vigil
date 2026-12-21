package store

import (
	"slices"
	"strconv"
	"sync"
	"testing"
)

func docsOf(ids ...string) []eventDoc {
	docs := make([]eventDoc, len(ids))
	for i, id := range ids {
		docs[i] = eventDoc{EventID: id}
	}
	return docs
}

func idsOf(docs []eventDoc) []string {
	if docs == nil {
		return nil
	}
	ids := make([]string, len(docs))
	for i, d := range docs {
		ids[i] = d.EventID
	}
	return ids
}

func TestBuffer(t *testing.T) {
	type step struct {
		push  []string
		drain int
		want  []string
	}
	tests := []struct {
		name        string
		capacity    int
		steps       []step
		wantLen     int
		wantDropped int64
	}{
		{
			name:     "push then drain in order",
			capacity: 5,
			steps:    []step{{push: []string{"a", "b", "c"}}, {drain: 3, want: []string{"a", "b", "c"}}},
		},
		{
			name:     "drain more than stored",
			capacity: 5,
			steps:    []step{{push: []string{"a", "b"}}, {drain: 10, want: []string{"a", "b"}}},
		},
		{
			name:     "drain from empty",
			capacity: 3,
			steps:    []step{{drain: 2, want: nil}},
		},
		{
			name:        "overflow drops the oldest",
			capacity:    3,
			steps:       []step{{push: []string{"a", "b", "c", "d", "e"}}, {drain: 2, want: []string{"c", "d"}}},
			wantLen:     1,
			wantDropped: 2,
		},
		{
			name:     "wrap around keeps the order",
			capacity: 4,
			steps: []step{
				{push: []string{"a", "b", "c"}},
				{drain: 2, want: []string{"a", "b"}},
				{push: []string{"d", "e", "f"}},
				{drain: 4, want: []string{"c", "d", "e", "f"}},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := newBuffer(tt.capacity)
			type drainResult struct {
				got  []eventDoc
				want []string
			}
			var drained []drainResult
			for i, s := range tt.steps {
				if s.push != nil {
					b.push(docsOf(s.push...))
					continue
				}
				got := b.drain(s.drain)
				if ids := idsOf(got); !slices.Equal(ids, s.want) || (s.want == nil) != (ids == nil) {
					t.Fatalf("step %d: drain(%d) = %v, want %v", i, s.drain, ids, s.want)
				}
				drained = append(drained, drainResult{got, s.want})
			}

			// later pushes must not show through an earlier drained slice
			for i, d := range drained {
				if ids := idsOf(d.got); !slices.Equal(ids, d.want) {
					t.Errorf("drained slice %d changed to %v", i, ids)
				}
			}
			if got := b.len(); got != tt.wantLen {
				t.Errorf("len = %d, want %d", got, tt.wantLen)
			}
			if got := b.dropped(); got != tt.wantDropped {
				t.Errorf("dropped = %d, want %d", got, tt.wantDropped)
			}
		})
	}
}

func TestBufferConcurrent(t *testing.T) {
	const (
		pushers = 4
		batches = 100
		perPush = 10
		pushed  = pushers * batches * perPush
	)
	b := newBuffer(50)

	stop := make(chan struct{})
	drainedCh := make(chan int, 1)
	go func() {
		n := 0
		for {
			select {
			case <-stop:
				drainedCh <- n
				return
			default:
				n += len(b.drain(7))
			}
		}
	}()

	var wg sync.WaitGroup
	for p := range pushers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range batches {
				ids := make([]string, perPush)
				for j := range ids {
					ids[j] = strconv.Itoa(p) + "-" + strconv.Itoa(i*perPush+j)
				}
				b.push(docsOf(ids...))
			}
		}()
	}
	wg.Wait()
	close(stop)
	drained := <-drainedCh

	if got := int64(drained+b.len()) + b.dropped(); got != pushed {
		t.Errorf("drained %d + stored %d + dropped %d = %d, want %d", drained, b.len(), b.dropped(), got, pushed)
	}
}
