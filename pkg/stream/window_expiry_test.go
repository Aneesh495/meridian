package stream

import (
	"fmt"
	"testing"
	"time"

	"github.com/Aneesh495/meridian/pkg/hlc"
)

func TestWindowExpiryHeapMatchesLiteralScan(t *testing.T) {
	wa := NewWindowAggregator()
	type key struct {
		window TimeWindow
		group  string
	}
	literal := map[key][]float64{}
	add := func(w TimeWindow, g string, v float64) {
		wa.Add(w, g, v)
		k := key{w, g}
		literal[k] = append(literal[k], v)
	}
	flush := func(ms int64) {
		t.Helper()
		want := map[key]AggregateResult{}
		for k, vals := range literal {
			if k.window.End > ms {
				continue
			}
			r := AggregateResult{Window: k.window, Group: k.group, Count: int64(len(vals)), Min: vals[0], Max: vals[0]}
			for _, v := range vals {
				r.Sum += v
				if v < r.Min {
					r.Min = v
				}
				if v > r.Max {
					r.Max = v
				}
			}
			r.Mean = r.Sum / float64(r.Count)
			want[k] = r
			delete(literal, k)
		}
		got := wa.TriggerFlushedWindows(hlc.NewTimestamp(ms*int64(time.Millisecond), 0, 1))
		if len(got) != len(want) {
			t.Fatalf("watermark %d: %d results, want %d", ms, len(got), len(want))
		}
		for _, r := range got {
			k := key{r.Window, r.Group}
			if expected, ok := want[k]; !ok || r != expected {
				t.Fatalf("watermark %d: unexpected result %+v", ms, r)
			}
			delete(want, k)
		}
	}
	// Insert descending end times and multiple groups and updates per window.
	for i := 511; i >= 0; i-- {
		w := TimeWindow{Start: int64(i + 980), End: int64(i + 1000)}
		for g := 0; g < 4; g++ {
			group := fmt.Sprintf("g%d", g)
			add(w, group, float64(i+g))
			add(w, group, float64(-g-1))
		}
	}
	if len(wa.expiry) != 512 {
		t.Fatal("a window was enqueued more than once")
	}
	checks := 0
	for ms := int64(0); ms < 100; ms++ {
		flush(ms)
		checks += wa.lastFlushChecks
	}
	if checks != 100 {
		t.Fatalf("future-window peeks = %d, want 100", checks)
	}
	t.Logf("100 early watermarks: %d heap peeks versus %d literal scan visits", checks, 100*512)
	flush(1000)
	flush(1200)
	flush(2000)
	if len(wa.expiry) != 0 || len(literal) != 0 {
		t.Fatal("completed windows retained")
	}
	// Re-add previously flushed and signed windows; same-end ties are separate.
	add(TimeWindow{-10, -1}, "same", 1)
	add(TimeWindow{-20, -1}, "same", 2)
	add(TimeWindow{980, 1000}, "late", 3)
	flush(-1)
	flush(1000)
	flush(1000)
}
