package stream

import (
	"container/heap"
	"time"

	"github.com/Aneesh495/meridian/pkg/hlc"
)

// WindowType designates the temporal grouping strategy.
type WindowType uint8

const (
	Tumbling WindowType = iota + 1
	Sliding
	Session
)

// TimeWindow defines an explicit half-open time interval [Start, End).
type TimeWindow struct {
	Start int64 // timestamp in milliseconds
	End   int64
}

// AssignTumblingWindows computes the tumbling window for an event timestamp.
func AssignTumblingWindows(eventTimeMs int64, windowSize time.Duration) TimeWindow {
	sizeMs := windowSize.Milliseconds()
	offset := eventTimeMs % sizeMs
	if offset < 0 {
		offset += sizeMs
	}
	start := eventTimeMs - offset
	return TimeWindow{
		Start: start,
		End:   start + sizeMs,
	}
}

// AssignSlidingWindows computes the overlapping sliding windows for an event timestamp.
func AssignSlidingWindows(eventTimeMs int64, windowSize, slideStep time.Duration) []TimeWindow {
	sizeMs := windowSize.Milliseconds()
	slideMs := slideStep.Milliseconds()

	var windows []TimeWindow
	lastStart := eventTimeMs - (eventTimeMs % slideMs)
	for start := lastStart; start > eventTimeMs-sizeMs; start -= slideMs {
		if start >= 0 {
			windows = append(windows, TimeWindow{
				Start: start,
				End:   start + sizeMs,
			})
		}
	}
	return windows
}

// AggregateResult contains accumulated statistical metrics over a window.
type AggregateResult struct {
	Window TimeWindow
	Group  string
	Count  int64
	Sum    float64
	Min    float64
	Max    float64
	Mean   float64
}

// WindowAggregator incrementally aggregates numeric events partitioned by group.
type WindowAggregator struct {
	accum           map[TimeWindow]map[string]*AggregateResult
	expiry          windowExpiryHeap
	lastFlushChecks int
}

// A window enters the expiry heap only when its first group is seen.
// Equal end times are ordered by start for deterministic window traversal.
type windowExpiryHeap []TimeWindow

func (h windowExpiryHeap) Len() int { return len(h) }
func (h windowExpiryHeap) Less(i, j int) bool {
	if h[i].End == h[j].End {
		return h[i].Start < h[j].Start
	}
	return h[i].End < h[j].End
}
func (h windowExpiryHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *windowExpiryHeap) Push(x any) {
	*h = append(*h, x.(TimeWindow))
}
func (h *windowExpiryHeap) Pop() any {
	last := len(*h) - 1
	window := (*h)[last]
	*h = (*h)[:last]
	return window
}

// NewWindowAggregator creates a clean WindowAggregator.
func NewWindowAggregator() *WindowAggregator {
	return &WindowAggregator{
		accum: make(map[TimeWindow]map[string]*AggregateResult),
	}
}

// Add accumulates an individual numeric event.
func (wa *WindowAggregator) Add(w TimeWindow, group string, val float64) {
	groupMap, ok := wa.accum[w]
	if !ok {
		groupMap = make(map[string]*AggregateResult)
		wa.accum[w] = groupMap
		heap.Push(&wa.expiry, w)
	}

	res, ok := groupMap[group]
	if !ok {
		res = &AggregateResult{
			Window: w,
			Group:  group,
			Count:  1,
			Sum:    val,
			Min:    val,
			Max:    val,
			Mean:   val,
		}
		groupMap[group] = res
		return
	}

	res.Count++
	res.Sum += val
	if val < res.Min {
		res.Min = val
	}
	if val > res.Max {
		res.Max = val
	}
	res.Mean = res.Sum / float64(res.Count)
}

// TriggerFlushedWindows yields and removes all completed windows whose End <= watermark.
func (wa *WindowAggregator) TriggerFlushedWindows(watermark hlc.Timestamp) []AggregateResult {
	watermarkMs := watermark.WallTime / int64(time.Millisecond)

	var emitted []AggregateResult
	wa.lastFlushChecks = 0
	for wa.expiry.Len() != 0 {
		wa.lastFlushChecks++
		if wa.expiry[0].End > watermarkMs {
			break
		}
		w := heap.Pop(&wa.expiry).(TimeWindow)
		for _, res := range wa.accum[w] {
			emitted = append(emitted, *res)
		}
		delete(wa.accum, w)
	}

	return emitted
}
