package hlc

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/Aneesh495/meridian/pkg/core"
)

// ErrClockDriftTooHigh indicates that the remote timestamp exceeds the maximum tolerable physical offset.
var ErrClockDriftTooHigh = errors.New("meridian/hlc: remote timestamp exceeds maximum physical clock drift")

// ErrClockExhausted means no larger timestamp fits the encoded representation.
var ErrClockExhausted = errors.New("meridian/hlc: timestamp representation exhausted")

// PhysicalTimeSource abstracts the physical wall-clock provider.
type PhysicalTimeSource func() int64

// UnixNanoTimeSource returns the current local system time in nanoseconds.
func UnixNanoTimeSource() int64 {
	return time.Now().UnixNano()
}

// Clock implements a thread-safe Hybrid Logical Clock.
// Guarantees:
// 1. Strict causality: if event e1 happens-before e2, then HLC(e1) < HLC(e2).
// 2. Physical boundedness: |HLC.WallTime - PhysicalTime| <= MaxOffset.
// 3. Monotonicity: local HLC timestamps are strictly monotonically increasing.
type Clock struct {
	mu        sync.Mutex
	nodeID    core.NodeID
	latest    Timestamp
	maxOffset int64 // maximum physical clock skew in nanoseconds
	nowSource PhysicalTimeSource
}

// NewClock creates a new Hybrid Logical Clock for the given node.
// Default maxOffset is typically 250 milliseconds.
func NewClock(nodeID core.NodeID, maxOffset time.Duration) *Clock {
	return NewClockWithSource(nodeID, maxOffset, UnixNanoTimeSource)
}

// NewClockWithSource creates a Clock with a custom physical time source (used for simulation).
func NewClockWithSource(nodeID core.NodeID, maxOffset time.Duration, source PhysicalTimeSource) *Clock {
	return &Clock{
		nodeID:    nodeID,
		maxOffset: int64(maxOffset),
		nowSource: source,
		latest: Timestamp{
			WallTime: 0,
			Logical:  0,
			NodeID:   nodeID,
		},
	}
}

// advanceLogical preserves total order when all logical ticks at one wall
// instant are exhausted. Neither encoded timestamp layout nor node ID changes.
func advanceLogical(wall int64, logical uint16) (int64, uint16, error) {
	if logical != ^uint16(0) {
		return wall, logical+1, nil
	}
	if wall == int64(1<<63-1) {
		return wall, logical, ErrClockExhausted
	}
	return wall+1, 0, nil
}

// Now returns a new monotonically increasing timestamp for a local event.
// Use NowChecked if the caller must handle representational exhaustion.
// The legacy infallible interface cannot return a valid larger timestamp at
// exhaustion, so it fails explicitly rather than returning a duplicate.
func (c *Clock) Now() Timestamp {
	ts,err:=c.NowChecked()
	if err!=nil { panic(err) }
	return ts
}

// NowChecked advances the clock or returns an error without changing state.
func (c *Clock) NowChecked() (Timestamp,error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	pt:=c.nowSource()
	if pt>c.latest.WallTime {
		c.latest.WallTime=pt
		c.latest.Logical=0
	} else {
		wall,logical,err:=advanceLogical(c.latest.WallTime,c.latest.Logical)
		if err!=nil { return c.latest,err }
		c.latest.WallTime=wall
		c.latest.Logical=logical
	}
	return c.latest,nil
}

// Update advances the local clock based on a received remote timestamp.
func (c *Clock) Update(remote Timestamp) (Timestamp,error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	pt:=c.nowSource()
	// For ordered signed endpoints this unsigned difference is the exact
	// nonnegative mathematical offset, even if it exceeds MaxInt64.
	if remote.WallTime>pt {
		offset:=uint64(remote.WallTime)-uint64(pt)
		if c.maxOffset<0 || offset>uint64(c.maxOffset) {
			return c.latest,fmt.Errorf("%w: remote=%d local_pt=%d offset=%d max=%d",
				ErrClockDriftTooHigh,remote.WallTime,pt,offset,c.maxOffset)
		}
	}
	maxWall:=pt
	if c.latest.WallTime>maxWall { maxWall=c.latest.WallTime }
	if remote.WallTime>maxWall { maxWall=remote.WallTime }
	var logical uint16
	increment:=false
	if maxWall==c.latest.WallTime {
		logical=c.latest.Logical
		increment=true
	}
	if maxWall==remote.WallTime {
		if !increment || remote.Logical>logical { logical=remote.Logical }
		increment=true
	}
	if increment {
		wall,next,err:=advanceLogical(maxWall,logical)
		if err!=nil { return c.latest,err }
		maxWall,logical=wall,next
	}
	c.latest.WallTime,c.latest.Logical=maxWall,logical
	return c.latest,nil
}

// Latest returns the current state of the clock without advancing it.
func (c *Clock) Latest() Timestamp {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.latest
}

// NodeID returns the node identifier assigned to this clock.
func (c *Clock) NodeID() core.NodeID {
	return c.nodeID
}
