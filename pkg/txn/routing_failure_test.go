package txn

import (
	"strings"
	"testing"
	"time"

	"github.com/Aneesh495/meridian/pkg/hlc"
)

type missingParticipantLookup struct{}

func (missingParticipantLookup) GetParticipant([]byte) (*Participant, error) {
	return nil, nil
}

func TestMissingParticipantReturnsRoutingError(t *testing.T) {
	coord := NewCoordinator(hlc.NewClock(1, 250*time.Millisecond),
		missingParticipantLookup{}, NewWoundWaitEngine())
	key := []byte("unassigned:key")
	read := coord.Begin(DefaultOptions)
	if _, err := read.Get(key); err == nil || !strings.Contains(err.Error(), "participant") {
		t.Fatalf("missing read participant must return a routing error, got %v", err)
	}
	write := coord.Begin(DefaultOptions)
	write.Put(key, []byte("value"))
	if err := write.Commit(); err == nil || !strings.Contains(err.Error(), "participant") {
		t.Fatalf("missing write participant must return a routing error, got %v", err)
	}
	rollback := coord.Begin(DefaultOptions)
	rollback.Put(key, []byte("value"))
	if err := rollback.Rollback(); err == nil || !strings.Contains(err.Error(), "participant") {
		t.Fatalf("missing rollback participant must return a routing error, got %v", err)
	}
}
