package multiraft

import (
    "testing"
    "time"

    "github.com/Aneesh495/meridian/pkg/core"
)

func TestRoutedMutationPayloadMustMatchKey(t *testing.T) {
    f := newTxnGroupFixture(t)
    coord := f.coords[1]
    _, index, err := coord.Propose([]byte("apple"), core.OpPut, []byte(`{"k":"orange","v":"YQ=="}`))
    if err == nil {
        deadline := time.Now().Add(time.Second)
        for f.nodes[1].LastApplied() < index && time.Now().Before(deadline) {
            time.Sleep(2*time.Millisecond)
        }
        value, exists := f.fsms[1].Get("orange")
        t.Fatalf("shard 1 accepted foreign payload at %d: value=%q exists=%v", index, value, exists)
    }
    before := f.nodes[1].LastApplied()
    cases := []struct { op core.OpType; payload string }{
        {core.OpPut, `{"k":"berry","v":"YQ=="}`},
        {core.OpPut, `{"k":"apple","K":"orange","v":"YQ=="}`},
        {core.OpPut, `{"k":"apple","v":"not base64!"}`},
        {core.OpDelete, `{"k":"orange"}`},
        {core.OpCompareAndSwap, `{"k":"orange","e":"","d":"YQ=="}`},
        {core.OpDelete, `{}`},
        {core.OpPut, `null`},
    }
    for _, tc := range cases {
        if _, _, err := coord.Propose([]byte("apple"), tc.op, []byte(tc.payload)); err == nil {
            t.Fatalf("accepted invalid %s payload %s", tc.op, tc.payload)
        }
    }
    if f.nodes[1].LastApplied() != before { t.Fatal("invalid mutation changed applied frontier") }
    steps := []struct {op core.OpType; payload string; expected string; exists bool}{
        {core.OpPut, `{"k":"apple","v":"YQ=="}`, "a", true},
        {core.OpCompareAndSwap, `{"k":"apple","e":"YQ==","d":"Yg=="}`, "b", true},
        {core.OpDelete, `{"k":"apple"}`, "", false},
    }
    for _, step := range steps {
        shard, index, err := coord.Propose([]byte("apple"), step.op, []byte(step.payload))
        if err != nil || shard != 1 { t.Fatal(shard, index, err) }
        deadline := time.Now().Add(time.Second)
        for f.nodes[1].LastApplied() < index && time.Now().Before(deadline) {
            time.Sleep(2*time.Millisecond)
        }
        if value, exists := f.fsms[1].Get("apple"); exists != step.exists || string(value) != step.expected {
            t.Fatalf("%s: value=%q exists=%v", step.op, value, exists)
        }
    }
    if _, exists := f.fsms[1].Get("orange"); exists { t.Fatal("foreign key reached shard") }
}
