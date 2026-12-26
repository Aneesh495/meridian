package sim

import "testing"

func TestRegisterTypedStatesKeepDistinctSearchBranches(t *testing.T) {
	for _, pair := range [][2]any{{1, "1"}, {"1", 1}, {true, "true"}, {"true", true}} {
		for _, want := range []any{pair[0], pair[1]} {
			history := NewHistory()
			history.Record(Operation{Type: OpWrite, Input: pair[0], Output: pair[0], StartNano: 0, EndNano: 4, Ok: true})
			history.Record(Operation{Type: OpWrite, Input: pair[1], Output: pair[1], StartNano: 1, EndNano: 3, Ok: true})
			history.Record(Operation{Type: OpRead, Output: want, StartNano: 5, EndNano: 6, Ok: true})
			result := CheckLinearizability(RegisterModel{}, history)
			if !result.Linearizable || len(result.LinearizedOrder) != 3 {
				t.Errorf("want typed %T(%v) witness: %+v", want, want, result)
				continue
			}
			if !(RegisterModel{}).Equal(result.LinearizedOrder[1].Input, want) {
				t.Errorf("witness final write differs from expected typed read")
			}
		}
	}
}

func TestRegisterTypedStatesStillRejectImpossibleRead(t *testing.T) {
	history := NewHistory()
	history.Record(Operation{Type: OpWrite, Input: int(1), Output: int(1), StartNano: 0, EndNano: 4, Ok: true})
	history.Record(Operation{Type: OpWrite, Input: "1", Output: "1", StartNano: 1, EndNano: 3, Ok: true})
	history.Record(Operation{Type: OpRead, Output: int64(1), StartNano: 5, EndNano: 6, Ok: true})
	if result := CheckLinearizability(RegisterModel{}, history); result.Linearizable {
		t.Fatalf("unexpected witness for distinct int64 value: %+v", result)
	}
}
