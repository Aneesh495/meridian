package query

import (
	"testing"

	"github.com/Aneesh495/meridian/pkg/stream"
)

func TestQueryLimitZeroIsNotAnUnlimitedScan(t *testing.T) {
	chunk, schema := createTestUserChunk()
	engine := NewQueryEngine()
	engine.RegisterTable("users", schema, func() Operator {
		return NewMemoryScanOperator(schema, []*stream.Chunk{chunk})
	})

	for _, tc := range []struct {
		query string
		count int
	}{
		{"SELECT name FROM users LIMIT 0", 0},
		{"SELECT name FROM users ORDER BY name LIMIT 0 OFFSET 1", 0},
		{"SELECT name FROM users OFFSET 1", 3},
		{"SELECT name FROM users LIMIT 1 OFFSET 1", 1},
		{"SELECT name FROM users", 4},
	} {
		t.Run(tc.query, func(t *testing.T) {
			rows, err := engine.ExecuteRows(tc.query)
			if err != nil || len(rows) != tc.count {
				t.Errorf("got %d rows and err=%v; want %d rows", len(rows), err, tc.count)
			}
		})
	}
}
