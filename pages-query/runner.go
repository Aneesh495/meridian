package main

import (
	"encoding/json"
	"fmt"
	"unicode/utf8"

	"github.com/Aneesh495/meridian/pkg/query"
	"github.com/Aneesh495/meridian/pkg/stream"
)

type result struct {
	Columns []string `json:"columns"`
	Rows [][]any `json:"rows"`
	Error string `json:"error,omitempty"`
}

// Execute only the original read-only query engine over four fixed fictional
// rows; no connection, file, storage provider or mutable database is exposed.
func runSQL(sql string) (out result) {
	defer func() {
		if recover() != nil { out = result{Error:"Native query could not be completed safely."} }
	}()
	if !utf8.ValidString(sql) || len(sql)==0 || len(sql)>200 {
		return result{Error:"Use one read-only SELECT of 1–200 bytes."}
	}
	stmt, err := query.ParseSQL(sql)
	if err!=nil { return result{Error:err.Error()} }
	if len(stmt.Items)>8 || len(stmt.OrderBy)>4 || len(stmt.GroupBy)>0 || stmt.Limit<0 || stmt.Offset<0 {
		return result{Error:"Use up to eight selected columns, four sort keys, and nonnegative bounds; GROUP BY is outside this preview."}
	}
	for _,i:=range stmt.Items {
		if _,ok:=i.Expr.(*query.ColumnExpr); !ok {
			return result{Error:"This preview supports column projections and aliases only."}
		}
	}
	schema:=query.NewSchema(query.Field{Name:"id",Type:query.TypeInt64},query.Field{Name:"name",Type:query.TypeString},query.Field{Name:"age",Type:query.TypeInt64})
	ids:=stream.NewInt64Vector(4)
	names:=stream.NewStringVector(4)
	ages:=stream.NewInt64Vector(4)
	for i,row:=range []struct{name string; age int64}{{"Alice",30},{"Bob",22},{"Charlie",35},{"Diana",28}}{
		ids.Append(int64(i+1));names.Append(row.name);ages.Append(row.age)
	}
	chunk,err:=stream.NewChunk(stream.Schema{Fields:[]stream.Field{{Name:"id",Type:stream.TypeInt64},{Name:"name",Type:stream.TypeString},{Name:"age",Type:stream.TypeInt64}}},[]stream.Vector{ids,names,ages})
	if err!=nil{return result{Error:err.Error()}}
	engine:=query.NewQueryEngine()
	engine.RegisterTable("users",schema,func()query.Operator{return query.NewMemoryScanOperator(schema,[]*stream.Chunk{chunk})})
	res,err:=engine.ExecuteRows(sql)
	if err!=nil{return result{Error:err.Error()}}
	out.Columns=make([]string,0,len(stmt.Items));out.Rows=make([][]any,0,len(res))
	for _,i:=range stmt.Items{out.Columns=append(out.Columns,i.Alias)}
	for _,row:=range res{out.Rows=append(out.Rows,row.Values)}
	return out
}

func encode(sql string) string {
	b,err:=json.Marshal(runSQL(sql))
	if err!=nil {return fmt.Sprintf("{\"error\":%q}", "Native result cannot be serialized.")}
	return string(b)
}
