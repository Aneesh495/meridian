package main

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func TestNativeQueryPreview(t *testing.T){
	cases:=[]struct{sql string;expected [][]any}{
		{"SELECT name, age FROM users WHERE age > 25 ORDER BY age ASC LIMIT 2",[][]any{{"Diana",int64(28)},{"Alice",int64(30)}}},
		{"SELECT name FROM users ORDER BY age DESC",[][]any{{"Charlie"},{"Alice"},{"Diana"},{"Bob"}}},
		{"SELECT id, name FROM users ORDER BY id ASC LIMIT 2 OFFSET 1",[][]any{{int64(2),"Bob"},{int64(3),"Charlie"}}},
		{"SELECT name AS person, age FROM users WHERE age < 23",[][]any{{"Bob",int64(22)}}},
		{"SELECT name FROM users WHERE age > 100",[][]any{}},
		{"SELECT name FROM users LIMIT 0",[][]any{}},
	}
	for _,c:=range cases{r:=runSQL(c.sql);if r.Error!=""||!reflect.DeepEqual(r.Rows,c.expected){t.Fatalf("%s got %+v",c.sql,r)};if !json.Valid([]byte(encode(c.sql))){t.Fatal("invalid JSON")}}
	for _,q:=range []string{"SELECT name, FROM users","DELETE FROM users","SELECT missing FROM users","SELECT name FROM unknown","SELECT age+1 FROM users",strings.Repeat("A",201)}{r:=runSQL(q);if r.Error==""||len(r.Rows)!=0{t.Fatalf("accepted unsupported %s",q)}}
}
