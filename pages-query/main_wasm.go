//go:build js && wasm

package main

import "syscall/js"

func main(){
	callback:=js.FuncOf(func(_ js.Value,args []js.Value)any{
		if len(args)!=1 || args[0].Type()!=js.TypeString{return encode("")}
		return encode(args[0].String())
	})
	js.Global().Set("meridianQuery",callback)
	select{}
}
