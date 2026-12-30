//go:build !js || !wasm

package main

import (
	"fmt"
	"os"
)

func main(){
	if len(os.Args)!=2 { fmt.Println(encode(""));return }
	fmt.Println(encode(os.Args[1]))
}
