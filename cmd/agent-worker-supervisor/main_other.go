//go:build !linux

package main

import (
	"fmt"
	"os"
)

func main() {
	fmt.Fprintln(os.Stderr, "Error: the supervisor runs on Linux")
	os.Exit(1)
}
