package main

import (
	"log"
	"os"

	"github.com/xbcio/xflow/ext/native/sandbox"
	"github.com/xbcio/xflow/sdk/runner"
)

func main() {
	// Must be first: the native sandbox re-executes this binary as its
	// bootstrap child, and Init takes over that child before anything else runs.
	// In a normal process it returns immediately.
	sandbox.Init()
	if err := runner.Execute(os.Args[1:]...); err != nil {
		log.Fatal(err)
	}
}
