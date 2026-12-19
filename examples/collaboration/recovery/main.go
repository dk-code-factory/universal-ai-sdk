// Offline, public-only explicit recovery in either tool construction order.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"

	"github.com/dkropachev/universal-ai-sdk/examples/collaboration/recovery/recipe"
)

func main() {
	bridge := flag.Bool("bridge", false, "install a generic bridge before Start, then bind")
	content := flag.Bool("content", false, "persist approved work messages")
	flag.Parse()
	e, err := recipe.Run(context.Background(), *bridge, *content)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Printf("recovery old=%d fresh=%d old-ledger=%d fresh-ledger=%d borrowed-open=%t content=%t durability=%t\n", e.OldCalls, e.FreshCalls, e.OldLedger, e.FreshLedger, e.BorrowedOpen, e.ContentIncluded, e.Confirmed)
}
