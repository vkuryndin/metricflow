package main

import (
	"encoding/json"
	"fmt"
	"github.com/vkuryndin/metricflow/internal/quality"
	"os"
)

func main() {
	rs, e := quality.Suite()
	if e != nil {
		fmt.Fprintln(os.Stderr, e)
		os.Exit(1)
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if e = enc.Encode(rs); e != nil {
		fmt.Fprintln(os.Stderr, e)
		os.Exit(1)
	}
	for _, r := range rs {
		if !r.Passed {
			os.Exit(1)
		}
	}
}
