package main

import (
	"flag"
	"strings"
)

// parseArgs parses flags that may appear before or after positional arguments.
// The standard flag package stops at the first positional argument, so
// "tinytunnel consume pedidos --group g" would leave --group unparsed and the
// command would fail or silently ignore the flag. This helper collects the
// positionals and re-parses the remainder until no flag is left.
func parseArgs(fs *flag.FlagSet, args []string) ([]string, error) {
	var positional []string
	for {
		if len(args) > 0 && args[0] == "--" {
			return append(positional, args[1:]...), nil
		}
		if err := fs.Parse(args); err != nil {
			return nil, err
		}
		rest := fs.Args()
		if len(rest) == 0 {
			return positional, nil
		}
		if rest[0] == "--" {
			return append(positional, rest[1:]...), nil
		}
		i := 0
		for i < len(rest) && (rest[i] == "-" || !strings.HasPrefix(rest[i], "-")) {
			positional = append(positional, rest[i])
			i++
		}
		if i == len(rest) {
			return positional, nil
		}
		args = rest[i:]
	}
}
