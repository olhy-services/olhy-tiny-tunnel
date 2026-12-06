package main

import (
	"flag"
	"reflect"
	"testing"
)

func TestParseArgsInterspersed(t *testing.T) {
	cases := []struct {
		name string
		args []string
		pos  []string
	}{
		{"flags first", []string{"--group", "g", "topic"}, []string{"topic"}},
		{"flags last", []string{"topic", "--group", "g"}, []string{"topic"}},
		{"flags around", []string{"topic", "--group", "g", "value", "--max", "5"}, []string{"topic", "value"}},
		{"only positionals", []string{"topic", "value"}, []string{"topic", "value"}},
		{"terminator", []string{"topic", "--", "--not-a-flag"}, []string{"topic", "--not-a-flag"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fs := flag.NewFlagSet(tc.name, flag.ContinueOnError)
			group := fs.String("group", "", "")
			max := fs.Int("max", 0, "")
			pos, err := parseArgs(fs, tc.args)
			if err != nil {
				t.Fatalf("parse: %v", err)
			}
			if !reflect.DeepEqual(pos, tc.pos) {
				t.Fatalf("positionals = %v, want %v", pos, tc.pos)
			}
			if *group != "" && *group != "g" {
				t.Fatalf("group = %q", *group)
			}
			if *max != 0 && *max != 5 {
				t.Fatalf("max = %d", *max)
			}
		})
	}
}
