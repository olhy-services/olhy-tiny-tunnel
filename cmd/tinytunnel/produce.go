package main

import (
	"context"
	"encoding/base64"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/olhy-services/olhy-tiny-tunnel/pkg/client"
)

type headerList []client.Header

func (h *headerList) String() string {
	parts := make([]string, 0, len(*h))
	for _, item := range *h {
		parts = append(parts, item.Key+"="+item.Value)
	}
	return strings.Join(parts, ",")
}

func (h *headerList) Set(raw string) error {
	key, value, ok := strings.Cut(raw, "=")
	if !ok || strings.TrimSpace(key) == "" {
		return fmt.Errorf("header must be key=value, got %q", raw)
	}
	*h = append(*h, client.Header{Key: strings.TrimSpace(key), Value: value})
	return nil
}

func cmdProduce(args []string) error {
	fs := flag.NewFlagSet("produce", flag.ContinueOnError)
	r := bindRemote(fs)
	key := fs.String("key", "", "message key (also -k)")
	fs.StringVar(key, "k", "", "message key")
	keyB64 := fs.Bool("key-base64", false, "decode --key as base64")
	valueB64 := fs.Bool("value-base64", false, "decode the value argument as base64")
	partition := fs.Int("partition", -1, "target partition (also -p; -1 lets the broker choose)")
	fs.IntVar(partition, "p", -1, "target partition")
	file := fs.String("file", "", "read the value from a file instead of the argument")
	fs.StringVar(file, "f", "", "read the value from a file instead of the argument")
	var headers headerList
	fs.Var(&headers, "header", "message header as key=value (repeatable, also -H)")
	fs.Var(&headers, "H", "message header as key=value (repeatable)")
	pos, err := parseArgs(fs, args)
	if err != nil {
		return err
	}
	if len(pos) < 1 {
		return fmt.Errorf("usage: tinytunnel produce <topic> [value] [flags]")
	}
	topic := pos[0]

	var value []byte
	switch {
	case *file != "":
		raw, err := os.ReadFile(*file)
		if err != nil {
			return err
		}
		value = raw
	case len(pos) >= 2:
		value = []byte(pos[1])
	case !isTerminal(os.Stdin):
		raw, err := io.ReadAll(os.Stdin)
		if err != nil {
			return err
		}
		value = raw
	default:
		return fmt.Errorf("provide a value, --file or pipe it through stdin")
	}
	if *valueB64 {
		raw, err := base64.StdEncoding.DecodeString(string(value))
		if err != nil {
			return fmt.Errorf("value is not valid base64: %w", err)
		}
		value = raw
	}

	var keyBytes []byte
	if *key != "" {
		keyBytes = []byte(*key)
		if *keyB64 {
			raw, err := base64.StdEncoding.DecodeString(*key)
			if err != nil {
				return fmt.Errorf("key is not valid base64: %w", err)
			}
			keyBytes = raw
		}
	}

	msg := client.PublishMessage{Key: keyBytes, Value: value, Headers: headers}
	if *partition >= 0 {
		p := *partition
		msg.Partition = &p
	}

	c, err := r.client()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), *r.timeout)
	defer cancel()
	results, err := c.Publish(ctx, topic, msg)
	if err != nil {
		return err
	}
	if *r.asJSON {
		return printJSON(results)
	}
	if len(results) == 1 {
		fmt.Printf("partition=%d offset=%d\n", results[0].Partition, results[0].Offset)
		return nil
	}
	for _, res := range results {
		fmt.Printf("partition=%d offset=%d\n", res.Partition, res.Offset)
	}
	return nil
}

func isTerminal(f *os.File) bool {
	info, err := f.Stat()
	if err != nil {
		return false
	}
	return info.Mode()&os.ModeCharDevice != 0
}
