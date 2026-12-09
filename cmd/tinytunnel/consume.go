package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"sort"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/olhy-services/olhy-tiny-tunnel/pkg/client"
)

func cmdConsume(args []string) error {
	fs := flag.NewFlagSet("consume", flag.ContinueOnError)
	r := bindRemote(fs)
	group := fs.String("group", "", "consumer group (required)")
	fs.StringVar(group, "g", "", "consumer group (required)")
	consumer := fs.String("consumer", defaultConsumerID(), "consumer id inside the group")
	maxMessages := fs.Int("max", 10, "messages per batch (1-1000)")
	wait := fs.Duration("wait", 5*time.Second, "long-poll wait per batch (max 30s)")
	partition := fs.Int("partition", -1, "only this partition (-1 for group assignment)")
	once := fs.Bool("once", false, "fetch one batch and exit")
	noAck := fs.Bool("no-ack", false, "deliver without acknowledging (messages redeliver later)")
	format := fs.String("format", "table", "output format: table, json or raw")
	ws := fs.Bool("ws", false, "use the WebSocket streaming protocol instead of long polling")
	reconnect := fs.Bool("reconnect", true, "reconnect automatically when the WebSocket drops (--ws)")
	reconnectDelay := fs.Duration("reconnect-delay", 500*time.Millisecond, "first reconnect backoff step (--ws)")
	maxReconnectDelay := fs.Duration("reconnect-max-delay", 10*time.Second, "reconnect backoff cap (--ws)")
	reconnectAttempts := fs.Int("reconnect-max-attempts", 0, "give up after N reconnects, 0 = unlimited (--ws)")
	pos, err := parseArgs(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 {
		return fmt.Errorf("usage: tinytunnel consume <topic> --group <name> [flags]")
	}
	if *group == "" {
		return fmt.Errorf("--group is required")
	}
	if *maxMessages < 1 || *maxMessages > 1000 {
		return fmt.Errorf("--max must be between 1 and 1000")
	}
	if *wait < 0 || *wait > 30*time.Second {
		return fmt.Errorf("--wait must be between 0 and 30s")
	}
	switch *format {
	case "table", "json", "raw":
	default:
		return fmt.Errorf("--format must be table, json or raw")
	}

	topic := pos[0]
	req := client.ConsumeRequest{
		Topic:       topic,
		Group:       *group,
		Consumer:    *consumer,
		MaxMessages: *maxMessages,
		MaxWait:     *wait,
	}
	if *partition >= 0 {
		p := *partition
		req.Partition = &p
	}

	c, err := r.client()
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if *ws {
		opts := client.DefaultSubscriptionOptions()
		opts.Reconnect = *reconnect
		opts.ReconnectDelay = *reconnectDelay
		opts.MaxReconnectDelay = *maxReconnectDelay
		opts.MaxReconnectAttempts = *reconnectAttempts
		return consumeWS(ctx, c, req, opts, *format, *once, *noAck, *r.asJSON)
	}
	return consumeHTTP(ctx, c, req, *format, *once, *noAck, *r.asJSON)
}

func consumeHTTP(ctx context.Context, c *client.Client, req client.ConsumeRequest, format string, once, noAck, asJSON bool) error {
	if noAck {
		warnNoAck()
	}
	for {
		if ctx.Err() != nil {
			return nil
		}
		res, err := c.Consume(ctx, req)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		if err := printMessages(res.Messages, format, asJSON); err != nil {
			return err
		}
		if len(res.Messages) > 0 && !noAck {
			if err := ackMessages(ctx, c, req, res.Messages); err != nil {
				return err
			}
		}
		if once {
			return nil
		}
	}
}

func consumeWS(ctx context.Context, c *client.Client, req client.ConsumeRequest, opts client.SubscriptionOptions, format string, once, noAck, asJSON bool) error {
	if noAck {
		warnNoAck()
	}
	sub, err := c.SubscribeWithOptions(ctx, req, opts)
	if err != nil {
		return err
	}
	defer sub.Close()
	for {
		if ctx.Err() != nil {
			return nil
		}
		msgs, _, err := sub.Next(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		if err := printMessages(msgs, format, asJSON); err != nil {
			return err
		}
		if len(msgs) > 0 && !noAck {
			byPartition := groupOffsets(msgs)
			for partition, offsets := range byPartition {
				if err := sub.Ack(req.Topic, req.Group, partition, offsets...); err != nil {
					return err
				}
			}
		}
		if once {
			return nil
		}
	}
}

func warnNoAck() {
	fmt.Fprintln(os.Stderr, "tinytunnel: --no-ack set; messages will be redelivered after the visibility timeout")
}

func ackMessages(ctx context.Context, c *client.Client, req client.ConsumeRequest, msgs []client.Message) error {
	for partition, offsets := range groupOffsets(msgs) {
		if _, err := c.Ack(ctx, req.Topic, req.Group, partition, offsets...); err != nil {
			return err
		}
	}
	return nil
}

func groupOffsets(msgs []client.Message) map[int][]int64 {
	out := map[int][]int64{}
	for _, m := range msgs {
		seen := false
		for _, off := range out[m.Partition] {
			if off == m.Offset {
				seen = true
				break
			}
		}
		if !seen {
			out[m.Partition] = append(out[m.Partition], m.Offset)
		}
	}
	for partition := range out {
		sort.Slice(out[partition], func(i, j int) bool { return out[partition][i] < out[partition][j] })
	}
	return out
}

func printMessages(msgs []client.Message, format string, asJSON bool) error {
	if asJSON {
		format = "json"
	}
	for _, m := range msgs {
		switch format {
		case "raw":
			if _, err := os.Stdout.Write(m.Value); err != nil {
				return err
			}
			if len(m.Value) == 0 || m.Value[len(m.Value)-1] != '\n' {
				fmt.Println()
			}
		case "json":
			raw, err := json.Marshal(messageJSON(m))
			if err != nil {
				return err
			}
			fmt.Println(string(raw))
		default:
			fmt.Printf("%d\t%d\t%s\t%s\n", m.Partition, m.Offset, previewBytes(m.Key), previewBytes(m.Value))
		}
	}
	return nil
}

type messageView struct {
	Topic       string          `json:"topic,omitempty"`
	Partition   int             `json:"partition"`
	Offset      int64           `json:"offset"`
	Timestamp   time.Time       `json:"timestamp"`
	Key         string          `json:"key,omitempty"`
	KeyBase64   string          `json:"key_base64,omitempty"`
	Value       string          `json:"value,omitempty"`
	ValueBase64 string          `json:"value_base64,omitempty"`
	Headers     []client.Header `json:"headers,omitempty"`
	Attempts    int             `json:"attempts,omitempty"`
}

func messageJSON(m client.Message) messageView {
	view := messageView{
		Topic:     m.Topic,
		Partition: m.Partition,
		Offset:    m.Offset,
		Timestamp: m.Timestamp,
		Headers:   m.Headers,
		Attempts:  m.Attempts,
	}
	if utf8.Valid(m.Key) {
		view.Key = string(m.Key)
	} else {
		view.KeyBase64 = base64.StdEncoding.EncodeToString(m.Key)
	}
	if utf8.Valid(m.Value) {
		view.Value = string(m.Value)
	} else {
		view.ValueBase64 = base64.StdEncoding.EncodeToString(m.Value)
	}
	return view
}

func previewBytes(b []byte) string {
	if len(b) == 0 {
		return "-"
	}
	if !utf8.Valid(b) {
		return "base64:" + base64.StdEncoding.EncodeToString(b)
	}
	s := string(b)
	s = strings.ReplaceAll(s, "\r", "\\r")
	s = strings.ReplaceAll(s, "\n", "\\n")
	s = strings.ReplaceAll(s, "\t", "\\t")
	if len(s) > 200 {
		s = s[:200] + "…"
	}
	return s
}

func defaultConsumerID() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "cli"
	}
	return fmt.Sprintf("%s-%d", host, os.Getpid())
}
