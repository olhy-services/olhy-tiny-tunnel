package main

import (
	"context"
	"flag"
	"fmt"
	"time"

	"github.com/olhy-services/olhy-tiny-tunnel/pkg/client"
)

func cmdTopics(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: tinytunnel topics ls|info|create|rm|purge")
	}
	switch args[0] {
	case "ls", "list":
		return topicsList(args[1:])
	case "info", "get":
		return topicsInfo(args[1:])
	case "create":
		return topicsCreate(args[1:])
	case "rm", "delete":
		return topicsDelete(args[1:])
	case "purge":
		return topicsPurge(args[1:])
	default:
		return fmt.Errorf("unknown topics subcommand %q", args[0])
	}
}

func topicsList(args []string) error {
	fs := flag.NewFlagSet("topics ls", flag.ContinueOnError)
	r := bindRemote(fs)
	if err := fs.Parse(args); err != nil {
		return err
	}
	c, err := r.client()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), *r.timeout)
	defer cancel()
	topics, err := c.Topics(ctx)
	if err != nil {
		return err
	}
	if *r.asJSON {
		return printJSON(topics)
	}
	rows := make([][]string, 0, len(topics))
	for _, t := range topics {
		retention := humanDuration(time.Duration(t.Meta.RetentionMs) * time.Millisecond)
		rows = append(rows, []string{
			t.Meta.Name,
			fmt.Sprintf("%d", t.Meta.Partitions),
			fmt.Sprintf("%d", t.Messages),
			humanBytes(t.Bytes),
			retention,
			fmt.Sprintf("%d", t.Groups),
			t.DLQ,
		})
	}
	printTable([]string{"TOPIC", "PARTITIONS", "MESSAGES", "BYTES", "RETENTION", "GROUPS", "DLQ"}, rows)
	return nil
}

func topicsInfo(args []string) error {
	fs := flag.NewFlagSet("topics info", flag.ContinueOnError)
	r := bindRemote(fs)
	pos, err := parseArgs(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 {
		return fmt.Errorf("usage: tinytunnel topics info <topic>")
	}
	c, err := r.client()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), *r.timeout)
	defer cancel()
	t, err := c.Topic(ctx, pos[0])
	if err != nil {
		return err
	}
	if *r.asJSON {
		return printJSON(t)
	}
	fmt.Printf("topic:      %s\n", t.Meta.Name)
	fmt.Printf("partitions: %d\n", t.Meta.Partitions)
	fmt.Printf("messages:   %d (%s)\n", t.Messages, humanBytes(t.Bytes))
	fmt.Printf("retention:  %s / %s\n", humanDuration(time.Duration(t.Meta.RetentionMs)*time.Millisecond), sizeOrUnlimited(t.Meta.RetentionBytes))
	fmt.Printf("segment:    %s\n", humanBytes(t.Meta.SegmentBytes))
	fmt.Printf("groups:     %d\n", t.Groups)
	if t.DLQ != "" {
		fmt.Printf("dead letter: %s\n", t.DLQ)
	}
	fmt.Println()
	rows := make([][]string, 0, len(t.Partitions))
	for _, p := range t.Partitions {
		rows = append(rows, []string{
			fmt.Sprintf("%d", p.Partition),
			fmt.Sprintf("%d", p.OldestOffset),
			fmt.Sprintf("%d", p.NextOffset),
			fmt.Sprintf("%d", p.Messages),
			humanBytes(p.Bytes),
			fmt.Sprintf("%d", p.Segments),
		})
	}
	printTable([]string{"PARTITION", "OLDEST", "NEXT", "MESSAGES", "BYTES", "SEGMENTS"}, rows)
	return nil
}

func topicsCreate(args []string) error {
	fs := flag.NewFlagSet("topics create", flag.ContinueOnError)
	r := bindRemote(fs)
	partitions := fs.Int("partitions", 0, "partition count (default from the broker)")
	retention := fs.Duration("retention", 0, "retention window, e.g. 168h (0 uses the broker default)")
	retentionBytes := fs.Int64("retention-bytes", 0, "retention size in bytes (0 means no size limit)")
	segmentBytes := fs.Int64("segment-bytes", 0, "segment size in bytes (0 uses the broker default)")
	pos, err := parseArgs(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 {
		return fmt.Errorf("usage: tinytunnel topics create <topic> [--partitions N] [--retention 168h]")
	}
	var ms *int64
	if *retention != 0 {
		v := retention.Milliseconds()
		ms = &v
	}
	var rb *int64
	if *retentionBytes != 0 {
		rb = retentionBytes
	}
	var sb *int64
	if *segmentBytes != 0 {
		sb = segmentBytes
	}
	c, err := r.client()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), *r.timeout)
	defer cancel()
	t, err := c.CreateTopic(ctx, client.CreateTopicOptions{
		Name:           pos[0],
		Partitions:     *partitions,
		RetentionMs:    ms,
		RetentionBytes: rb,
		SegmentBytes:   sb,
	})
	if err != nil {
		return err
	}
	if *r.asJSON {
		return printJSON(t)
	}
	fmt.Printf("created %s with %d partitions\n", t.Meta.Name, t.Meta.Partitions)
	return nil
}

func topicsDelete(args []string) error {
	fs := flag.NewFlagSet("topics rm", flag.ContinueOnError)
	r := bindRemote(fs)
	pos, err := parseArgs(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 {
		return fmt.Errorf("usage: tinytunnel topics rm <topic>")
	}
	c, err := r.client()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), *r.timeout)
	defer cancel()
	if err := c.DeleteTopic(ctx, pos[0]); err != nil {
		return err
	}
	fmt.Printf("deleted %s\n", pos[0])
	return nil
}

func topicsPurge(args []string) error {
	fs := flag.NewFlagSet("topics purge", flag.ContinueOnError)
	r := bindRemote(fs)
	pos, err := parseArgs(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 {
		return fmt.Errorf("usage: tinytunnel topics purge <topic>")
	}
	c, err := r.client()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), *r.timeout)
	defer cancel()
	if err := c.PurgeTopic(ctx, pos[0]); err != nil {
		return err
	}
	fmt.Printf("purged %s\n", pos[0])
	return nil
}

func sizeOrUnlimited(n int64) string {
	if n == 0 {
		return "unlimited"
	}
	return humanBytes(n)
}
