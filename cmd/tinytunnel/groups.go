package main

import (
	"context"
	"flag"
	"fmt"
	"strconv"
	"time"

	"github.com/olhy-services/olhy-tiny-tunnel/pkg/client"
)

func cmdGroups(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: tinytunnel groups ls|info|reset|rm")
	}
	switch args[0] {
	case "ls", "list":
		return groupsList(args[1:])
	case "info", "get":
		return groupsInfo(args[1:])
	case "reset":
		return groupsReset(args[1:])
	case "rm", "delete":
		return groupsDelete(args[1:])
	default:
		return fmt.Errorf("unknown groups subcommand %q", args[0])
	}
}

func groupsList(args []string) error {
	fs := flag.NewFlagSet("groups ls", flag.ContinueOnError)
	r := bindRemote(fs)
	pos, err := parseArgs(fs, args)
	if err != nil {
		return err
	}
	if len(pos) > 1 {
		return fmt.Errorf("usage: tinytunnel groups ls [topic]")
	}
	topic := ""
	if len(pos) == 1 {
		topic = pos[0]
	}
	c, err := r.client()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), *r.timeout)
	defer cancel()
	groups, err := c.Groups(ctx, topic)
	if err != nil {
		return err
	}
	if *r.asJSON {
		return printJSON(groups)
	}
	rows := make([][]string, 0, len(groups))
	for _, g := range groups {
		rows = append(rows, []string{
			g.Topic,
			g.Name,
			fmt.Sprintf("%d", len(g.Members)),
			fmt.Sprintf("%d", g.TotalLag),
			fmt.Sprintf("%d", g.Inflight),
			fmt.Sprintf("%d", g.Redeliveries),
		})
	}
	printTable([]string{"TOPIC", "GROUP", "MEMBERS", "LAG", "INFLIGHT", "REDELIVERIES"}, rows)
	return nil
}

func groupsInfo(args []string) error {
	fs := flag.NewFlagSet("groups info", flag.ContinueOnError)
	r := bindRemote(fs)
	pos, err := parseArgs(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 2 {
		return fmt.Errorf("usage: tinytunnel groups info <topic> <group>")
	}
	c, err := r.client()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), *r.timeout)
	defer cancel()
	g, err := c.Group(ctx, pos[0], pos[1])
	if err != nil {
		return err
	}
	if *r.asJSON {
		return printJSON(g)
	}
	fmt.Printf("group:     %s\n", g.Name)
	fmt.Printf("topic:     %s\n", g.Topic)
	fmt.Printf("members:   %d\n", len(g.Members))
	fmt.Printf("lag:       %d\n", g.TotalLag)
	fmt.Printf("inflight:  %d\n", g.Inflight)
	fmt.Printf("redeliver: %d\n", g.Redeliveries)
	fmt.Println()
	rows := make([][]string, 0, len(g.Partitions))
	for _, p := range g.Partitions {
		consumer := p.Consumer
		if consumer == "" {
			consumer = "-"
		}
		rows = append(rows, []string{
			fmt.Sprintf("%d", p.Partition),
			consumer,
			fmt.Sprintf("%d", p.Committed),
			fmt.Sprintf("%d", p.Delivered),
			fmt.Sprintf("%d", p.Next),
			fmt.Sprintf("%d", p.Inflight),
			fmt.Sprintf("%d", p.Lag),
		})
	}
	printTable([]string{"PARTITION", "CONSUMER", "COMMIT", "DELIVERED", "NEXT", "INFLIGHT", "LAG"}, rows)
	if len(g.Members) > 0 {
		fmt.Println()
		for _, m := range g.Members {
			fmt.Printf("member %s last seen %s\n", m.ID, m.LastSeen.Format("2006-01-02 15:04:05"))
		}
	}
	return nil
}

func groupsReset(args []string) error {
	fs := flag.NewFlagSet("groups reset", flag.ContinueOnError)
	r := bindRemote(fs)
	offset := fs.String("offset", "", "earliest, latest or a numeric offset")
	timestampText := fs.String("timestamp", "", "RFC3339 instant; targets the first record at or after it")
	partition := fs.Int("partition", -1, "only this partition (-1 for every partition)")
	pos, err := parseArgs(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 2 {
		return fmt.Errorf("usage: tinytunnel groups reset <topic> <group> --offset earliest|latest|N | --timestamp RFC3339")
	}
	if (*offset == "") == (*timestampText == "") {
		return fmt.Errorf("set exactly one of --offset or --timestamp")
	}
	var timestamp *time.Time
	if *timestampText != "" {
		ts, err := time.Parse(time.RFC3339, *timestampText)
		if err != nil {
			return fmt.Errorf("--timestamp must be RFC3339: %w", err)
		}
		timestamp = &ts
	} else if *offset != "earliest" && *offset != "latest" {
		if v, err := strconv.ParseInt(*offset, 10, 64); err != nil || v < 0 {
			return fmt.Errorf("--offset must be earliest, latest or a non-negative number")
		}
	}
	var part *int
	if *partition >= 0 {
		p := *partition
		part = &p
	}
	c, err := r.client()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), *r.timeout)
	defer cancel()
	opts := client.ResetOptions{Partition: part, Offset: *offset, Timestamp: timestamp}
	if err := c.ResetGroup(ctx, pos[0], pos[1], opts); err != nil {
		return err
	}
	target := *offset
	if timestamp != nil {
		target = timestamp.UTC().Format(time.RFC3339Nano)
	}
	fmt.Printf("group %s on %s reset to %s\n", pos[1], pos[0], target)
	return nil
}

func groupsDelete(args []string) error {
	fs := flag.NewFlagSet("groups rm", flag.ContinueOnError)
	r := bindRemote(fs)
	pos, err := parseArgs(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 2 {
		return fmt.Errorf("usage: tinytunnel groups rm <topic> <group>")
	}
	c, err := r.client()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), *r.timeout)
	defer cancel()
	if err := c.DeleteGroup(ctx, pos[0], pos[1]); err != nil {
		return err
	}
	fmt.Printf("deleted group %s on %s\n", pos[1], pos[0])
	return nil
}
