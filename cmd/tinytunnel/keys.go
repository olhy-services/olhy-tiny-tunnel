package main

import (
	"context"
	"flag"
	"fmt"
	"os"
)

func cmdKeys(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: tinytunnel keys ls|create|rm")
	}
	switch args[0] {
	case "ls", "list":
		return keysList(args[1:])
	case "create":
		return keysCreate(args[1:])
	case "rm", "delete":
		return keysDelete(args[1:])
	default:
		return fmt.Errorf("unknown keys subcommand %q", args[0])
	}
}

func keysList(args []string) error {
	fs := flag.NewFlagSet("keys ls", flag.ContinueOnError)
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
	keys, err := c.Keys(ctx)
	if err != nil {
		return err
	}
	if *r.asJSON {
		return printJSON(keys)
	}
	rows := make([][]string, 0, len(keys))
	for _, k := range keys {
		created := "-"
		if !k.CreatedAt.IsZero() {
			created = k.CreatedAt.Format("2006-01-02 15:04")
		}
		rows = append(rows, []string{k.ID, k.Name, k.Role, k.Prefix + "…", k.Source, created})
	}
	printTable([]string{"ID", "NAME", "ROLE", "PREFIX", "SOURCE", "CREATED"}, rows)
	return nil
}

func keysCreate(args []string) error {
	fs := flag.NewFlagSet("keys create", flag.ContinueOnError)
	r := bindRemote(fs)
	name := fs.String("name", "", "key name for the audit log (required)")
	role := fs.String("role", "write", "read, write or admin")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *name == "" {
		return fmt.Errorf("--name is required")
	}
	switch *role {
	case "read", "write", "admin":
	default:
		return fmt.Errorf("--role must be read, write or admin")
	}
	c, err := r.client()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), *r.timeout)
	defer cancel()
	created, err := c.CreateKey(ctx, *name, *role)
	if err != nil {
		return err
	}
	if *r.asJSON {
		return printJSON(created)
	}
	fmt.Printf("token: %s\n", created.Token)
	fmt.Printf("id:    %s\n", created.Key.ID)
	fmt.Printf("name:  %s\n", created.Key.Name)
	fmt.Printf("role:  %s\n", created.Key.Role)
	fmt.Fprintln(os.Stderr, "store the token now: it is not shown again")
	return nil
}

func keysDelete(args []string) error {
	fs := flag.NewFlagSet("keys rm", flag.ContinueOnError)
	r := bindRemote(fs)
	pos, err := parseArgs(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 {
		return fmt.Errorf("usage: tinytunnel keys rm <id>")
	}
	c, err := r.client()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), *r.timeout)
	defer cancel()
	if err := c.DeleteKey(ctx, pos[0]); err != nil {
		return err
	}
	fmt.Printf("revoked %s\n", pos[0])
	return nil
}
