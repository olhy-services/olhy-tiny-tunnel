package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/olhy-services/olhy-tiny-tunnel/pkg/client"
)

// remoteFlags are the connection flags shared by every client command.
type remoteFlags struct {
	server  *string
	token   *string
	asJSON  *bool
	timeout *time.Duration
}

func bindRemote(fs *flag.FlagSet) remoteFlags {
	return remoteFlags{
		server:  fs.String("server", envOr("TINYTUNNEL_URL", "http://127.0.0.1:8080"), "broker base URL"),
		token:   fs.String("token", os.Getenv("TINYTUNNEL_TOKEN"), "API key (default TINYTUNNEL_TOKEN)"),
		asJSON:  fs.Bool("json", false, "print JSON instead of a table"),
		timeout: fs.Duration("timeout", 30*time.Second, "request timeout"),
	}
}

func (r remoteFlags) client() (*client.Client, error) {
	return client.New(client.Options{
		Address:    *r.server,
		Token:      *r.token,
		HTTPClient: &http.Client{Timeout: *r.timeout},
		UserAgent:  "tinytunnel-cli/" + version,
	})
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func printJSON(v any) error {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	enc.SetEscapeHTML(false)
	return enc.Encode(v)
}

func printTable(headers []string, rows [][]string) {
	w := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(w, joinTab(headers))
	for _, row := range rows {
		fmt.Fprintln(w, joinTab(row))
	}
	_ = w.Flush()
}

func joinTab(cells []string) string {
	return strings.Join(cells, "\t")
}

func humanBytes(n int64) string {
	if n < 1024 {
		return fmt.Sprintf("%d B", n)
	}
	units := []string{"KiB", "MiB", "GiB", "TiB"}
	v := float64(n) / 1024
	i := 0
	for v >= 1024 && i < len(units)-1 {
		v /= 1024
		i++
	}
	if v >= 100 {
		return fmt.Sprintf("%.0f %s", v, units[i])
	}
	return fmt.Sprintf("%.1f %s", v, units[i])
}

func humanDuration(d time.Duration) string {
	if d == 0 {
		return "unlimited"
	}
	return d.String()
}

// cmdHealth checks liveness without requiring a token.
func cmdHealth(args []string) error {
	fs := flag.NewFlagSet("health", flag.ContinueOnError)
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
	h, err := c.Health(ctx)
	if err != nil {
		return err
	}
	if *r.asJSON {
		return printJSON(h)
	}
	fmt.Printf("status=%s version=%s uptime=%s\n", h.Status, h.Version, humanDuration(time.Duration(h.UptimeSeconds)*time.Second))
	return nil
}
