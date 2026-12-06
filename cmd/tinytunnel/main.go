// Command tinytunnel runs the broker and talks to a running instance.
package main

import (
	"fmt"
	"os"
	"runtime"
	"runtime/debug"
)

// These variables are overridden at build time with -ldflags.
var (
	version = "dev"
	commit  = "none"
	date    = "unknown"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "tinytunnel: "+err.Error())
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) == 0 {
		usage()
		return nil
	}
	switch args[0] {
	case "serve":
		return cmdServe(args[1:])
	case "version":
		return cmdVersion()
	case "topics":
		return cmdTopics(args[1:])
	case "produce", "pub":
		return cmdProduce(args[1:])
	case "consume", "sub":
		return cmdConsume(args[1:])
	case "bench":
		return cmdBench(args[1:])
	case "groups":
		return cmdGroups(args[1:])
	case "keys":
		return cmdKeys(args[1:])
	case "health":
		return cmdHealth(args[1:])
	case "help", "-h", "--help":
		usage()
		return nil
	default:
		usage()
		return fmt.Errorf("unknown command %q", args[0])
	}
}

func cmdVersion() error {
	fmt.Printf("tinytunnel %s\n", version)
	fmt.Printf("commit: %s\n", commit)
	fmt.Printf("built:  %s\n", date)
	fmt.Printf("go:     %s %s/%s\n", runtime.Version(), runtime.GOOS, runtime.GOARCH)
	if info, ok := debug.ReadBuildInfo(); ok && info.Main.Version != "" && info.Main.Version != "(devel)" {
		fmt.Printf("module: %s\n", info.Main.Version)
	}
	return nil
}

func usage() {
	fmt.Fprint(os.Stderr, `Olhy Tiny Tunnel — message broker

Usage:
  tinytunnel serve [flags]              start the broker and the console
  tinytunnel health                     check a running broker
  tinytunnel topics ls|info|create|rm|purge
  tinytunnel produce <topic> [value]    publish one message
  tinytunnel consume <topic> --group g  consume with a group
  tinytunnel bench <topic>              measure publish throughput and latency
  tinytunnel groups ls|info|reset|rm
  tinytunnel keys ls|create|rm
  tinytunnel version

Remote commands read TINYTUNNEL_URL (default http://127.0.0.1:8080) and
TINYTUNNEL_TOKEN. Run "tinytunnel <command> -h" for the flags of a command.
`)
}
