package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"

	"github.com/Yakshith15/GFS/internal/client"
	"github.com/Yakshith15/GFS/internal/common"
)

const usage = `usage: gfs [-master addr] [-chunk-size bytes] <command>

commands:
  put <local> <remote>   copy a local file into GFS (fails if <remote> exists)
  get <remote> <local>   copy a GFS file to a local file (overwrites <local>)
  ls                     list GFS files
`

var argCounts = map[string]int{"put": 2, "get": 2, "ls": 0}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fset := flag.NewFlagSet("gfs", flag.ContinueOnError)
	fset.SetOutput(stderr)
	fset.Usage = func() { fmt.Fprint(stderr, usage) }
	master := fset.String("master", "master:7000", "master address")
	chunkSize := fset.Uint64("chunk-size", common.DefaultChunkSize, "chunk size in bytes; must match the chunkservers")
	if err := fset.Parse(args); err != nil {
		return 2
	}

	rest := fset.Args()
	if len(rest) == 0 {
		fmt.Fprint(stderr, usage)
		return 2
	}
	cmd, cmdArgs := rest[0], rest[1:]
	want, ok := argCounts[cmd]
	if !ok {
		fmt.Fprintf(stderr, "gfs: unknown command %q\n%s", cmd, usage)
		return 2
	}
	if len(cmdArgs) != want {
		fmt.Fprintf(stderr, "gfs: %s takes %d arguments, got %d\n%s", cmd, want, len(cmdArgs), usage)
		return 2
	}

	cfg := client.DefaultConfig(*master)
	cfg.ChunkSize = *chunkSize
	c, err := client.New(cfg)
	if err != nil {
		fmt.Fprintf(stderr, "gfs: %v\n", err)
		return 1
	}
	defer c.Close()

	switch cmd {
	case "put":
		err = put(ctx, c, *chunkSize, cmdArgs[0], cmdArgs[1], stdout)
	case "get":
		err = get(ctx, c, *chunkSize, cmdArgs[0], cmdArgs[1], stdout)
	case "ls":
		err = ls(ctx, c, stdout)
	}
	if err != nil {
		fmt.Fprintf(stderr, "gfs: %v\n", err)
		return 1
	}
	return 0
}
