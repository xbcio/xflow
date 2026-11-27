// Package main implements xflow-mcp, the invoke-only Model Context Protocol
// server for XFlow.
//
// It is deliberately a thin, dependency-free facade over the public HTTP API:
// the SDK's xflow.Remote is the only client, stdio is the default transport,
// and the optional Streamable HTTP transport is loopback-only and
// authenticated. No workflow definition can be written by an agent through
// this server.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}

// run is the testable entry point. It never calls os.Exit.
func run(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	logger := log.New(stderr, "xflow-mcp: ", log.LstdFlags)

	cfg, err := parseConfig(args, os.Getenv, stderr)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		fmt.Fprintf(stderr, "xflow-mcp: %v\n", err)
		return 2
	}
	if cfg.showVersion {
		fmt.Fprintf(stdout, "%s %s\n", serverName, serverVersion)
		return 0
	}

	rt, err := prepareRuntime(cfg, os.Getenv)
	if err != nil {
		fmt.Fprintf(stderr, "xflow-mcp: %v\n", err)
		return 2
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	srv := newServer(rt, logger)

	if rt.httpAddr == "" {
		logger.Printf("serving MCP over stdio against %s", rt.api)
		if err := serveStdio(ctx, srv, stdin, stdout, logger); err != nil {
			logger.Printf("stdio transport failed: %v", err)
			return 1
		}
		return 0
	}

	handler := newHTTPTransport(srv, logger, rt.allowedOrigins, rt.passthroughAuth, rt.httpToken)
	if err := serveHTTP(ctx, rt.httpAddr, handler, logger); err != nil {
		logger.Printf("http transport failed: %v", err)
		return 1
	}
	return 0
}
