package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log"
)

// maxStdioLineBytes bounds one newline-delimited JSON-RPC message. Tool
// arguments can be large (a params object), but not unbounded: an attacker on
// the other end of the pipe must not be able to grow the process by writing.
const maxStdioLineBytes = 4 << 20

// serveStdio runs the newline-delimited JSON-RPC transport. stdout carries only
// protocol messages; every diagnostic goes to the logger (stderr).
func serveStdio(ctx context.Context, s *server, stdin io.Reader, stdout io.Writer, logger *log.Logger) error {
	if closer, ok := stdin.(io.Closer); ok {
		go func() {
			<-ctx.Done()
			_ = closer.Close()
		}()
	}

	scanner := bufio.NewScanner(stdin)
	scanner.Buffer(make([]byte, 64<<10), maxStdioLineBytes)
	writer := bufio.NewWriter(stdout)

	for scanner.Scan() {
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		resp := s.handle(ctx, append([]byte(nil), line...), s.cfg.apiToken)
		if resp == nil {
			continue
		}
		encoded, err := json.Marshal(resp)
		if err != nil {
			logger.Printf("encode response: %v", err)
			continue
		}
		if _, err := writer.Write(append(encoded, '\n')); err != nil {
			return err
		}
		if err := writer.Flush(); err != nil {
			return err
		}
	}
	if err := scanner.Err(); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	return nil
}
