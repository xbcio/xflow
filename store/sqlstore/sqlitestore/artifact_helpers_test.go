package sqlitestore

import (
	"bytes"
	"encoding/base64"
)

func b64(b []byte) string { return base64.StdEncoding.EncodeToString(b) }

type sink struct{ b []byte }

func (s *sink) Write(p []byte) (int, error) { s.b = append(s.b, p...); return len(p), nil }

func bytesReader(b []byte) *bytes.Reader { return bytes.NewReader(b) }
