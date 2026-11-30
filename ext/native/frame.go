package native

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

// maxRequestFrameBytes bounds the invoke frame the node itself builds.
const maxRequestFrameBytes = 64 << 20

var errFrame = errors.New("native: malformed frame")

// encodeFrame returns uint32 big-endian length followed by the JSON body.
func encodeFrame(v any) ([]byte, error) {
	body, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("encode frame: %w", err)
	}
	if len(body) > maxRequestFrameBytes {
		return nil, fmt.Errorf("encode frame: body of %d bytes exceeds %d", len(body), maxRequestFrameBytes)
	}
	out := make([]byte, 4+len(body))
	binary.BigEndian.PutUint32(out, uint32(len(body)))
	copy(out[4:], body)
	return out, nil
}

// decodeSingleFrame parses exactly one frame from data and returns its body.
// The declared length is checked against maxBody before the body is read, and
// any bytes after the frame are an error.
func decodeSingleFrame(data []byte, maxBody int64) ([]byte, error) {
	r := bytes.NewReader(data)
	body, err := readFrame(r, maxBody)
	if err != nil {
		return nil, err
	}
	if r.Len() != 0 {
		return nil, fmt.Errorf("%w: %d trailing bytes after the first frame", errFrame, r.Len())
	}
	return body, nil
}

func readFrame(r io.Reader, maxBody int64) ([]byte, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, fmt.Errorf("%w: short or missing length prefix", errFrame)
	}
	n := int64(binary.BigEndian.Uint32(hdr[:]))
	if n == 0 {
		return nil, fmt.Errorf("%w: empty frame", errFrame)
	}
	if n > maxBody {
		return nil, fmt.Errorf("%w: declared length %d exceeds limit %d", errFrame, n, maxBody)
	}
	body := make([]byte, n)
	if _, err := io.ReadFull(r, body); err != nil {
		return nil, fmt.Errorf("%w: truncated body (want %d bytes)", errFrame, n)
	}
	return body, nil
}

// responseFrame is the guest's reply.
type responseFrame struct {
	Type      string          `json:"type"`
	ID        string          `json:"id"`
	Data      json.RawMessage `json:"data"`
	Code      string          `json:"code"`
	Message   string          `json:"message"`
	Retryable bool            `json:"retryable"`
}

// parseResponse decodes a result or error frame and checks the id echo.
func parseResponse(body []byte, wantID string) (responseFrame, error) {
	var f responseFrame
	if err := json.Unmarshal(body, &f); err != nil {
		return f, fmt.Errorf("%w: invalid JSON: %v", errFrame, err)
	}
	switch f.Type {
	case "result":
		if len(f.Data) == 0 {
			f.Data = json.RawMessage("null")
		}
	case "error":
		if f.Code == "" {
			return f, fmt.Errorf("%w: error frame without code", errFrame)
		}
	default:
		return f, fmt.Errorf("%w: unexpected frame type %q", errFrame, f.Type)
	}
	if f.ID != wantID {
		return f, fmt.Errorf("%w: frame id %q does not match request id %q", errFrame, f.ID, wantID)
	}
	return f, nil
}
