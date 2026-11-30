package native

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"
)

func TestFrameRoundTrip(t *testing.T) {
	frame, err := encodeFrame(map[string]any{"type": "result", "id": "1", "data": map[string]any{"a": 1}})
	if err != nil {
		t.Fatal(err)
	}
	if got := binary.BigEndian.Uint32(frame); int(got) != len(frame)-4 {
		t.Fatalf("length prefix %d, body %d", got, len(frame)-4)
	}
	body, err := decodeSingleFrame(frame, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := parseResponse(body, "1")
	if err != nil || resp.Type != "result" || string(resp.Data) != `{"a":1}` {
		t.Fatalf("resp=%+v err=%v", resp, err)
	}
}

func TestFrameRejects(t *testing.T) {
	huge := make([]byte, 4)
	binary.BigEndian.PutUint32(huge, 1<<31)
	good, _ := encodeFrame(map[string]any{"type": "result", "id": "1"})
	cases := map[string][]byte{
		"oversized length (no body needed)": huge,
		"over limit":                        append(binary.BigEndian.AppendUint32(nil, 11), bytes.Repeat([]byte("x"), 11)...),
		"zero length":                       {0, 0, 0, 0},
		"missing prefix":                    {0, 0},
		"truncated body":                    append(binary.BigEndian.AppendUint32(nil, 10), 'a'),
		"trailing bytes":                    append(append([]byte{}, good...), 0),
		"two frames":                        append(append([]byte{}, good...), good...),
	}
	for name, data := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := decodeSingleFrame(data, 10); !errors.Is(err, errFrame) {
				t.Fatalf("err = %v, want errFrame", err)
			}
		})
	}
}

func TestParseResponseRejects(t *testing.T) {
	for name, body := range map[string]string{
		"not json":      `nope`,
		"bad type":      `{"type":"invoke","id":"1"}`,
		"wrong id":      `{"type":"result","id":"2","data":{}}`,
		"error no code": `{"type":"error","id":"1","message":"x"}`,
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := parseResponse([]byte(body), "1"); !errors.Is(err, errFrame) {
				t.Fatalf("err = %v", err)
			}
		})
	}
}
