package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// apiClient is the small shared HTTP helper for routes the SDK's Remote does
// not model: management-plane operations, schedule overlays, and the few
// user-face routes with query parameters Remote does not expose.
type apiClient struct {
	base           string
	token          string
	requestTimeout time.Duration
	http           *http.Client
}

func newAPIClient(base, token string, timeout time.Duration) *apiClient {
	return &apiClient{
		base:           strings.TrimRight(base, "/"),
		token:          token,
		requestTimeout: timeout,
		http:           &http.Client{},
	}
}

type apiEnvelope struct {
	Success   *bool           `json:"success"`
	Code      string          `json:"code"`
	Message   string          `json:"message"`
	Data      json.RawMessage `json:"data"`
	Retryable *bool           `json:"retryable,omitempty"`
	TraceID   string          `json:"trace_id,omitempty"`
	Details   json.RawMessage `json:"details,omitempty"`
}

type apiError struct {
	Status    int
	Code      string
	Message   string
	Retryable bool
	TraceID   string
	Details   any
}

func (e *apiError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return fmt.Sprintf("API status %d", e.Status)
}

func (c *apiClient) get(ctx context.Context, path string, query url.Values) (any, error) {
	return c.call(ctx, http.MethodGet, path, query, nil, nil)
}

func (c *apiClient) post(ctx context.Context, path string, body any, headers map[string]string) (any, error) {
	return c.call(ctx, http.MethodPost, path, nil, body, headers)
}

func (c *apiClient) put(ctx context.Context, path string, body any, headers map[string]string) (any, error) {
	return c.call(ctx, http.MethodPut, path, nil, body, headers)
}

func (c *apiClient) patch(ctx context.Context, path string, body any, headers map[string]string) (any, error) {
	return c.call(ctx, http.MethodPatch, path, nil, body, headers)
}

func (c *apiClient) delete(ctx context.Context, path string, headers map[string]string) (any, error) {
	return c.call(ctx, http.MethodDelete, path, nil, nil, headers)
}

func (c *apiClient) call(ctx context.Context, method, path string, query url.Values, body any, headers map[string]string) (any, error) {
	raw, _, err := c.callRaw(ctx, method, path, query, body, headers)
	if err != nil {
		return nil, err
	}
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var out any
	if err := dec.Decode(&out); err != nil {
		return nil, &cliError{Code: exitServer, Kind: "decode_error", Message: "decode API response: " + err.Error(), Cause: err}
	}
	return out, nil
}

func (c *apiClient) callRaw(ctx context.Context, method, path string, query url.Values, body any, headers map[string]string) (json.RawMessage, int, error) {
	if c.requestTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.requestTimeout)
		defer cancel()
	}
	var reader io.Reader
	if body != nil {
		payload, err := json.Marshal(body)
		if err != nil {
			return nil, 0, fmt.Errorf("encode request body: %w", err)
		}
		reader = bytes.NewReader(payload)
	}
	endpoint := c.base + path
	if len(query) > 0 {
		endpoint += "?" + query.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, reader)
	if err != nil {
		return nil, 0, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "xflow-cli/"+cliVersion)
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	for k, v := range headers {
		if v != "" {
			req.Header.Set(k, v)
		}
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, 0, fromRemoteError(err)
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
	if err != nil {
		return nil, resp.StatusCode, fromRemoteError(err)
	}
	if resp.StatusCode == http.StatusNoContent || len(data) == 0 {
		return nil, resp.StatusCode, nil
	}
	var env apiEnvelope
	decoded := json.Unmarshal(data, &env) == nil && (env.Success != nil || env.Code != "")
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		if decoded {
			return nil, resp.StatusCode, &cliError{
				Code:      httpStatusExit(resp.StatusCode),
				Kind:      firstNonEmpty(env.Code, "http_error"),
				Message:   firstNonEmpty(env.Message, http.StatusText(resp.StatusCode)),
				Retryable: retryableFrom(resp.StatusCode, env.Retryable),
				TraceID:   env.TraceID,
				Details:   decodeDetails(env.Details),
				Hint:      hintForStatus(resp.StatusCode, env.Code),
			}
		}
		return nil, resp.StatusCode, &cliError{
			Code:      httpStatusExit(resp.StatusCode),
			Kind:      "http_error",
			Message:   fmt.Sprintf("%s %s: HTTP %d", method, path, resp.StatusCode),
			Retryable: resp.StatusCode >= 500,
			Hint:      hintForStatus(resp.StatusCode, ""),
		}
	}
	if !decoded {
		return nil, resp.StatusCode, &cliError{
			Code:    exitServer,
			Kind:    "non_envelope_response",
			Message: fmt.Sprintf("%s %s returned a non-envelope response", method, path),
		}
	}
	if env.Success != nil && !*env.Success {
		return nil, resp.StatusCode, &cliError{
			Code:      httpStatusExit(resp.StatusCode),
			Kind:      firstNonEmpty(env.Code, "request_failed"),
			Message:   firstNonEmpty(env.Message, "request failed"),
			Retryable: retryableFrom(resp.StatusCode, env.Retryable),
			TraceID:   env.TraceID,
			Details:   decodeDetails(env.Details),
		}
	}
	return env.Data, resp.StatusCode, nil
}

func retryableFrom(status int, explicit *bool) bool {
	if explicit != nil {
		return *explicit
	}
	return status == http.StatusTooManyRequests || status >= 500
}

func decodeDetails(raw json.RawMessage) any {
	if len(raw) == 0 {
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var out any
	if err := dec.Decode(&out); err != nil {
		return string(raw)
	}
	return out
}
