package main

import (
	"strings"
)

const pythonClientCore = `
class XFlowError(Exception):
    """A non-2xx response from the XFlow API."""

    def __init__(
        self,
        status: int,
        code: str,
        message: str,
        *,
        retryable: bool = False,
        trace_id: str | None = None,
        details: Any = None,
        param_issues: list[dict[str, Any]] | None = None,
        retry_after: int | None = None,
    ) -> None:
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.retryable = retryable
        self.trace_id = trace_id
        self.details = details
        self.param_issues = param_issues
        self.retry_after = retry_after

    @classmethod
    def from_response(cls, error: urllib.error.HTTPError) -> "XFlowError":
        raw = b""
        try:
            raw = error.read()
        except Exception:
            raw = b""
        payload: Any = None
        if raw:
            try:
                payload = json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, ValueError):
                payload = None
        envelope = (
            payload.get("error")
            if isinstance(payload, dict) and isinstance(payload.get("error"), dict)
            else payload
        )
        data = envelope if isinstance(envelope, dict) else {}
        data_payload = data.get("data") if isinstance(data.get("data"), dict) else {}
        retry_after: int | None = None
        header = error.headers.get("Retry-After") if error.headers is not None else None
        if header is not None:
            try:
                retry_after = int(header)
            except (TypeError, ValueError):
                retry_after = None
        if retry_after is None:
            for candidate in (
                data.get("retry_after"),
                data_payload.get("retry_after"),
                data.get("retry_after_seconds"),
                data_payload.get("retry_after_seconds"),
            ):
                if isinstance(candidate, int):
                    retry_after = candidate
                    break
        retryable = data.get("retryable")
        if not isinstance(retryable, bool):
            retryable = error.code == 429 or error.code >= 500
        param_issues = data.get("param_issues") or data_payload.get("param_issues")
        if param_issues is not None and not isinstance(param_issues, list):
            param_issues = None
        trace_id = data.get("trace_id")
        return cls(
            int(error.code),
            str(data.get("code") or f"http_{error.code}"),
            str(data.get("message") or str(error.reason) or f"HTTP {error.code}"),
            retryable=retryable,
            trace_id=trace_id if isinstance(trace_id, str) else None,
            details=data.get("details"),
            param_issues=param_issues,
            retry_after=retry_after,
        )

    def __str__(self) -> str:
        return self.message


def _quote(value: Any) -> str:
    return urllib.parse.quote(str(value), safe="")


def _scalar(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def _query(values: dict[str, Any]) -> str:
    pairs: list[tuple[str, str]] = []
    for key in sorted(values):
        value = values[key]
        if value is None:
            continue
        if isinstance(value, (list, tuple)):
            for item in value:
                if item is not None:
                    pairs.append((key, _scalar(item)))
        else:
            pairs.append((key, _scalar(value)))
    return urllib.parse.urlencode(pairs)


class XFlowClient:
    def __init__(self, base_url: str, token: str | None = None, timeout: float = 30.0) -> None:
        self.base_url = base_url.rstrip("/")
        self.token = token
        self.timeout = timeout

    def _headers(
        self,
        headers: dict[str, Any] | None = None,
        *,
        idempotency_key: str | None = None,
        content_type: str | None = None,
        authenticated: bool = True,
    ) -> dict[str, str]:
        merged: dict[str, str] = {}
        if authenticated and self.token:
            merged["Authorization"] = f"Bearer {self.token}"
        if content_type:
            merged["Content-Type"] = content_type
        if idempotency_key:
            merged["Idempotency-Key"] = idempotency_key
        if headers:
            for key, value in headers.items():
                if value is not None:
                    merged[key] = str(value)
        return merged

    def _request(
        self,
        method: str,
        path: str,
        *,
        query: dict[str, Any] | None = None,
        body: Any = None,
        headers: dict[str, Any] | None = None,
        idempotency_key: str | None = None,
        content_type: str | None = None,
        expect: str = "json",
        authenticated: bool = True,
    ) -> Any:
        url = self.base_url + path
        if query:
            encoded = _query(query)
            if encoded:
                url = url + "?" + encoded
        data: bytes | None = None
        if body is not None:
            if isinstance(body, (bytes, bytearray)):
                data = bytes(body)
                if content_type is None:
                    content_type = "application/octet-stream"
            elif isinstance(body, str):
                data = body.encode("utf-8")
                if content_type is None:
                    content_type = "text/plain; charset=utf-8"
            else:
                data = json.dumps(body, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
                if content_type is None:
                    content_type = "application/json"
        request = urllib.request.Request(url, data=data, method=method)
        for key, value in self._headers(
            headers,
            idempotency_key=idempotency_key,
            content_type=content_type,
            authenticated=authenticated,
        ).items():
            request.add_header(key, value)
        try:
            with urllib.request.urlopen(request, timeout=self.timeout) as response:
                if expect == "headers":
                    return dict(response.headers.items())
                raw = response.read()
                if expect == "bytes":
                    return raw
                if expect == "none" or not raw:
                    return None
                payload = json.loads(raw.decode("utf-8"))
                if isinstance(payload, dict) and payload.get("success") is True and "data" in payload:
                    return payload["data"]
                return payload
        except urllib.error.HTTPError as error:
            raise XFlowError.from_response(error) from None
        except urllib.error.URLError as error:
            raise XFlowError(0, "network_error", str(error.reason), retryable=True) from error

    def _stream(
        self,
        path: str,
        *,
        headers: dict[str, Any] | None = None,
        query: dict[str, Any] | None = None,
        authenticated: bool = True,
    ) -> Iterator[dict[str, Any]]:
        url = self.base_url + path
        if query:
            encoded = _query(query)
            if encoded:
                url = url + "?" + encoded
        request = urllib.request.Request(url, method="GET")
        for key, value in self._headers(headers, authenticated=authenticated).items():
            request.add_header(key, value)
        try:
            response = urllib.request.urlopen(request, timeout=self.timeout)
        except urllib.error.HTTPError as error:
            raise XFlowError.from_response(error) from None
        except urllib.error.URLError as error:
            raise XFlowError(0, "network_error", str(error.reason), retryable=True) from error
        with response:
            data_lines: list[str] = []
            for raw_line in response:
                line = raw_line.decode("utf-8").rstrip("\r\n")
                if line == "":
                    if data_lines:
                        yield json.loads("\n".join(data_lines))
                        data_lines = []
                    continue
                if line.startswith(":"):
                    continue
                field, _, value = line.partition(":")
                if field == "data":
                    data_lines.append(value[1:] if value.startswith(" ") else value)
            if data_lines:
                yield json.loads("\n".join(data_lines))
`

const pythonClientImports = `from __future__ import annotations

import json
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Iterator, Literal, Optional

from .models import *
`

func renderPythonClient(spec *Spec, ops []Operation) string {
	var b strings.Builder
	b.WriteString(pythonClientImports)
	b.WriteString(strings.TrimPrefix(pythonClientCore, "\n"))

	for _, op := range ops {
		b.WriteString("\n    # " + op.Method + " " + op.Path)
		if op.Summary != "" {
			b.WriteString(" -- " + strings.ReplaceAll(op.Summary, "\n", " "))
		}
		b.WriteString("\n")
		if op.OperationID == "streamExecutionEvents" {
			renderPythonSSEMethod(&b, op)
			continue
		}
		renderPythonMethod(&b, spec, op)
	}
	return b.String()
}

func renderPythonSSEMethod(b *strings.Builder, op Operation) {
	b.WriteString("    def stream_execution_events(\n")
	b.WriteString("        self,\n")
	b.WriteString("        execution_id: str,\n")
	b.WriteString("        last_event_id: str | None = None,\n")
	b.WriteString("        *,\n")
	b.WriteString("        x_request_id: str | None = None,\n")
	b.WriteString("    ) -> Iterator[dict[str, Any]]:\n")
	b.WriteString("        return self._stream(\n")
	b.WriteString("            \"/v1/executions/\" + _quote(execution_id) + \"/events\",\n")
	b.WriteString("            headers={\"Last-Event-ID\": last_event_id, \"X-Request-Id\": x_request_id},\n")
	b.WriteString("        )\n")
}

func renderPythonMethod(b *strings.Builder, spec *Spec, op Operation) {
	b.WriteString("    def " + methodName(op) + "(self")

	for _, variable := range pathVariables(op.Path) {
		param := findParam(op.Params, "path", variable)
		varName := pathParamVar(variable)
		typeExpr := "str"
		if param != nil {
			typeExpr = pyType(param.Schema)
		}
		b.WriteString(", " + varName + ": " + typeExpr)
	}

	hasKeyword := false
	addKeyword := func(text string) {
		if !hasKeyword {
			b.WriteString(", *")
			hasKeyword = true
		}
		b.WriteString(", " + text)
	}

	if op.Body != nil {
		bodyType := "Any"
		if op.Body.SameSchema {
			bodyType = pyType(op.Body.Schema)
			if len(op.Body.ContentTypes) > 1 {
				bodyType = "Union[" + bodyType + ", str, bytes]"
			}
		}
		if op.Body.Required {
			addKeyword("body: " + bodyType)
		} else {
			addKeyword("body: Optional[" + bodyType + "] = None")
		}
		if len(op.Body.ContentTypes) > 1 {
			addKeyword("content_type: str | None = None")
		}
	}

	seenVars := map[string]bool{}
	for _, param := range op.Params {
		var varName string
		switch param.In {
		case "query":
			varName = snakeCase(param.Name)
		case "header":
			if strings.EqualFold(param.Name, "Last-Event-ID") {
				continue
			}
			varName = headerParamVar(param.Name)
		default:
			continue
		}
		if seenVars[varName] {
			continue
		}
		seenVars[varName] = true
		typeExpr := pyType(param.Schema)
		if param.Required {
			addKeyword(varName + ": " + typeExpr)
		} else {
			addKeyword(varName + ": Optional[" + typeExpr + "] = None")
		}
	}
	if isMutating(op) && !hasParam(op.Params, "header", "Idempotency-Key") {
		addKeyword("idempotency_key: str | None = None")
	}

	b.WriteString(") -> " + pyReturnType(spec, op) + ":\n")

	b.WriteString("        return self._request(\n")
	b.WriteString("            " + pyString(op.Method) + ",\n")
	b.WriteString("            " + pythonPathExpr(op.Path) + ",\n")
	if query := pythonQueryArg(op); query != "" {
		b.WriteString("            query=" + query + ",\n")
	}
	if op.Body != nil {
		b.WriteString("            body=body,\n")
	}
	if headers := pythonHeaderArg(op); headers != "" {
		b.WriteString("            headers=" + headers + ",\n")
	}
	if isMutating(op) && !hasParam(op.Params, "header", "Idempotency-Key") {
		b.WriteString("            idempotency_key=idempotency_key,\n")
	}
	if op.Body != nil && len(op.Body.ContentTypes) > 1 {
		b.WriteString("            content_type=content_type,\n")
	}
	if !op.Authenticated {
		b.WriteString("            authenticated=False,\n")
	}
	switch responseKind(op) {
	case ResponseBytes:
		b.WriteString("            expect=\"bytes\",\n")
	case ResponseHeaders:
		b.WriteString("            expect=\"headers\",\n")
	case ResponseNone:
		b.WriteString("            expect=\"none\",\n")
	}
	b.WriteString("        )\n")
}

func pythonPathExpr(path string) string {
	var b strings.Builder
	vars := pathVariables(path)
	if len(vars) == 0 {
		return pyString(path)
	}
	b.WriteString("f")
	b.WriteString(pyString(path))
	expr := b.String()
	for _, variable := range vars {
		expr = strings.ReplaceAll(expr, "{"+variable+"}", "{"+"_quote("+pathParamVar(variable)+")"+"}")
	}
	return expr
}

func pythonQueryArg(op Operation) string {
	var pairs []string
	for _, param := range op.Params {
		if param.In != "query" {
			continue
		}
		pairs = append(pairs, pyString(param.Name)+": "+snakeCase(param.Name))
	}
	if len(pairs) == 0 {
		return ""
	}
	return "{" + strings.Join(pairs, ", ") + "}"
}

func pythonHeaderArg(op Operation) string {
	var pairs []string
	for _, param := range op.Params {
		if param.In != "header" {
			continue
		}
		if strings.EqualFold(param.Name, "Last-Event-ID") {
			continue
		}
		pairs = append(pairs, pyString(param.Name)+": "+headerParamVar(param.Name))
	}
	if len(pairs) == 0 {
		return ""
	}
	return "{" + strings.Join(pairs, ", ") + "}"
}

func pyReturnType(spec *Spec, op Operation) string {
	switch responseKind(op) {
	case ResponseBytes:
		return "bytes"
	case ResponseHeaders:
		return "dict[str, str]"
	case ResponseNone:
		return "None"
	case ResponseSSE:
		return "Iterator[dict[str, Any]]"
	}
	if data := spec.responseDataSchema(op); data != nil {
		return pyType(data)
	}
	return "dict[str, Any]"
}

func isMutating(op Operation) bool {
	switch op.Method {
	case "POST", "PUT", "PATCH", "DELETE":
		return true
	default:
		return false
	}
}

func findParam(params []Param, in, name string) *Param {
	for i := range params {
		if params[i].In == in && params[i].Name == name {
			return &params[i]
		}
	}
	return nil
}

func hasParam(params []Param, in, name string) bool {
	return findParam(params, in, name) != nil
}
