package main

import (
	"strings"
)

const typescriptClientCore = `
export interface XFlowErrorOptions {
  retryable?: boolean;
  traceId?: string;
  details?: unknown;
  paramIssues?: ParamIssue[];
  retryAfter?: number;
}

export class XFlowError extends Error {
  readonly status: number;
  readonly code: string;
  readonly retryable: boolean;
  readonly traceId?: string;
  readonly details?: unknown;
  readonly paramIssues?: ParamIssue[];
  readonly retryAfter?: number;

  constructor(status: number, code: string, message: string, options: XFlowErrorOptions = {}) {
    super(message);
    this.name = "XFlowError";
    this.status = status;
    this.code = code;
    this.retryable = options.retryable ?? false;
    this.traceId = options.traceId;
    this.details = options.details;
    this.paramIssues = options.paramIssues;
    this.retryAfter = options.retryAfter;
  }

  static async fromResponse(response: Response): Promise<XFlowError> {
    let payload: unknown;
    try {
      const text = await response.text();
      payload = text ? JSON.parse(text) : undefined;
    } catch {
      payload = undefined;
    }
    const record = payload !== null && typeof payload === "object" ? (payload as Record<string, unknown>) : {};
    const nested = record.error;
    const envelope =
      nested !== null && typeof nested === "object" ? (nested as Record<string, unknown>) : record;
    const dataPayload =
      envelope.data !== null && typeof envelope.data === "object"
        ? (envelope.data as Record<string, unknown>)
        : {};
    let retryAfter: number | undefined;
    const header = response.headers.get("Retry-After");
    if (header !== null && header.trim() !== "") {
      const parsed = Number.parseInt(header, 10);
      if (!Number.isNaN(parsed)) {
        retryAfter = parsed;
      }
    }
    if (retryAfter === undefined) {
      for (const candidate of [
        envelope.retry_after,
        dataPayload.retry_after,
        envelope.retry_after_seconds,
        dataPayload.retry_after_seconds,
      ]) {
        if (typeof candidate === "number") {
          retryAfter = candidate;
          break;
        }
      }
    }
    const retryable =
      typeof envelope.retryable === "boolean"
        ? envelope.retryable
        : response.status === 429 || response.status >= 500;
    const paramIssues = envelope.param_issues ?? dataPayload.param_issues;
    return new XFlowError(
      response.status,
      String(envelope.code ?? ` + "`" + `http_${response.status}` + "`" + `),
      String(envelope.message ?? response.statusText ?? ` + "`" + `HTTP ${response.status}` + "`" + `),
      {
        retryable,
        traceId: typeof envelope.trace_id === "string" ? envelope.trace_id : undefined,
        details: envelope.details,
        paramIssues: Array.isArray(paramIssues) ? (paramIssues as ParamIssue[]) : undefined,
        retryAfter,
      },
    );
  }
}

export interface RequestOptions {
  query?: Record<string, unknown>;
  body?: unknown;
  headers?: Record<string, string | undefined>;
  idempotencyKey?: string;
  contentType?: string;
  expect?: "json" | "bytes" | "headers" | "none";
  authenticated?: boolean;
}

function scalar(value: unknown): string {
  if (typeof value === "boolean") {
    return value ? "true" : "false";
  }
  return String(value);
}

function encodeQuery(values: Record<string, unknown>): string {
  const params = new URLSearchParams();
  for (const key of Object.keys(values).sort()) {
    const value = values[key];
    if (value === undefined || value === null) {
      continue;
    }
    if (Array.isArray(value)) {
      for (const item of value) {
        if (item !== undefined && item !== null) {
          params.append(key, scalar(item));
        }
      }
    } else {
      params.append(key, scalar(value));
    }
  }
  return params.toString();
}

export class XFlowClient {
  readonly baseUrl: string;
  readonly token?: string;
  readonly timeoutSeconds: number;

  constructor(baseUrl: string, token?: string, timeoutSeconds = 30.0) {
    this.baseUrl = baseUrl.replace(/\/+$/, "");
    this.token = token;
    this.timeoutSeconds = timeoutSeconds;
  }

  private buildHeaders(
    headers?: Record<string, string | undefined>,
    idempotencyKey?: string,
    contentType?: string,
    authenticated = true,
  ): Record<string, string> {
    const merged: Record<string, string> = {};
    if (authenticated && this.token) {
      merged.Authorization = ` + "`" + `Bearer ${this.token}` + "`" + `;
    }
    if (idempotencyKey) {
      merged["Idempotency-Key"] = idempotencyKey;
    }
    if (contentType) {
      merged["Content-Type"] = contentType;
    }
    if (headers) {
      for (const [key, value] of Object.entries(headers)) {
        if (value !== undefined) {
          merged[key] = value;
        }
      }
    }
    return merged;
  }

  private async send(method: string, path: string, options: RequestOptions = {}): Promise<Response> {
    const query = options.query ? encodeQuery(options.query) : "";
    const url = this.baseUrl + path + (query ? ` + "`" + `?${query}` + "`" + ` : "");
    const headers = this.buildHeaders(
      options.headers,
      options.idempotencyKey,
      options.contentType,
      options.authenticated !== false,
    );
    let body: BodyInit | undefined;
    if (options.body !== undefined && options.body !== null) {
      if (typeof options.body === "string") {
        body = options.body;
        headers["Content-Type"] ??= "text/plain; charset=utf-8";
      } else if (options.body instanceof Uint8Array) {
        body = options.body as unknown as BodyInit;
        headers["Content-Type"] ??= "application/octet-stream";
      } else if (options.body instanceof ArrayBuffer) {
        body = options.body as BodyInit;
        headers["Content-Type"] ??= "application/octet-stream";
      } else {
        body = JSON.stringify(options.body);
        headers["Content-Type"] ??= "application/json";
      }
    }
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), this.timeoutSeconds * 1000);
    let response: Response;
    try {
      response = await fetch(url, { method, headers, body, signal: controller.signal });
    } catch (error) {
      if (error instanceof Error && error.name === "AbortError") {
        throw new XFlowError(0, "timeout", ` + "`" + `request timed out after ${this.timeoutSeconds}s` + "`" + `, {
          retryable: true,
        });
      }
      throw new XFlowError(0, "network_error", error instanceof Error ? error.message : String(error), {
        retryable: true,
      });
    } finally {
      clearTimeout(timer);
    }
    if (!response.ok) {
      throw await XFlowError.fromResponse(response);
    }
    return response;
  }

  private async request(method: string, path: string, options: RequestOptions = {}): Promise<any> {
    const response = await this.send(method, path, options);
    const expect = options.expect ?? "json";
    if (expect === "headers") {
      return Object.fromEntries(response.headers.entries());
    }
    if (expect === "bytes") {
      return new Uint8Array(await response.arrayBuffer());
    }
    if (expect === "none" || response.status === 204) {
      return undefined;
    }
    const text = await response.text();
    if (!text) {
      return undefined;
    }
    let payload: unknown;
    try {
      payload = JSON.parse(text);
    } catch {
      return text;
    }
    if (payload !== null && typeof payload === "object") {
      const record = payload as Record<string, unknown>;
      if (record.success === true && "data" in record) {
        return record.data;
      }
    }
    return payload;
  }
`

func renderTypeScriptClient(spec *Spec, ops []Operation) string {
	var b strings.Builder
	b.WriteString("import type {\n")
	for _, name := range sortedKeys(spec.Schemas) {
		b.WriteString("  " + name + ",\n")
	}
	b.WriteString("} from \"./types.js\";\n")
	b.WriteString(strings.TrimPrefix(typescriptClientCore, "\n"))

	for _, op := range ops {
		b.WriteString("\n  // " + op.Method + " " + op.Path)
		if op.Summary != "" {
			b.WriteString(" -- " + strings.ReplaceAll(op.Summary, "\n", " "))
		}
		b.WriteString("\n")
		if op.OperationID == "streamExecutionEvents" {
			renderTypeScriptSSEMethod(&b, op)
			continue
		}
		renderTypeScriptMethod(&b, spec, op)
	}
	b.WriteString("}\n")
	return b.String()
}

func renderTypeScriptSSEMethod(b *strings.Builder, op Operation) {
	b.WriteString("  async *streamExecutionEvents(\n")
	b.WriteString("    executionId: string,\n")
	b.WriteString("    opts: { lastEventId?: string; xRequestId?: string } = {},\n")
	b.WriteString("  ): AsyncGenerator<ExecutionStreamEvent, void, void> {\n")
	b.WriteString("    const response = await this.send(\n")
	b.WriteString("      \"GET\",\n")
	b.WriteString("      \"/v1/executions/\" + encodeURIComponent(String(executionId)) + \"/events\",\n")
	b.WriteString("      { headers: { \"Last-Event-ID\": opts.lastEventId, \"X-Request-Id\": opts.xRequestId } },\n")
	b.WriteString("    );\n")
	b.WriteString("    if (response.body === null) {\n")
	b.WriteString("      return;\n")
	b.WriteString("    }\n")
	b.WriteString("    const reader = response.body.getReader();\n")
	b.WriteString("    const decoder = new TextDecoder();\n")
	b.WriteString("    let buffer = \"\";\n")
	b.WriteString("    let dataLines: string[] = [];\n")
	b.WriteString("    try {\n")
	b.WriteString("      while (true) {\n")
	b.WriteString("        const { value, done } = await reader.read();\n")
	b.WriteString("        if (done) {\n")
	b.WriteString("          break;\n")
	b.WriteString("        }\n")
	b.WriteString("        buffer += decoder.decode(value, { stream: true });\n")
	b.WriteString("        let newline = buffer.indexOf(\"\\n\");\n")
	b.WriteString("        while (newline >= 0) {\n")
	b.WriteString("          let line = buffer.slice(0, newline);\n")
	b.WriteString("          buffer = buffer.slice(newline + 1);\n")
	b.WriteString("          if (line.endsWith(\"\\r\")) {\n")
	b.WriteString("            line = line.slice(0, -1);\n")
	b.WriteString("          }\n")
	b.WriteString("          if (line === \"\") {\n")
	b.WriteString("            if (dataLines.length > 0) {\n")
	b.WriteString("              yield JSON.parse(dataLines.join(\"\\n\")) as ExecutionStreamEvent;\n")
	b.WriteString("              dataLines = [];\n")
	b.WriteString("            }\n")
	b.WriteString("          } else if (!line.startsWith(\":\")) {\n")
	b.WriteString("            const colon = line.indexOf(\":\");\n")
	b.WriteString("            const field = colon < 0 ? line : line.slice(0, colon);\n")
	b.WriteString("            let text = colon < 0 ? \"\" : line.slice(colon + 1);\n")
	b.WriteString("            if (text.startsWith(\" \")) {\n")
	b.WriteString("              text = text.slice(1);\n")
	b.WriteString("            }\n")
	b.WriteString("            if (field === \"data\") {\n")
	b.WriteString("              dataLines.push(text);\n")
	b.WriteString("            }\n")
	b.WriteString("          }\n")
	b.WriteString("          newline = buffer.indexOf(\"\\n\");\n")
	b.WriteString("        }\n")
	b.WriteString("      }\n")
	b.WriteString("      buffer += decoder.decode();\n")
	b.WriteString("      if (buffer.startsWith(\"data:\")) {\n")
	b.WriteString("        let text = buffer.slice(5);\n")
	b.WriteString("        if (text.startsWith(\" \")) {\n")
	b.WriteString("          text = text.slice(1);\n")
	b.WriteString("        }\n")
	b.WriteString("        dataLines.push(text);\n")
	b.WriteString("      }\n")
	b.WriteString("      if (dataLines.length > 0) {\n")
	b.WriteString("        yield JSON.parse(dataLines.join(\"\\n\")) as ExecutionStreamEvent;\n")
	b.WriteString("      }\n")
	b.WriteString("    } finally {\n")
	b.WriteString("      reader.releaseLock();\n")
	b.WriteString("    }\n")
	b.WriteString("  }\n")
}

type tsField struct {
	name     string
	typeExpr string
	optional bool
}

func renderTypeScriptMethod(b *strings.Builder, spec *Spec, op Operation) {
	b.WriteString("  async " + tsMethodName(op) + "(")

	var args []string
	for _, variable := range pathVariables(op.Path) {
		param := findParam(op.Params, "path", variable)
		typeExpr := "string"
		if param != nil {
			typeExpr = tsType(param.Schema)
		}
		args = append(args, camelCase(pathParamVar(variable))+": "+typeExpr)
	}

	var fields []tsField
	if op.Body != nil {
		bodyType := "unknown"
		if op.Body.SameSchema {
			bodyType = tsType(op.Body.Schema)
			if len(op.Body.ContentTypes) > 1 {
				bodyType = bodyType + " | string | Uint8Array"
			}
		}
		fields = append(fields, tsField{name: "body", typeExpr: bodyType, optional: !op.Body.Required})
		if len(op.Body.ContentTypes) > 1 {
			fields = append(fields, tsField{name: "contentType", typeExpr: "string", optional: true})
		}
	}
	seen := map[string]bool{}
	for _, param := range op.Params {
		var name, typeExpr string
		switch param.In {
		case "query":
			name = camelCase(param.Name)
			typeExpr = tsType(param.Schema)
		case "header":
			if strings.EqualFold(param.Name, "Last-Event-ID") {
				continue
			}
			name = camelCase(headerParamVar(param.Name))
			typeExpr = tsType(param.Schema)
		default:
			continue
		}
		if seen[name] {
			continue
		}
		seen[name] = true
		fields = append(fields, tsField{name: name, typeExpr: typeExpr, optional: !param.Required})
	}
	if isMutating(op) && !hasParam(op.Params, "header", "Idempotency-Key") {
		fields = append(fields, tsField{name: "idempotencyKey", typeExpr: "string", optional: true})
	}

	requiredOpts := false
	for _, field := range fields {
		if !field.optional {
			requiredOpts = true
			break
		}
	}
	if len(fields) > 0 {
		var parts []string
		for _, field := range fields {
			marker := ""
			if field.optional {
				marker = "?"
			}
			parts = append(parts, field.name+marker+": "+field.typeExpr)
		}
		optText := "opts: { " + strings.Join(parts, "; ") + " }"
		if !requiredOpts {
			optText += " = {}"
		}
		args = append(args, optText)
	}

	b.WriteString(strings.Join(args, ", ") + "): Promise<" + tsReturnType(spec, op) + "> {\n")

	var callArgs []string
	if query := tsQueryArg(op); query != "" {
		callArgs = append(callArgs, "query: "+query)
	}
	if op.Body != nil {
		callArgs = append(callArgs, "body: opts.body")
	}
	if headers := tsHeaderArg(op); headers != "" {
		callArgs = append(callArgs, "headers: "+headers)
	}
	if isMutating(op) && !hasParam(op.Params, "header", "Idempotency-Key") {
		callArgs = append(callArgs, "idempotencyKey: opts.idempotencyKey")
	}
	if op.Body != nil && len(op.Body.ContentTypes) > 1 {
		callArgs = append(callArgs, "contentType: opts.contentType")
	}
	if !op.Authenticated {
		callArgs = append(callArgs, "authenticated: false")
	}
	switch responseKind(op) {
	case ResponseBytes:
		callArgs = append(callArgs, "expect: \"bytes\"")
	case ResponseHeaders:
		callArgs = append(callArgs, "expect: \"headers\"")
	case ResponseNone:
		callArgs = append(callArgs, "expect: \"none\"")
	}

	if len(callArgs) == 0 {
		b.WriteString("    return this.request(" + tsString(op.Method) + ", " + tsPathExpr(op.Path) + ");\n")
	} else {
		b.WriteString("    return this.request(" + tsString(op.Method) + ", " + tsPathExpr(op.Path) + ", {\n")
		for _, arg := range callArgs {
			b.WriteString("      " + arg + ",\n")
		}
		b.WriteString("    });\n")
	}
	b.WriteString("  }\n")
}

func tsPathExpr(path string) string {
	vars := pathVariables(path)
	if len(vars) == 0 {
		return tsString(path)
	}
	expr := path
	for _, variable := range vars {
		expr = strings.ReplaceAll(expr, "{"+variable+"}", "${encodeURIComponent(String("+camelCase(pathParamVar(variable))+"))}")
	}
	return "`" + expr + "`"
}

func tsQueryArg(op Operation) string {
	var pairs []string
	for _, param := range op.Params {
		if param.In != "query" {
			continue
		}
		pairs = append(pairs, tsProperty(param.Name)+": opts."+camelCase(param.Name))
	}
	if len(pairs) == 0 {
		return ""
	}
	return "{ " + strings.Join(pairs, ", ") + " }"
}

func tsHeaderArg(op Operation) string {
	var pairs []string
	for _, param := range op.Params {
		if param.In != "header" {
			continue
		}
		if strings.EqualFold(param.Name, "Last-Event-ID") {
			continue
		}
		pairs = append(pairs, tsString(param.Name)+": opts."+camelCase(headerParamVar(param.Name)))
	}
	if len(pairs) == 0 {
		return ""
	}
	return "{ " + strings.Join(pairs, ", ") + " }"
}

func tsReturnType(spec *Spec, op Operation) string {
	switch responseKind(op) {
	case ResponseBytes:
		return "Uint8Array"
	case ResponseHeaders:
		return "Record<string, string>"
	case ResponseNone:
		return "void"
	case ResponseSSE:
		return "AsyncGenerator<ExecutionStreamEvent, void, void>"
	}
	if data := spec.responseDataSchema(op); data != nil {
		return tsType(data)
	}
	return "unknown"
}

func tsString(s string) string {
	return pyString(s)
}
