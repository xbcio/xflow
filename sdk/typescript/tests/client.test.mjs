// Behavioural tests for the generated TypeScript SDK.
//
// These tests are intentionally hand-written: the generator owns src/, and
// `make check-sdks` diffs that tree while running this suite. They run directly
// under `node --test` with no npm install by stripping the generated client's
// TypeScript annotations with Node's built-in `module.stripTypeScriptTypes`.

import test from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import { readFile } from "node:fs/promises";
import { stripTypeScriptTypes } from "node:module";

const source = await readFile(new URL("../src/client.ts", import.meta.url), "utf8");
const javascript = stripTypeScriptTypes(source, { mode: "strip" });
const clientModule = await import(
  "data:text/javascript;base64," + Buffer.from(javascript).toString("base64"),
);
const { XFlowClient, XFlowError } = clientModule;

function readBody(request) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    request.on("data", (chunk) => chunks.push(chunk));
    request.on("end", () => resolve(Buffer.concat(chunks)));
    request.on("error", reject);
  });
}

function sendJson(response, status, payload, headers = {}) {
  const body = Buffer.from(JSON.stringify(payload));
  response.writeHead(status, {
    "content-type": "application/json",
    "content-length": body.length,
    ...headers,
  });
  response.end(body);
}

function envelope(data) {
  return {
    success: true,
    code: "200",
    message: "",
    trace_id: "0123456789abcdef0123456789abcdef",
    data,
  };
}

async function withServer(handler, run) {
  const requests = [];
  const server = http.createServer(async (request, response) => {
    const body = await readBody(request);
    const record = {
      method: request.method,
      path: request.url,
      headers: request.headers,
      body,
    };
    requests.push(record);
    try {
      await handler(request, response, record);
    } catch (error) {
      response.destroy(error);
    }
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  try {
    await run(address.port, requests);
  } finally {
    server.close();
    server.closeAllConnections?.();
  }
}

test("bearer auth and JSON round trip", async () => {
  await withServer(
    (request, response) => {
      assert.equal(request.method, "GET");
      assert.equal(request.url, "/v1/current-user");
      sendJson(response, 200, envelope({ subject: "alice", namespace: "default", scopes: [] }));
    },
    async (port, requests) => {
      const client = new XFlowClient(`http://127.0.0.1:${port}`, "tok-123");
      const result = await client.getCurrentUser();
      assert.equal(result.subject, "alice");
      assert.equal(requests[0].headers.authorization, "Bearer tok-123");
    },
  );
});

test("probes do not require auth", async () => {
  await withServer(
    (request, response) => sendJson(response, 200, { status: "ok" }),
    async (port, requests) => {
      const client = new XFlowClient(`http://127.0.0.1:${port}`, "tok-123");
      assert.deepEqual(await client.healthz(), { status: "ok" });
      assert.equal(requests[0].headers.authorization, undefined);
    },
  );
});

test("query and JSON body encoding", async () => {
  await withServer(
    (request, response, record) => {
      if (request.method === "GET") {
        sendJson(response, 200, envelope({ list: [], total: 0 }));
        return;
      }
      assert.equal(request.method, "POST");
      assert.equal(request.url, "/v1/workflows");
      assert.equal(request.headers["idempotency-key"], "key-1");
      assert.equal(request.headers["content-type"], "application/json");
      assert.deepEqual(JSON.parse(record.body.toString("utf8")), { name: "demo", nodes: [] });
      sendJson(response, 200, envelope({ workflow_id: "wf-1" }));
    },
    async (port, requests) => {
      const client = new XFlowClient(`http://127.0.0.1:${port}`);
      await client.listExecutions({
        page: 2,
        pageSize: 5,
        status: ["success", "failed"],
        q: "a b",
      });
      await client.registerWorkflow({
        body: { name: "demo", nodes: [] },
        idempotencyKey: "key-1",
      });

      const url = new URL(requests[0].path, "http://localhost");
      assert.equal(url.pathname, "/v1/executions");
      assert.equal(url.searchParams.get("page"), "2");
      assert.equal(url.searchParams.get("page_size"), "5");
      assert.deepEqual(url.searchParams.getAll("status"), ["success", "failed"]);
      assert.equal(url.searchParams.get("q"), "a b");
    },
  );
});

test("path segments are encoded", async () => {
  await withServer(
    (request, response) => {
      assert.equal(request.url, "/v1/artifacts/sha256%3Aa%20b%2Fc");
      response.writeHead(200, { "content-type": "application/octet-stream", "content-length": 8 });
      response.end(Buffer.from("artifact"));
    },
    async (port) => {
      const client = new XFlowClient(`http://127.0.0.1:${port}`);
      const bytes = await client.getArtifact("sha256:a b/c");
      assert.deepEqual(Buffer.from(bytes), Buffer.from("artifact"));
    },
  );
});

test("XFlowError decodes a 429 envelope", async () => {
  await withServer(
    (request, response) =>
      sendJson(
        response,
        429,
        {
          error: {
            code: "rate_limited",
            message: "slow down",
            retryable: true,
            trace_id: "trace-1",
            details: { bucket: "api" },
          },
        },
        { "retry-after": "3" },
      ),
    async (port) => {
      const client = new XFlowClient(`http://127.0.0.1:${port}`);
      await assert.rejects(client.listWorkflows(), (error) => {
        assert.ok(error instanceof XFlowError);
        assert.equal(error.status, 429);
        assert.equal(error.code, "rate_limited");
        assert.equal(error.message, "slow down");
        assert.equal(error.retryable, true);
        assert.equal(error.traceId, "trace-1");
        assert.deepEqual(error.details, { bucket: "api" });
        assert.equal(error.retryAfter, 3);
        assert.equal(error.paramIssues, undefined);
        return true;
      });
    },
  );
});

test("XFlowError decodes 422 param issues", async () => {
  const issues = [
    {
      node: "pause",
      path: "/parameters/duration",
      code: "required",
      message: "duration is required",
      severity: "error",
    },
  ];
  await withServer(
    (request, response) =>
      sendJson(response, 422, {
        success: false,
        code: "workflow_param_invalid",
        message: "invalid parameters",
        trace_id: "trace-2",
        data: { param_issues: issues },
      }),
    async (port) => {
      const client = new XFlowClient(`http://127.0.0.1:${port}`);
      await assert.rejects(client.registerWorkflow({ body: { name: "demo" } }), (error) => {
        assert.ok(error instanceof XFlowError);
        assert.equal(error.status, 422);
        assert.equal(error.code, "workflow_param_invalid");
        assert.equal(error.retryable, false);
        assert.deepEqual(error.paramIssues, issues);
        return true;
      });
    },
  );
});

test("SSE streaming forwards Last-Event-ID", async () => {
  await withServer(
    (request, response) => {
      assert.equal(request.url, "/v1/executions/e1/events");
      assert.equal(request.headers["last-event-id"], "0");
      assert.equal(request.headers.authorization, "Bearer tok");
      response.writeHead(200, { "content-type": "text/event-stream" });
      response.write(
        'id: 1\nevent: node.claimed\ndata: {"id":"1","type":"node.claimed","execution_id":"e1"}\n\n',
      );
      response.write(": keepalive\n\n");
      response.write(
        'id: 2\nevent: execution.status\ndata: {"id":"2","type":"execution.status","execution_id":"e1"}\n\n',
      );
      response.end();
    },
    async (port) => {
      const client = new XFlowClient(`http://127.0.0.1:${port}`, "tok");
      const frames = [];
      for await (const frame of client.streamExecutionEvents("e1", { lastEventId: "0" })) {
        frames.push(frame);
      }
      assert.deepEqual(
        frames.map((frame) => frame.id),
        ["1", "2"],
      );
      assert.equal(frames[1].type, "execution.status");
    },
  );
});

test("statArtifact returns response headers", async () => {
  await withServer(
    (request, response) => {
      assert.equal(request.method, "HEAD");
      response.writeHead(200, {
        "content-type": "application/octet-stream",
        "x-artifact-digest": "sha256:abc",
        "content-length": "0",
      });
      response.end();
    },
    async (port) => {
      const client = new XFlowClient(`http://127.0.0.1:${port}`);
      const headers = await client.statArtifact("sha256:abc");
      assert.equal(headers["x-artifact-digest"], "sha256:abc");
    },
  );
});
