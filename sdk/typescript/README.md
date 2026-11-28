# XFlow TypeScript SDK

Generated from `api/openapi/xflow-v1.yaml` by `scripts/sdkgen`. Do not edit
the generated files by hand; run `make gen-sdks` instead.

The SDK has zero runtime dependencies: it uses the platform `fetch`,
`ReadableStream`, and `TextDecoder`.

## Use

```ts
import { XFlowClient, XFlowError, type ExecutionDetail } from "@xflow/sdk";

const client = new XFlowClient("http://127.0.0.1:8080", "token");

const workflows = await client.listWorkflows({ pageSize: 10 });
const execution = await client.executeRegisteredWorkflow("wf-123", {
  body: { params: { order_id: "A-1" } },
  idempotencyKey: "order-A-1",
});

for await (const event of client.streamExecutionEvents(execution.execution_id)) {
  console.log(event.type, event.node);
}

try {
  await client.getWorkflow("missing");
} catch (error) {
  if (error instanceof XFlowError) {
    console.log(error.status, error.code, error.retryable, error.traceId);
  }
}
```

JSON methods resolve to the envelope's `data` payload. Raw-byte
endpoints (`getSupply`, `getArtifact`) resolve to `Uint8Array`;
`statArtifact` resolves to the response headers.
`streamExecutionEvents` is an async generator over parsed SSE `data:`
frames and forwards `lastEventId` as `Last-Event-ID`.

Run the tests directly, with no install step (the suite uses Node's built-in
type stripping, so Node 22.13+ is required for the test run):

```bash
node --test sdk/typescript/tests/client.test.mjs
```
