# XFlow Python SDK

Generated from `api/openapi/xflow-v1.yaml` by `scripts/sdkgen`. Do not edit
the generated files by hand; run `make gen-sdks` instead.

The package is dependency-free (Python 3.10+) and speaks the same /v1 HTTP
contract as the server.

## Install

```bash
pip install -e sdk/python
```

## Use

```python
from xflow_sdk import XFlowClient, XFlowError

client = XFlowClient("http://127.0.0.1:8080", token="...")
workflows = client.list_workflows(page_size=10)
execution = client.execute_registered_workflow(
    "wf-123",
    body={"params": {"order_id": "A-1"}},
    idempotency_key="order-A-1",
)
for event in client.stream_execution_events(execution["execution_id"]):
    print(event["type"], event.get("node"))

try:
    client.get_workflow("missing")
except XFlowError as err:
    print(err.status, err.code, err.retryable, err.trace_id)
```

JSON methods return the envelope's `data` payload. Raw-byte endpoints
(`get_supply`, `get_artifact`) return `bytes`; `stat_artifact` returns
the response headers. `stream_execution_events` yields one parsed JSON object
per SSE `data:` frame and forwards `last_event_id` as `Last-Event-ID`.

Run the tests with:

```bash
python3 -m unittest discover -s sdk/python/tests -v
```
