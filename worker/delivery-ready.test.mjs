import assert from "node:assert/strict";
import test from "node:test";
import deliveryReady from "./delivery-ready.js";

function session(getActiveTools) {
  let input;
  deliveryReady({
    getActiveTools,
    on(event, handler) {
      assert.equal(event, "input");
      input = handler;
    },
  });
  return input;
}

test("waits for delivery in this session even when other MCP tools are active", async () => {
  let calls = 0;
  const input = session(() => ++calls === 1
    ? ["mcp__other__scaffold_tasks"]
    : ["mcp__delivery__scaffold_tasks"]);
  assert.equal((await input()).action, "continue");
  assert.equal(calls, 2);
});

test("consumes the prompt and fails the worker on timeout", async (t) => {
  const prior = process.exitCode;
  const error = t.mock.method(console, "error", () => {});
  t.mock.method(performance, "now", () => 60_000).mock.mockImplementationOnce(() => 0);
  try {
    assert.equal((await session(() => [])()).action, "handled");
    assert.equal(process.exitCode, 1);
    assert.match(error.mock.calls[0].arguments[0], /Delivery MCP/);
  } finally {
    process.exitCode = prior;
  }
});
