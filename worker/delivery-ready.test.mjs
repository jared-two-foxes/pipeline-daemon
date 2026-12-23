import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import deliveryReady from "./delivery-ready.js";

function session(getActiveTools) {
  let input;
  deliveryReady({
    registerTool(tool) { assert.equal(tool.name, "request_human_input"); },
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
    : ["mcp__delivery__scaffold_tasks", "mcp__delivery__delivery_next", "request_human_input"]);
  assert.equal((await input()).action, "continue");
  assert.equal(calls, 2);
});

test("consumes the prompt and fails the worker on timeout", async (t) => {
  const prior = process.exitCode;
  const error = t.mock.method(console, "error", () => {});
  t.mock.method(performance, "now", () => 60_000).mock.mockImplementationOnce(() => 0);
  try {
    assert.equal((await session(() => ["mcp__delivery__scaffold_tasks"])()).action, "handled");
    assert.equal(process.exitCode, 1);
    assert.match(error.mock.calls[0].arguments[0], /Delivery MCP/);
  } finally {
    process.exitCode = prior;
  }
});

function fixture(t) {
  const cwd = mkdtempSync(join(tmpdir(), "worker-input-"));
  t.after(() => rmSync(cwd, { recursive: true, force: true }));
  const directory = join(cwd, ".scaffold");
  const marker = join(directory, "needs-input.md");
  let tool;
  deliveryReady({ on() {}, registerTool(definition) { tool = definition; } });
  assert.equal(tool.executionMode, "sequential");
  assert.equal(tool.parameters.additionalProperties, false);
  assert.deepEqual(Object.keys(tool.parameters.properties), ["question"]);
  const abort = t.mock.fn(() => readFileSync(marker, "utf8"));
  const ask = question => tool.execute("id", { question }, undefined, undefined, { cwd, abort });
  return { cwd, directory, marker, abort, ask };
}

test("publishes one complete question before aborting and refuses replacement", async t => {
  const { directory, marker, abort, ask } = fixture(t);
  const question = "Which scenario?\nChoose A or B.";
  await ask("  " + question + "\n");
  assert.equal(abort.mock.calls[0].result, question);
  await assert.rejects(ask("Replacement?"), { code: "EEXIST" });
  assert.equal(abort.mock.callCount(), 1);
  assert.equal(readFileSync(marker, "utf8"), question);
  assert.deepEqual(readdirSync(directory), ["needs-input.md"]);
});

test("invalid questions do not pause the job and the limit counts bytes", async t => {
  const { cwd, directory, ask, abort } = fixture(t);
  for (const invalid of [null, 42, "  \n", "a\0b", "é".repeat(4097)]) {
    await assert.rejects(ask(invalid), /nonempty question/);
  }
  assert.deepEqual(readdirSync(cwd), []);
  assert.equal(abort.mock.callCount(), 0);
  mkdirSync(directory);
  await ask("é".repeat(4096));
  assert.equal(abort.mock.callCount(), 1);
});

test("never follows a symlinked directory or question file", async t => {
  for (const linkDirectory of [true, false]) {
    const { cwd, directory, marker, ask, abort } = fixture(t);
    const target = join(cwd, "target");
    if (linkDirectory) {
      mkdirSync(target);
      symlinkSync(target, directory);
    } else {
      mkdirSync(directory);
      writeFileSync(target, "unchanged");
      symlinkSync(target, marker);
    }
    await assert.rejects(ask("Overwrite?"));
    assert.equal(abort.mock.callCount(), 0);
    if (linkDirectory) assert.deepEqual(readdirSync(target), []);
    else assert.equal(readFileSync(target, "utf8"), "unchanged");
  }
});
