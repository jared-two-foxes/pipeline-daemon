import { closeSync, constants, linkSync, mkdirSync, openSync, unlinkSync, writeFileSync } from "node:fs";
import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";

const requestTool = "request_human_input";

// The Linux worker and supervisor both read this marker after Pi exits.
// Pin the directory and publish a complete file without following or replacing
// any existing entry, even if the checkout contains a symlink.
function recordQuestion(checkout, question) {
  if (typeof question !== "string" || !question.trim() ||
      question.includes("\0") || Buffer.byteLength(question) > 8192) {
    throw new Error("Provide one nonempty question of at most 8192 UTF-8 bytes without NUL.");
  }
  const directory = join(checkout, ".scaffold");
  try {
    mkdirSync(directory, { mode: 0o700 });
  } catch (error) {
    if (error.code !== "EEXIST") throw error;
  }
  const fd = openSync(directory, constants.O_DIRECTORY | constants.O_NOFOLLOW | constants.O_RDONLY);
  try {
    const root = `/proc/self/fd/${fd}`;
    const temporary = join(root, `.question-${randomUUID()}`);
    writeFileSync(temporary, question.trim(), { flag: "wx", mode: 0o600 });
    try {
      linkSync(temporary, join(root, "needs-input.md"));
    } finally {
      unlinkSync(temporary);
    }
  } finally {
    closeSync(fd);
  }
}

// Pi connects MCP servers in the background. Check the live session before
// expanding either skill, since a separate --check cannot verify registration.
export default function deliveryReady(pi) {
  pi.registerTool({
    name: requestTool,
    label: "Request human input",
    description: "Pause this job for an operator decision. Ask one self-contained question without secrets. Use alone and stop.",
    promptSnippet: "Pause the pipeline for a required human decision.",
    executionMode: "sequential",
    parameters: {
      type: "object",
      properties: { question: { type: "string", minLength: 1, maxLength: 8192 } },
      required: ["question"],
      additionalProperties: false,
    },
    async execute(_id, { question }, _signal, _update, ctx) {
      recordQuestion(ctx.cwd, question);
      ctx.abort();
      return { content: [{ type: "text", text: "Question recorded. Stop now." }], details: {} };
    },
  });

  pi.on("input", async () => {
    const deadline = performance.now() + 60_000;
    while (true) {
      const active = pi.getActiveTools();
      if (active.includes("mcp__delivery__scaffold_tasks") && active.includes("mcp__delivery__delivery_next") && active.includes(requestTool)) {
        return { action: "continue" };
      }
      if (performance.now() >= deadline) {
        console.error(
          "Delivery MCP scaffold_tasks, delivery_next or request_human_input unavailable after 60s. Check Pi startup errors and",
          process.env.PI_DELIVERY_MCP_SERVER,
        );
        // Consume the prompt and let Pi dispose of its subprocesses normally.
        process.exitCode = 1;
        return { action: "handled" };
      }
      await sleep(100);
    }
  });
}
