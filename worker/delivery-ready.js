import { setTimeout as sleep } from "node:timers/promises";

// Pi connects MCP servers in the background. Check the live session before
// expanding either skill, since a separate --check cannot verify registration.
export default function deliveryReady(pi) {
  pi.on("input", async () => {
    const deadline = performance.now() + 60_000;
    while (!pi.getActiveTools().includes("mcp__delivery__scaffold_tasks")) {
      if (performance.now() >= deadline) {
        console.error(
          "Delivery MCP did not expose scaffold_tasks within 60s. Check Pi startup errors and",
          process.env.PI_DELIVERY_MCP_SERVER,
        );
        // Consume the prompt and let Pi dispose of its subprocesses normally.
        process.exitCode = 1;
        return { action: "handled" };
      }
      await sleep(100);
    }
    return { action: "continue" };
  });
}
