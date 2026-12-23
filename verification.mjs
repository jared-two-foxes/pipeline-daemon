// The worker speaks the public delivery contract. Policy and evidence stay in delivery-pipeline.
import { spawnSync } from 'node:child_process';
import { existsSync, readFileSync } from 'node:fs';
import { acknowledgedDecisions, lastCheckpoint, runDeliverySessions, verifyDelivery, workerStep } from './src/delivery.mjs';

const [operation, ticket, branch, baseline, ...args] = process.argv.slice(2);
const scope = { ticket, branch, baseline };
const cwd = process.cwd();
switch (operation) {
  case 'run': {
    const [model] = args;
    const context = readFileSync(0, 'utf8');
    const result = await runDeliverySessions(cwd, ticket, {
      scope, max: Infinity,
      startSession: async ({ prompt }) => {
        const child = spawnSync('pi', ['--no-session', '--model', model, '-p'], {
          cwd, input: prompt + '\n' + context, stdio: ['pipe', 'inherit', 'inherit'],
        });
        // Rust owns validated question transport, including nonzero Pi exits.
        if (existsSync('.scaffold/needs-input.md')) return { cancelled: true };
        if (child.error) throw child.error;
        if (child.status !== 0) throw new Error('Pi exited with ' + (child.signal ?? child.status));
      },
    });
    if (result.kind !== 'complete') {
      console.error('Delivery stopped', JSON.stringify(result));
      process.exitCode = 1;
    }
    break;
  }
  case 'step':
    console.log(JSON.stringify(await workerStep(cwd, scope, { revision: args[0] === 'revision' })));
    break;
  case 'decisions':
    console.log(JSON.stringify(await acknowledgedDecisions(cwd, scope, args)));
    break;
  case 'last-checkpoint': {
    const commit = await lastCheckpoint(cwd, scope);
    if (commit) console.log(commit);
    break;
  }
  case 'verify':
    console.log(JSON.stringify(await verifyDelivery(cwd, scope)));
    break;
  default:
    throw new Error('Unsupported delivery operation');
}
