// The worker speaks the public delivery contract. Policy and evidence stay in delivery-pipeline.
import { acknowledgedDecisions, lastCheckpoint, verifyDelivery, workerStep } from './src/delivery.mjs';

const [operation, ticket, branch, baseline, ...args] = process.argv.slice(2);
const scope = { ticket, branch, baseline };
const cwd = process.cwd();
switch (operation) {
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
