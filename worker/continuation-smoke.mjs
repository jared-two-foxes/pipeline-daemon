// Run against the selected delivery package in the image. With no checkpoint
// or valid receipt these probes must stop before any source operations.
import { runDeliverySessions } from './src/delivery.mjs';
import assert from 'node:assert/strict';
import { executeAndCheckpoint } from './src/tools/execute-and-review/delivery.mjs';

assert.equal(typeof runDeliverySessions, 'function', 'Worker needs the delivery session runner');

async function precheck(args) {
  const result = await executeAndCheckpoint(args, { directory: process.cwd() }, { issueWorkflowOnly: true });
  assert.equal(result.status, 'BLOCKED');
  return result.reason;
}

assert.equal(await precheck({}), 'AUTOMATIC_CHECKPOINT_CONTEXT');
assert.equal(await precheck({ previousAttempt: '', issueHandoffRef: ' ' }), 'AUTOMATIC_CHECKPOINT_CONTEXT');
assert.equal(await precheck({ previousAttempt: '', issueHandoffRef: 'invalid' }), 'CONTINUATION_HANDOFF_INVALID');
assert.equal(await precheck({ previousAttempt: 'invalid', issueHandoffRef: '' }), 'CONTINUATION_RECEIPT_MALFORMED');
assert.equal(await precheck({ previousAttempt: 'receipt', issueHandoffRef: 'handoff' }), 'CONTINUATION_INPUT_CONFLICT');
