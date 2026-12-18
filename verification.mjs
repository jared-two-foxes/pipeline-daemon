// Bridge to delivery-pipeline's evidence verification. Scheduling and publication live in Rust.
import { execFileSync } from 'node:child_process';
import { isDeepStrictEqual } from 'node:util';
import { ledgerCheckpoints } from './src/lib/verification/checkpoints.mjs';
import { readFeatureEvidence } from './src/lib/evidence/store.mjs';
import { featurePreconditions } from './src/tools/feature-validation/feature.mjs';
import { scaffoldFeatureOrNull } from './src/tools/scaffold/adapter.mjs';

const [operation, ticket, branch, baseline] = process.argv.slice(2);
const cwd = process.cwd();
const feature = await scaffoldFeatureOrNull(cwd, ticket);
if (operation === 'state') {
  console.log(JSON.stringify(feature));
} else if (operation === 'decisions') {
  const { retainedDecisions } = await import('./src/lib/evidence/operator-decisions.mjs');
  console.log(JSON.stringify(await retainedDecisions(cwd, feature,
    { ticket, branch, baseline }, process.argv.slice(6))));
} else if (operation === 'last-checkpoint') {
  if (feature?.branch === branch && feature.base === baseline) {
    const commit = ledgerCheckpoints(feature).at(-1)?.commit;
    if (commit) console.log(commit);
  }
} else if (operation === 'verify') {
  const head = execFileSync('git', ['rev-parse', 'HEAD'], { encoding: 'utf8' }).trim();
  const validation = feature?.validation;
  const result = validation?.history?.findLast(entry =>
    entry.event === 'finished' && entry.attempt_id === validation.current)?.result;
  const binding = result?.binding;
  if (head === baseline) {
    console.error(`Delivery incomplete for ${ticket}: HEAD is still at baseline ${baseline}. See the preceding delivery output for blockers. No result can be published.`);
    process.exit(1);
  }
  if (!['checked', 'verified'].includes(validation?.status) ||
      result?.status !== 'PASSED' || binding?.head !== head || feature.head !== head ||
      binding.branch !== branch || binding.baseline !== baseline ||
      binding.task_revision !== feature.task_revision) {
    throw new Error('No current passing validation at the configured branch and checkout HEAD');
  }
  const evidence = await readFeatureEvidence(cwd, result.reference);
  if (evidence.result?.status !== 'PASSED' || !isDeepStrictEqual(evidence.binding, binding)) {
    throw new Error('Retained evidence does not match the Scaffold validation result');
  }
  await featurePreconditions(cwd, {
    featureId: ticket, designRef: feature.design_ref, featureBaseRef: baseline, headRef: head, branch,
  }, {});
  console.log(JSON.stringify({
    ticket, branch, baseline, head, status: validation.status, evidence: result.reference,
    checks: evidence.checks.map(check => ({ name: check.name, exitCode: check.exit_code })),
  }));
} else {
  throw new Error('Unsupported verification operation');
}
