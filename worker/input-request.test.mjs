import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdirSync, mkdtempSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { hasInputRequest } from './input-request.mjs';

test('only a regular question inside a real scaffold directory interrupts delivery', t => {
  const cwd = mkdtempSync(join(tmpdir(), 'question-'));
  t.after(() => rmSync(cwd, { recursive: true, force: true }));
  const dir = join(cwd, '.scaffold');
  const marker = join(dir, 'needs-input.md');
  const target = join(cwd, 'needs-input.md');
  writeFileSync(target, 'Question?');
  assert.equal(hasInputRequest(cwd), false);
  symlinkSync(cwd, dir);
  assert.equal(hasInputRequest(cwd), false);
  rmSync(dir);
  mkdirSync(dir);
  assert.equal(hasInputRequest(cwd), false);
  symlinkSync(target, marker);
  assert.equal(hasInputRequest(cwd), false);
  rmSync(marker);
  mkdirSync(marker);
  assert.equal(hasInputRequest(cwd), false);
  rmSync(marker, { recursive: true });
  writeFileSync(marker, '');
  assert.equal(hasInputRequest(cwd), true);
});
