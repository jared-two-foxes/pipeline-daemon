import { lstatSync } from 'node:fs';
import { join } from 'node:path';

// Mirror pipeline_core::input::input_request_path. Rust reads the question.
export function hasInputRequest(cwd) {
  const directory = join(cwd, '.scaffold');
  const options = { throwIfNoEntry: false };
  return Boolean(lstatSync(directory, options)?.isDirectory() &&
    lstatSync(join(directory, 'needs-input.md'), options)?.isFile());
}
