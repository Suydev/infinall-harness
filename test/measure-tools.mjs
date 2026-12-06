// Representative tool-response battery: fixed calls through ToolBox,
// formatted exactly as the harness sends them to the model
// ('```tool_result\n' + JSON.stringify(result) + '\n```'), summed.
// Baseline (pre-lean shapes, 2026-12-06): TOTAL 64,761 chars.
// Run: node test/measure-tools.mjs
import { mkdtempSync, mkdirSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { ToolBox } from '../tools.mjs';

const root = mkdtempSync(join(tmpdir(), 'measure-'));
mkdirSync(join(root, 'src'), { recursive: true });
for (let i = 0; i < 60; i += 1) writeFileSync(join(root, 'src', `file-${String(i).padStart(2, '0')}.txt`), `content ${i}\n`);
const big = Array.from({ length: 450 }, (_, i) => `line ${i + 1} of the big fixture file with some text`).join('\n');
writeFileSync(join(root, 'big.txt'), big);
writeFileSync(join(root, 'small.txt'), 'one\ntwo\nthree\n');

const tb = new ToolBox(root, {
  suites: { default: 'seq 1 3000; echo TESTS FAILED; exit 1' },
});
const envelope = (r) => '```tool_result\n' + JSON.stringify(r) + '\n```';
const parts = [];
const add = async (label, name, args) => {
  const r = await tb.call(name, args);
  parts.push([label, envelope(r).length]);
};
await add('list_dir 60 entries', 'list_dir', { path: 'src' });
await add('read_file 450-line file (default args)', 'read_file', { path: 'big.txt' });
await add('read_file small file', 'read_file', { path: 'small.txt' });
await add('edit_file', 'edit_file', { path: 'small.txt', old: 'two', new: 'TWO\ntwo-and-a-half' });
await add('write_file', 'write_file', { path: 'new.txt', content: 'a\nb\nc\n' });
await add('run_tests failing, ~20k output', 'run_tests', {});
await add('bash seq 1 5000', 'bash', { command: 'seq 1 5000' });
let total = 0;
for (const [label, n] of parts) { console.log(`${label}: ${n} chars`); total += n; }
console.log(`TOTAL tool-response chars: ${total}  (baseline 64761, change ${(((total - 64761) / 64761) * 100).toFixed(1)}%)`);
