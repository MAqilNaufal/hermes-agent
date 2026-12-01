import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { spawnSync } from 'node:child_process';
test('fresh processes share spacing and rolling-hour limit', t => {
  const dir = mkdtempSync(join(tmpdir(), 'sarni-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  for (const [now, expected] of [[0,0],[1,59999],[60000,0],[120000,0],[180000,3420000],[3600000,0]]) {
    const child = spawnSync(process.execPath, ['--input-type=module','-e', `import { claim } from ${JSON.stringify(new URL('./sarni-budget.mjs', import.meta.url).href)}; console.log(claim(process.argv[1], ${now}))`, join(dir,'budget.db')], {encoding:'utf8'});
    assert.equal(child.status, 0, child.stderr);
    assert.equal(Number(child.stdout.trim()), expected);
  }
});
