#!/usr/bin/env node
import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const workerRoot = path.resolve(__dirname, '..');
const tmpDir = path.join(workerRoot, '.bundle-tmp');
const outFiles = [
  path.join(workerRoot, 'worker.bundle.js'),
  path.join(workerRoot, 'quick-deploy', 'worker.js'),
];
const checkOnly = process.argv.includes('--check');

const header = [
  '// Auto-generated from relays/cf-worker/src/index.ts by `npm run build:bundle`.',
  '// Zero-Node.js deployment: paste this file directly into Cloudflare Dashboard',
  '// (Workers & Pages -> Create Worker -> Edit code, ES Module format).',
  '',
].join('\n');

const tscBin = path.join(
  workerRoot,
  'node_modules',
  '.bin',
  process.platform === 'win32' ? 'tsc.cmd' : 'tsc',
);

try {
  fs.rmSync(tmpDir, { recursive: true, force: true });
  execFileSync(
    tscBin,
    [
      '-p',
      path.join(workerRoot, 'tsconfig.json'),
      '--noEmit',
      'false',
      '--outDir',
      tmpDir,
      '--declaration',
      'false',
      '--sourceMap',
      'false',
    ],
    {
      cwd: workerRoot,
      stdio: 'inherit',
      shell: process.platform === 'win32',
    },
  );

  const builtPath = path.join(tmpDir, 'index.js');
  if (!fs.existsSync(builtPath)) {
    throw new Error(`Expected compiled Worker output at ${builtPath}`);
  }
  const expected = header + fs.readFileSync(builtPath, 'utf8').replace(/\r\n/g, '\n');

  if (checkOnly) {
    for (const file of outFiles) {
      if (!fs.existsSync(file)) {
        console.error(`MISSING_BUNDLE: ${path.relative(workerRoot, file)}`);
        process.exitCode = 1;
        continue;
      }
      const actual = fs.readFileSync(file, 'utf8').replace(/\r\n/g, '\n');
      if (actual !== expected) {
        console.error(`STALE_BUNDLE: ${path.relative(workerRoot, file)} (run npm run build:bundle)`);
        process.exitCode = 1;
      }
    }
    if (!process.exitCode) {
      console.log('OK: Worker bundles are up to date.');
    }
  } else {
    for (const file of outFiles) {
      fs.mkdirSync(path.dirname(file), { recursive: true });
      fs.writeFileSync(file, expected, 'utf8');
      console.log(`Wrote ${path.relative(workerRoot, file)}`);
    }
  }
} finally {
  fs.rmSync(tmpDir, { recursive: true, force: true });
}
