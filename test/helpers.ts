import { type ChildProcess, spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { existsSync } from 'node:fs';
import { mkdtemp, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { Client } from 'pg';
import { type AppConfig, loadConfig, type ProcessRole } from '../src/config/config';

export const ROOT = resolve(__dirname, '..');
export const REPO_MIGRATIONS = join(ROOT, 'migrations');
/** Points at nothing: connections fail fast with ECONNREFUSED. */
export const UNREACHABLE_DB_URL = 'postgres://nobody:nothing@127.0.0.1:1/nowhere';

export function adminUrl(): string {
  const url = process.env.DATABASE_URL;
  if (!url) {
    throw new Error(
      'Integration tests need DATABASE_URL (a role allowed to CREATE DATABASE). Run `make test`, ' +
        'or export DATABASE_URL=postgres://bsm:bsm_local_dev_only@localhost:5433/bulk_stage_move',
    );
  }
  return url;
}

export async function withClient<T>(url: string, fn: (c: Client) => Promise<T>): Promise<T> {
  const client = new Client({ connectionString: url });
  await client.connect();
  try {
    return await fn(client);
  } finally {
    await client.end();
  }
}

export interface ScratchDb {
  name: string;
  url: string;
  drop(): Promise<void>;
}

/** A brand-new, empty database: the "clean database" every migration test starts from. */
export async function createScratchDb(): Promise<ScratchDb> {
  const name = `bsm_test_${randomUUID().replaceAll('-', '').slice(0, 16)}`;
  await withClient(adminUrl(), (c) => c.query(`CREATE DATABASE ${name}`));
  const url = new URL(adminUrl());
  url.pathname = `/${name}`;
  return {
    name,
    url: url.toString(),
    drop: () => withClient(adminUrl(), (c) => c.query(`DROP DATABASE IF EXISTS ${name} WITH (FORCE)`)).then(() => undefined),
  };
}

export function testConfig(role: ProcessRole, env: Record<string, string> = {}): AppConfig {
  return loadConfig(role, { LOG_LEVEL: 'warn', INSTANCE_ID: `test-${role}`, ...env });
}

/** Writes migration files into a fresh temporary directory. */
export async function migrationDir(files: Record<string, string>): Promise<string> {
  const dir = await mkdtemp(join(tmpdir(), 'bsm-migrations-'));
  for (const [name, sql] of Object.entries(files)) await writeFile(join(dir, name), sql);
  return dir;
}

// ---------------------------------------------------------------------------------------------
// Child processes: run the compiled entry points exactly as production does.

export type LogLine = Record<string, unknown> & { level: string; msg: string; process: string };

export interface RunningProcess {
  child: ChildProcess;
  logs: LogLine[];
  /** stdout lines that were not JSON. Every test asserts this stays empty. */
  nonJson: string[];
  stderr: string[];
  exit: Promise<number | null>;
  waitForLog(predicate: (l: LogLine) => boolean, timeoutMs?: number): Promise<LogLine>;
}

export function distEntry(relative: string): string {
  const file = join(ROOT, 'dist', relative);
  if (!existsSync(file)) throw new Error(`${file} missing; run \`npm run build\` (npm test does)`);
  return file;
}

export function startProcess(relative: string, env: Record<string, string>): RunningProcess {
  const child = spawn(process.execPath, [distEntry(relative)], {
    cwd: ROOT,
    // A minimal, explicit environment: nothing leaks in from the test runner.
    env: { PATH: process.env.PATH ?? '', ...env },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  const logs: LogLine[] = [];
  const nonJson: string[] = [];
  const stderr: string[] = [];
  const waiters = new Set<() => void>();

  let buffer = '';
  child.stdout.setEncoding('utf8').on('data', (chunk: string) => {
    buffer += chunk;
    let newline: number;
    while ((newline = buffer.indexOf('\n')) >= 0) {
      const line = buffer.slice(0, newline);
      buffer = buffer.slice(newline + 1);
      try {
        logs.push(JSON.parse(line) as LogLine);
      } catch {
        nonJson.push(line);
      }
      waiters.forEach((w) => w());
    }
  });
  child.stderr.setEncoding('utf8').on('data', (chunk: string) => stderr.push(chunk));

  // 'close' (not 'exit') fires after stdout is fully drained, so `logs` is complete.
  const exit = new Promise<number | null>((res) => child.on('close', (code) => res(code)));

  const waitForLog = (predicate: (l: LogLine) => boolean, timeoutMs = 15_000): Promise<LogLine> =>
    new Promise((res, rej) => {
      const check = (): void => {
        const hit = logs.find(predicate);
        if (hit) {
          cleanup();
          res(hit);
        }
      };
      const onExit = (): void => {
        cleanup();
        rej(new Error(`process exited before the expected log line. logs=${JSON.stringify(logs)} stderr=${stderr.join('')}`));
      };
      const timer = setTimeout(() => {
        cleanup();
        rej(new Error(`timed out waiting for log line. logs=${JSON.stringify(logs)}`));
      }, timeoutMs);
      const cleanup = (): void => {
        clearTimeout(timer);
        waiters.delete(check);
        child.off('close', onExit);
      };
      waiters.add(check);
      child.once('close', onExit);
      check();
    });

  return { child, logs, nonJson, stderr, exit, waitForLog };
}

/** Runs a CLI entry point to completion. */
export async function runCli(
  relative: string,
  env: Record<string, string>,
  args: string[] = [],
): Promise<{ code: number | null; logs: LogLine[] }> {
  const child = spawn(process.execPath, [distEntry(relative), ...args], {
    cwd: ROOT,
    env: { PATH: process.env.PATH ?? '', ...env },
    stdio: ['ignore', 'pipe', 'inherit'],
  });
  let out = '';
  child.stdout.setEncoding('utf8').on('data', (c: string) => (out += c));
  const code = await new Promise<number | null>((res) => child.on('close', (c) => res(c)));
  const logs = out
    .split('\n')
    .filter(Boolean)
    .map((l) => JSON.parse(l) as LogLine);
  return { code, logs };
}
