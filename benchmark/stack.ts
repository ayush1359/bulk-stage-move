import { spawn } from 'node:child_process';

/** The benchmark compose project (benchmark/compose.bench.yml). Commands run from the repo root. */
export const ROOT = process.cwd();
export const PROJECT = 'bsm-bench';
export const NETWORK = `${PROJECT}_default`;
export const API_URL = process.env.BENCH_API_URL ?? 'http://localhost:3001';

/** What a run varies. Everything else is the production configuration. */
export interface StackConfig {
  workers: number;
  chunkSize: number;
  /** Rows per second per job; 1,000,000 is used for "pacing off" (the pause is then ~0). */
  pacingRowsPerSec: number;
}

export const BASELINE: StackConfig = { workers: 2, chunkSize: 500, pacingRowsPerSec: 2_000 };
export const PACING_OFF = 1_000_000;

function env(config: StackConfig): NodeJS.ProcessEnv {
  return {
    ...process.env,
    POSTGRES_DB: 'bsm_bench',
    POSTGRES_HOST_PORT: '5434',
    API_HOST_PORT: '3001',
    WORKER_REPLICAS: String(config.workers),
    WORKER_CHUNK_SIZE: String(config.chunkSize),
    WORKER_PACING_ROWS_PER_SEC: String(config.pacingRowsPerSec),
  };
}

/** Runs a command to completion; rejects with its output on a non-zero exit. */
export function run(command: string, args: string[], options: { env?: NodeJS.ProcessEnv; quiet?: boolean } = {}): Promise<string> {
  return new Promise((done, fail) => {
    const child = spawn(command, args, { cwd: ROOT, env: options.env ?? process.env, stdio: ['ignore', 'pipe', 'pipe'] });
    let out = '';
    let err = '';
    child.stdout.on('data', (d: Buffer) => (out += d.toString()));
    child.stderr.on('data', (d: Buffer) => (err += d.toString()));
    child.on('error', fail);
    child.on('close', (code) => {
      if (code === 0) done(out);
      else fail(new Error(`${command} ${args.join(' ')} exited ${code}\n${err}${out}`));
    });
  });
}

export function compose(args: string[], config: StackConfig = BASELINE): Promise<string> {
  return run('docker', ['compose', '-p', PROJECT, '-f', 'docker-compose.yml', '-f', 'benchmark/compose.bench.yml', ...args], {
    env: env(config),
  });
}

export const startDatabase = (): Promise<string> => compose(['up', '-d', '--wait', 'db']);

/** Starts the API and exactly `config.workers` worker replicas; returns once all are healthy. */
export const startApp = (config: StackConfig): Promise<string> =>
  compose(['up', '-d', '--wait', '--scale', `worker=${config.workers}`, 'api', 'worker'], config);

/** Stops the API and every worker (SIGTERM; the database keeps running). */
export const stopApp = (): Promise<string> => compose(['stop', 'api', 'worker']);

/** The running worker containers' ids; a worker's INSTANCE_ID (lease_owner) is its container hostname. */
export async function workerContainers(): Promise<string[]> {
  const out = await compose(['ps', '-q', 'worker']);
  return out.split('\n').map((l) => l.trim()).filter(Boolean);
}

/** The container whose hostname is `instanceId` (the lease_owner of a job). */
export async function containerFor(instanceId: string): Promise<string> {
  for (const id of await workerContainers()) {
    const hostname = (await run('docker', ['inspect', '-f', '{{.Config.Hostname}}', id])).trim();
    if (hostname === instanceId) return id;
  }
  throw new Error(`no running worker container has hostname ${instanceId}`);
}

export type LogLine = Record<string, unknown> & { time: string; msg: string };

/** Every structured worker log line since `sinceIso` (container clock, the same as PostgreSQL's). */
export async function workerLogs(sinceIso: string): Promise<LogLine[]> {
  const out = await compose(['logs', '--no-log-prefix', '--no-color', '--since', sinceIso, 'worker']);
  const lines: LogLine[] = [];
  for (const text of out.split('\n')) {
    if (!text.startsWith('{')) continue;
    try {
      lines.push(JSON.parse(text) as LogLine);
    } catch {
      // A line cut by the log driver: not a structured worker line.
    }
  }
  return lines;
}
