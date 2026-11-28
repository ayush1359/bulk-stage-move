import { existsSync } from 'node:fs';
import { mkdtemp } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  createScratchDb,
  type LogLine,
  type RunningProcess,
  type ScratchDb,
  startProcess,
  UNREACHABLE_DB_URL,
} from './helpers';

/**
 * Boot and shutdown of the compiled entry points as real OS processes: exactly what Docker runs.
 * Covers signal handling, exit codes, structured logs and fail-fast configuration.
 */
describe('process entry points (dist/main.*.js)', () => {
  let db: ScratchDb;
  beforeAll(async () => {
    db = await createScratchDb();
  });
  afterAll(() => db.drop());

  const byMsg =
    (msg: string) =>
    (l: LogLine): boolean =>
      l.msg === msg;

  function expectCleanStructuredLogs(proc: RunningProcess, role: string, instance: string): void {
    expect(proc.nonJson).toEqual([]);
    expect(proc.stderr.join('')).toBe('');
    for (const line of proc.logs) {
      expect(line).toMatchObject({ process: role, instance, pid: proc.child.pid });
      expect(typeof line.time).toBe('string');
    }
  }

  describe('API', () => {
    it.each(['SIGTERM', 'SIGINT'] as const)(
      'boots, serves /health/ready, and on %s shuts down gracefully with exit 0',
      async (signal) => {
        const proc = startProcess('main.api.js', {
          DATABASE_URL: db.url,
          PORT: '0',
          API_HOST: '127.0.0.1',
          INSTANCE_ID: 'api-proc',
        });
        const { port } = await proc.waitForLog(byMsg('api listening'));

        const res = await fetch(`http://127.0.0.1:${String(port)}/health/ready`);
        expect(res.status).toBe(200);

        proc.child.kill(signal);
        expect(await proc.exit).toBe(0);
        expect(proc.logs.map((l) => l.msg)).toEqual(
          expect.arrayContaining([
            'api starting',
            'api listening',
            'shutdown started',
            'database pool closed',
            'submission pool closed',
            'shutdown complete',
          ]),
        );
        expect(proc.logs.find(byMsg('shutdown started'))).toMatchObject({ signal });
        expectCleanStructuredLogs(proc, 'api', 'api-proc');
      },
    );

    it('fails fast with exit 1 on invalid configuration', async () => {
      const proc = startProcess('main.api.js', { PORT: 'abc', INSTANCE_ID: 'api-bad' });
      expect(await proc.exit).toBe(1);
      const fatal = proc.logs.find(byMsg('startup failed'));
      expect(fatal).toMatchObject({ level: 'fatal', process: 'api' });
      expect(JSON.stringify(fatal)).toContain('DATABASE_URL is required');
      expect(JSON.stringify(fatal)).toContain('PORT must be an integer');
    });
  });

  describe('worker', () => {
    it('boots, reports ready, and on SIGTERM releases its readiness file and exits 0', async () => {
      const readyFile = join(await mkdtemp(join(tmpdir(), 'bsm-proc-')), 'ready');
      const proc = startProcess('main.worker.js', {
        DATABASE_URL: db.url,
        INSTANCE_ID: 'worker-proc',
        WORKER_READY_FILE: readyFile,
      });
      await proc.waitForLog(byMsg('worker ready'));
      expect(existsSync(readyFile)).toBe(true);

      proc.child.kill('SIGTERM');
      expect(await proc.exit).toBe(0);
      expect(existsSync(readyFile)).toBe(false);
      expect(proc.logs.map((l) => l.msg)).toEqual(
        expect.arrayContaining(['worker starting', 'worker ready', 'worker stopping', 'database pool closed', 'shutdown complete']),
      );
      expectCleanStructuredLogs(proc, 'worker', 'worker-proc');
    });

    it('handles a signal that arrives while it is still booting: graceful exit 0', async () => {
      const proc = startProcess('main.worker.js', { DATABASE_URL: db.url, INSTANCE_ID: 'worker-early' });
      // 'worker starting' precedes Nest bootstrap and the DB connection by a wide margin.
      await proc.waitForLog(byMsg('worker starting'));
      proc.child.kill('SIGTERM');

      expect(await proc.exit).toBe(0);
      expect(proc.logs.map((l) => l.msg)).toEqual(
        expect.arrayContaining(['shutdown started', 'database pool closed', 'shutdown complete']),
      );
    });

    it('stays alive until signalled (no work, no exit)', async () => {
      const proc = startProcess('main.worker.js', { DATABASE_URL: db.url, INSTANCE_ID: 'worker-idle' });
      await proc.waitForLog(byMsg('worker ready'));
      await new Promise((r) => setTimeout(r, 1500));
      expect(proc.child.exitCode).toBeNull();
      proc.child.kill('SIGTERM');
      expect(await proc.exit).toBe(0);
    });

    it('exits 1 when the database is unreachable at boot', async () => {
      const proc = startProcess('main.worker.js', {
        DATABASE_URL: UNREACHABLE_DB_URL,
        DB_CONNECT_TIMEOUT_MS: '1000',
        INSTANCE_ID: 'worker-nodb',
      });
      expect(await proc.exit).toBe(1);
      expect(proc.logs.find(byMsg('startup failed'))).toMatchObject({ level: 'fatal', process: 'worker' });
    });

    it('fails fast with exit 1 on invalid configuration', async () => {
      const proc = startProcess('main.worker.js', { DATABASE_URL: 'mysql://x@y/z' });
      expect(await proc.exit).toBe(1);
      expect(JSON.stringify(proc.logs.find(byMsg('startup failed')))).toContain('postgres://');
    });
  });
});
