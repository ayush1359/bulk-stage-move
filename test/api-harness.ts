import { type INestApplication } from '@nestjs/common';
import { type Server } from 'node:http';
import { type AddressInfo } from 'node:net';
import { Client } from 'pg';
import { createApiApp } from '../src/api/api.module';
import { JsonLogger } from '../src/common/logger';
import { runMigrations } from '../src/migrations/runner';
import { createScratchDb, REPO_MIGRATIONS, type ScratchDb, testConfig } from './helpers';

/** The real API (all modules, guard, filter) on a free loopback port, against `databaseUrl`. */
export async function startApi(
  databaseUrl: string,
  env: Record<string, string> = {},
): Promise<{ app: INestApplication; base: string }> {
  const config = testConfig('api', { DATABASE_URL: databaseUrl, DB_CONNECT_TIMEOUT_MS: '1000', ...env });
  const app = await createApiApp(config, new JsonLogger('api', 'test', 'fatal'));
  await app.listen(0, '127.0.0.1');
  const { port } = (app.getHttpServer() as Server).address() as AddressInfo;
  return { app, base: `http://127.0.0.1:${port}` };
}

/**
 * The union of response shapes the tests read, loosely typed on purpose: each test asserts the
 * exact shape it expects, this only keeps property access typed.
 */
export interface ResponseBody {
  [key: string]: unknown;
  error: { code: string; message: string; details: { fields?: Record<string, string>; [key: string]: unknown } };
  opportunity: { id: number; stage_id: number; version: number; [key: string]: unknown };
  transition: Record<string, unknown> | null;
  data: { id: number; [key: string]: unknown }[];
  next_cursor: number | null;
  id: number;
  status: string;
  created_at: string;
  updated_at: string;
  job_id: number;
  total_count: number;
  links: { self: string; items: string };
}

export interface HttpResult<T = ResponseBody> {
  status: number;
  body: T;
  headers: Headers;
}

/** fetch wrapper: JSON in, JSON out. `workspace: null` omits the header. */
export function httpClient(base: string) {
  return async function request<T = ResponseBody>(
    method: 'GET' | 'POST',
    path: string,
    opts: {
      workspace?: number | string | null;
      body?: unknown;
      rawBody?: string;
      headers?: Record<string, string>;
    } = {},
  ): Promise<HttpResult<T>> {
    const headers: Record<string, string> = { ...opts.headers };
    if (opts.workspace !== null && opts.workspace !== undefined) headers['x-workspace-id'] = String(opts.workspace);
    let body: string | undefined;
    if (opts.rawBody !== undefined || opts.body !== undefined) {
      headers['content-type'] = 'application/json';
      body = opts.rawBody ?? JSON.stringify(opts.body);
    }
    const res = await fetch(`${base}${path}`, { method, headers, body });
    const text = await res.text();
    return { status: res.status, body: (text ? JSON.parse(text) : null) as T, headers: res.headers };
  };
}

/**
 * Two workspaces on a migrated scratch database:
 *   A: stages a1, a2, a3      B: stages b1, b2
 * plus a direct SQL client for arranging rows and asserting database state.
 */
export interface DomainFixture {
  db: ScratchDb;
  sql: Client;
  ws: { a: number; b: number };
  stage: { a1: number; a2: number; a3: number; b1: number; b2: number };
  addOpportunity(workspace: number, stage: number, name?: string): Promise<number>;
  close(): Promise<void>;
}

export async function createDomainFixture(): Promise<DomainFixture> {
  const db = await createScratchDb();
  const sql = new Client({ connectionString: db.url });
  await sql.connect();
  await runMigrations(sql, REPO_MIGRATIONS);

  const one = async (text: string, params: unknown[]): Promise<number> =>
    Number((await sql.query<{ id: string }>(`${text} RETURNING id`, params)).rows[0]?.id);
  const workspace = (name: string) => one('INSERT INTO workspaces (name) VALUES ($1)', [name]);
  const stage = (ws: number, name: string, position: number) =>
    one('INSERT INTO stages (workspace_id, name, position) VALUES ($1, $2, $3)', [ws, name, position]);

  const a = await workspace('Workspace A');
  const b = await workspace('Workspace B');
  const fixture: DomainFixture = {
    db,
    sql,
    ws: { a, b },
    stage: {
      a1: await stage(a, 'A1', 1),
      a2: await stage(a, 'A2', 2),
      a3: await stage(a, 'A3', 3),
      b1: await stage(b, 'B1', 1),
      b2: await stage(b, 'B2', 2),
    },
    addOpportunity: (ws, stageId, name = 'Deal') =>
      one(
        `INSERT INTO opportunities (workspace_id, stage_id, owner_id, name, value_cents)
         VALUES ($1, $2, 7, $3, 1000)`,
        [ws, stageId, name],
      ),
    close: async () => {
      await sql.end();
      await db.drop();
    },
  };
  return fixture;
}
