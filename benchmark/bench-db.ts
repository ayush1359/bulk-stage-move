import { Client } from 'pg';

/**
 * The benchmark databases. They live in their own PostgreSQL (the `bsm-bench` compose project,
 * host port 5434), never in the development database. Destructive operations check the name.
 *
 * - bsm_bench_template: the seeded dataset, VACUUM ANALYZEd, never touched by a run.
 * - bsm_bench: what the API and workers use. Recreated from the template before every run, so
 *   every run starts from byte-identical data, statistics and visibility maps.
 */
export const TEMPLATE_DB = 'bsm_bench_template';
export const BENCH_DB = 'bsm_bench';

const BENCH_NAME = /^bsm_bench(_[a-z0-9_]+)?$/;

/** Refuses any database that is not explicitly a benchmark database. */
export function assertBenchDatabase(name: string): void {
  if (!BENCH_NAME.test(name)) {
    throw new Error(`refusing to modify "${name}": only databases named bsm_bench or bsm_bench_* are benchmark databases`);
  }
}

/** The benchmark PostgreSQL's maintenance database. Override with BENCH_ADMIN_URL. */
export function benchAdminUrl(): string {
  return process.env.BENCH_ADMIN_URL ?? 'postgres://bsm:bsm_local_dev_only@localhost:5434/postgres';
}

export function urlFor(database: string, base = benchAdminUrl()): string {
  const url = new URL(base);
  url.pathname = `/${database}`;
  return url.toString();
}

export async function connect(url: string): Promise<Client> {
  const client = new Client({ connectionString: url, application_name: 'bsm-bench-tool' });
  await client.connect();
  return client;
}

export async function databaseExists(admin: Client, name: string): Promise<boolean> {
  const { rowCount } = await admin.query('SELECT 1 FROM pg_database WHERE datname = $1', [name]);
  return rowCount === 1;
}

export async function dropDatabase(admin: Client, name: string): Promise<void> {
  assertBenchDatabase(name);
  await admin.query(`DROP DATABASE IF EXISTS ${name} WITH (FORCE)`);
}

/** Drops `target` and recreates it as a file copy of the template (no WAL-logged copy of every page). */
export async function recreateFromTemplate(admin: Client, target = BENCH_DB, template = TEMPLATE_DB): Promise<void> {
  assertBenchDatabase(target);
  assertBenchDatabase(template);
  if (!(await databaseExists(admin, template))) throw new Error(`${template} does not exist: run \`make bench-seed\` first`);
  await dropDatabase(admin, target);
  await admin.query(`CREATE DATABASE ${target} TEMPLATE ${template} STRATEGY = FILE_COPY`);
  // Start every run from a clean checkpoint, so the run's WAL and I/O are its own.
  await admin.query('CHECKPOINT');
}
