import { type ClientBase } from 'pg';
import { migrationStatus } from '../migrations/runner';
import { DEV_SEED_STEPS } from './dev-dataset';

/**
 * Deterministic development dataset.
 *
 * Every step must be idempotent (identify rows by natural keys and insert only what is missing),
 * so seeding twice changes nothing. All steps run in one transaction: the seed is applied entirely or not at all.
 *
 * The steps are the small development dataset (dev-dataset.ts). The 500k benchmark dataset is a
 * separate script (benchmark/seed.ts).
 */
export interface SeedStep {
  name: string;
  /** Returns the number of rows inserted by this run (0 on a repeat run). */
  run(client: ClientBase): Promise<number>;
}

export const SEED_STEPS: readonly SeedStep[] = DEV_SEED_STEPS;

export interface SeedResult {
  steps: { name: string; inserted: number }[];
}

export class SeedError extends Error {
  constructor(message: string, options?: { cause?: unknown }) {
    super(message, options);
    this.name = 'SeedError';
  }
}

export async function seed(
  client: ClientBase,
  migrationsDir: string,
  steps: readonly SeedStep[] = SEED_STEPS,
): Promise<SeedResult> {
  const { pending } = await migrationStatus(client, migrationsDir);
  if (pending.length > 0) {
    throw new SeedError(
      `refusing to seed: ${pending.length} pending migration(s) (${pending.map((m) => m.filename).join(', ')}); run migrations first`,
    );
  }

  const result: SeedResult = { steps: [] };
  await client.query('BEGIN');
  try {
    for (const step of steps) {
      result.steps.push({ name: step.name, inserted: await step.run(client) });
    }
    await client.query('COMMIT');
  } catch (err) {
    await client.query('ROLLBACK').catch(() => undefined);
    throw new SeedError(`seed failed: ${err instanceof Error ? err.message : String(err)}`, {
      cause: err,
    });
  }
  return result;
}
