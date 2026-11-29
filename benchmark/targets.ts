import { type Client } from 'pg';
import { type BulkFilters } from '../src/bulk-moves/bulk-moves.requests';
import { materializationQuery } from '../src/bulk-moves/bulk-moves.repository';
import { loadIds } from './dataset';

/**
 * The fixed W1 target sets (Section 14): about 1k, about 10k and exactly 50k deals, all moved to
 * W1's stage 12. Stages are named by position and resolved to ids at run time. The 50k window
 * ends at the created_at of the 50,001st matching row, which is exact because W1's created_at
 * values are distinct (the dataset guarantees it).
 */
export interface TargetSpec {
  name: 'small' | 'medium' | 'full';
  expected: number;
  /** Exact, or within 10%. */
  exact: boolean;
  /** Stage positions in W1, resolved to ids at run time, plus the other filters as sent. */
  stagePositions: number[];
  filters: Omit<BulkFilters, 'stage_ids'>;
}

export const DESTINATION_POSITION = 12;

/**
 * Counts are exact because the dataset is deterministic: a different count means a different
 * dataset, and every run refuses to start on one (see verifyTargetFilters).
 */
export const TARGETS: readonly TargetSpec[] = [
  // ~1k: open deals in stage 10 created in the last five weeks of the timeline.
  { name: 'small', expected: 997, exact: true, stagePositions: [10], filters: { statuses: ['open'], created_from: '2026-09-25T00:00:00Z' } },
  // ~10k: open deals in stage 3 created since mid-August 2026.
  { name: 'medium', expected: 9_498, exact: true, stagePositions: [3], filters: { statuses: ['open'], created_from: '2026-08-15T00:00:00Z' } },
  // Exactly the cap: stage 1 deals created from 2026-01-01 up to the 50,001st one.
  {
    name: 'full',
    expected: 50_000,
    exact: true,
    stagePositions: [1],
    filters: { created_from: '2026-01-01T00:00:00Z', created_to: '2026-06-05T21:58:18Z' },
  },
];

export interface ResolvedTarget {
  name: TargetSpec['name'];
  workspaceId: number;
  body: { destination_stage_id: number; filters: BulkFilters };
}

export async function resolveTargets(db: Client): Promise<Record<TargetSpec['name'], ResolvedTarget>> {
  const ids = await loadIds(db);
  const stages = ids.stages.W1!;
  const out = {} as Record<TargetSpec['name'], ResolvedTarget>;
  for (const t of TARGETS) {
    const filters: BulkFilters = { ...t.filters };
    if (t.stagePositions.length > 0) filters.stage_ids = t.stagePositions.map((p) => stages[p - 1]!);
    out[t.name] = { name: t.name, workspaceId: ids.workspaces.W1!, body: { destination_stage_id: stages[DESTINATION_POSITION - 1]!, filters } };
  }
  return out;
}

/**
 * Counts each target set with the submission's own WHERE clause (materializationQuery), inside a
 * transaction that is rolled back, and records EXPLAIN (ANALYZE, BUFFERS) of the exact statement.
 */
export async function verifyTargetFilters(
  db: Client,
): Promise<{ counts: Record<string, number>; plans: Record<string, string>; problems: string[] }> {
  const targets = await resolveTargets(db);
  const counts: Record<string, number> = {};
  const plans: Record<string, string> = {};
  const problems: string[] = [];
  for (const spec of TARGETS) {
    const t = targets[spec.name];
    await db.query('BEGIN');
    try {
      const job = await db.query<{ id: string }>(
        `INSERT INTO bulk_jobs (workspace_id, idempotency_key, request_hash, filters, dest_stage_id, total_count)
         VALUES ($1, 'explain-' || $2, decode(repeat('00', 32), 'hex'), '{}', $3, 0) RETURNING id`,
        [t.workspaceId, spec.name, t.body.destination_stage_id],
      );
      const { text, values } = materializationQuery(Number(job.rows[0]!.id), t.workspaceId, t.body.destination_stage_id, t.body.filters);
      const plan = await db.query<{ 'QUERY PLAN': string }>(`EXPLAIN (ANALYZE, BUFFERS) ${text}`, values);
      plans[spec.name] = plan.rows.map((r) => r['QUERY PLAN']).join('\n');
      const inserted = await db.query<{ n: number }>('SELECT count(*)::int AS n FROM bulk_job_items WHERE job_id = $1', [job.rows[0]!.id]);
      counts[spec.name] = inserted.rows[0]!.n;
    } finally {
      await db.query('ROLLBACK');
    }
    const n = counts[spec.name]!;
    const ok = spec.exact ? n === spec.expected : Math.abs(n - spec.expected) <= spec.expected * 0.1;
    if (!ok) problems.push(`target ${spec.name}: ${n} deals, expected ${spec.exact ? 'exactly' : 'about'} ${spec.expected}`);
  }
  return { counts, plans, problems };
}
