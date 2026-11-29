import { type Client } from 'pg';

/**
 * The benchmark dataset (Section 14): generated entirely inside PostgreSQL from a fixed seed, so
 * the same seed always produces byte-identical rows, ids included, with nothing held in Node.
 *
 * - W1: 500,000 opportunities over 12 stages, skewed from 30% in stage 1 down to 1% in stage 12;
 *   50 owners (a few carry most deals); status mix 60/18/17/5 (open/won/lost/abandoned); values
 *   log-uniform between $10 and $100,000; created over 18 months, weighted toward recent months.
 * - W2–W6: 2,000–5,000 opportunities each, 5–9 stages, 8–15 owners, the same mixes.
 * - All opportunities are inserted in one statement ordered by created_at across workspaces, so
 *   ids follow creation time and W1's ids are interleaved with the other tenants', as in a shared
 *   production table. Workspaces and stages are inserted in a fixed shuffled order too.
 */

export const DATASET_SEED = 20_261_129;
export const TIMELINE = { start: '2025-05-01T00:00:00Z', end: '2026-11-01T00:00:00Z' } as const; // 18 months

export interface WorkspaceSpec {
  name: string;
  opportunities: number;
  /** Relative share of each stage, stage 1 first. */
  stageWeights: number[];
  owners: number;
  /** Owner ids are ownerBase + 1 … ownerBase + owners: no owner is shared across workspaces. */
  ownerBase: number;
}

export const FULL_DATASET: readonly WorkspaceSpec[] = [
  { name: 'W1', opportunities: 500_000, stageWeights: [30, 18, 12, 9, 7, 6, 5, 4, 3.5, 2.5, 2, 1], owners: 50, ownerBase: 1_000 },
  { name: 'W2', opportunities: 3_500, stageWeights: [35, 25, 20, 12, 8], owners: 12, ownerBase: 2_000 },
  { name: 'W3', opportunities: 2_000, stageWeights: [28, 22, 16, 12, 10, 7, 5], owners: 8, ownerBase: 3_000 },
  { name: 'W4', opportunities: 5_000, stageWeights: [30, 20, 18, 14, 10, 8], owners: 15, ownerBase: 4_000 },
  { name: 'W5', opportunities: 2_750, stageWeights: [24, 18, 14, 12, 10, 8, 6, 5, 3], owners: 10, ownerBase: 5_000 },
  { name: 'W6', opportunities: 4_250, stageWeights: [26, 20, 15, 12, 10, 8, 5, 4], owners: 14, ownerBase: 6_000 },
];

/** The fixed "randomized" order in which workspaces (and, round-robin, their stages) are created. */
export const INSERT_ORDER = ['W4', 'W1', 'W6', 'W2', 'W5', 'W3'] as const;

export const STATUS_MIX = { open: 0.6, won: 0.18, lost: 0.17, abandoned: 0.05 } as const;
export const VALUE_RANGE_CENTS = { min: 1_000, max: 10_000_000 } as const;
/** Owner skew: owner index = floor(owners × u^OWNER_SKEW), so low-numbered owners carry more deals. */
const OWNER_SKEW = 1.6;

/** The same dataset with a smaller W1 (tests): W2–W6 keep their real sizes. */
export function withW1Size(opportunities: number): WorkspaceSpec[] {
  return FULL_DATASET.map((w) => (w.name === 'W1' ? { ...w, opportunities } : { ...w }));
}

export const stageName = (workspace: string, position: number): string => `${workspace} S${String(position).padStart(2, '0')}`;

export interface GeneratedIds {
  workspaces: Record<string, number>;
  /** stages[workspace][position - 1] = stage id. */
  stages: Record<string, number[]>;
}

/**
 * Generates the dataset into an empty, migrated database. The pseudo-random draws are
 * md5(seed:tag:k) values, so they do not depend on session state, parallelism or row order.
 */
export async function generateDataset(db: Client, specs: readonly WorkspaceSpec[], seed = DATASET_SEED): Promise<GeneratedIds> {
  const byName = new Map(specs.map((s) => [s.name, s]));
  const order = INSERT_ORDER.filter((name) => byName.has(name));
  if (order.length !== specs.length) throw new Error('every workspace must appear in INSERT_ORDER');

  await db.query('BEGIN');
  try {
    const workspaces: Record<string, number> = {};
    for (const name of order) {
      const { rows } = await db.query<{ id: string }>('INSERT INTO workspaces (name) VALUES ($1) RETURNING id', [name]);
      workspaces[name] = Number(rows[0]!.id);
    }

    // Stages round-robin by position across workspaces, so stage ids interleave as well.
    const stages: Record<string, number[]> = Object.fromEntries(order.map((n) => [n, []]));
    const maxStages = Math.max(...specs.map((s) => s.stageWeights.length));
    for (let position = 1; position <= maxStages; position++) {
      for (const name of order) {
        if (byName.get(name)!.stageWeights.length < position) continue;
        const { rows } = await db.query<{ id: string }>(
          'INSERT INTO stages (workspace_id, name, position) VALUES ($1, $2, $3) RETURNING id',
          [workspaces[name], stageName(name, position), position],
        );
        stages[name]!.push(Number(rows[0]!.id));
      }
    }

    await db.query(`
      CREATE TEMP TABLE bench_spec (
        ws_id bigint, ord int, tag text, n int, owners int, owner_base int,
        cum float8[], stage_ids bigint[]
      ) ON COMMIT DROP`);
    for (const [ord, name] of order.entries()) {
      const spec = byName.get(name)!;
      const total = spec.stageWeights.reduce((a, b) => a + b, 0);
      let running = 0;
      // Cumulative shares; the last is forced to exactly 1 so every draw u < 1 lands in a stage.
      const cum = spec.stageWeights.map((w, i) => (i === spec.stageWeights.length - 1 ? 1 : (running += w) / total));
      await db.query('INSERT INTO bench_spec VALUES ($1, $2, $3, $4, $5, $6, $7, $8)', [
        workspaces[name],
        ord,
        name,
        spec.opportunities,
        spec.owners,
        spec.ownerBase,
        cum,
        stages[name],
      ]);
    }

    await db.query(`
      CREATE FUNCTION pg_temp.draw(seed int, tag text, k int) RETURNS float8 LANGUAGE sql IMMUTABLE AS
        $$ SELECT ('x' || substr(md5(seed || ':' || tag || ':' || k), 1, 8))::bit(32)::bigint / 4294967296.0 $$`);

    // created_at = start + span × sqrt((k + ½) / n): density grows linearly toward the present,
    // and consecutive W1 rows are at least ~47 s apart, so whole-second timestamps stay distinct.
    await db.query(
      `INSERT INTO opportunities (workspace_id, stage_id, owner_id, name, value_cents, status, created_at, updated_at)
       SELECT s.ws_id,
              s.stage_ids[(SELECT min(c.i) FROM unnest(s.cum) WITH ORDINALITY AS c(v, i) WHERE c.v > d.u_stage)],
              s.owner_base + 1 + floor(s.owners * power(d.u_owner, $4))::int,
              s.tag || ' deal ' || (g.k + 1),
              round(exp(ln($5::float8) + d.u_value * (ln($6::float8) - ln($5::float8))))::bigint,
              CASE WHEN d.u_status < $7 THEN 'open'
                   WHEN d.u_status < $8 THEN 'won'
                   WHEN d.u_status < $9 THEN 'lost'
                   ELSE 'abandoned' END,
              t.at, t.at
         FROM bench_spec s
        CROSS JOIN LATERAL generate_series(0, s.n - 1) AS g(k)
        CROSS JOIN LATERAL (
              SELECT pg_temp.draw($1, s.tag || ':stage', g.k)  AS u_stage,
                     pg_temp.draw($1, s.tag || ':owner', g.k)  AS u_owner,
                     pg_temp.draw($1, s.tag || ':value', g.k)  AS u_value,
                     pg_temp.draw($1, s.tag || ':status', g.k) AS u_status) d
        CROSS JOIN LATERAL (
              SELECT $2::timestamptz + make_interval(secs => floor(
                       extract(epoch FROM $3::timestamptz - $2::timestamptz) * sqrt((g.k + 0.5) / s.n))) AS at) t
        ORDER BY t.at, s.ord, g.k`,
      [
        seed,
        TIMELINE.start,
        TIMELINE.end,
        OWNER_SKEW,
        VALUE_RANGE_CENTS.min,
        VALUE_RANGE_CENTS.max,
        STATUS_MIX.open,
        STATUS_MIX.open + STATUS_MIX.won,
        STATUS_MIX.open + STATUS_MIX.won + STATUS_MIX.lost,
      ],
    );
    await db.query('COMMIT');
    return { workspaces, stages };
  } catch (err) {
    await db.query('ROLLBACK');
    throw err;
  }
}

/** Looks the ids up again by name and position: nothing assumes which ids were generated. */
export async function loadIds(db: Client): Promise<GeneratedIds> {
  const { rows } = await db.query<{ name: string; ws: string; position: number; stage: string }>(
    `SELECT w.name, w.id AS ws, s.position, s.id AS stage
       FROM workspaces w JOIN stages s ON s.workspace_id = w.id ORDER BY w.name, s.position`,
  );
  const ids: GeneratedIds = { workspaces: {}, stages: {} };
  for (const r of rows) {
    ids.workspaces[r.name] = Number(r.ws);
    (ids.stages[r.name] ??= []).push(Number(r.stage));
  }
  return ids;
}

export interface DatasetReport {
  fingerprint: string;
  workspaces: {
    name: string;
    opportunities: number;
    stages: number[];
    owners: number;
    statuses: Record<string, number>;
    createdFrom: string;
    createdTo: string;
    valueCents: { min: number; median: number; max: number };
  }[];
  /** Workspace changes between consecutive ids, over all opportunities: high means interleaved. */
  workspaceSwitches: number;
  /** W1 rows whose created_at equals another W1 row's (must be 0 for the exact 50k window). */
  w1DuplicateCreatedAt: number;
  crossWorkspaceStageRefs: number;
}

/**
 * Measures what was generated, from the rows themselves. The fingerprint covers every generated
 * column including ids, so two runs with the same seed must produce the same value.
 */
export async function describeDataset(db: Client): Promise<DatasetReport> {
  const fingerprint = await db.query<{ md5: string }>(
    `SELECT md5(string_agg(concat_ws(':', o.id, w.name, s.position, o.owner_id, o.name, o.value_cents, o.status, o.version,
                                     extract(epoch FROM o.created_at)), ',' ORDER BY o.id)) AS md5
       FROM opportunities o JOIN workspaces w ON w.id = o.workspace_id JOIN stages s ON s.id = o.stage_id`,
  );
  const perWorkspace = await db.query<{
    name: string;
    opportunities: number;
    stages: number[];
    owners: number;
    statuses: Record<string, number>;
    created_from: Date;
    created_to: Date;
    vmin: string;
    vmedian: number;
    vmax: string;
  }>(
    `SELECT w.name, count(*)::int AS opportunities,
            (SELECT array_agg(n ORDER BY position) FROM (
               SELECT s.position, count(o2.id)::int AS n FROM stages s
                 LEFT JOIN opportunities o2 ON o2.workspace_id = s.workspace_id AND o2.stage_id = s.id
                WHERE s.workspace_id = w.id GROUP BY s.position) x) AS stages,
            count(DISTINCT o.owner_id)::int AS owners,
            (SELECT jsonb_object_agg(status, n) FROM (
               SELECT status, count(*)::int AS n FROM opportunities WHERE workspace_id = w.id GROUP BY status) y) AS statuses,
            min(o.created_at) AS created_from, max(o.created_at) AS created_to,
            min(o.value_cents) AS vmin, percentile_disc(0.5) WITHIN GROUP (ORDER BY o.value_cents) AS vmedian,
            max(o.value_cents) AS vmax
       FROM workspaces w JOIN opportunities o ON o.workspace_id = w.id
      GROUP BY w.id, w.name ORDER BY w.name`,
  );
  const switches = await db.query<{ n: number }>(
    `SELECT count(*)::int AS n FROM (
       SELECT workspace_id <> lag(workspace_id) OVER (ORDER BY id) AS switched FROM opportunities) x WHERE switched`,
  );
  const duplicates = await db.query<{ n: number }>(
    `SELECT count(*)::int AS n FROM (
       SELECT o.created_at FROM opportunities o JOIN workspaces w ON w.id = o.workspace_id
        WHERE w.name = 'W1' GROUP BY o.created_at HAVING count(*) > 1) x`,
  );
  const crossRefs = await db.query<{ n: number }>(
    `SELECT count(*)::int AS n FROM opportunities o JOIN stages s ON s.id = o.stage_id WHERE s.workspace_id <> o.workspace_id`,
  );
  return {
    fingerprint: fingerprint.rows[0]!.md5,
    workspaces: perWorkspace.rows.map((r) => ({
      name: r.name,
      opportunities: r.opportunities,
      stages: r.stages,
      owners: r.owners,
      statuses: r.statuses,
      createdFrom: r.created_from.toISOString(),
      createdTo: r.created_to.toISOString(),
      valueCents: { min: Number(r.vmin), median: Number(r.vmedian), max: Number(r.vmax) },
    })),
    workspaceSwitches: switches.rows[0]!.n,
    w1DuplicateCreatedAt: duplicates.rows[0]!.n,
    crossWorkspaceStageRefs: crossRefs.rows[0]!.n,
  };
}

/** Checks the generated rows against the spec; returns every mismatch (empty when it matches). */
export function verifyDataset(report: DatasetReport, specs: readonly WorkspaceSpec[]): string[] {
  const problems: string[] = [];
  for (const spec of specs) {
    const w = report.workspaces.find((x) => x.name === spec.name);
    if (!w) {
      problems.push(`${spec.name}: missing`);
      continue;
    }
    if (w.opportunities !== spec.opportunities) problems.push(`${spec.name}: ${w.opportunities} opportunities, expected ${spec.opportunities}`);
    if (w.stages.length !== spec.stageWeights.length) problems.push(`${spec.name}: ${w.stages.length} stages, expected ${spec.stageWeights.length}`);
    if (w.owners > spec.owners) problems.push(`${spec.name}: ${w.owners} owners, at most ${spec.owners} expected`);
    if (w.stages.some((n) => n === 0)) problems.push(`${spec.name}: an empty stage`);
    const total = spec.stageWeights.reduce((a, b) => a + b, 0);
    spec.stageWeights.forEach((weight, i) => {
      const share = w.stages[i]! / w.opportunities;
      const expected = weight / total;
      // Within 25% of the intended share (relative), or 1.5 points for tiny shares at small scale.
      if (Math.abs(share - expected) > Math.max(expected * 0.25, 0.015)) {
        problems.push(`${spec.name} stage ${i + 1}: share ${share.toFixed(4)}, expected about ${expected.toFixed(4)}`);
      }
    });
    if (Date.parse(w.createdFrom) < Date.parse(TIMELINE.start) || Date.parse(w.createdTo) >= Date.parse(TIMELINE.end)) {
      problems.push(`${spec.name}: created_at outside the timeline`);
    }
    if (w.valueCents.min < VALUE_RANGE_CENTS.min || w.valueCents.max > VALUE_RANGE_CENTS.max) problems.push(`${spec.name}: value out of range`);
  }
  if (report.workspaces.length !== specs.length) problems.push(`${report.workspaces.length} workspaces, expected ${specs.length}`);
  if (report.w1DuplicateCreatedAt !== 0) problems.push(`W1 has ${report.w1DuplicateCreatedAt} duplicated created_at values`);
  if (report.crossWorkspaceStageRefs !== 0) problems.push(`${report.crossWorkspaceStageRefs} cross-workspace stage references`);
  return problems;
}
