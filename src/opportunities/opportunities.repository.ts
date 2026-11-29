import { type Queryable, toSafeInt } from '../database/database';

/**
 * Parameterized SQL for opportunities and their manual transitions. Every statement is scoped by
 * workspace_id: rows of another workspace are never read and then filtered in code.
 */

export const OPPORTUNITY_STATUSES = ['open', 'won', 'lost', 'abandoned'] as const;
export type OpportunityStatus = (typeof OPPORTUNITY_STATUSES)[number];

/** The API representation of an opportunity (workspace is implied by X-Workspace-Id). */
export interface Opportunity {
  id: number;
  stage_id: number;
  owner_id: number;
  name: string;
  value_cents: number;
  status: OpportunityStatus;
  version: number;
  created_at: Date;
  updated_at: Date;
}

export interface Transition {
  id: number;
  opportunity_id: number;
  from_stage_id: number;
  to_stage_id: number;
  source: 'manual' | 'bulk';
  created_at: Date;
}

export interface NewOpportunity {
  stage_id: number;
  owner_id: number;
  name: string;
  value_cents: number;
  status: OpportunityStatus;
}

const COLUMNS = 'id, stage_id, owner_id, name, value_cents, status, version, created_at, updated_at';

interface OpportunityRow {
  id: string;
  stage_id: string;
  owner_id: string;
  name: string;
  value_cents: string;
  status: OpportunityStatus;
  version: number;
  created_at: Date;
  updated_at: Date;
}

function toOpportunity(row: OpportunityRow): Opportunity {
  return {
    id: toSafeInt(row.id),
    stage_id: toSafeInt(row.stage_id),
    owner_id: toSafeInt(row.owner_id),
    name: row.name,
    value_cents: toSafeInt(row.value_cents),
    status: row.status,
    version: row.version,
    created_at: row.created_at,
    updated_at: row.updated_at,
  };
}

/**
 * Inserts only if the stage belongs to the workspace, in one statement: the stage lookup and the
 * insert cannot disagree. Returns null when the stage is not in this workspace.
 */
export async function insertOpportunity(
  db: Queryable,
  workspaceId: number,
  input: NewOpportunity,
): Promise<Opportunity | null> {
  const { rows } = await db.query<OpportunityRow>(
    `INSERT INTO opportunities (workspace_id, stage_id, owner_id, name, value_cents, status)
     SELECT s.workspace_id, s.id, $3, $4, $5, $6
       FROM stages s
      WHERE s.workspace_id = $1 AND s.id = $2
     RETURNING ${COLUMNS}`,
    [workspaceId, input.stage_id, input.owner_id, input.name, input.value_cents, input.status],
  );
  return rows[0] ? toOpportunity(rows[0]) : null;
}

/** Reads and row-locks the opportunity until the transaction ends (the manual move). */
export async function lockOpportunity(
  db: Queryable,
  workspaceId: number,
  id: number,
): Promise<Opportunity | null> {
  const { rows } = await db.query<OpportunityRow>(
    `SELECT ${COLUMNS} FROM opportunities WHERE workspace_id = $1 AND id = $2 FOR UPDATE`,
    [workspaceId, id],
  );
  return rows[0] ? toOpportunity(rows[0]) : null;
}

/** Every opportunity write bumps version, which is how a bulk job sees the edit. The caller holds the row lock. */
export async function updateOpportunityStage(
  db: Queryable,
  workspaceId: number,
  id: number,
  toStageId: number,
): Promise<Opportunity> {
  const { rows } = await db.query<OpportunityRow>(
    `UPDATE opportunities
        SET stage_id = $3, version = version + 1, updated_at = now()
      WHERE workspace_id = $1 AND id = $2
      RETURNING ${COLUMNS}`,
    [workspaceId, id, toStageId],
  );
  if (!rows[0]) throw new Error(`locked opportunity ${id} disappeared during its move`);
  return toOpportunity(rows[0]);
}

export async function insertManualTransition(
  db: Queryable,
  workspaceId: number,
  opportunityId: number,
  fromStageId: number,
  toStageId: number,
): Promise<Transition> {
  const { rows } = await db.query<{
    id: string;
    opportunity_id: string;
    from_stage_id: string;
    to_stage_id: string;
    source: 'manual' | 'bulk';
    created_at: Date;
  }>(
    `INSERT INTO stage_transitions (workspace_id, opportunity_id, from_stage_id, to_stage_id, source)
     VALUES ($1, $2, $3, $4, 'manual')
     RETURNING id, opportunity_id, from_stage_id, to_stage_id, source, created_at`,
    [workspaceId, opportunityId, fromStageId, toStageId],
  );
  const row = rows[0];
  if (!row) throw new Error('transition insert returned no row');
  return {
    id: toSafeInt(row.id),
    opportunity_id: toSafeInt(row.opportunity_id),
    from_stage_id: toSafeInt(row.from_stage_id),
    to_stage_id: toSafeInt(row.to_stage_id),
    source: row.source,
    created_at: row.created_at,
  };
}

/**
 * One keyset page of a stage, ordered by id. Served by opp_ws_stage_id (workspace_id, stage_id,
 * id): an index range scan starting after `afterId`, already in order, so no sort and no OFFSET.
 * `afterId` 0 means "from the start" (ids are positive), which keeps a single query shape.
 */
export async function listStagePage(
  db: Queryable,
  workspaceId: number,
  stageId: number,
  afterId: number,
  fetch: number,
): Promise<Opportunity[]> {
  const { rows } = await db.query<OpportunityRow>(
    `SELECT ${COLUMNS}
       FROM opportunities
      WHERE workspace_id = $1 AND stage_id = $2 AND id > $3
      ORDER BY id
      LIMIT $4`,
    [workspaceId, stageId, afterId, fetch],
  );
  return rows.map(toOpportunity);
}
