import { type Queryable } from '../database/database';

/** Workspace-scoped: a stage of another workspace is indistinguishable from a missing one. */
export async function stageExists(db: Queryable, workspaceId: number, stageId: number): Promise<boolean> {
  const { rowCount } = await db.query('SELECT 1 FROM stages WHERE workspace_id = $1 AND id = $2', [
    workspaceId,
    stageId,
  ]);
  return rowCount === 1;
}
