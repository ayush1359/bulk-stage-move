import { type Queryable } from '../database/database';

export async function workspaceExists(db: Queryable, workspaceId: number): Promise<boolean> {
  const { rowCount } = await db.query('SELECT 1 FROM workspaces WHERE id = $1', [workspaceId]);
  return rowCount === 1;
}
