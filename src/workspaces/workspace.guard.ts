import {
  type CanActivate,
  createParamDecorator,
  type ExecutionContext,
  Inject,
  Injectable,
} from '@nestjs/common';
import { type Pool } from 'pg';
import { Errors } from '../api/errors';
import { parseWorkspaceHeader } from '../api/validation';
import { PG_POOL } from '../common/core.module';
import { workspaceExists } from './workspaces.repository';

interface WorkspaceScopedRequest {
  headers: Record<string, string | string[] | undefined>;
  workspaceId?: number;
}

/**
 * Resolves the caller's workspace from X-Workspace-Id (the only source of tenancy; bodies and
 * query strings are never trusted for it). 400 invalid_workspace_header if absent, repeated or
 * not a positive integer; 404 workspace_not_found if no such workspace. Runs before any pipe or
 * handler, so an unscoped request never reaches domain code.
 */
@Injectable()
export class WorkspaceGuard implements CanActivate {
  constructor(@Inject(PG_POOL) private readonly pool: Pool) {}

  async canActivate(context: ExecutionContext): Promise<boolean> {
    const request = context.switchToHttp().getRequest<WorkspaceScopedRequest>();
    const workspaceId = parseWorkspaceHeader(request.headers['x-workspace-id']);
    if (workspaceId === undefined) throw Errors.invalidWorkspaceHeader();
    if (!(await workspaceExists(this.pool, workspaceId))) throw Errors.workspaceNotFound();
    request.workspaceId = workspaceId;
    return true;
  }
}

/** The workspace resolved by WorkspaceGuard. Using it on an unguarded route is a programming error. */
export const WorkspaceId = createParamDecorator((_data: unknown, context: ExecutionContext): number => {
  const { workspaceId } = context.switchToHttp().getRequest<WorkspaceScopedRequest>();
  if (workspaceId === undefined) throw new Error('WorkspaceId used on a route without WorkspaceGuard');
  return workspaceId;
});
