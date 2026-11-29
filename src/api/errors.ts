import {
  type ArgumentsHost,
  Catch,
  type ExceptionFilter,
  HttpException,
  Inject,
} from '@nestjs/common';
import { LOGGER } from '../common/core.module';
import { type JsonLogger, serializeError } from '../common/logger';

/**
 * An expected API failure. Rendered by ApiExceptionFilter as the architecture's error envelope:
 * { "error": { "code": "...", "message": "...", "details": {} } } (Section 4).
 */
export class ApiError extends Error {
  constructor(
    readonly status: number,
    readonly code: string,
    message: string,
    readonly details: Record<string, unknown> = {},
  ) {
    super(message);
    this.name = 'ApiError';
  }
}

export const Errors = {
  invalidWorkspaceHeader: () =>
    new ApiError(400, 'invalid_workspace_header', 'X-Workspace-Id must be a positive integer.'),
  workspaceNotFound: () => new ApiError(404, 'workspace_not_found', 'The workspace does not exist.'),
  validation: (fields: Record<string, string>) =>
    new ApiError(400, 'validation_failed', 'The request is invalid.', { fields }),
  invalidStage: () =>
    new ApiError(422, 'invalid_stage', 'The requested stage does not exist in this workspace.'),
  opportunityNotFound: () =>
    new ApiError(404, 'opportunity_not_found', 'The opportunity does not exist in this workspace.'),
  stageNotFound: () =>
    new ApiError(404, 'stage_not_found', 'The stage does not exist in this workspace.'),
  jobNotFound: () => new ApiError(404, 'job_not_found', 'The bulk move job does not exist in this workspace.'),
  busyRetry: () =>
    new ApiError(503, 'busy_retry', 'The opportunity is locked by another operation. Retry shortly.'),
  missingIdempotencyKey: () =>
    new ApiError(400, 'missing_idempotency_key', 'The Idempotency-Key header is required.'),
  invalidDestination: () =>
    new ApiError(422, 'invalid_destination', 'The destination stage does not exist in this workspace.'),
  invalidStageFilter: () =>
    new ApiError(422, 'invalid_stage_filter', 'A stage in filters.stage_ids does not exist in this workspace.'),
  tooManyTargets: (max: number) =>
    new ApiError(422, 'too_many_targets', `The request matches more than ${max} opportunities.`, { max }),
  idempotencyKeyReused: () =>
    new ApiError(
      422,
      'idempotency_key_reused',
      'This Idempotency-Key was already used with a different request.',
    ),
  /**
   * 503 submission_timeout. `not_committed`: the submission certainly left nothing behind.
   * `unknown`: the connection failed during COMMIT, so the outcome cannot be known here. In both
   * cases retrying with the same Idempotency-Key is safe and returns the job if one exists.
   */
  submissionTimeout: (outcome: 'not_committed' | 'unknown') =>
    new ApiError(
      503,
      'submission_timeout',
      outcome === 'not_committed'
        ? 'The submission did not complete in time and nothing was committed. Retry with the same Idempotency-Key.'
        : 'The submission outcome is unknown. Retry with the same Idempotency-Key to obtain the job if it was created.',
      { outcome },
    ),
};

interface ErrorBody {
  error: { code: string; message: string; details: Record<string, unknown> };
}

/** Minimal views of the Express request/response, so no Express types are needed. */
interface HttpRequest {
  method: string;
  originalUrl: string;
}
interface HttpResponse {
  status(code: number): { json(body: unknown): void };
}

const HTTP_CODES: Record<number, string> = {
  400: 'bad_request',
  404: 'not_found',
  405: 'method_not_allowed',
  413: 'payload_too_large',
  415: 'unsupported_media_type',
};

/**
 * Every error leaves the API in the same envelope. ApiError carries its own status and code;
 * framework HttpExceptions (unknown route, malformed JSON) are mapped by status; anything else
 * is a 500 whose cause is logged but never sent: no SQL, stack traces or table names leak.
 */
@Catch()
export class ApiExceptionFilter implements ExceptionFilter {
  constructor(@Inject(LOGGER) private readonly logger: JsonLogger) {}

  catch(exception: unknown, host: ArgumentsHost): void {
    const http = host.switchToHttp();
    const { status, body } = this.render(exception, http.getRequest<HttpRequest>());
    http.getResponse<HttpResponse>().status(status).json(body);
  }

  private render(exception: unknown, req: HttpRequest): { status: number; body: ErrorBody } {
    if (exception instanceof ApiError) {
      return envelope(exception.status, exception.code, exception.message, exception.details);
    }
    if (exception instanceof HttpException) {
      const status = exception.getStatus();
      // Our own 400s are ApiErrors; a framework 400 is Nest's wrapping of a request that could
      // not be parsed (invalid JSON body, or bad %-encoding in the URL). Its text is the parser's.
      if (status === 400) {
        return envelope(400, 'malformed_request', 'The request body or URL could not be parsed.');
      }
      if (status < 500) {
        return envelope(status, HTTP_CODES[status] ?? 'http_error', exception.message);
      }
    }
    // body-parser rejects some requests (too large, unsupported charset) with an http-errors
    // client error that Nest passes through unwrapped; its message is written for clients.
    const clientError = asExposedClientError(exception);
    if (clientError) {
      return envelope(clientError.status, HTTP_CODES[clientError.status] ?? 'bad_request', clientError.message);
    }
    this.logger.error(
      { msg: 'unhandled error', method: req.method, path: req.originalUrl, err: serializeError(exception) },
      'ApiExceptionFilter',
    );
    return envelope(500, 'internal_error', 'An unexpected error occurred.');
  }
}

function asExposedClientError(err: unknown): { status: number; message: string } | undefined {
  if (!(err instanceof Error)) return undefined;
  const { status, expose } = err as { status?: unknown; expose?: unknown };
  return typeof status === 'number' && status >= 400 && status < 500 && expose === true
    ? { status, message: err.message }
    : undefined;
}

function envelope(
  status: number,
  code: string,
  message: string,
  details: Record<string, unknown> = {},
): { status: number; body: ErrorBody } {
  return { status, body: { error: { code, message, details } } };
}
