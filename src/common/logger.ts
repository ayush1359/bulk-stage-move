import { type LoggerService } from '@nestjs/common';
import { LOG_LEVELS, type LogLevel, type ProcessRole } from '../config/config';

const SEVERITY: Record<LogLevel, number> = Object.fromEntries(
  LOG_LEVELS.map((level, i) => [level, i]),
) as Record<LogLevel, number>;

type Fields = Record<string, unknown>;

/**
 * One JSON object per line on stdout. Every line names the process role and instance, so
 * interleaved output from the API and several worker replicas stays attributable.
 * Implements Nest's LoggerService so framework logs use the same format.
 */
export class JsonLogger implements LoggerService {
  private readonly threshold: number;

  constructor(
    private readonly role: ProcessRole,
    private readonly instanceId: string,
    level: LogLevel = 'log',
  ) {
    this.threshold = SEVERITY[level];
  }

  /** Structured entry point for application code: logger.info('msg', { key: value }). */
  info(msg: string, fields?: Fields, context?: string): void {
    this.write('log', msg, fields, context);
  }

  // --- LoggerService (Nest calls these with (message, ...optionalParams), context last) ---
  log(message: unknown, ...params: unknown[]): void {
    this.fromNest('log', message, params);
  }
  warn(message: unknown, ...params: unknown[]): void {
    this.fromNest('warn', message, params);
  }
  debug(message: unknown, ...params: unknown[]): void {
    this.fromNest('debug', message, params);
  }
  verbose(message: unknown, ...params: unknown[]): void {
    this.fromNest('verbose', message, params);
  }
  fatal(message: unknown, ...params: unknown[]): void {
    this.fromNest('fatal', message, params);
  }
  error(message: unknown, ...params: unknown[]): void {
    this.fromNest('error', message, params);
  }

  /**
   * Accepts Nest's call shapes: (message, context?) and, for errors, (message, stack?, context?).
   * `message` may be a string, an Error, or an object whose `msg` is the text and whose other
   * keys become structured fields.
   */
  private fromNest(level: LogLevel, message: unknown, params: unknown[]): void {
    const strings = params.filter((p): p is string => typeof p === 'string');
    const stack = strings.find(isStack);
    const context = strings.filter((s) => !isStack(s)).at(-1);
    const extra: Fields = stack ? { stack } : {};

    if (message instanceof Error) {
      this.write(level, message.message, { err: serializeError(message), ...extra }, context);
    } else if (message !== null && typeof message === 'object') {
      const { msg, ...rest } = message as Fields;
      this.write(level, toText(msg ?? ''), { ...rest, ...extra }, context);
    } else {
      this.write(level, toText(message), extra, context);
    }
  }

  private write(level: LogLevel, msg: string, fields: Fields | undefined, context?: string): void {
    if (SEVERITY[level] > this.threshold) return;
    const line = {
      time: new Date().toISOString(),
      level,
      process: this.role,
      instance: this.instanceId,
      pid: process.pid,
      ...(context ? { context } : {}),
      msg,
      ...fields,
    };
    process.stdout.write(`${JSON.stringify(line)}\n`);
  }
}

export function serializeError(err: unknown): Fields {
  if (!(err instanceof Error)) return { message: String(err) };
  const out: Fields = { name: err.name, message: err.message, stack: err.stack };
  // Surface PostgreSQL SQLSTATE and similar codes when present.
  const code = (err as { code?: unknown }).code;
  if (typeof code === 'string') out.code = code;
  if (err.cause !== undefined) out.cause = serializeError(err.cause);
  return out;
}

function isStack(text: string): boolean {
  return /\n\s+at /.test(text);
}

function toText(value: unknown): string {
  return typeof value === 'string' ? value : JSON.stringify(value);
}
