import { type JsonLogger, serializeError } from './logger';

export interface Closable {
  close(): Promise<void>;
}

/**
 * Graceful shutdown shared by the API and the worker. Created before the application boots,
 * so a signal that arrives during startup is never handled by Node's default (immediate kill).
 *
 * First SIGTERM/SIGINT: close the application (Nest shutdown hooks run, pools end) and exit 0.
 * If the signal arrives mid-boot, shutdown starts as soon as the application is attached.
 * If closing fails or exceeds `timeoutMs`, exit 1. A second signal forces an immediate exit 1.
 * The exit code is set rather than calling process.exit(0), so buffered log output is flushed.
 */
export class ShutdownController {
  private app: Closable | undefined;
  private signal: NodeJS.Signals | undefined;

  constructor(
    private readonly logger: JsonLogger,
    private readonly timeoutMs: number,
  ) {
    process.on('SIGTERM', this.onSignal);
    process.on('SIGINT', this.onSignal);
  }

  /** Hands over the booted application. Closes it at once if a signal already arrived. */
  attach(app: Closable): void {
    this.app = app;
    if (this.signal) this.close(app, this.signal);
  }

  private readonly onSignal = (signal: NodeJS.Signals): void => {
    if (this.signal) {
      this.logger.error(`received ${signal} during shutdown; forcing exit`, 'Lifecycle');
      process.exit(1);
    }
    this.signal = signal;
    this.logger.info('shutdown started', { signal, booted: this.app !== undefined }, 'Lifecycle');

    const timer = setTimeout(() => {
      this.logger.error(`shutdown did not finish within ${this.timeoutMs}ms; forcing exit`, 'Lifecycle');
      process.exit(1);
    }, this.timeoutMs);
    timer.unref();

    if (this.app) this.close(this.app, signal);
  };

  private close(app: Closable, signal: NodeJS.Signals): void {
    app.close().then(
      () => {
        this.logger.info('shutdown complete', { signal }, 'Lifecycle');
        process.exitCode = 0;
      },
      (err: unknown) => {
        this.logger.error({ msg: 'shutdown failed', err: serializeError(err) }, 'Lifecycle');
        process.exitCode = 1;
      },
    );
  }
}

/**
 * Last-resort handler for a failed bootstrap: log one structured line and exit non-zero.
 * Exits naturally so the log line is flushed; the timer is a backstop if a handle lingers.
 */
export function exitOnBootFailure(logger: JsonLogger, err: unknown): void {
  logger.fatal({ msg: 'startup failed', err: serializeError(err) }, 'Bootstrap');
  process.exitCode = 1;
  setTimeout(() => process.exit(1), 2_000).unref();
}
