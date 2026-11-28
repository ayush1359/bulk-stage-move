import { hostname } from 'node:os';
import { type AppConfig, loadConfig, type ProcessRole } from '../config/config';
import { JsonLogger } from './logger';

/**
 * Loads configuration for a process and returns its logger. Invalid configuration is reported
 * with a logger that does not depend on that configuration, so the failure is still structured.
 */
export function bootConfig(role: ProcessRole): { config: AppConfig; logger: JsonLogger } {
  const config = loadConfig(role);
  return { config, logger: new JsonLogger(role, config.instanceId, config.logLevel) };
}

export function fallbackLogger(role: ProcessRole): JsonLogger {
  return new JsonLogger(role, process.env.INSTANCE_ID || hostname());
}
