/** Unit + integration tests. Integration tests need DATABASE_URL (a role allowed to CREATE DATABASE). */
module.exports = {
  testEnvironment: 'node',
  roots: ['<rootDir>/test'],
  testMatch: ['**/*.spec.ts'],
  transform: { '^.+\\.ts$': ['ts-jest', { tsconfig: 'tsconfig.json' }] },
  testTimeout: 30000,
  // Integration files each create their own scratch database, so they can run in parallel.
  maxWorkers: 4,
};
