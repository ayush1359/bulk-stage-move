import { mkdir, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { runMigrations } from '../src/migrations/runner';
import { BENCH_DB, benchAdminUrl, connect, databaseExists, dropDatabase, recreateFromTemplate, TEMPLATE_DB, urlFor } from './bench-db';
import { DATASET_SEED, describeDataset, FULL_DATASET, generateDataset, verifyDataset } from './dataset';
import { verifyTargetFilters } from './targets';

/**
 * `make bench-seed`: builds bsm_bench_template (migrated, seeded, VACUUM ANALYZEd) and copies it
 * to bsm_bench. If the template already exists it is verified and left alone; `--reset` (from
 * `make bench-reset-dataset`) drops and rebuilds it. Exits 1 if the data does not match the spec.
 */
const MARKER = `bsm benchmark dataset, seed ${DATASET_SEED}`;

async function main(): Promise<void> {
  const reset = process.argv.includes('--reset');
  const admin = await connect(benchAdminUrl());
  try {
    const exists = await databaseExists(admin, TEMPLATE_DB);
    const timings: Record<string, number> = {};
    if (exists && !reset) {
      const { rows } = await admin.query<{ comment: string | null }>(
        "SELECT shobj_description(oid, 'pg_database') AS comment FROM pg_database WHERE datname = $1",
        [TEMPLATE_DB],
      );
      if (rows[0]?.comment !== MARKER) {
        throw new Error(`${TEMPLATE_DB} exists but was not built by this seed (${rows[0]?.comment}); use make bench-reset-dataset`);
      }
      console.log(`${TEMPLATE_DB} already exists; verifying it (make bench-reset-dataset rebuilds it)`);
    } else {
      await dropDatabase(admin, BENCH_DB);
      await dropDatabase(admin, TEMPLATE_DB);
      await admin.query(`CREATE DATABASE ${TEMPLATE_DB}`);
      const db = await connect(urlFor(TEMPLATE_DB));
      try {
        await runMigrations(db, join(process.cwd(), 'migrations'));
        let t = Date.now();
        await generateDataset(db, FULL_DATASET);
        timings.generate_ms = Date.now() - t;
        t = Date.now();
        await db.query('VACUUM (ANALYZE, FREEZE)');
        timings.vacuum_analyze_ms = Date.now() - t;
      } finally {
        await db.end();
      }
      await admin.query(`COMMENT ON DATABASE ${TEMPLATE_DB} IS '${MARKER}'`);
    }

    const db = await connect(urlFor(TEMPLATE_DB));
    let report;
    let targets;
    try {
      report = await describeDataset(db);
      targets = await verifyTargetFilters(db);
    } finally {
      await db.end();
    }
    const problems = [...verifyDataset(report, FULL_DATASET), ...targets.problems];
    const { rows } = await admin.query<{ size: string }>('SELECT pg_size_pretty(pg_database_size($1)) AS size', [TEMPLATE_DB]);
    const output = { seed: DATASET_SEED, timings, size: rows[0]!.size, report, targets: targets.counts, problems };
    // dataset.json records a generation (with its timings). Verifying an existing template prints
    // the same report but leaves that record alone, so routine `make bench-*` runs don't rewrite it.
    const generated = Object.keys(timings).length > 0;
    if (generated) {
      await mkdir('benchmark/results', { recursive: true });
      await writeFile('benchmark/results/dataset.json', `${JSON.stringify(output, null, 2)}\n`);
    }
    console.log(JSON.stringify({ ...output, report: { ...report, workspaces: report.workspaces.map((w) => `${w.name}: ${w.opportunities}`) } }, null, 2));
    if (problems.length > 0) {
      console.error(`dataset does NOT match its specification:\n  ${problems.join('\n  ')}`);
      process.exitCode = 1;
      return;
    }
    await recreateFromTemplate(admin);
    console.log(`dataset OK; ${BENCH_DB} recreated from ${TEMPLATE_DB}`);
  } finally {
    await admin.end();
  }
}

main().catch((err: unknown) => {
  console.error(err);
  process.exitCode = 1;
});
