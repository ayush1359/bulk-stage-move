import { BENCH_DB, benchAdminUrl, connect, recreateFromTemplate, TEMPLATE_DB } from './bench-db';

/**
 * `make bench-reset`: recreates bsm_bench from bsm_bench_template, discarding everything a run
 * changed. Only the benchmark database can be targeted (assertBenchDatabase).
 */
async function main(): Promise<void> {
  const admin = await connect(benchAdminUrl());
  try {
    await recreateFromTemplate(admin);
    console.log(`${BENCH_DB} recreated from ${TEMPLATE_DB}`);
  } finally {
    await admin.end();
  }
}

main().catch((err: unknown) => {
  console.error(err);
  process.exitCode = 1;
});
