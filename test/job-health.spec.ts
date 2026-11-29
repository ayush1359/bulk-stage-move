import { type Blocker, deriveHealth, type HealthInput, STUCK_AFTER_MS } from '../src/bulk-moves/job-health';

const NOW = new Date('2026-11-29T12:00:00.000Z');
const ago = (ms: number) => new Date(NOW.getTime() - ms);
const ahead = (ms: number) => new Date(NOW.getTime() + ms);
const SEC = 1_000;
const MIN = 60 * SEC;

function job(overrides: Partial<HealthInput>): HealthInput {
  return { status: 'queued', createdAt: ago(10 * SEC), lastProgressAt: null, leaseExpiresAt: null, hasLastError: false, ...overrides };
}

const running = (overrides: Partial<HealthInput> = {}) => job({ status: 'running', leaseExpiresAt: ahead(20 * SEC), ...overrides });
const healthyBlocker: Blocker = { createdAt: ago(30 * MIN), lastProgressAt: ago(2 * SEC), leaseExpiresAt: ahead(25 * SEC) };

/** Section 9 health, every state and every precedence edge, against a fixed database clock. */
describe('deriveHealth', () => {
  it('STUCK_AFTER_MS is the architecture’s 5 minutes', () => {
    expect(STUCK_AFTER_MS).toBe(300_000);
  });

  describe('terminal states win over everything', () => {
    it.each(['completed', 'failed'] as const)('%s, even with an old timestamp, an error and an expired lease field', (status) => {
      expect(deriveHealth(job({ status, createdAt: ago(60 * MIN), hasLastError: true, leaseExpiresAt: ago(MIN) }), NOW)).toBe(status);
    });
  });

  describe('running', () => {
    it('progressing: live lease and recent progress', () => {
      expect(deriveHealth(running({ lastProgressAt: ago(SEC) }), NOW)).toBe('progressing');
    });

    it('progressing: just claimed, no progress yet (last_progress_at NULL)', () => {
      expect(deriveHealth(running({ createdAt: ago(5 * SEC) }), NOW)).toBe('progressing');
    });

    it('progressing: live lease, last progress 60s–5min ago (the Section 9 gap)', () => {
      expect(deriveHealth(running({ lastProgressAt: ago(2 * MIN) }), NOW)).toBe('progressing');
    });

    it('stalled: the lease expired (worker presumed dead), even with recent progress', () => {
      expect(deriveHealth(running({ lastProgressAt: ago(SEC), leaseExpiresAt: ago(1) }), NOW)).toBe('stalled');
    });

    it('stalled wins over stuck', () => {
      expect(deriveHealth(running({ lastProgressAt: ago(10 * MIN), leaseExpiresAt: ago(SEC) }), NOW)).toBe('stalled');
    });

    it('a lease expiring exactly now is still live', () => {
      expect(deriveHealth(running({ lastProgressAt: ago(SEC), leaseExpiresAt: NOW }), NOW)).toBe('progressing');
    });

    it('stuck: a live lease but nothing committed for more than 5 minutes', () => {
      expect(deriveHealth(running({ lastProgressAt: ago(STUCK_AFTER_MS + 1) }), NOW)).toBe('stuck');
      expect(deriveHealth(running({ lastProgressAt: ago(STUCK_AFTER_MS) }), NOW)).toBe('progressing'); // boundary: > 5 min
    });

    it('stuck, never progressed: measured from created_at', () => {
      expect(deriveHealth(running({ createdAt: ago(STUCK_AFTER_MS + SEC) }), NOW)).toBe('stuck');
    });
  });

  describe('queued', () => {
    it('waiting: no last_error (new or yielded)', () => {
      expect(deriveHealth(job({}), NOW)).toBe('waiting');
      expect(deriveHealth(job({ lastProgressAt: ago(30 * SEC) }), NOW)).toBe('waiting');
    });

    it('retrying: last_error set, whether the retry is still scheduled or already due', () => {
      expect(deriveHealth(job({ hasLastError: true }), NOW)).toBe('retrying');
    });

    it('retrying wins over waiting, stuck wins over retrying', () => {
      expect(deriveHealth(job({ hasLastError: true, createdAt: ago(STUCK_AFTER_MS + SEC) }), NOW)).toBe('stuck');
    });

    it('stuck: waiting for a worker for more than 5 minutes with nothing blocking it (no workers running)', () => {
      expect(deriveHealth(job({ createdAt: ago(STUCK_AFTER_MS + SEC) }), NOW)).toBe('stuck');
      expect(deriveHealth(job({ createdAt: ago(60 * MIN), lastProgressAt: ago(STUCK_AFTER_MS + SEC) }), NOW)).toBe('stuck');
    });

    it('not stuck: recent progress before a yield resets the clock', () => {
      expect(deriveHealth(job({ createdAt: ago(60 * MIN), lastProgressAt: ago(MIN) }), NOW)).toBe('waiting');
    });

    describe('blocked by the running job of its workspace', () => {
      it('waiting however long it waits, while the blocker is progressing', () => {
        expect(deriveHealth(job({ createdAt: ago(60 * MIN) }), NOW, healthyBlocker)).toBe('waiting');
        expect(deriveHealth(job({ createdAt: ago(60 * MIN), hasLastError: true }), NOW, healthyBlocker)).toBe('retrying');
      });

      it('stuck after 5 minutes when the blocker is stalled (expired lease)', () => {
        const stalled: Blocker = { ...healthyBlocker, leaseExpiresAt: ago(SEC) };
        expect(deriveHealth(job({ createdAt: ago(60 * MIN) }), NOW, stalled)).toBe('stuck');
      });

      it('stuck after 5 minutes when the blocker is itself stuck', () => {
        const stuck: Blocker = { ...healthyBlocker, lastProgressAt: ago(10 * MIN) };
        expect(deriveHealth(job({ createdAt: ago(60 * MIN) }), NOW, stuck)).toBe('stuck');
      });

      it('an unhealthy blocker changes nothing before the 5 minutes are up', () => {
        const stalled: Blocker = { ...healthyBlocker, leaseExpiresAt: ago(SEC) };
        expect(deriveHealth(job({ createdAt: ago(MIN) }), NOW, stalled)).toBe('waiting');
      });
    });
  });
});
