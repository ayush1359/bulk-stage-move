import { ApiError } from '../src/api/errors';
import {
  canonicalRequest,
  parseBulkMoveRequest,
  parseIdempotencyKey,
  parseTimestamp,
} from '../src/bulk-moves/bulk-moves.requests';
import { canonicalJson, requestHash } from '../src/bulk-moves/canonical';

/** Hash of a raw JSON body exactly as the endpoint computes it. */
const hashOf = (json: string): string =>
  requestHash(canonicalRequest(parseBulkMoveRequest(JSON.parse(json)))).toString('hex');

function fieldsOf(fn: () => unknown): Record<string, string> {
  try {
    fn();
  } catch (err) {
    if (err instanceof ApiError) return (err.details.fields ?? {}) as Record<string, string>;
    throw err;
  }
  throw new Error('expected a validation error');
}

describe('canonical JSON', () => {
  it('sorts keys at every level and sorts + de-duplicates arrays', () => {
    expect(canonicalJson({ b: 1, a: { d: [3, 1, 3, 2], c: ['won', 'open', 'won'] } })).toBe(
      '{"a":{"c":["open","won"],"d":[1,2,3]},"b":1}',
    );
  });

  it('sorts numbers numerically, not lexically', () => {
    expect(canonicalJson([10, 9, 100])).toBe('[9,10,100]');
  });

  it('refuses values a validated request cannot contain', () => {
    expect(() => canonicalJson(1.5)).toThrow('safe integers only');
    expect(() => canonicalJson(2 ** 53)).toThrow('safe integers only');
  });

  it('serializes the documented example to this exact form', () => {
    const request = parseBulkMoveRequest({
      destination_stage_id: 7,
      filters: {
        stage_ids: [3, 2],
        owner_ids: [42, 41],
        statuses: ['open'],
        value_min_cents: 100000,
        value_max_cents: 5000000,
        created_from: '2025-06-01T00:00:00Z',
        created_to: '2026-01-01T00:00:00Z',
      },
    });
    expect(canonicalJson(canonicalRequest(request))).toBe(
      '{"destination_stage_id":7,"filters":{"created_from":"2025-06-01T00:00:00.000Z",' +
        '"created_to":"2026-01-01T00:00:00.000Z","owner_ids":[41,42],"stage_ids":[2,3],' +
        '"statuses":["open"],"value_max_cents":5000000,"value_min_cents":100000}}',
    );
  });
});

describe('request hash', () => {
  const base = '{"destination_stage_id":7,"filters":{"stage_ids":[2,3],"statuses":["open","won"]}}';

  it('ignores JSON key order and whitespace', () => {
    expect(hashOf('{ "filters": { "statuses": ["open","won"], "stage_ids": [2,3] }, "destination_stage_id": 7 }')).toBe(
      hashOf(base),
    );
  });

  it('ignores the order of set-valued arrays', () => {
    expect(hashOf('{"destination_stage_id":7,"filters":{"stage_ids":[3,2],"statuses":["won","open"]}}')).toBe(
      hashOf(base),
    );
  });

  it('treats equivalent timestamps as equal', () => {
    const at = (ts: string) => hashOf(`{"destination_stage_id":7,"filters":{"created_from":"${ts}"}}`);
    const utc = at('2025-06-01T00:00:00Z');
    expect(at('2025-06-01T00:00:00.000Z')).toBe(utc);
    expect(at('2025-06-01T00:00:00.0Z')).toBe(utc);
    expect(at('2025-06-01T00:00:00+00:00')).toBe(utc);
    expect(at('2025-06-01T05:30:00+05:30')).toBe(utc);
    expect(at('2025-05-31T19:00:00-05:00')).toBe(utc);
    expect(at('2025-06-01T00:00:00.001Z')).not.toBe(utc);
  });

  it('treats omitted filters and an empty filter object as the same request', () => {
    expect(hashOf('{"destination_stage_id":7}')).toBe(hashOf('{"destination_stage_id":7,"filters":{}}'));
  });

  it('changes with the destination', () => {
    expect(hashOf(base.replace('"destination_stage_id":7', '"destination_stage_id":8'))).not.toBe(hashOf(base));
  });

  it.each([
    ['a different set', '{"destination_stage_id":7,"filters":{"stage_ids":[2],"statuses":["open","won"]}}'],
    ['an added filter', '{"destination_stage_id":7,"filters":{"stage_ids":[2,3],"statuses":["open","won"],"owner_ids":[1]}}'],
    ['a dropped filter', '{"destination_stage_id":7,"filters":{"stage_ids":[2,3]}}'],
    ['the same ids under another key', '{"destination_stage_id":7,"filters":{"owner_ids":[2,3],"statuses":["open","won"]}}'],
  ])('changes with %s', (_label, other) => {
    expect(hashOf(other)).not.toBe(hashOf(base));
  });

  it('distinguishes min from max even with equal values', () => {
    expect(hashOf('{"destination_stage_id":7,"filters":{"value_min_cents":5}}')).not.toBe(
      hashOf('{"destination_stage_id":7,"filters":{"value_max_cents":5}}'),
    );
  });

  it('is deterministic across repeated computations', () => {
    const hashes = new Set(Array.from({ length: 50 }, () => hashOf(base)));
    expect(hashes.size).toBe(1);
    expect(requestHash(canonicalRequest(parseBulkMoveRequest(JSON.parse(base))))).toHaveLength(32);
  });
});

describe('parseBulkMoveRequest', () => {
  const parse = (filters: unknown, extra: Record<string, unknown> = {}) =>
    parseBulkMoveRequest({ destination_stage_id: 7, filters, ...extra });

  it('normalizes: sorted arrays, UTC timestamps, absent filters omitted', () => {
    expect(parse({ owner_ids: [9, 3], created_to: '2026-01-01T01:00:00+01:00' })).toEqual({
      destination_stage_id: 7,
      filters: { owner_ids: [3, 9], created_to: '2026-01-01T00:00:00.000Z' },
    });
  });

  it.each([
    ['destination missing', {}, { destination_stage_id: undefined }, 'destination_stage_id', 'is required'],
    ['destination zero', {}, { destination_stage_id: 0 }, 'destination_stage_id', 'must be a positive integer'],
    ['unknown top-level field', {}, { dry_run: true }, 'dry_run', 'is not an allowed field'],
    ['filters not an object', [1], {}, 'filters', 'must be a JSON object'],
    ['unknown filter', { region: 'eu' }, {}, 'filters.region', 'is not an allowed field'],
    ['empty stage_ids', { stage_ids: [] }, {}, 'filters.stage_ids', 'must be an array of 1 to 100 positive integers'],
    ['101 owner_ids', { owner_ids: Array.from({ length: 101 }, (_, i) => i + 1) }, {}, 'filters.owner_ids', 'must be an array of 1 to 100 positive integers'],
    ['string ids', { stage_ids: ['2'] }, {}, 'filters.stage_ids', 'must contain positive integers only'],
    ['duplicate ids', { owner_ids: [4, 4] }, {}, 'filters.owner_ids', 'must not contain duplicates'],
    ['unknown status', { statuses: ['pending'] }, {}, 'filters.statuses', 'must be a non-empty subset of open, won, lost, abandoned'],
    ['empty statuses', { statuses: [] }, {}, 'filters.statuses', 'must be a non-empty subset of open, won, lost, abandoned'],
    ['duplicate statuses', { statuses: ['open', 'open'] }, {}, 'filters.statuses', 'must not contain duplicates'],
    ['negative min', { value_min_cents: -1 }, {}, 'filters.value_min_cents', 'must be a non-negative integer'],
    ['fractional max', { value_max_cents: 2.5 }, {}, 'filters.value_max_cents', 'must be a non-negative integer'],
    ['min above max', { value_min_cents: 10, value_max_cents: 9 }, {}, 'filters.value_min_cents', 'must not exceed filters.value_max_cents'],
    ['from not before to', { created_from: '2026-01-01T00:00:00Z', created_to: '2026-01-01T00:00:00Z' }, {}, 'filters.created_from', 'must be before filters.created_to'],
  ])('rejects %s', (_label, filters, extra, field, message) => {
    expect(fieldsOf(() => parse(filters, extra))).toEqual({ [field]: message });
  });

  it('accepts min equal to max (inclusive range)', () => {
    expect(parse({ value_min_cents: 5, value_max_cents: 5 }).filters).toEqual({ value_min_cents: 5, value_max_cents: 5 });
  });

  it('reports every problem at once', () => {
    expect(Object.keys(fieldsOf(() => parse({ stage_ids: [], statuses: ['x'], region: 1 }, { destination_stage_id: -1 }))).sort()).toEqual(
      ['destination_stage_id', 'filters.region', 'filters.stage_ids', 'filters.statuses'],
    );
  });
});

describe('parseTimestamp', () => {
  it.each([
    ['2025-06-01T00:00:00Z', '2025-06-01T00:00:00.000Z'],
    ['2025-06-01T00:00:00.5Z', '2025-06-01T00:00:00.500Z'],
    ['2024-02-29T23:59:59.999Z', '2024-02-29T23:59:59.999Z'],
    ['2025-06-01T00:00:00-02:30', '2025-06-01T02:30:00.000Z'],
  ])('parses %s as %s', (input, iso) => {
    expect(parseTimestamp(input)?.toISOString()).toBe(iso);
  });

  it.each([
    '2025-06-01',
    '2025-06-01T00:00:00',
    '2025-06-01 00:00:00Z',
    '2025-06-01T00:00:00z',
    '2025-02-30T00:00:00Z',
    '2025-13-01T00:00:00Z',
    '2025-06-01T24:00:00Z',
    '2025-06-01T00:00:60Z',
    '2025-06-01T00:00:00.123456Z',
    '2025-06-01T00:00:00+24:00',
    '0000-01-01T00:00:00Z',
    'yesterday',
  ])('rejects %s', (input) => {
    expect(parseTimestamp(input)).toBeUndefined();
  });
});

describe('parseIdempotencyKey', () => {
  it('requires a key of 1 to 255 characters', () => {
    const codeOf = (fn: () => unknown): string | undefined => {
      try {
        fn();
      } catch (err) {
        return err instanceof ApiError ? err.code : undefined;
      }
      return undefined;
    };
    expect(codeOf(() => parseIdempotencyKey(undefined))).toBe('missing_idempotency_key');
    expect(codeOf(() => parseIdempotencyKey(''))).toBe('missing_idempotency_key');
    expect(parseIdempotencyKey('k'.repeat(255))).toHaveLength(255);
    expect(fieldsOf(() => parseIdempotencyKey('k'.repeat(256)))).toEqual({
      'Idempotency-Key': 'must be 1 to 255 characters',
    });
  });
});
