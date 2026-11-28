import { createHash } from 'node:crypto';

/**
 * Canonical form of a bulk-move request, hashed into bulk_jobs.request_hash (Section 4):
 * object keys sorted, set-valued arrays sorted and de-duplicated, timestamps already normalized
 * to UTC by the parser, the destination included, absent filters omitted. Two requests that mean
 * the same thing serialize to the same bytes; any difference in meaning changes the bytes.
 *
 * The serializer is explicit rather than JSON.stringify on the parsed body: it accepts only the
 * value types a validated request can contain and fails loudly on anything else.
 */

export type CanonicalValue = string | number | boolean | null | CanonicalValue[] | { [key: string]: CanonicalValue };

export function canonicalJson(value: CanonicalValue): string {
  if (value === null || typeof value === 'boolean') return JSON.stringify(value);
  if (typeof value === 'string') return JSON.stringify(value);
  if (typeof value === 'number') {
    if (!Number.isSafeInteger(value)) throw new Error(`canonical form allows safe integers only (got ${value})`);
    return String(value);
  }
  if (Array.isArray(value)) {
    return `[${normalizeSet(value).map(canonicalJson).join(',')}]`;
  }
  const keys = Object.keys(value).sort();
  return `{${keys.map((k) => `${JSON.stringify(k)}:${canonicalJson(value[k] as CanonicalValue)}`).join(',')}}`;
}

/** Every array in a bulk request is a set: sort by a total order, then drop repeats. */
function normalizeSet(values: CanonicalValue[]): CanonicalValue[] {
  const keyed = values.map((v) => ({ v, key: canonicalJson(v), num: typeof v === 'number' }));
  keyed.sort((a, b) => {
    if (a.num && b.num) return (a.v as number) - (b.v as number);
    if (a.num !== b.num) return a.num ? -1 : 1;
    return a.key < b.key ? -1 : a.key > b.key ? 1 : 0;
  });
  return keyed.filter((e, i) => i === 0 || e.key !== keyed[i - 1]?.key).map((e) => e.v);
}

/** SHA-256 of the canonical JSON: the 32 bytes stored in bulk_jobs.request_hash. */
export function requestHash(value: CanonicalValue): Buffer {
  return createHash('sha256').update(canonicalJson(value), 'utf8').digest();
}
