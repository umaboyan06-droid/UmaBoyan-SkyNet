import { describe, expect, it } from 'vitest';
import { assertValidDbSchema, DB_SCHEMA_IDENTIFIER_RE } from '@/lib/db/schema-name';

describe('DB schema name validation', () => {
  it('accepts the default schema name', () => {
    expect(assertValidDbSchema('skynet')).toBe('skynet');
  });

  it('accepts valid SQL identifier schema names', () => {
    for (const name of ['skynet', 'skynet_2', '_internal', 'A1_b2']) {
      expect(assertValidDbSchema(name)).toBe(name);
      expect(DB_SCHEMA_IDENTIFIER_RE.test(name)).toBe(true);
    }
  });

  it('rejects empty schema names', () => {
    expect(() => assertValidDbSchema('')).toThrow(/Invalid DB_SCHEMA/);
  });

  it('rejects names containing hyphens', () => {
    expect(() => assertValidDbSchema('sky-net')).toThrow(/Invalid DB_SCHEMA/);
  });

  it('rejects names containing spaces', () => {
    expect(() => assertValidDbSchema('sky net')).toThrow(/Invalid DB_SCHEMA/);
  });

  it('rejects SQL injection-style schema values', () => {
    const bad = [
      'skynet; DROP TABLE users; --',
      'skynet" OR 1=1 --',
      "skynet'; DROP SCHEMA public; --",
      'skynet.public',
      'skynet/*x*/',
    ];
    for (const name of bad) {
      expect(() => assertValidDbSchema(name)).toThrow(/Invalid DB_SCHEMA/);
    }
  });
});
