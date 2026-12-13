/**
 * Shared PostgreSQL schema-identifier validation.
 *
 * Schema names are SQL identifiers and cannot be parameterized. Validate them
 * before interpolation to prevent injection via misconfigured env.
 */
export const DB_SCHEMA_IDENTIFIER_RE = /^[A-Za-z_][A-Za-z0-9_]*$/;

export function assertValidDbSchema(schema: string): string {
  if (!DB_SCHEMA_IDENTIFIER_RE.test(schema)) {
    throw new Error(`Invalid DB_SCHEMA "${schema}": must be a plain SQL identifier`);
  }
  return schema;
}
