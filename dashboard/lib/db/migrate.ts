/**
 * XDC SkyNet - Database Migration System
 * Manages schema versioning with up/down migrations
 *
 * SINGLE MIGRATION PATH (Sprint 7 Day 1, PR closes #145 #249 #132 #268)
 * - Only *.up.sql / *.down.sql files are picked up. Loose *.sql files in
 *   migrations/ will cause a startup error — rename them or they will block runs.
 * - Use `npm run db:migrate` (this runner). Do NOT use `npm run db:init`.
 * - On a fresh DB, run `npm run db:migrate` to replay all migrations from 001.
 * - If a DB was initialised via the old `db:init` (schema.sql dump) and
 *   schema_migrations is empty, run `npm run db:migrate:baseline <id>` first
 *   to mark migrations 001-<id> as applied without re-executing their SQL.
 */

// #348: `npm run db:migrate` runs outside Next.js, so it never gets Next's
// automatic .env.local loading and users had to export DATABASE_URL/API_KEYS
// by hand. This side-effect import must stay FIRST so process.env is
// populated before ../env parses it at module load.
import '../load-env';
import { Pool } from 'pg';
import * as fs from 'fs/promises';
import * as path from 'path';
import { logger } from '../logger';
import { env } from '../env';
import { assertValidDbSchema } from './schema-name';

// =============================================================================
// Types
// =============================================================================

interface Migration {
  id: number;
  name: string;
  up: string;
  down: string;
}

interface MigrationRecord {
  id: number;
  name: string;
  applied_at: Date;
}

// =============================================================================
// Configuration
// =============================================================================

const MIGRATIONS_DIR = env.MIGRATIONS_DIR ?? path.join(process.cwd(), 'migrations');
const DB_SCHEMA = assertValidDbSchema(env.DB_SCHEMA);

// =============================================================================
// Migration Table Setup
// =============================================================================

async function ensureMigrationTable(pool: Pool): Promise<void> {
  // Ensure the schema itself exists before trying to create the ledger table.
  // On a completely fresh DB, migration 001 creates the schema — but the ledger
  // table must exist before we can run any migration, so we bootstrap it here.
  await pool.query(`CREATE SCHEMA IF NOT EXISTS ${DB_SCHEMA}`);
  await pool.query(`
    CREATE TABLE IF NOT EXISTS ${DB_SCHEMA}.schema_migrations (
      id SERIAL PRIMARY KEY,
      name VARCHAR(255) NOT NULL UNIQUE,
      applied_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
    )
  `);
}

// =============================================================================
// Stale-file guard
// Fail loudly if any NNN_name.sql file exists that does NOT match *.up.sql
// or *.down.sql — these are invisible to the runner and a sign of the old
// half-manual workflow.
// =============================================================================

async function assertNoLooseSqlFiles(): Promise<void> {
  const files = await fs.readdir(MIGRATIONS_DIR).catch(() => [] as string[]);
  const loose = files.filter(
    (f: string) => /^\d+_.+\.sql$/.test(f) && !f.endsWith('.up.sql') && !f.endsWith('.down.sql')
  );
  if (loose.length > 0) {
    console.error(
      `\nERROR: Found ${loose.length} migration file(s) that the runner will IGNORE:\n` +
        loose.map((f: string) => `  - ${f}`).join('\n') +
        '\n\nRename each to NNN_name.up.sql (and optionally NNN_name.down.sql).\n' +
        'See docs/AGENCY-AGENTS-PLAYBOOK.md §"Single migration path" for the convention.\n'
    );
    process.exit(1);
  }
}

// =============================================================================
// Schema-vs-ledger drift guard
// Detect the db:init footgun: live schema objects exist but schema_migrations
// is empty — meaning the schema was loaded from a pg_dump snapshot, not the
// runner. Running migrations on top of that will cause "already exists" errors.
// =============================================================================

async function assertLedgerConsistency(pool: Pool): Promise<void> {
  // Count tables in the skynet schema (a proxy for "has objects been created")
  const objectCountResult = await pool.query<{ cnt: string }>(`
    SELECT COUNT(*) AS cnt
    FROM information_schema.tables
    WHERE table_schema = $1
      AND table_name != 'schema_migrations'
  `, [DB_SCHEMA]);
  const objectCount = parseInt(objectCountResult.rows[0]?.cnt ?? '0', 10);

  const ledgerResult = await pool.query<{ cnt: string }>(
    `SELECT COUNT(*) AS cnt FROM ${DB_SCHEMA}.schema_migrations`
  );
  const ledgerCount = parseInt(ledgerResult.rows[0]?.cnt ?? '0', 10);

  if (objectCount > 0 && ledgerCount === 0) {
    console.error(
      '\nERROR: The database has schema objects but schema_migrations is empty.\n' +
        'This usually means the DB was initialised with the old `db:init` command\n' +
        '(which loads lib/db/schema.sql and bypasses the migrations ledger).\n\n' +
        'To fix:\n' +
        '  1. Determine the last migration already applied (e.g. 019 if you see\n' +
        '     restart_history_table in the DB).\n' +
        '  2. Run: npm run db:migrate:baseline <id>   (e.g. db:migrate:baseline 19)\n' +
        '     This inserts ledger rows for 001-<id> without re-running their SQL.\n' +
        '  3. Then run: npm run db:migrate\n\n' +
        'On a FRESH DB (no objects at all) just run: npm run db:migrate\n'
    );
    process.exit(1);
  }
}

// =============================================================================
// Migration Loading
// =============================================================================

async function loadMigrations(): Promise<Migration[]> {
  const migrations: Migration[] = [];

  try {
    const files = await fs.readdir(MIGRATIONS_DIR);

    // Filter and sort migration files — only *.up.sql / *.down.sql
    const migrationFiles = files
      .filter((f: string) => f.match(/^\d+_.+\.(up|down)\.sql$/))
      .sort();

    // Group by ID
    const grouped = new Map<number, { name: string; up?: string; down?: string }>();
    // #453: two files sharing a numeric ID used to silently overwrite each
    // other in this grouping step, so one migration never ran. Track every
    // file per ID and fail loudly instead of shadowing.
    const filesById = new Map<number, string[]>();

    for (const file of migrationFiles) {
      const match = file.match(/^(\d+)_(.+)\.(up|down)\.sql$/);
      if (!match) continue;

      const [, idStr, name, direction] = match;
      const id = parseInt(idStr!, 10);

      if (!grouped.has(id)) {
        grouped.set(id, { name: name! });
        filesById.set(id, []);
      }
      filesById.get(id)!.push(file);

      const content = await fs.readFile(path.join(MIGRATIONS_DIR, file), 'utf-8');
      const entry = grouped.get(id)!;

      if (direction === 'up') {
        entry.up = content;
      } else {
        entry.down = content;
      }
    }

    // #453: fail loudly on duplicate numeric IDs (one .up.sql + one .down.sql
    // per ID is the only valid pairing).
    const duplicates = [...filesById.entries()].filter(
      ([, files]) => files.filter(f => f.endsWith('.up.sql')).length > 1
    );
    if (duplicates.length > 0) {
      console.error(
        `\nERROR: Found ${duplicates.length} migration ID(s) with more than one .up.sql file:\n` +
          duplicates
            .map(([id, files]) => `  - ${id.toString().padStart(3, '0')}: ${files.join(', ')}`)
            .join('\n') +
          '\n\nEach migration needs a unique numeric ID — renumber the newer file(s).\n'
      );
      process.exit(1);
    }

    // Convert to array
    for (const [id, entry] of grouped) {
      if (entry.up) {
        migrations.push({
          id,
          name: entry.name,
          up: entry.up,
          down: entry.down || '',
        });
      }
    }

    return migrations.sort((a, b) => a.id - b.id);
  } catch (error) {
    logger.error('Failed to load migrations', error as Error);
    return [];
  }
}

async function getAppliedMigrations(pool: Pool): Promise<MigrationRecord[]> {
  const result = await pool.query(
    `SELECT id, name, applied_at FROM ${DB_SCHEMA}.schema_migrations ORDER BY id`
  );
  return result.rows;
}

// =============================================================================
// Migration Execution
// =============================================================================

export async function migrate(
  pool: Pool,
  target?: number,
  dryRun: boolean = false
): Promise<void> {
  await assertNoLooseSqlFiles();
  await ensureMigrationTable(pool);
  await assertLedgerConsistency(pool);

  const migrations = await loadMigrations();
  const applied = await getAppliedMigrations(pool);
  const appliedIds = new Set(applied.map(a => a.id));
  // #778: also index by name. schema_migrations enforces UNIQUE(name) while
  // applied-ness was only ever checked by id, so a migration that got
  // renumbered (e.g. 002_add_indexes -> 040_add_indexes) looked pending under
  // its new id, was re-run, and then failed inserting its ledger row on the
  // name collision — aborting the whole run and stranding every migration
  // behind it. Treat a name already in the ledger as applied.
  const appliedNames = new Set(applied.map(a => a.name));

  // Startup summary
  const pending = migrations.filter(
    m => !appliedIds.has(m.id) && !appliedNames.has(m.name)
  );
  console.log(
    `[migrate] dir=${MIGRATIONS_DIR}  total=${migrations.length}  applied=${applied.length}  pending=${pending.length}`
  );

  // Determine which migrations to apply. #778: name check mirrors `pending`
  // above — a renumbered migration must not be re-run.
  const isApplied = (m: Migration) =>
    appliedIds.has(m.id) || appliedNames.has(m.name);
  const toApply = migrations.filter(m => {
    if (target !== undefined) {
      return m.id <= target && !isApplied(m);
    }
    return !isApplied(m);
  });

  if (toApply.length === 0) {
    logger.info('No migrations to apply');
    return;
  }

  if (dryRun) {
    console.log(`\n[dry-run] Would apply ${toApply.length} migration(s):`);
    for (const m of toApply) {
      console.log(`  ${m.id.toString().padStart(3, '0')}_${m.name}.up.sql`);
    }
    console.log('');
    return;
  }

  logger.info(`Applying ${toApply.length} migration(s)...`);

  for (const migration of toApply) {
    const client = await pool.connect();

    try {
      await client.query('BEGIN');

      logger.info(`Applying migration ${migration.id}: ${migration.name}`);
      await client.query(migration.up);

      // #778: schema_migrations enforces UNIQUE(name). A bare INSERT here threw
      // a unique violation whenever a migration had been renumbered, which
      // aborted the entire run and left every later migration unapplied AND
      // unrecorded — the cause of 83 unrecorded migrations and of the missing
      // indexes in #774 / retention in #228. Reconcile the id instead.
      await client.query(
        `INSERT INTO ${DB_SCHEMA}.schema_migrations (id, name) VALUES ($1, $2)
         ON CONFLICT (name) DO UPDATE SET id = EXCLUDED.id`,
        [migration.id, migration.name]
      );

      await client.query('COMMIT');
      logger.info(`Migration ${migration.id} applied successfully`);
    } catch (error) {
      await client.query('ROLLBACK').catch(() => {});
      logger.error(`Migration ${migration.id} failed`, error as Error);
      throw error;
    } finally {
      client.release();
    }
  }

  logger.info('All migrations applied successfully');
}

export async function rollback(pool: Pool, steps: number = 1): Promise<void> {
  await ensureMigrationTable(pool);

  const migrations = await loadMigrations();
  const applied = await getAppliedMigrations(pool);

  if (applied.length === 0) {
    logger.info('No migrations to rollback');
    return;
  }

  // Get migrations to rollback
  const toRollback = applied
    .slice(-steps)
    .map(a => migrations.find(m => m.id === a.id))
    .filter((m): m is Migration => m !== undefined)
    .reverse();

  if (toRollback.length === 0) {
    logger.info('No migrations to rollback');
    return;
  }

  logger.info(`Rolling back ${toRollback.length} migration(s)...`);

  for (const migration of toRollback) {
    if (!migration.down) {
      logger.warn(`Migration ${migration.id} has no down script, skipping`);
      continue;
    }

    const client = await pool.connect();

    try {
      await client.query('BEGIN');

      logger.info(`Rolling back migration ${migration.id}: ${migration.name}`);
      await client.query(migration.down);

      await client.query(
        `DELETE FROM ${DB_SCHEMA}.schema_migrations WHERE id = $1`,
        [migration.id]
      );

      await client.query('COMMIT');
      logger.info(`Migration ${migration.id} rolled back successfully`);
    } catch (error) {
      await client.query('ROLLBACK').catch(() => {});
      logger.error(`Rollback of migration ${migration.id} failed`, error as Error);
      throw error;
    } finally {
      client.release();
    }
  }

  logger.info('Rollback completed');
}

export async function status(pool: Pool): Promise<void> {
  await ensureMigrationTable(pool);

  const migrations = await loadMigrations();
  const applied = await getAppliedMigrations(pool);
  const appliedIds = new Set(applied.map(a => a.id));

  console.log('\nMigration Status\n');
  console.log('ID  | Name                           | Status    | Applied At');
  console.log('----|--------------------------------|-----------|----------------------');

  for (const migration of migrations) {
    const isApplied = appliedIds.has(migration.id);
    const appliedRecord = applied.find(a => a.id === migration.id);
    const statusLabel = isApplied ? 'Applied' : 'Pending';
    const appliedAt = appliedRecord
      ? appliedRecord.applied_at.toISOString()
      : '-';

    console.log(
      `${migration.id.toString().padEnd(3)} | ${migration.name.padEnd(30)} | ${statusLabel.padEnd(9)} | ${appliedAt}`
    );
  }

  const pending = migrations.filter(m => !appliedIds.has(m.id)).length;
  console.log(`\n${applied.length} applied, ${pending} pending`);
}

export async function create(name: string): Promise<void> {
  const migrations = await loadMigrations();
  const nextId = migrations.length > 0
    ? Math.max(...migrations.map(m => m.id)) + 1
    : 1;

  const paddedId = nextId.toString().padStart(3, '0');
  const fileName = name.toLowerCase().replace(/\s+/g, '_');

  const upFile = `${paddedId}_${fileName}.up.sql`;
  const downFile = `${paddedId}_${fileName}.down.sql`;

  // Ensure migrations directory exists
  await fs.mkdir(MIGRATIONS_DIR, { recursive: true });

  // Create files
  await fs.writeFile(
    path.join(MIGRATIONS_DIR, upFile),
    `-- Migration ${nextId}: ${name}\n-- Up\n\n`,
    'utf-8'
  );

  await fs.writeFile(
    path.join(MIGRATIONS_DIR, downFile),
    `-- Migration ${nextId}: ${name}\n-- Down\n\n`,
    'utf-8'
  );

  logger.info(`Created migration files:`);
  logger.info(`  - ${upFile}`);
  logger.info(`  - ${downFile}`);
}

/**
 * baseline <upToId>
 * Inserts ledger rows for migrations 001 through <upToId> WITHOUT executing
 * their SQL. Use this when a DB was initialised via the old `db:init` path
 * (schema.sql dump) and schema_migrations is empty.
 *
 * Example:
 *   npm run db:migrate:baseline 19
 * marks migrations 001-019 as applied so the next `npm run db:migrate`
 * only runs the delta (020 onward).
 */
export async function baseline(pool: Pool, upToId: number): Promise<void> {
  await ensureMigrationTable(pool);

  const migrations = await loadMigrations();
  const applied = await getAppliedMigrations(pool);
  const appliedIds = new Set(applied.map(a => a.id));

  const toMark = migrations.filter(m => m.id <= upToId && !appliedIds.has(m.id));

  if (toMark.length === 0) {
    console.log(`[baseline] Nothing to mark — all migrations up to ${upToId} already in ledger.`);
    return;
  }

  console.log(`[baseline] Marking ${toMark.length} migration(s) as applied (no SQL executed):`);

  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    for (const m of toMark) {
      await client.query(
        `INSERT INTO ${DB_SCHEMA}.schema_migrations (id, name) VALUES ($1, $2) ON CONFLICT DO NOTHING`,
        [m.id, m.name]
      );
      console.log(`  [baseline] marked ${m.id.toString().padStart(3, '0')}_${m.name}`);
    }
    await client.query('COMMIT');
  } catch (error) {
    await client.query('ROLLBACK').catch(() => {});
    throw error;
  } finally {
    client.release();
  }

  console.log(`[baseline] Done. Run 'npm run db:migrate' to apply remaining migrations.`);
}

// =============================================================================
// CLI Interface
// =============================================================================

async function main() {
  const command = process.argv[2];
  const arg = process.argv[3];
  const dryRun = process.argv.includes('--dry-run');

  const { getPool, closePool } = await import('./client');
  const pool = getPool();

  try {
    switch (command) {
      case 'up':
        await migrate(pool, arg && !arg.startsWith('--') ? parseInt(arg, 10) : undefined, dryRun);
        break;

      case 'down':
        await rollback(pool, arg && !arg.startsWith('--') ? parseInt(arg, 10) : 1);
        break;

      case 'status':
        await status(pool);
        break;

      case 'baseline': {
        if (!arg || isNaN(parseInt(arg, 10))) {
          console.error('Usage: migrate baseline <migration-id>');
          console.error('Example: migrate baseline 19');
          process.exit(1);
        }
        await baseline(pool, parseInt(arg, 10));
        break;
      }

      case 'create':
        if (!arg) {
          console.error('Usage: migrate create <migration-name>');
          process.exit(1);
        }
        await create(arg);
        break;

      default:
        console.log('Usage: migrate [up|down|status|baseline|create] [arg] [--dry-run]');
        console.log('');
        console.log('Commands:');
        console.log('  up [target] [--dry-run]  Apply pending migrations (up to optional target)');
        console.log('  down [steps]             Rollback migrations (default: 1 step)');
        console.log('  status                   Show migration status');
        console.log('  baseline <id>            Mark migrations 001-<id> applied without running SQL');
        console.log('                           (recovery from old db:init path)');
        console.log('  create <name>            Create a new migration file pair');
        process.exit(1);
    }
  } finally {
    await closePool();
  }
}

if (require.main === module) {
  main().catch((error) => {
    console.error(error);
    process.exit(1);
  });
}
