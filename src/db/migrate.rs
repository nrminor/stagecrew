//! Upgrade historical layouts using the same table definitions as a fresh install.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use rusqlite::{Connection, Transaction, TransactionBehavior};

use super::SCHEMA_VERSION;
use crate::error::{Error, Result};

const SCHEMA: &str = include_str!("schema.sql");

pub(super) fn initialize(conn: &mut Connection) -> Result<()> {
    // Serialize the layout check with the upgrade. A second opener must see
    // either the entire old database or the entire upgraded one.
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let version: i64 = tx.pragma_query_value(None, "user_version", |row| row.get(0))?;
    match version {
        0 if has_column(&tx, "files", "directory_id")? => migrate_directories(&tx)?,
        0 | 1 if has_column(&tx, "entries", "id")? || has_column(&tx, "audit_log", "id")? => {
            migrate_entries(&tx)?;
        }
        0 | 1 | SCHEMA_VERSION => {}
        other => {
            return Err(Error::Config(format!(
                "Unsupported database schema version {other}; expected {SCHEMA_VERSION}"
            )));
        }
    }

    // Renamed tables keep their index names until dropped. Ensure the new
    // tables have all their indexes after removing the old ones.
    tx.execute_batch(SCHEMA)?;
    tx.execute_batch("DROP INDEX IF EXISTS idx_entries_root_parent_path;")?;
    if version != SCHEMA_VERSION {
        if tx.prepare("PRAGMA foreign_key_check")?.exists([])? {
            return Err(Error::Config(
                "Foreign key violation during database upgrade".into(),
            ));
        }
        tx.pragma_update(None, "user_version", SCHEMA_VERSION)?;
    }
    tx.commit()?;
    Ok(())
}

fn has_column(tx: &Transaction<'_>, table: &str, column: &str) -> Result<bool> {
    Ok(tx
        .prepare("SELECT 1 FROM pragma_table_info(?1) WHERE name=?2")?
        .exists([table, column])?)
}

/// The earliest entries tables were globally unique by path. Move the audit
/// table with its parent so dropping the old entries cannot null live links.
fn migrate_entries(tx: &Transaction<'_>) -> Result<()> {
    tx.execute_batch(SCHEMA)?;
    if !has_column(tx, "roots", "target_bytes")? {
        tx.execute_batch("ALTER TABLE roots ADD COLUMN target_bytes INTEGER;")?;
    }
    if !has_column(tx, "entries", "countdown_start")? {
        tx.execute_batch(
            "ALTER TABLE entries ADD COLUMN countdown_start INTEGER;
            UPDATE entries SET countdown_start = unixepoch();",
        )?;
    }
    tx.execute_batch(
        "ALTER TABLE audit_log RENAME TO legacy_audit_log;
        ALTER TABLE entries RENAME TO legacy_entries;",
    )?;
    tx.execute_batch(SCHEMA)?;
    tx.execute_batch(
        "INSERT INTO entries (id,root_id,path,parent_path,is_dir,size_bytes,mtime,
            tracked_since,countdown_start,status,deferred_until,created_at,updated_at)
        SELECT id,root_id,path,parent_path,is_dir,size_bytes,mtime,
            tracked_since,countdown_start,status,deferred_until,created_at,updated_at
        FROM legacy_entries;",
    )?;

    // Only fixed, known column names are interpolated, never database contents.
    let columns = if has_column(tx, "legacy_audit_log", "actor_source")? {
        "id,timestamp,user,action,target_path,details,entry_id,actor_source,root_id,outcome,status_before,status_after"
    } else if has_column(tx, "legacy_audit_log", "entry_id")? {
        "id,timestamp,user,action,target_path,details,entry_id"
    } else {
        "id,timestamp,user,action,target_path,details"
    };
    tx.execute_batch(&format!(
        "INSERT INTO audit_log ({columns}) SELECT {columns} FROM legacy_audit_log;
        DROP TABLE legacy_audit_log;
        DROP TABLE legacy_entries;"
    ))?;
    Ok(())
}

/// The directory-based schema predates `user_version`. Some failed opens also
/// left empty roots and entries tables behind. Never overwrite a mixed dataset.
fn migrate_directories(tx: &Transaction<'_>) -> Result<()> {
    tx.execute_batch(SCHEMA)?;
    if tx
        .prepare("SELECT 1 FROM roots UNION ALL SELECT 1 FROM entries")?
        .exists([])?
    {
        return Err(Error::Config(
            "Both legacy and current tracking data exist; refusing to merge them automatically"
                .into(),
        ));
    }
    tx.execute_batch(
        "ALTER TABLE audit_log RENAME TO legacy_audit_log;
        ALTER TABLE stats RENAME TO legacy_stats;
        DROP TABLE entries;
        DROP TABLE roots;",
    )?;
    tx.execute_batch(SCHEMA)?;
    import_directories(tx)?;

    // File-level tracking and overrides arrived in two later revisions.
    if !has_column(tx, "files", "tracked_since")? {
        tx.execute_batch("ALTER TABLE files ADD COLUMN tracked_since INTEGER;")?;
    }
    if !has_column(tx, "files", "status")? {
        tx.execute_batch(
            "ALTER TABLE files ADD COLUMN status TEXT;
            ALTER TABLE files ADD COLUMN deferred_until INTEGER;
            ALTER TABLE files ADD COLUMN updated_at INTEGER;",
        )?;
    }

    // Give imported files a fresh countdown. Historical approval must never
    // cause a deletion on the first daemon cycle. A missing parent fails the
    // NOT NULL constraint rather than silently losing a file in an inner join.
    tx.execute_batch(
        "INSERT INTO entries (root_id,path,parent_path,size_bytes,mtime,
            tracked_since,countdown_start,status,deferred_until,created_at,updated_at)
        SELECT d.root_id,f.path,d.path,f.size_bytes,f.mtime,
            coalesce(f.tracked_since,f.created_at),unixepoch(),
            CASE WHEN f.status='removed' OR d.status='removed' THEN 'removed'
                 WHEN d.status='ignored' THEN 'ignored'
                 WHEN f.status='approved' THEN 'pending'
                 ELSE coalesce(f.status,d.status) END,
            CASE WHEN f.status IS NULL THEN d.deferred_until ELSE f.deferred_until END,
            f.created_at,coalesce(f.updated_at,f.created_at)
        FROM files f LEFT JOIN entries d ON d.id=f.directory_id AND d.is_dir=1;

        INSERT INTO audit_log (id,timestamp,user,action,target_path,details,entry_id,root_id)
        SELECT a.id,a.timestamp,a.user,a.action,a.target_path,a.details,d.id,d.root_id
        FROM legacy_audit_log a LEFT JOIN entries d ON d.id=a.directory_id AND d.is_dir=1;

        UPDATE stats SET (total_files,total_size_bytes,files_pending_approval) = (
            SELECT count(*),coalesce(sum(size_bytes),0),count(*) FILTER (WHERE status='pending')
            FROM entries WHERE is_dir=0 AND status NOT IN ('removed','ignored')
        ), last_scan_completed=(SELECT last_scan_completed FROM legacy_stats WHERE id=1)
        WHERE id=1;

        DROP TABLE legacy_audit_log;
        DROP TABLE legacy_stats;
        DROP TABLE files;
        DROP TABLE directories;",
    )?;
    Ok(())
}

/// Old scans recorded the immediate parent of each file, not configured roots.
/// Keep the outermost recorded directories without inventing broader scan paths.
fn import_directories(tx: &Transaction<'_>) -> Result<()> {
    let mut roots = HashMap::<PathBuf, i64>::new();
    let mut dirs = tx.prepare("SELECT id,path FROM directories ORDER BY length(path)")?;
    let mut add_root = tx.prepare(
        "INSERT INTO roots(id,path,added_at,last_scanned)
        SELECT id,path,created_at,last_scanned FROM directories WHERE id=?1",
    )?;
    let mut add_dir = tx.prepare(
        "INSERT INTO entries (id,root_id,path,parent_path,is_dir,size_bytes,
            mtime,tracked_since,countdown_start,status,deferred_until,created_at,updated_at)
        SELECT id,?2,path,?3,1,size_bytes,oldest_mtime,created_at,unixepoch(),
            CASE WHEN status='approved' THEN 'pending' ELSE status END,
            deferred_until,created_at,updated_at FROM directories WHERE id=?1",
    )?;
    let mut rows = dirs.query([])?;
    while let Some(row) = rows.next()? {
        let id: i64 = row.get(0)?;
        let path: String = row.get(1)?;
        let path = Path::new(&path);
        let root_id = if let Some(root) = path.ancestors().find_map(|p| roots.get(p)) {
            *root
        } else {
            add_root.execute([id])?;
            roots.insert(path.to_owned(), id);
            id
        };
        let parent = path.parent().unwrap_or(path).to_string_lossy();
        add_dir.execute((id, root_id, &*parent))?;
    }
    Ok(())
}
