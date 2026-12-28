//! Upgrade fixtures exercise the CLI and on-disk databases, never user paths.

use std::path::Path;
use std::process::Command;

use color_eyre::Result;
use rusqlite::Connection;
use stagecrew::audit::AuditService;
use stagecrew::db::Database;
use tempfile::tempdir;

const ORIGINAL: &str = include_str!("fixtures/directories.sql");

fn cli(dir: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_stagecrew"));
    cmd.env("STAGECREW_CONFIG_PATH", dir.join("config.toml"))
        .env("STAGECREW_DB_PATH", dir.join("state.db"))
        .env("XDG_CACHE_HOME", dir);
    cmd
}

#[test]
fn init_and_status_recover_from_partial_directory_upgrade() -> Result<()> {
    let tmp = tempdir()?;
    let path = tmp.path().join("state.db");
    let conn = Connection::open(&path)?;
    conn.execute_batch(ORIGINAL)?;
    // Earlier releases created empty roots and entries before failing on audit_log.
    conn.execute_batch(include_str!("../src/db/schema.sql"))?;
    drop(conn);
    for args in [&["init", "--non-interactive"][..], &["status"]] {
        let result = cli(tmp.path()).args(args).output()?;
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
    }
    assert_eq!(Database::open(&path)?.get_stats()?.total_files, 0);
    Ok(())
}

#[test]
fn upgrade_preserves_directory_history_and_does_not_arm_deletion() -> Result<()> {
    let tmp = tempdir()?;
    let path = tmp.path().join("state.db");
    let conn = Connection::open(&path)?;
    conn.execute_batch(ORIGINAL)?;
    conn.execute_batch(
        "INSERT INTO directories(id,path,status,last_scanned) VALUES
        (9,'/data/sub','approved',11), (5,'/data','tracked',11), (6,'/data2','ignored',11);
        INSERT INTO files(id,directory_id,path,size_bytes,mtime,created_at) VALUES
        (5,9,'/data/sub/a',15,3,4), (6,5,'/data/b',10,1,2), (9,6,'/data2/c',30,2,3);
        INSERT INTO audit_log(id,timestamp,user,action,target_path,details,directory_id)
        VALUES(22,7,'alex','approve','/data/sub','original',9), (23,8,'sam','scan',NULL,NULL,NULL);
        UPDATE stats SET total_tracked_paths=3, last_scan_completed=11;",
    )?;
    drop(conn);

    for _ in 0..2 {
        let db = Database::open(&path)?;
        assert_eq!(db.list_roots()?.len(), 2);
        let root = db.get_root_by_path(Path::new("/data"))?.expect("root");
        let a = db
            .get_entry_by_root_and_path(root.id, Path::new("/data/sub/a"))?
            .expect("nested file");
        assert_eq!(a.status, "pending");
        assert_eq!(
            (a.size_bytes, a.mtime, a.tracked_since),
            (15, Some(3), Some(4))
        );
        assert_eq!(db.list_entries(Some("approved"))?.len(), 0);
        let stats = db.get_stats()?;
        assert_eq!(
            (
                stats.total_files,
                stats.total_size_bytes,
                stats.files_pending_approval
            ),
            (2, 25, 1)
        );
        assert_eq!(stats.last_scan_completed, Some(11));
        let events = AuditService::new(&db).list_recent(10)?;
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].entry_id, None);
        let event = &events[1];
        assert_eq!((event.id, event.timestamp), (22, 7));
        assert_eq!(event.user, "alex");
        assert_eq!(event.action, "approve");
        assert_eq!(event.target_path.as_deref(), Some("/data/sub"));
        assert_eq!(event.details.as_deref(), Some("original"));
        assert_eq!(event.root_id, Some(root.id));
        let parent = db
            .get_entry_by_root_and_path(root.id, Path::new("/data/sub"))?
            .expect("directory");
        assert!(parent.is_dir);
        assert_eq!(event.entry_id, Some(parent.id));
        assert!(!db.conn().prepare("PRAGMA foreign_key_check")?.exists([])?);
    }
    Ok(())
}

#[test]
fn later_file_tracking_and_deferrals_survive_upgrade() -> Result<()> {
    let tmp = tempdir()?;
    let path = tmp.path().join("state.db");
    let conn = Connection::open(&path)?;
    conn.execute_batch(ORIGINAL)?;
    conn.execute_batch("ALTER TABLE files ADD COLUMN tracked_since INTEGER;
        ALTER TABLE files ADD COLUMN status TEXT NOT NULL DEFAULT 'tracked';
        ALTER TABLE files ADD COLUMN deferred_until INTEGER;
        ALTER TABLE files ADD COLUMN updated_at INTEGER;
        INSERT INTO directories(id,path) VALUES(1,'/data');
        INSERT INTO files(directory_id,path,size_bytes,mtime,tracked_since,status,deferred_until,updated_at)
        VALUES(1,'/data/f',42,8,9,'deferred',1234567890,11);")?;
    drop(conn);
    let db = Database::open(&path)?;
    let file = db.get_entry_by_path(Path::new("/data/f"))?.expect("file");
    assert_eq!(file.status, "deferred");
    assert_eq!(file.deferred_until, Some(1_234_567_890));
    assert_eq!(file.tracked_since, Some(9));
    assert_eq!(file.updated_at, 11);
    Ok(())
}

#[test]
fn failed_upgrade_rolls_back_schema_and_does_not_write_config() -> Result<()> {
    let tmp = tempdir()?;
    let path = tmp.path().join("state.db");
    let conn = Connection::open(&path)?;
    conn.execute_batch(ORIGINAL)?;
    // A legacy file with no parent must fail rather than disappear in a join.
    conn.execute_batch(
        "PRAGMA foreign_keys=OFF;
        INSERT INTO files(directory_id,path,size_bytes,mtime) VALUES(999,'/lost',1,2);",
    )?;
    drop(conn);
    let result = cli(tmp.path())
        .args(["init", "--non-interactive"])
        .output()?;
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("Failed to open database"));
    assert!(!tmp.path().join("config.toml").exists());
    let conn = Connection::open(path)?;
    assert_eq!(
        conn.pragma_query_value(None, "user_version", |r| r.get::<_, i64>(0))?,
        0
    );
    assert!(
        conn.prepare("SELECT 1 FROM files WHERE path='/lost'")?
            .exists([])?
    );
    let partial = "SELECT 1 FROM sqlite_schema WHERE name IN
        ('roots','entries','legacy_stats','legacy_audit_log')";
    assert!(!conn.prepare(partial)?.exists([])?);
    Ok(())
}
