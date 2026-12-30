//! Forward-only migrations keyed by `PRAGMA user_version`, with an automatic
//! backup of the database file before any migration touches an existing DB.

use std::path::Path;

use rusqlite::Connection;

use crate::{IndexError, SCHEMA_VERSION};

/// Bring `conn` up to [`SCHEMA_VERSION`]. Refuses to operate on a database
/// written by a newer build (no downgrade path).
pub fn migrate(conn: &mut Connection, path: &Path) -> Result<(), IndexError> {
    let current: i32 = conn.query_row("PRAGMA user_version", [], |row| row.get(0))?;
    if current > SCHEMA_VERSION {
        return Err(IndexError::SchemaTooNew {
            found: current,
            supported: SCHEMA_VERSION,
        });
    }
    if current == SCHEMA_VERSION {
        return Ok(());
    }
    backup_if_exists(path, current)?;

    let tx = conn.transaction()?;
    if current < 1 {
        tx.execute_batch(include_str!("schema_v1.sql"))?;
    }
    if current < 2 {
        tx.execute_batch(include_str!("schema_v2.sql"))?;
    }
    if current < 3 {
        tx.execute_batch(include_str!("schema_v3.sql"))?;
    }
    tx.pragma_update(None, "user_version", SCHEMA_VERSION)?;
    tx.commit()?;
    Ok(())
}

/// Copy the database to `<db>.bak` before migrating it. Writers are shut off
/// while this runs (the connection is still exclusive at open time).
fn backup_if_exists(path: &Path, from_version: i32) -> Result<(), IndexError> {
    if !path.exists() {
        return Ok(());
    }
    let meta = std::fs::metadata(path)?;
    if meta.len() == 0 {
        return Ok(());
    }
    let backup = path.with_extension(format!("db.bak-v{from_version}"));
    std::fs::copy(path, &backup)?;
    Ok(())
}
