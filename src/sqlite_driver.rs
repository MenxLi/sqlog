use std::sync::Arc;
use tokio_rusqlite::{rusqlite, params};
use super::log_record::LogRecord;

pub struct SQLiteDriver {
    pub main_db_path: String,
    pub shard_db_path: String,
    drain_conn: tokio_rusqlite::Connection,
    main_conn: tokio_rusqlite::Connection,
    shard_conn: tokio_rusqlite::Connection,
}

pub enum DBTarget {
    Main,
    Shard,
}
impl DBTarget {
    fn as_str(&self) -> &'static str {
        match self {
            DBTarget::Main => "main",
            DBTarget::Shard => "shard_db",
        }
    }
}

impl SQLiteDriver {
    pub async fn init(
        main_db_path: &str,
        shard_db_path: &str,
    ) -> anyhow::Result<Self> {

        let drain_conn = tokio_rusqlite::Connection::open(main_db_path).await?;
        let main_conn = tokio_rusqlite::Connection::open(main_db_path).await?;
        let shard_conn = tokio_rusqlite::Connection::open(shard_db_path).await?;

        // WAL + NORMAL: crash-safe by construction (checksummed frames, built-in
        // recovery), commits never fsync. At worst a power loss drops the last few
        // transactions, which we accept for logs. Modes must be set before ATTACH:
        // a cross-attached transaction cannot mix WAL and non-WAL databases.
        main_conn.call(move |conn| {
            conn.execute_batch(
                r#"
                PRAGMA journal_mode = WAL;
                PRAGMA synchronous = NORMAL;
                PRAGMA cache_size = -10000;
                PRAGMA wal_autocheckpoint = 10000;
                "#
            )
        }).await?;

        shard_conn.call(move |conn| {
            conn.execute_batch(
                r#"
                PRAGMA journal_mode = WAL;
                PRAGMA synchronous = NORMAL;
                PRAGMA cache_size = -5000;
                "#
            )
        }).await?;

        let attach_sql = format!("ATTACH DATABASE '{}' AS shard_db", shard_db_path);
        drain_conn.call(move |conn| {
            conn.execute_batch(&attach_sql)
        }).await?;

        for db_target in [DBTarget::Main, DBTarget::Shard] {
            let init_sql = format!(r#"
                CREATE TABLE IF NOT EXISTS {}.logs (
                    idx INTEGER PRIMARY KEY AUTOINCREMENT,
                    timestamp REAL NOT NULL,
                    level INTEGER NOT NULL,
                    code INTEGER NOT NULL,
                    message TEXT NOT NULL
                );
            "#, db_target.as_str());
            drain_conn.call(move |conn| {
                conn.execute_batch(&init_sql)
            }).await?;
        }

        drain_conn.call(move |conn| {
            conn.execute_batch(
                r#" 
                PRAGMA synchronous = NORMAL;
                PRAGMA cache_size = -10000;
                PRAGMA wal_autocheckpoint = 10000;
                "#
            )
        }).await?;

        Ok(Self { 
            main_db_path: main_db_path.to_string(),
            shard_db_path: shard_db_path.to_string(),
            drain_conn,
            main_conn,
            shard_conn,
        })
    }

    pub async fn insert_records(&self, target: DBTarget, records: Arc<Vec<LogRecord>>) -> anyhow::Result<()> {
        let insert_sql = r" INSERT INTO logs (timestamp, level, code, message) VALUES (?, ?, ?, ?)";
        let conn = match target {
            DBTarget::Main => &self.main_conn,
            DBTarget::Shard => &self.shard_conn,
        };
        conn.call(move |c| -> rusqlite::Result<()> {
            let tx = c.transaction()?;
            {
                let mut stmt = tx.prepare(&insert_sql)?;
                for record in records.iter() {
                    stmt.execute(params![
                        record.timestamp,
                        record.level as i32,
                        record.code,
                        record.message,
                    ])?;
                }
            }
            tx.commit()?;
            Ok(())
        }).await?;
        Ok(())
    }

    pub async fn drain_shard_to_main(&self) -> anyhow::Result<()> {
        let has_rows_sql = "SELECT EXISTS(SELECT 1 FROM shard_db.logs LIMIT 1)";
        let drain_sql = r#"
            INSERT INTO main.logs (timestamp, level, code, message)
            SELECT timestamp, level, code, message FROM shard_db.logs
        "#;
        let delete_sql = "DELETE FROM shard_db.logs";
        self.drain_conn.call(move |conn| -> rusqlite::Result<()> {
            let has_rows: i64 = conn.query_row(has_rows_sql, [], |row| row.get(0))?;
            if has_rows == 0 {
                return Ok(());
            }

            let tx = conn.transaction()?;
            tx.execute(drain_sql, [])?;
            tx.execute(delete_sql, [])?;
            tx.commit()?;
            Ok(())
        }).await?;
        Ok(())
    }

    pub async fn close(self) -> anyhow::Result<()> {
        tokio::try_join!(
            self.drain_conn.close(),
            self.main_conn.close(),
            self.shard_conn.close(),
        )?;
        Ok(())
    }

}