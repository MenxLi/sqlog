use tokio_rusqlite::{rusqlite, params};
use super::log_record::LogRecord;

pub struct SQLiteDriver {
    pub main_db_path: String,
    pub shard_db_path: String,
    conn: tokio_rusqlite::Connection,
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
        let conn = tokio_rusqlite::Connection::open(main_db_path).await?;

        let attach_sql = format!("ATTACH DATABASE '{}' AS shard_db", shard_db_path);
        conn.call(move |conn| {
            conn.execute_batch(&attach_sql)
        }).await?;

        for db_target in [DBTarget::Main, DBTarget::Shard] {
            let init_sql = format!(r#"
                PRAGMA journal_mode = MEMORY;
                CREATE TABLE IF NOT EXISTS {}.logs (
                    idx INTEGER PRIMARY KEY AUTOINCREMENT,
                    timestamp REAL NOT NULL,
                    level INTEGER NOT NULL,
                    code INTEGER NOT NULL,
                    message TEXT NOT NULL
                );
            "#, db_target.as_str());
            conn.call(move |conn| {
                conn.execute_batch(&init_sql)
            }).await?;
        }

        Ok(Self { 
            main_db_path: main_db_path.to_string(),
            shard_db_path: shard_db_path.to_string(),
            conn 
        })
    }

    pub async fn insert_records(&self, target: DBTarget, records: Vec<LogRecord>) -> anyhow::Result<()> {
        let insert_sql = format!("INSERT INTO {}.logs (timestamp, level, code, message) VALUES (?, ?, ?, ?)", target.as_str());
        self.conn.call(move |conn| -> rusqlite::Result<()> {
            let tx = conn.transaction()?;
            {
                let mut stmt = tx.prepare(&insert_sql)?;
                for record in records {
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
        let drain_sql = format!(r#"
            INSERT INTO main.logs (timestamp, level, code, message)
            SELECT timestamp, level, code, message FROM shard_db.logs
            ORDER BY idx ASC
        "#);
        let delete_sql = "DELETE FROM shard_db.logs";
        self.conn.call(move |conn| -> rusqlite::Result<()> {
            let tx = conn.transaction()?;
            tx.execute(&drain_sql, [])?;
            tx.execute(delete_sql, [])?;
            tx.commit()?;
            Ok(())
        }).await?;
        Ok(())
    }

    pub async fn close(self) -> anyhow::Result<()> {
        self.conn.close().await?;
        Ok(())
    }

}