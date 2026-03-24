use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::{watch, mpsc, Mutex};
use anyhow::Result;
use super::log_record::{
    LogRecord, 
    init_database, insert_database, drain_database
};

pub struct LogWorker {
    pub shutdown_rx: watch::Receiver<bool>,
    pub wakeup_drain_tx: watch::Sender<bool>,
    pub log_rx: Arc<Mutex<mpsc::Receiver<Vec::<LogRecord>>>>,
    pub parent_path: Arc<Mutex<PathBuf>>,
    pub path: PathBuf,
    pub buffer_size: usize,
    pub state: Mutex<WorkerState>,
}

pub struct WorkerState {
    buffer: Vec<LogRecord>,
    last_flush: std::time::Instant,
    drained: bool,
}

impl WorkerState {
    pub fn new(expected_buffer_size: usize) -> Self {
        Self {
            buffer: Vec::with_capacity(expected_buffer_size + expected_buffer_size / 2),
            last_flush: std::time::Instant::now(),
            drained: true,
        }
    }
}

impl LogWorker {
    pub async fn init( self, ) -> Result<Self> {
        if let Err(e) = init_database(&self.path.to_string_lossy()).await {
            println!("[!Error] Failed to initialize database {}: {}", self.path.display(), e);
            return Err(anyhow::anyhow!(e));
        }
        Ok(self)
    }

    pub async fn run(&self) {
        loop {
            let record = {
                let mut rx = self.log_rx.lock().await;
                rx.recv().await
            };

            match record {
                Some(record) => {
                    let need_flush = {
                        let mut state = self.state.lock().await;
                        state.buffer.extend(record);
                        state.buffer.len() >= self.buffer_size
                    };
                    if need_flush {
                        self.flush().await;
                    }
                }
                None => {
                    self.flush().await;
                    break;
                }
            }
        }

        self.drain().await.unwrap_or_else(|e| {
            println!("[!Error] Failed to drain logs during shutdown: {}", e);
        });
        
    }

    pub async fn drain(&self) -> Result<()> {
        // hold a lock to ensure no flush is happening during drain
        let mut state = self.state.lock().await;   
        if state.drained {
            return Ok(())
        }
        let parent_path = self.parent_path.lock().await;
        drain_database(&self.path.to_string_lossy(), &parent_path.to_string_lossy()).await?;
        state.drained = true;
        Ok(())
    }

    pub async fn flush_loop(&self, min_flush_interval: std::time::Duration) {
        let mut shutdown_rx = self.shutdown_rx.clone();
        loop {
            if shutdown_rx.borrow().clone() { break; }
            tokio::select! {
                _ = tokio::time::sleep(min_flush_interval) => {
                    self.flush().await;
                }
                _ = shutdown_rx.changed() => {
                    break;
                }
            }
        }
    }

    pub async fn flush(&self) {
        let mut state = self.state.lock().await;
        if state.buffer.is_empty() { return; }

        let mut buffer = Vec::with_capacity(self.buffer_size);
        std::mem::swap(&mut buffer, &mut state.buffer);

        // first try directly flush to parent database
        if let Ok(parent_db) = self.parent_path.try_lock() {
            if let Err(e) = insert_database(&parent_db.to_string_lossy(), buffer).await {
                println!("[!Error] Failed to flush logs to parent database {}: {}", parent_db.display(), e);
            }
            state.last_flush = std::time::Instant::now();
            return;
        } 

        // if parent database is currently locked (probably being drained), 
        // flush to own database and mark as not drained, so that drain loop will know to drain this worker's database
        else{
            if let Err(e) = insert_database(&self.path.to_string_lossy(), buffer).await {
                println!("[!Error] Failed to flush logs to database {}: {}", self.path.display(), e);
            }
            state.drained = false;
            self.wakeup_drain_tx.send(true).unwrap_or_else(
                |e| { println!("[!Error] Failed to send wakeup drain signal: {}", e); }
            );

            state.last_flush = std::time::Instant::now();
        }
    }

    pub fn is_clear(&self) -> bool {
        if let Ok(state) = self.state.try_lock() {
            state.buffer.is_empty() && state.drained
        } else {
            false
        }
    }

}