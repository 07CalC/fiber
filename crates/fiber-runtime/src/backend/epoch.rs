use std::{
    io,
    sync::mpsc::{self, RecvTimeoutError, Sender},
    thread::{self, JoinHandle},
    time::Duration,
};

use wasmtime::Engine;

const EPOCH_INTERVAL: Duration = Duration::from_millis(1);

pub(crate) struct EpochTicker {
    stop: Sender<()>,
    worker: Option<JoinHandle<()>>,
}

impl EpochTicker {
    pub(crate) fn start(engine: Engine) -> io::Result<Self> {
        let (stop, receiver) = mpsc::channel();
        let worker = thread::Builder::new()
            .name("fiber-epoch".into())
            .spawn(move || {
                while receiver.recv_timeout(EPOCH_INTERVAL) == Err(RecvTimeoutError::Timeout) {
                    engine.increment_epoch();
                }
            })?;

        Ok(Self {
            stop,
            worker: Some(worker),
        })
    }
}

impl Drop for EpochTicker {
    fn drop(&mut self) {
        let _ = self.stop.send(());
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}
