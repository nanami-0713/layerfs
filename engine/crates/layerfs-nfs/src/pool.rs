//! Bounded `std`-only worker pool for executing framed RPC jobs.
use std::{
    collections::VecDeque,
    io,
    sync::{Arc, Condvar, Mutex},
    thread::{self, JoinHandle},
};

struct QueueState<T> {
    items: VecDeque<T>,
    rejecting: bool,
    closed: bool,
}

struct Queue<T> {
    capacity: usize,
    state: Mutex<QueueState<T>>,
    not_empty: Condvar,
    not_full: Condvar,
}

impl<T> Queue<T> {
    fn new(capacity: usize) -> Self {
        let capacity = capacity.max(1);
        Self {
            capacity,
            state: Mutex::new(QueueState {
                items: VecDeque::with_capacity(capacity),
                rejecting: false,
                closed: false,
            }),
            not_empty: Condvar::new(),
            not_full: Condvar::new(),
        }
    }

    fn submit(&self, item: T) -> Result<(), T> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        while state.items.len() >= self.capacity && !state.rejecting && !state.closed {
            state = self
                .not_full
                .wait(state)
                .unwrap_or_else(|poison| poison.into_inner());
        }
        if state.rejecting || state.closed {
            return Err(item);
        }
        state.items.push_back(item);
        self.not_empty.notify_one();
        Ok(())
    }

    fn take(&self) -> Option<T> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        while state.items.is_empty() && !state.closed {
            state = self
                .not_empty
                .wait(state)
                .unwrap_or_else(|poison| poison.into_inner());
        }
        let item = state.items.pop_front()?;
        self.not_full.notify_one();
        Some(item)
    }

    fn reject_submissions(&self) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        state.rejecting = true;
        self.not_full.notify_all();
    }

    fn close(&self) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        state.rejecting = true;
        state.closed = true;
        self.not_empty.notify_all();
        self.not_full.notify_all();
    }
}

/// A fixed-size pool of named OS worker threads fed by a bounded FIFO queue.
pub(crate) struct WorkerPool<T> {
    queue: Arc<Queue<T>>,
    workers: Mutex<Vec<JoinHandle<()>>>,
}

impl<T: Send + 'static> WorkerPool<T> {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            queue: Arc::new(Queue::new(capacity)),
            workers: Mutex::new(Vec::new()),
        }
    }

    /// Spawns `count` worker threads running `run` for each dequeued job.
    /// If spawning fails partway through, closes the queue and joins any
    /// workers already started before returning the error.
    pub(crate) fn start<F>(&self, count: usize, run: F) -> io::Result<()>
    where
        F: Fn(T) + Send + Sync + 'static,
    {
        let count = count.max(1);
        let run = Arc::new(run);
        let mut started = Vec::with_capacity(count);
        for index in 0..count {
            let queue = Arc::clone(&self.queue);
            let run = Arc::clone(&run);
            let spawned = thread::Builder::new()
                .name(format!("layerfs-nfs-worker-{index}"))
                .spawn(move || {
                    while let Some(job) = queue.take() {
                        run(job);
                    }
                });
            match spawned {
                Ok(handle) => started.push(handle),
                Err(error) => {
                    self.queue.close();
                    for handle in started {
                        drop(handle.join());
                    }
                    return Err(error);
                }
            }
        }
        let mut workers = self
            .workers
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        *workers = started;
        Ok(())
    }

    /// Enqueues `item`, blocking while the bounded queue is full. Returns
    /// `Err(item)` once submissions are rejected or the pool is closed.
    pub(crate) fn submit(&self, item: T) -> Result<(), T> {
        self.queue.submit(item)
    }

    /// Stops accepting new submissions and wakes any blocked submitters.
    pub(crate) fn reject_submissions(&self) {
        self.queue.reject_submissions();
    }

    /// Closes the worker queue, wakes all workers, and joins every worker
    /// thread. Safe to call more than once.
    pub(crate) fn close_and_join(&self) {
        self.queue.close();
        let workers = std::mem::take(
            &mut *self
                .workers
                .lock()
                .unwrap_or_else(|poison| poison.into_inner()),
        );
        for worker in workers {
            drop(worker.join());
        }
    }
}
