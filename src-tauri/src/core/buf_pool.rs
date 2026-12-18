use std::{
    cell::RefCell,
    ops::{Deref, DerefMut},
    sync::{Arc, Mutex},
};

thread_local! {
    static SMALL_SCRATCH: RefCell<Vec<u8>> = RefCell::new(vec![0u8; 64 * 1024]);
}

/// Runs `f` with a thread-local scratch slice of at least `required` bytes,
/// avoiding repeated heap allocations on small files and 64 KiB sample reads.
pub fn with_small_scratch_buf<R>(required: usize, f: impl FnOnce(&mut [u8]) -> R) -> R {
    SMALL_SCRATCH.with(|cell| {
        let mut buf = cell.borrow_mut();
        if buf.len() < required {
            buf.resize(required, 0);
        }
        f(&mut buf[..required])
    })
}

struct BufferPoolInner {
    buf_capacity: usize,
    max_pooled: usize,
    free: Mutex<Vec<Vec<u8>>>,
}

/// Bounded reusable buffer pool preventing Windows soft page-fault thrash
/// when allocating 1 MiB chunk buffers or 4 MiB write buffers across threads.
#[derive(Clone)]
pub struct BufferPool {
    inner: Arc<BufferPoolInner>,
}

impl BufferPool {
    pub fn new(buf_capacity: usize, max_pooled: usize) -> Self {
        Self {
            inner: Arc::new(BufferPoolInner {
                buf_capacity,
                max_pooled,
                free: Mutex::new(Vec::with_capacity(max_pooled)),
            }),
        }
    }

    /// Acquires a reusable buffer resized to `buf_capacity`.
    pub fn acquire(&self) -> PooledBuf {
        self.acquire_len(self.inner.buf_capacity)
    }

    /// Acquires a reusable buffer resized only to `len` (preserving underlying capacity).
    pub fn acquire_len(&self, len: usize) -> PooledBuf {
        let mut vec = {
            let mut guard = match self.inner.free.lock() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            guard.pop()
        }
        .unwrap_or_else(|| Vec::with_capacity(self.inner.buf_capacity.max(len)));
        if vec.len() != len {
            vec.resize(len, 0);
        }
        PooledBuf {
            buf: Some(vec),
            pool: self.inner.clone(),
        }
    }

    /// Shrinks idle pooled buffers down to at most `max_keep` allocations so memory returns promptly.
    pub fn trim_to(&self, max_keep: usize) {
        if let Ok(mut guard) = self.inner.free.lock() {
            if guard.len() > max_keep {
                guard.truncate(max_keep);
                guard.shrink_to_fit();
            }
        }
    }
}

/// RAII pooled buffer that returns its backing `Vec<u8>` to the pool on drop.
pub struct PooledBuf {
    buf: Option<Vec<u8>>,
    pool: Arc<BufferPoolInner>,
}

impl PooledBuf {
    /// Resizes the logical length without shrinking the underlying capacity.
    pub fn set_len_exact(&mut self, len: usize) {
        if let Some(ref mut v) = self.buf {
            v.resize(len, 0);
        }
    }
}

impl Deref for PooledBuf {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        self.buf.as_deref().unwrap_or(&[])
    }
}

impl DerefMut for PooledBuf {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.buf.as_deref_mut().unwrap_or(&mut [])
    }
}

impl Drop for PooledBuf {
    fn drop(&mut self) {
        if let Some(mut v) = self.buf.take() {
            if v.capacity() >= self.pool.buf_capacity && v.capacity() <= self.pool.buf_capacity * 2
            {
                if let Ok(mut guard) = self.pool.free.lock() {
                    if guard.len() < self.pool.max_pooled {
                        v.clear();
                        guard.push(v);
                    }
                }
            }
        }
    }
}
