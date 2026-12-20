use std::{
    ops::{Deref, DerefMut},
    sync::{Arc, Mutex},
};

struct BufferPoolInner {
    buf_capacity: usize,
    max_pooled: usize,
    free: Mutex<Vec<Vec<u8>>>,
}

/// Bounded reusable buffer pool preventing Windows `VirtualAlloc` / soft page-fault thrash
/// and mobile heap churn when transferring 4 MiB chunks, 1 MiB medium reads, or tiny files.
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

    pub fn buf_capacity(&self) -> usize {
        self.inner.buf_capacity
    }

    /// Acquires a reusable buffer resized to `buf_capacity`.
    pub fn acquire(&self) -> PooledBuf {
        self.acquire_len(self.inner.buf_capacity)
    }

    /// Acquires a reusable buffer resized to `len` while keeping backing capacity.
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

    /// Releases idle pooled buffers above `max_keep` so memory returns promptly after bursts.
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
    pub fn set_len_exact(&mut self, len: usize) {
        if let Some(ref mut v) = self.buf {
            v.resize(len, 0);
        }
    }

    pub fn as_slice(&self) -> &[u8] {
        self.buf.as_deref().unwrap_or(&[])
    }

    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        self.buf.as_deref_mut().unwrap_or(&mut [])
    }
}

impl Deref for PooledBuf {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        self.as_slice()
    }
}

impl DerefMut for PooledBuf {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.as_mut_slice()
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
