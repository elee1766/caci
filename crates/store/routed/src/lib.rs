//! Size-routed blob store — dispatches to different backends based on blob size.
//!
//! Example: small blobs (metadata, tiny files) go to a slab store with 4KB slots,
//! large blobs (128KB chunks) go to a memory store, and everything persists to
//! a file store via tiering.

use caci_store::{
    BlobStore, BlobStorePinned, BufLease, Bytes, GetRequest, HasRequest, PutRequest,
    DeleteRequest, StoreRequest, Key, Result,
};

/// A size threshold + backend pair.
struct Route {
    /// Blobs up to this size (inclusive) go to this backend.
    max_size: usize,
    /// The backend store for this size range.
    store: Box<dyn BlobStore + Send + Sync>,
}

/// A store that routes blobs to different backends based on data size.
///
/// Routes are evaluated in order — the first route whose `max_size` is >= the
/// blob size handles the request. A final catch-all route handles anything
/// that doesn't match.
pub struct RoutedStore {
    routes: Vec<Route>,
    /// Catch-all for blobs larger than any route's max_size.
    fallback: Box<dyn BlobStore + Send + Sync>,
}

impl RoutedStore {
    /// Create a new routed store from a builder.
    pub fn builder() -> RoutedStoreBuilder {
        RoutedStoreBuilder { routes: Vec::new() }
    }

    /// Select the store for a given data size.
    fn store_for_size(&self, size: usize) -> &dyn BlobStore {
        for route in &self.routes {
            if size <= route.max_size {
                return route.store.as_ref();
            }
        }
        self.fallback.as_ref()
    }

    /// Check all stores (a key could be in any of them).
    fn all_stores(&self) -> impl Iterator<Item = &(dyn BlobStore + Send + Sync)> {
        self.routes
            .iter()
            .map(|r| r.store.as_ref())
            .chain(std::iter::once(self.fallback.as_ref()))
    }
}

/// Builder for constructing a RoutedStore.
pub struct RoutedStoreBuilder {
    routes: Vec<Route>,
}

impl RoutedStoreBuilder {
    /// Add a route: blobs up to `max_size` bytes go to `store`.
    /// Routes must be added in ascending order of max_size.
    pub fn route(
        mut self,
        max_size: usize,
        store: impl BlobStore + Send + Sync + 'static,
    ) -> Self {
        if let Some(last) = self.routes.last() {
            assert!(
                max_size > last.max_size,
                "routes must be in ascending order of max_size"
            );
        }
        self.routes.push(Route {
            max_size,
            store: Box::new(store),
        });
        self
    }

    /// Set the fallback store for blobs larger than any route.
    pub fn fallback(self, store: impl BlobStore + Send + Sync + 'static) -> RoutedStore {
        RoutedStore {
            routes: self.routes,
            fallback: Box::new(store),
        }
    }
}

impl BlobStore for RoutedStore {
    fn get(&self, req: &GetRequest) -> Result<Option<Bytes>> {
        // We don't know the size at get time — check all stores
        for store in self.all_stores() {
            if let Some(data) = store.get(req)? {
                return Ok(Some(data));
            }
        }
        Ok(None)
    }

    fn has(&self, req: &HasRequest) -> Result<bool> {
        for store in self.all_stores() {
            if store.has(req)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn put(&self, req: &PutRequest) -> Result<()> {
        self.store_for_size(req.data.len()).put(req)
    }

    fn store(&self, req: &StoreRequest) -> Result<Key> {
        self.store_for_size(req.data.len()).store(req)
    }

    fn delete(&self, req: &DeleteRequest) -> Result<bool> {
        // Try all stores since we don't know which one has it
        let mut deleted = false;
        for store in self.all_stores() {
            if store.delete(req)? {
                deleted = true;
            }
        }
        Ok(deleted)
    }

    fn flush(&self) -> Result<()> {
        for store in self.all_stores() {
            store.flush()?;
        }
        Ok(())
    }
}

/// Default small blob threshold — blobs at or below this size go to a fast
/// general-purpose store (MemStore). Above this, blobs go to a slab store
/// optimized for the configured chunk/block size.
pub const DEFAULT_SMALL_THRESHOLD: usize = 4096;

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    /// A counting wrapper store that tracks how many puts it receives.
    struct CountingStore {
        inner: Box<dyn BlobStore + Send + Sync>,
        put_count: Arc<AtomicUsize>,
    }

    impl CountingStore {
        fn new(inner: impl BlobStore + Send + Sync + 'static) -> (Self, Arc<AtomicUsize>) {
            let count = Arc::new(AtomicUsize::new(0));
            (
                Self {
                    inner: Box::new(inner),
                    put_count: count.clone(),
                },
                count,
            )
        }
    }

    impl BlobStore for CountingStore {
        fn get(&self, req: &GetRequest) -> Result<Option<Bytes>> { self.inner.get(req) }
        fn has(&self, req: &HasRequest) -> Result<bool> { self.inner.has(req) }
        fn put(&self, req: &PutRequest) -> Result<()> {
            self.put_count.fetch_add(1, Ordering::Relaxed);
            self.inner.put(req)
        }
        fn delete(&self, req: &DeleteRequest) -> Result<bool> { self.inner.delete(req) }
    }

    fn mem_store() -> caci_store_mem::MemStore {
        caci_store_mem::MemStore::with_defaults()
    }

    type E = Box<dyn std::error::Error>;

    #[test]
    fn routes_by_size() -> std::result::Result<(), E> {
        let (small_store, small_count) = CountingStore::new(mem_store());
        let (large_store, large_count) = CountingStore::new(mem_store());

        let store = RoutedStore::builder()
            .route(4096, small_store)       // ≤ 4KB → small
            .fallback(large_store);          // > 4KB → large

        // Small blob
        let small_data = b"tiny";
        store.store(&StoreRequest::new(small_data))?;
        assert_eq!(small_count.load(Ordering::Relaxed), 1);
        assert_eq!(large_count.load(Ordering::Relaxed), 0);

        // Large blob
        let large_data = vec![0xAA; 8192];
        store.store(&StoreRequest::new(&large_data))?;
        assert_eq!(small_count.load(Ordering::Relaxed), 1);
        assert_eq!(large_count.load(Ordering::Relaxed), 1);

        Ok(())
    }

    #[test]
    fn get_searches_all() -> std::result::Result<(), E> {
        let store = RoutedStore::builder()
            .route(4096, mem_store())
            .fallback(mem_store());

        let small_key = store.store(&StoreRequest::new(b"small"))?;
        let large_data = vec![0xBB; 8192];
        let large_key = store.store(&StoreRequest::new(&large_data))?;

        // Both should be findable
        assert!(store.has(&HasRequest::new(&small_key))?);
        assert!(store.has(&HasRequest::new(&large_key))?);
        assert!(store.get(&GetRequest::new(&small_key))?.is_some());
        assert!(store.get(&GetRequest::new(&large_key))?.is_some());

        Ok(())
    }

    #[test]
    fn boundary_exact() -> std::result::Result<(), E> {
        let (small_store, small_count) = CountingStore::new(mem_store());
        let (large_store, large_count) = CountingStore::new(mem_store());

        let store = RoutedStore::builder()
            .route(100, small_store)
            .fallback(large_store);

        // Exactly at boundary — should go to small
        let data = vec![0; 100];
        store.store(&StoreRequest::new(&data))?;
        assert_eq!(small_count.load(Ordering::Relaxed), 1);
        assert_eq!(large_count.load(Ordering::Relaxed), 0);

        // One byte over — should go to large
        let data = vec![0; 101];
        store.store(&StoreRequest::new(&data))?;
        assert_eq!(small_count.load(Ordering::Relaxed), 1);
        assert_eq!(large_count.load(Ordering::Relaxed), 1);

        Ok(())
    }
}
