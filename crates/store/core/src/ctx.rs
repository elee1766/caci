//! Request context — carries cancellation, deadline, and tracing metadata
//! through store operations, analogous to Go's `context.Context`.
//!
//! `Ctx` is sync-friendly (no async runtime dependency) so it works equally
//! well in the synchronous `BlobStore` trait and in stores that bridge to
//! async (e.g. the QUIC proxy polling `is_cancelled()` around `block_on`).
//!
//! Cancellation is cooperative: stores that perform long or blocking work
//! should call [`Ctx::check`] at safe points and abort with
//! [`StoreError::Cancelled`] when it returns an error.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use crate::StoreError;

/// Shared cancellation state. Clone is cheap (Arc bump); all clones observe
/// the same flag, so cancelling any handle cancels them all.
#[derive(Debug, Clone, Default)]
pub struct CancelToken {
    flag: Arc<AtomicBool>,
}

impl CancelToken {
    /// Create a fresh, un-cancelled token.
    pub fn new() -> Self {
        Self::default()
    }

    /// Signal cancellation. Idempotent; observable by all clones.
    pub fn cancel(&self) {
        self.flag.store(true, Ordering::Release);
    }

    /// Whether cancellation has been signalled.
    pub fn is_cancelled(&self) -> bool {
        self.flag.load(Ordering::Acquire)
    }
}

/// Request-scoped context threaded through store operations.
///
/// The default `Ctx` never cancels and has no deadline — existing callers
/// that don't construct one explicitly pay nothing.
#[derive(Debug, Clone, Default)]
pub struct Ctx {
    cancel: Option<CancelToken>,
    deadline: Option<Instant>,
}

impl Ctx {
    /// A background context: no cancellation, no deadline.
    pub fn background() -> Self {
        Self::default()
    }

    /// Attach a cancellation token (builder style).
    pub fn with_cancel(mut self, token: CancelToken) -> Self {
        self.cancel = Some(token);
        self
    }

    /// Attach an absolute deadline (builder style).
    pub fn with_deadline(mut self, deadline: Instant) -> Self {
        self.deadline = Some(deadline);
        self
    }

    /// The cancellation token, if any.
    pub fn cancel_token(&self) -> Option<&CancelToken> {
        self.cancel.as_ref()
    }

    /// The deadline, if any.
    pub fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    /// Whether this context has been cancelled (token signalled or deadline
    /// elapsed).
    pub fn is_cancelled(&self) -> bool {
        if let Some(token) = &self.cancel {
            if token.is_cancelled() {
                return true;
            }
        }
        if let Some(deadline) = self.deadline {
            if Instant::now() >= deadline {
                return true;
            }
        }
        false
    }

    /// Cooperative cancellation check. Returns `Err(StoreError::Cancelled)`
    /// if the context is cancelled or its deadline has passed, otherwise
    /// `Ok(())`. Call this at safe points inside long-running operations.
    pub fn check(&self) -> crate::Result<()> {
        if self.is_cancelled() {
            Err(StoreError::Cancelled)
        } else {
            Ok(())
        }
    }
}

/// A shared, never-cancelled background context. Returned by `Ctx::shared`
/// so request structs can default to a borrow without allocating per call.
static BACKGROUND: std::sync::OnceLock<Ctx> = std::sync::OnceLock::new();

impl Ctx {
    /// Borrow a process-wide background context. Useful as the default for
    /// request structs whose callers don't supply one.
    pub fn shared() -> &'static Ctx {
        BACKGROUND.get_or_init(Ctx::background)
    }
}
