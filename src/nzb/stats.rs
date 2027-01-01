//! Aggregate and per-provider Usenet statistics. Contains counters only.

use std::sync::{
    atomic::{AtomicU64, Ordering::Relaxed},
    Arc,
};

#[derive(Default)]
pub(crate) struct NntpStats {
    pub in_use: AtomicU64,
    pub pooled: AtomicU64,
    pub opened: AtomicU64,
    pub connection_errors: AtomicU64,
    pub bytes_fetched: AtomicU64,
    pub articles_fetched: AtomicU64,
    pub missing_articles: AtomicU64,
    pub other_article_errors: AtomicU64,
}

#[derive(Default, Clone, Copy)]
pub(crate) struct NntpSummary {
    pub in_use: u64,
    pub pooled: u64,
    pub opened: u64,
    pub connection_errors: u64,
    pub bytes_fetched: u64,
    pub articles_fetched: u64,
    pub missing_articles: u64,
    pub other_article_errors: u64,
}

#[derive(Clone)]
pub(crate) struct ProviderSummary {
    pub host: String,
    pub port: u16,
    pub summary: NntpSummary,
}

impl NntpSummary {
    pub fn article_errors(&self) -> u64 {
        self.missing_articles + self.other_article_errors
    }
}

impl NntpStats {
    pub fn summary(&self) -> NntpSummary {
        NntpSummary {
            in_use: self.in_use.load(Relaxed),
            pooled: self.pooled.load(Relaxed),
            opened: self.opened.load(Relaxed),
            connection_errors: self.connection_errors.load(Relaxed),
            bytes_fetched: self.bytes_fetched.load(Relaxed),
            articles_fetched: self.articles_fetched.load(Relaxed),
            missing_articles: self.missing_articles.load(Relaxed),
            other_article_errors: self.other_article_errors.load(Relaxed),
        }
    }
}

pub(super) struct ConnTracker {
    pub stats: Arc<NntpStats>,
    pub provider: Option<Arc<NntpStats>>,
    idle: bool,
}

impl ConnTracker {
    pub fn new(stats: Arc<NntpStats>, provider: Option<Arc<NntpStats>>) -> Self {
        stats.in_use.fetch_add(1, Relaxed);
        stats.opened.fetch_add(1, Relaxed);
        if let Some(ref p) = provider {
            p.in_use.fetch_add(1, Relaxed);
            p.opened.fetch_add(1, Relaxed);
        }
        Self {
            stats,
            provider,
            idle: false,
        }
    }

    pub fn set_idle(&mut self, idle: bool) {
        if self.idle == idle {
            return;
        }
        if idle {
            self.stats.in_use.fetch_sub(1, Relaxed);
            self.stats.pooled.fetch_add(1, Relaxed);
            if let Some(ref p) = self.provider {
                p.in_use.fetch_sub(1, Relaxed);
                p.pooled.fetch_add(1, Relaxed);
            }
        } else {
            self.stats.pooled.fetch_sub(1, Relaxed);
            self.stats.in_use.fetch_add(1, Relaxed);
            if let Some(ref p) = self.provider {
                p.pooled.fetch_sub(1, Relaxed);
                p.in_use.fetch_add(1, Relaxed);
            }
        }
        self.idle = idle;
    }
}

impl Drop for ConnTracker {
    fn drop(&mut self) {
        if self.idle {
            self.stats.pooled.fetch_sub(1, Relaxed);
            if let Some(ref p) = self.provider {
                p.pooled.fetch_sub(1, Relaxed);
            }
        } else {
            self.stats.in_use.fetch_sub(1, Relaxed);
            if let Some(ref p) = self.provider {
                p.in_use.fetch_sub(1, Relaxed);
            }
        }
    }
}

/// Accumulates article bytes, including partial bodies when a read fails or is cancelled.
pub(super) struct FetchedBytes<'a> {
    pub stats: Option<&'a NntpStats>,
    pub provider: Option<&'a NntpStats>,
    pub bytes: u64,
}

impl Drop for FetchedBytes<'_> {
    fn drop(&mut self) {
        if self.bytes > 0 {
            if let Some(s) = self.stats {
                s.bytes_fetched.fetch_add(self.bytes, Relaxed);
            }
            if let Some(p) = self.provider {
                p.bytes_fetched.fetch_add(self.bytes, Relaxed);
            }
        }
    }
}
