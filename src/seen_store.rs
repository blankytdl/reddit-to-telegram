//! Host-local seen-post store.
//!
//! The state file lives on the host's persistent server filesystem. No remote
//! database, GitHub token, API calls, or background sync process is required.
use anyhow::{Context, Result};
use crate::reddit_parser::Post;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    io,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::io::AsyncWriteExt;
use tracing::{debug, info, warn};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PendingDelivery {
    pub chat: String,
    pub post: Post,
    #[serde(default)]
    pub media_only: bool,
    #[serde(default)]
    pub attempts: u8,
    #[serde(default)]
    pub retry_at_unix: u64,
    #[serde(default)]
    pub gallery_index: usize,
    /// Journal flag: delivery of this post was started and has not been confirmed. If the bot dies
    /// mid-delivery the record survives, so the post is retried instead of being lost.
    #[serde(default)]
    pub processing: bool,
    /// Retry budget used up (or permanently undeliverable for now). The post is NOT marked seen: it
    /// is still retried, just slowly, and stays visible in the logs and the state file.
    #[serde(default)]
    pub parked: bool,
    #[serde(default)]
    pub last_error: String,
    #[serde(default)]
    pub first_failed_unix: u64,
}

/// "Last log" of one subreddit/channel/sort stream, used to catch up on posts missed while the
/// bot was down, rate-limited or busy.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Checkpoint {
    /// Newest post time (ms since the epoch) such that it and every older fetched post is known.
    #[serde(default)]
    pub newest_ms: u64,
    /// Unix seconds when this stream last finished a normal poll.
    #[serde(default)]
    pub polled_unix: u64,
}

fn pending_key(chat: &str, id: &str) -> String {
    format!("{}|{id}", chat.to_ascii_lowercase())
}

#[derive(Serialize)]
struct StateRef<'a> {
    ids: &'a VecDeque<String>,
    subs: Vec<&'a str>,
    pending: Vec<&'a PendingDelivery>,
    checkpoints: &'a BTreeMap<String, Checkpoint>,
}

#[derive(Deserialize, Default)]
struct State {
    #[serde(default)]
    ids: Vec<String>,
    #[serde(default)]
    subs: Vec<String>,
    #[serde(default)]
    pending: Vec<PendingDelivery>,
    #[serde(default)]
    checkpoints: BTreeMap<String, Checkpoint>,
}

pub struct SeenStore {
    order: VecDeque<String>,
    set: HashSet<String>,
    subs: HashSet<String>,
    pending: HashMap<String, PendingDelivery>,
    checkpoints: BTreeMap<String, Checkpoint>,
    dirty: bool,
    path: PathBuf,
    cap: usize,
    last_flush: Option<tokio::time::Instant>,
}

impl SeenStore {
    pub fn new(path: PathBuf, cap: usize) -> Self {
        Self {
            order: VecDeque::new(),
            set: HashSet::new(),
            subs: HashSet::new(),
            pending: HashMap::new(),
            checkpoints: BTreeMap::new(),
            dirty: false,
            path,
            cap,
            last_flush: None,
        }
    }

    /// Load seen IDs and initialized-sub markers from the host's local state file.
    /// A corrupt file is fatal rather than silently resetting deduplication state.
    pub async fn open(path: PathBuf, cap: usize) -> Result<Self> {
        let mut st = Self::new(path, cap);
        let legacy_path = PathBuf::from("/tmp/rtb-state/seen.json");
        let bytes = match tokio::fs::read(&st.path).await {
            Ok(bytes) => Some(bytes),
            Err(e) if e.kind() == io::ErrorKind::NotFound && st.path != legacy_path => {
                // Migration from the previous build's temporary default, if that file
                // still exists in this container. No network lookup is performed.
                match tokio::fs::read(&legacy_path).await {
                    Ok(bytes) => {
                        info!(from = %legacy_path.display(), to = %st.path.display(), "migrating previous local seen-state file");
                        Some(bytes)
                    }
                    Err(e) if e.kind() == io::ErrorKind::NotFound => None,
                    Err(e) => return Err(e).with_context(|| format!("cannot read legacy local state {}", legacy_path.display())),
                }
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => None,
            Err(e) => return Err(e).with_context(|| format!("cannot read local seen-state file: {}", st.path.display())),
        };

        if let Some(bytes) = bytes {
            let state: State = serde_json::from_slice(&bytes)
                .with_context(|| format!("local seen-state file is corrupt: {}", st.path.display()))?;
            st.apply(state);
            // If loaded from the former /tmp location, immediately persist a copy
            // in the new host-persistent location.
            if !tokio::fs::try_exists(&st.path).await.unwrap_or(false) {
                write_file(&st.path, &bytes).await?;
            }
            info!(ids = st.order.len(), path = %st.path.display(), "seen state restored from host storage");
        } else {
            info!(path = %st.path.display(), "no local seen-state file yet; a new one will be created");
        }
        Ok(st)
    }

    fn apply(&mut self, state: State) {
        for id in state.ids {
            self.insert_inner(id);
        }
        self.subs.extend(state.subs.into_iter().map(|s| s.to_ascii_lowercase()));
        for pending in state.pending {
            self.pending.insert(pending_key(&pending.chat, &pending.post.id), pending);
        }
        self.checkpoints.extend(state.checkpoints);
    }

    fn insert_inner(&mut self, id: String) -> bool {
        if self.set.contains(&id) {
            return false;
        }
        self.set.insert(id.clone());
        self.order.push_back(id);
        while self.order.len() > self.cap {
            if let Some(old) = self.order.pop_front() {
                self.set.remove(&old);
            }
        }
        true
    }

    pub fn contains(&self, id: &str) -> bool {
        self.set.contains(id)
    }

    pub fn insert(&mut self, id: &str) {
        if self.insert_inner(id.to_string()) {
            self.dirty = true;
        }
    }

    #[allow(dead_code)]
    pub fn sub_initialized(&self, sub: &str) -> bool {
        self.subs.contains(&sub.to_ascii_lowercase())
    }

    /// True if this subreddit was already running for this destination channel.
    pub fn sub_known(&self, chat: &str, sub: &str, sort: &str) -> bool {
        let sub = sub.to_ascii_lowercase();
        let chat = chat.to_ascii_lowercase();
        // The unsuffixed marker is from older versions and remains compatible.
        self.subs.contains(&format!("{chat}|{sub}|{}", sort.to_ascii_lowercase()))
            || self.subs.contains(&format!("{chat}|{sub}"))
            || self.subs.contains(&format!("legacy|{sub}"))
    }

    pub fn has_pending(&self, chat: &str, id: &str) -> bool {
        self.pending.contains_key(&pending_key(chat, id))
    }

    pub fn upsert_pending(&mut self, pending: PendingDelivery) {
        self.pending.insert(pending_key(&pending.chat, &pending.post.id), pending);
        self.dirty = true;
    }

    /// Forgets a seen-id (recovery of posts that were marked seen without being delivered).
    pub fn remove_seen(&mut self, key: &str) -> bool {
        if !self.set.remove(key) {
            return false;
        }
        self.order.retain(|k| k != key);
        self.dirty = true;
        true
    }

    pub fn is_parked(&self, chat: &str, id: &str) -> bool {
        self.pending.get(&pending_key(chat, id)).is_some_and(|p| p.parked)
    }

    pub fn pending_first_failed(&self, chat: &str, id: &str) -> Option<u64> {
        self.pending.get(&pending_key(chat, id)).map(|p| p.first_failed_unix).filter(|t| *t > 0)
    }

    /// (total records, waiting for a retry, parked after exhausting the retry budget, being delivered)
    pub fn pending_counts(&self) -> (usize, usize, usize, usize) {
        let parked = self.pending.values().filter(|p| p.parked).count();
        let processing = self.pending.values().filter(|p| p.processing && !p.parked).count();
        let waiting = self.pending.len() - parked - processing;
        (self.pending.len(), waiting, parked, processing)
    }

    pub fn remove_pending(&mut self, chat: &str, id: &str) {
        if self.pending.remove(&pending_key(chat, id)).is_some() {
            self.dirty = true;
        }
    }

    /// Return due retries oldest-first, bounded so a large backlog cannot monopolize a cycle.
    pub fn pending_due(&self, now_unix: u64, limit: usize) -> Vec<PendingDelivery> {
        let mut due: Vec<_> = self.pending.values()
            .filter(|p| p.retry_at_unix <= now_unix)
            .cloned()
            .collect();
        due.sort_by_key(|p| p.retry_at_unix);
        due.truncate(limit);
        due
    }

    pub fn checkpoint(&self, key: &str) -> Option<Checkpoint> {
        self.checkpoints.get(key).cloned()
    }

    pub fn set_checkpoint(&mut self, key: String, cp: Checkpoint) {
        if self.checkpoints.get(&key) != Some(&cp) {
            self.checkpoints.insert(key, cp);
            self.dirty = true;
        }
    }

    pub fn mark_sub(&mut self, sub: &str) {
        if self.subs.insert(sub.to_ascii_lowercase()) {
            self.dirty = true;
        }
    }

    fn snapshot(&self) -> Result<Vec<u8>> {
        let mut subs: Vec<&str> = self.subs.iter().map(String::as_str).collect();
        subs.sort_unstable();
        let mut pending: Vec<&PendingDelivery> = self.pending.values().collect();
        pending.sort_by(|a, b| {
            a.chat.to_ascii_lowercase().cmp(&b.chat.to_ascii_lowercase())
                .then_with(|| a.post.id.cmp(&b.post.id))
        });
        Ok(serde_json::to_vec(&StateRef { ids: &self.order, subs, pending, checkpoints: &self.checkpoints })?)
    }

    /// Persist changes locally. The temp-file + rename pattern avoids leaving a
    /// half-written JSON state file if the process is interrupted.
    pub async fn flush(&mut self) {
        if !self.dirty {
            return;
        }
        let bytes = match self.snapshot() {
            Ok(bytes) => bytes,
            Err(e) => {
                warn!("cannot serialize local seen state: {e:#}");
                return;
            }
        };
        if let Err(e) = write_file(&self.path, &bytes).await {
            warn!(path = %self.path.display(), "local seen-state save failed (will retry): {e:#}");
            return;
        }
        self.last_flush = Some(tokio::time::Instant::now());
        self.dirty = false;
        debug!(ids = self.order.len(), path = %self.path.display(), "seen state saved to host storage");
    }

    /// Save only when dirty and the configured local save interval has elapsed.
    pub async fn flush_if_due(&mut self, min: Duration) {
        if !self.dirty {
            return;
        }
        if let Some(last) = self.last_flush {
            if last.elapsed() < min {
                return;
            }
        }
        self.flush().await;
    }
}

async fn write_file(path: &Path, bytes: &[u8]) -> Result<()> {
    if let Some(dir) = path.parent() {
        if !dir.as_os_str().is_empty() {
            tokio::fs::create_dir_all(dir)
                .await
                .with_context(|| format!("cannot create state directory {}", dir.display()))?;
        }
    }
    let tmp = path.with_extension("tmp");
    // Write + fsync the temp file before the rename, so a crash or power loss can never leave a
    // truncated state file in place of the good one.
    let mut file = tokio::fs::File::create(&tmp)
        .await
        .with_context(|| format!("cannot create temporary state file {}", tmp.display()))?;
    file.write_all(bytes)
        .await
        .with_context(|| format!("cannot write temporary state file {}", tmp.display()))?;
    file.sync_all()
        .await
        .with_context(|| format!("cannot sync temporary state file {}", tmp.display()))?;
    drop(file);
    tokio::fs::rename(&tmp, path)
        .await
        .with_context(|| format!("cannot replace state file {}", path.display()))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmp(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!("rtb-test-{}-{name}.json", std::process::id()))
    }

    #[test]
    fn sub_known_is_case_insensitive_for_channel_and_sub() {
        let mut s = SeenStore::new(tmp("case"), 10);
        assert!(!s.sub_known("@AnimeChannel", "Anime", "new"));
        s.mark_sub(&crate::scheduler::sub_key("@AnimeChannel", "Anime", crate::config::Sort::New));
        assert!(s.sub_known("@AnimeChannel", "Anime", "new"));
        assert!(s.sub_known("@animechannel", "ANIME", "NEW"));
        assert!(!s.sub_known("@AnimeChannel", "manga", "new"));
        assert!(!s.sub_known("@AnimeChannel", "Anime", "hot"));

        // Old state files used an unsuffixed channel/sub marker.
        s.mark_sub("@animechannel|anime");
        assert!(s.sub_known("@AnimeChannel", "Anime", "hot"));
    }

    #[tokio::test]
    async fn dedup_and_cap() {
        let mut s = SeenStore::new(tmp("cap"), 3);
        for id in ["a", "b", "c", "a", "d"] {
            s.insert(id);
        }
        assert!(!s.contains("a"));
        assert!(s.contains("b") && s.contains("c") && s.contains("d"));
    }

    #[tokio::test]
    async fn local_roundtrip_simulates_restart() {
        let p = tmp("roundtrip");
        let _ = std::fs::remove_file(&p);
        let mut s = SeenStore::new(p.clone(), 100);
        s.insert("t3_x");
        s.mark_sub("Foo");
        s.flush().await;

        let s2 = SeenStore::open(p.clone(), 100).await.unwrap();
        assert!(s2.contains("t3_x"));
        assert!(s2.sub_initialized("foo"));
        assert!(!s2.contains("t3_y"));
        let _ = std::fs::remove_file(&p);
    }

    #[tokio::test]
    async fn pending_delivery_survives_restart() {
        let p = tmp("pending-roundtrip");
        let _ = std::fs::remove_file(&p);
        let post = Post {
            id: "abc123".into(),
            title: "A title".into(),
            author: "user".into(),
            permalink: "https://www.reddit.com/r/anime/comments/abc123/".into(),
            source_url: "https://unknown.example/image.avif".into(),
            media: crate::reddit_parser::Media::None,
            subreddit: "anime".into(),
            spoiler: false,
            nsfw: false,
            created_ms: 0,
            crosspost: false,
        };
        let mut s = SeenStore::new(p.clone(), 100);
        s.upsert_pending(PendingDelivery {
            chat: "@anime".into(),
            post: post.clone(),
            media_only: true,
            attempts: 2,
            retry_at_unix: 12345,
            gallery_index: 3,
            processing: false,
            parked: false,
            last_error: String::new(),
            first_failed_unix: 0,
        });
        s.flush().await;

        let s2 = SeenStore::open(p.clone(), 100).await.unwrap();
        assert!(s2.has_pending("@anime", "abc123"));
        let due = s2.pending_due(12345, 10);
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].post.title, "A title");
        assert_eq!(due[0].attempts, 2);
        assert_eq!(due[0].gallery_index, 3);
        let _ = std::fs::remove_file(&p);
    }

    #[tokio::test]
    async fn checkpoints_survive_restart_and_old_state_files_still_load() {
        let p = tmp("checkpoints");
        let _ = std::fs::remove_file(&p);
        let mut s = SeenStore::new(p.clone(), 100);
        s.set_checkpoint("@a|anime|new".into(), Checkpoint { newest_ms: 1700000000000, polled_unix: 42 });
        s.flush().await;
        let s2 = SeenStore::open(p.clone(), 100).await.unwrap();
        assert_eq!(s2.checkpoint("@a|anime|new"), Some(Checkpoint { newest_ms: 1700000000000, polled_unix: 42 }));
        assert_eq!(s2.checkpoint("@a|manga|new"), None);

        // A state file written by an older build has no "checkpoints" key.
        tokio::fs::write(&p, br#"{"ids":["x"],"subs":["@a|anime|new"],"pending":[]}"#).await.unwrap();
        let s3 = SeenStore::open(p.clone(), 100).await.unwrap();
        assert!(s3.contains("x") && s3.checkpoint("@a|anime|new").is_none());
        let _ = std::fs::remove_file(&p);
    }

    #[tokio::test]
    async fn corrupt_state_is_not_silently_reset() {
        let p = tmp("corrupt");
        tokio::fs::write(&p, b"{not-json").await.unwrap();
        assert!(SeenStore::open(p.clone(), 100).await.is_err());
        let _ = std::fs::remove_file(&p);
    }

    fn pending_for(post: &Post, parked: bool, processing: bool) -> PendingDelivery {
        PendingDelivery {
            chat: "@c".into(),
            post: post.clone(),
            media_only: true,
            attempts: 9,
            retry_at_unix: 5,
            gallery_index: 2,
            processing,
            parked,
            last_error: "gallery extraction failed".into(),
            first_failed_unix: 77,
        }
    }

    #[tokio::test]
    async fn parked_and_processing_records_survive_a_restart_and_are_never_seen() {
        let path = tmp("states");
        let _ = std::fs::remove_file(&path);
        let post = Post {
            subreddit: "x".into(),
            id: "abc".into(),
            title: "t".into(),
            author: "a".into(),
            permalink: "/r/x/comments/abc/t/".into(),
            media: crate::reddit_parser::Media::Gallery("abc".into()),
            source_url: String::new(),
            spoiler: false,
            nsfw: true,
            created_ms: 0,
            crosspost: false,
        };
        let mut s = SeenStore::new(path.clone(), 100);
        s.upsert_pending(pending_for(&post, true, false));
        let mut other = post.clone();
        other.id = "def".into();
        s.upsert_pending(pending_for(&other, false, true));
        s.flush().await;

        let r = SeenStore::open(path.clone(), 100).await.unwrap();
        // a parked or in-flight post is retried, never treated as delivered
        assert!(!r.contains("abc") && !r.contains("@c|abc") && r.has_pending("@c", "abc"));
        assert_eq!(r.pending_counts(), (2, 0, 1, 1));
        let kept = r.pending_due(u64::MAX, 10);
        assert_eq!(kept.len(), 2);
        assert!(kept.iter().any(|p| p.parked && p.last_error.contains("gallery") && p.first_failed_unix == 77 && p.post.nsfw));
        assert_eq!(r.pending_first_failed("@c", "abc"), Some(77));
        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn old_pending_records_without_new_fields_still_load() {
        let path = tmp("oldpending");
        let _ = std::fs::remove_file(&path);
        let json = r#"{"ids":["x"],"subs":[],"pending":[{"chat":"@c","post":{"subreddit":"s","id":"p1","title":"t","author":"a","permalink":"/r/s/comments/p1/t/","media":"None","source_url":"","spoiler":false,"nsfw":false},"media_only":true,"attempts":3,"retry_at_unix":1,"gallery_index":0}]}"#;
        tokio::fs::write(&path, json).await.unwrap();
        let r = SeenStore::open(path.clone(), 100).await.unwrap();
        assert_eq!(r.pending_counts(), (1, 1, 0, 0));
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn remove_seen_forgets_ids_for_recovery() {
        let mut s = SeenStore::new(tmp("recover"), 100);
        s.insert("@c|abc");
        s.insert("@c|def");
        assert!(s.remove_seen("@c|abc"));
        assert!(!s.contains("@c|abc") && s.contains("@c|def"));
        assert!(!s.remove_seen("@c|abc"));
    }
}
