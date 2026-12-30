use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use eyre::{ContextCompat, Result};
use tokio::sync::Semaphore;
use tracing::warn;

use rsync_core::utils::ToHex;

use crate::rsync::file_list::FileEntry;
use crate::rsync::progress_display::ProgressDisplay;
use crate::utils::hash;

/// Requests the server has not answered yet, oldest first.
///
/// The server answers in order, but only sends a warning for a file it skips.
#[derive(Debug)]
pub struct Outstanding {
    file_list: Arc<Vec<FileEntry>>,
    basis_dir: PathBuf,
    permits: Arc<Semaphore>,
    pb: ProgressDisplay,
    queue: Mutex<Queue>,
}

#[derive(Debug, Default)]
struct Queue {
    requests: VecDeque<Request>,
    receiving: bool,
    /// Permits already returned for messages that did not confirm a skip.
    credit: usize,
}

#[derive(Debug, Copy, Clone)]
struct Request {
    idx: u32,
    has_basis: bool,
}

impl Outstanding {
    pub fn new(
        file_list: Arc<Vec<FileEntry>>,
        basis_dir: PathBuf,
        permits: Arc<Semaphore>,
        pb: ProgressDisplay,
    ) -> Self {
        Self {
            file_list,
            basis_dir,
            permits,
            pb,
            queue: Mutex::default(),
        }
    }

    pub fn basis_path(&self, name: &[u8]) -> PathBuf {
        self.basis_dir.join(format!("{:x}", hash(name).as_hex()))
    }

    /// Must be called before the request is sent.
    pub fn requested(&self, idx: u32, has_basis: bool) {
        let mut queue = self.queue.lock().unwrap();
        self.pb.inc_pending(1);
        queue.requests.push_back(Request { idx, has_basis });
    }

    /// The server started to send `idx`, so it skipped everything requested earlier.
    pub fn answered(&self, idx: u32) -> Result<()> {
        let mut queue = self.queue.lock().unwrap();
        let pos = queue
            .requests
            .iter()
            .position(|request| request.idx == idx)
            .context("server sent a file that was not requested")?;
        for _ in 0..pos {
            self.discard_front(&mut queue);
        }
        queue.requests.pop_front();
        queue.receiving = true;
        Ok(())
    }

    pub fn finished(&self) {
        let mut queue = self.queue.lock().unwrap();
        debug_assert!(queue.receiving);
        queue.receiving = false;
        self.retire(&mut queue);
    }

    /// The phase marker confirms any remaining requests were skipped.
    pub fn finish_phase(&self) {
        let mut queue = self.queue.lock().unwrap();
        while !queue.requests.is_empty() {
            self.discard_front(&mut queue);
        }
    }

    pub fn warned(&self, msg: &str) {
        let mut queue = self.queue.lock().unwrap();
        // In-file warnings (e.g. read errors) are not answers to later requests.
        if queue.receiving {
            return;
        }
        if let Some(request) = queue.requests.front()
            && reports_skip(msg, &self.file_list[request.idx as usize].name_lossy())
        {
            self.discard_front(&mut queue);
        } else if queue.credit < queue.requests.len() {
            // An unrecognized warning may be the only answer. Allow progress,
            // but keep the request and basis until an index or phase confirms it.
            queue.credit += 1;
            self.permits.add_permits(1);
        }
    }

    fn retire(&self, queue: &mut Queue) {
        self.pb.dec_pending(1);
        if queue.credit > 0 {
            queue.credit -= 1;
        } else {
            self.permits.add_permits(1);
        }
    }

    fn discard_front(&self, queue: &mut Queue) {
        let Request { idx, has_basis } = queue.requests.pop_front().unwrap();
        if has_basis {
            self.pb.dec_basis(1);
            let path = self.basis_path(&self.file_list[idx as usize].name);
            if let Err(e) = std::fs::remove_file(&path) {
                warn!(?path, ?e, "failed to remove basis of skipped file");
            }
        }
        self.retire(queue);
    }
}

/// Protocol 27 also uses FINFO for skips. A quoted name alone is not evidence
/// that the sender skipped the file; only retire early for known diagnostics.
fn reports_skip(msg: &str, name: &str) -> bool {
    let msg = msg.strip_prefix("rsync: ").unwrap_or(msg);
    let msg = msg.strip_prefix("[sender] ").unwrap_or(msg);
    let Some((path, _)) = msg
        .strip_prefix("send_files failed to open \"")
        .or_else(|| msg.strip_prefix("file has vanished: \""))
        .and_then(|rest| rest.split_once('"'))
    else {
        return false;
    };
    path.strip_suffix(name)
        .is_some_and(|prefix| prefix.is_empty() || prefix.ends_with('/'))
}

#[cfg(test)]
mod tests {
    use std::fs::File;
    use std::time::UNIX_EPOCH;

    use super::*;

    #[tokio::test]
    async fn must_only_remove_basis_of_skipped_files() {
        let dir = tempfile::tempdir().unwrap();
        let names = ["a", "b", "c", "d"];
        let files: Vec<_> = (0..)
            .zip(names)
            .map(|(idx, name)| FileEntry::regular(name.into(), 1, UNIX_EPOCH, idx))
            .collect();
        let permits = Arc::new(Semaphore::new(0));
        let outstanding = Outstanding::new(
            Arc::new(files),
            dir.path().into(),
            permits.clone(),
            ProgressDisplay::new(),
        );
        for (idx, name) in (0..).zip(names) {
            outstanding.pb.inc_basis(1);
            File::create(outstanding.basis_path(name.as_bytes())).unwrap();
            outstanding.requested(idx, true);
        }
        let left = || names.map(|name| outstanding.basis_path(name.as_bytes()).exists());

        outstanding.warned(r#"rsync: [sender] send_files failed to open "/a" (in mod)"#);
        assert_eq!(left(), [false, true, true, true]);
        outstanding.warned(r#"unrelated warning about "/ab" (in mod)"#);
        assert_eq!(left(), [false, true, true, true]);
        assert_eq!(permits.available_permits(), 2);

        outstanding.answered(2).unwrap();
        assert_eq!(left(), [false, false, true, true]);
        assert!(outstanding.answered(0).is_err());
        assert_eq!(permits.available_permits(), 2);
        outstanding.finished();
        assert_eq!(permits.available_permits(), 3);
        outstanding.finish_phase();
        assert_eq!(left(), [false, false, true, false]);
        assert_eq!(permits.available_permits(), 4);
    }

    #[tokio::test]
    async fn info_quoting_a_requested_file_does_not_discard_it() {
        let dir = tempfile::tempdir().unwrap();
        let permits = Arc::new(Semaphore::new(0));
        let outstanding = Outstanding::new(
            Arc::new(vec![FileEntry::regular("Release".into(), 1, UNIX_EPOCH, 0)]),
            dir.path().into(),
            permits.clone(),
            ProgressDisplay::new(),
        );
        let basis = outstanding.basis_path(b"Release");
        File::create(&basis).unwrap();
        outstanding.pb.inc_basis(1);
        outstanding.requested(0, true);

        outstanding.warned(r#"processing "Release""#);
        outstanding.warned(r#"rsync: [sender] send_files failed to open "/NotRelease""#);
        assert!(basis.exists());
        outstanding.answered(0).unwrap();
        outstanding.finished();
        assert_eq!(permits.available_permits(), 1);
    }

    #[tokio::test]
    async fn warnings_return_at_most_one_permit_per_request() {
        let dir = tempfile::tempdir().unwrap();
        let files = ["Release", "dists/sid/Release", "last"]
            .into_iter()
            .zip(0..)
            .map(|(name, idx)| FileEntry::regular(name.into(), 1, UNIX_EPOCH, idx))
            .collect();
        let permits = Arc::new(Semaphore::new(0));
        let outstanding = Outstanding::new(
            Arc::new(files),
            dir.path().into(),
            permits.clone(),
            ProgressDisplay::new(),
        );
        let basis = outstanding.basis_path(b"dists/sid/Release");
        outstanding.pb.inc_basis(1);
        File::create(&basis).unwrap();
        outstanding.warned("no requests yet");
        outstanding.requested(0, false);
        outstanding.requested(1, true);
        outstanding.answered(0).unwrap();
        outstanding.warned(r#"read error on "/Release""#);
        outstanding.warned("more information");
        assert_eq!(permits.available_permits(), 0);
        outstanding.finished();
        outstanding.warned(r#"file has vanished: "/dists/sid/Release""#);
        assert!(!basis.exists());
        assert_eq!(permits.available_permits(), 2);

        outstanding.requested(2, false);
        outstanding.warned("unnamed warning");
        outstanding.warned("another warning");
        assert_eq!(permits.available_permits(), 3);
        outstanding.answered(2).unwrap();
        outstanding.finished();
        assert_eq!(permits.available_permits(), 3);
    }
}
