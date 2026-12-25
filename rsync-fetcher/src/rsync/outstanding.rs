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
    receiving: Option<u32>,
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
        for request in queue.requests.drain(..=pos).take(pos) {
            self.discard(request);
        }
        queue.receiving = Some(idx);
        drop(queue);
        Ok(())
    }

    /// Releases a permit, because the warning may be the only answer to a request.
    pub fn warned(&self, msg: &str) {
        self.permits.add_permits(1);

        let mut queue = self.queue.lock().unwrap();
        let names = |idx| mentions(msg, &self.file_list[idx as usize].name_lossy());
        // Warnings can also be about the content of the file being received.
        if queue.receiving.is_none_or(|idx| !names(idx))
            && let Some(request) = queue.requests.pop_front_if(|request| names(request.idx))
        {
            self.discard(request);
        }
    }

    fn discard(&self, Request { idx, has_basis }: Request) {
        self.pb.dec_pending(1);
        if has_basis {
            self.pb.dec_basis(1);
            let path = self.basis_path(&self.file_list[idx as usize].name);
            if let Err(e) = std::fs::remove_file(&path) {
                warn!(?path, ?e, "failed to remove basis of skipped file");
            }
        }
    }
}

/// Whether `msg` quotes a path that ends with `name`.
fn mentions(msg: &str, name: &str) -> bool {
    msg.match_indices(&format!("{name}\""))
        .any(|(pos, _)| msg[..pos].ends_with(['"', '/']))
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
            File::create(outstanding.basis_path(name.as_bytes())).unwrap();
            outstanding.requested(idx, true);
        }
        let left = || names.map(|name| outstanding.basis_path(name.as_bytes()).exists());

        outstanding.warned(r#"send_files failed to open "/a" (in mod)"#);
        assert_eq!(left(), [false, true, true, true]);
        outstanding.warned(r#"unrelated warning about "/ab" (in mod)"#);
        assert_eq!(left(), [false, true, true, true]);
        assert_eq!(permits.available_permits(), 2);

        outstanding.answered(2).unwrap();
        assert_eq!(left(), [false, false, true, true]);
        assert!(outstanding.answered(0).is_err());
    }
}
