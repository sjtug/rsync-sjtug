use std::ffi::OsStr;
use std::io::SeekFrom;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::sync::Arc;

use dashmap::DashSet;
use eyre::Result;
use futures::stream::FuturesUnordered;
use futures::{StreamExt, TryStreamExt};
use opendal::{ErrorKind, Operator};
use tap::TapOptional;
use tokio::fs::File;
use tokio::io::AsyncSeekExt;
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

use rsync_core::metadata::{MetaExtra, Metadata};
use rsync_core::utils::{ATTR_CHAR, ToHex};

use crate::consts::UPLOAD_CONN;
use crate::rsync::file_list::FileEntry;
use crate::rsync::progress_display::ProgressDisplay;

const UPLOAD_CHUNK_SIZE: usize = 10 * 1024 * 1024;
/// S3 rejects uploads with more parts.
const MAX_UPLOAD_PARTS: u64 = 10_000;

fn upload_chunk_size(len: u64) -> usize {
    usize::try_from(len.div_ceil(MAX_UPLOAD_PARTS))
        .unwrap_or(usize::MAX)
        .max(UPLOAD_CHUNK_SIZE)
}

pub struct Uploader {
    rx: flume::Receiver<UploadTask>,
    file_list: Arc<Vec<FileEntry>>,
    s3: Operator,
    s3_prefix: String,
    pg_tx: mpsc::Sender<(Vec<u8>, Metadata)>,
    uploaded: DashSet<[u8; 20]>,
    pb: ProgressDisplay,
}

pub struct UploadTask {
    pub idx: usize,
    pub len: u64,
    pub blake2b_hash: [u8; 20],
    pub file: File,
}

impl Uploader {
    pub fn new(
        rx: flume::Receiver<UploadTask>,
        file_list: Arc<Vec<FileEntry>>,
        s3: Operator,
        s3_prefix: String,
        pg_tx: mpsc::Sender<(Vec<u8>, Metadata)>,
        pb: ProgressDisplay,
    ) -> Self {
        Self {
            rx,
            file_list,
            s3,
            s3_prefix,
            pg_tx,
            uploaded: DashSet::new(),
            pb,
        }
    }

    pub async fn upload_tasks(self) -> Result<()> {
        let futs: FuturesUnordered<_> = (0..UPLOAD_CONN).map(|id| self.upload_task(id)).collect();
        let _: () = futs.try_collect().await?;
        Ok(())
    }

    async fn upload_task(&self, id: usize) -> Result<()> {
        debug!("upload task {} started", id);

        while let Ok(task) = self.rx.recv_async().await {
            let UploadTask {
                idx,
                len,
                blake2b_hash,
                mut file,
            } = task;

            // Avoid repeatedly uploading the same file to address
            // https://stackoverflow.com/questions/63238344/amazon-s3-how-parallel-puts-to-the-same-key-are-resolved-in-versioned-buckets
            if !self.uploaded.contains(&blake2b_hash) {
                // Upload file to S3.
                let entry = &self.file_list[idx];
                let key = Path::new(OsStr::from_bytes(&entry.name));
                let filename = key
                    .file_name()
                    .tap_none(|| warn!(?key, "missing filename of entry"))
                    .map(OsStrExt::as_bytes);

                // REMARK: If a file is soft/hard linked, users may see a content-disposition with a
                // different filename instead of the one they expect.
                // TODO since we no longer need static file path, we can use presign on the gateway.
                file.seek(SeekFrom::Start(0))
                    .await
                    .expect("unable to seek file");
                self.upload_s3(filename, file, len, &blake2b_hash).await?;
                self.uploaded.insert(blake2b_hash);
            }
            self.pb.dec_uploading(1);

            // Update metadata in pg.
            self.update_metadata(idx, len, blake2b_hash).await?;
        }

        debug!("upload task {} finished", id);
        Ok(())
    }

    async fn upload_s3(
        &self,
        filename: Option<&[u8]>,
        target_file: File,
        len: u64,
        blake2b_hash: &[u8; 20],
    ) -> Result<()> {
        // File is content addressed by its blake2b hash.
        let key = format!("{}{:x}", self.s3_prefix, blake2b_hash.as_hex());

        // Check if file already exists. Might happen if the file is the same between two syncs,
        // or it's hard linked.
        let exists = match self.s3.stat(&key).await {
            Ok(_) => true,
            Err(e) if e.kind() == ErrorKind::NotFound => false,
            Err(e) => return Err(e.into()),
        };

        // Only upload if it doesn't exist.
        if !exists {
            let content_disposition = filename.map(|filename| {
                let encoded_name = percent_encoding::percent_encode(filename, ATTR_CHAR);
                format!("attachment; filename=\"{encoded_name}\"; filename*=UTF-8''{encoded_name}")
            });

            let mut writer = content_disposition
                .map_or_else(
                    || self.s3.writer_with(&key).chunk(upload_chunk_size(len)),
                    |content_disposition| {
                        self.s3
                            .writer_with(&key)
                            .chunk(upload_chunk_size(len))
                            .content_disposition(&content_disposition)
                    },
                )
                .await?;

            let mut file_stream =
                tokio_util::io::ReaderStream::with_capacity(target_file, UPLOAD_CHUNK_SIZE);
            let written = async {
                while let Some(chunk) = file_stream.next().await {
                    writer.write(chunk?).await?;
                }
                writer.close().await?;
                Ok(())
            }
            .await;
            if written.is_err()
                && let Err(e) = writer.abort().await
            {
                warn!(?e, key, "failed to abort upload; its parts may stay in S3");
            }
            return written;
        }
        Ok(())
    }

    async fn update_metadata(&self, idx: usize, len: u64, blake2b_hash: [u8; 20]) -> Result<()> {
        let entry = &self.file_list[idx];
        let metadata = Metadata {
            // Not `entry.len`: if the file changed after it was listed, the row must match neither
            // version, so that the next run fetches it again.
            len,
            modify_time: entry.modify_time,
            extra: MetaExtra::Regular { blake2b_hash },
        };

        // Queue metadata insertion to Postgres.
        self.pg_tx.send((entry.name.clone(), metadata)).await?;
        Ok(())
    }
}

impl Drop for Uploader {
    fn drop(&mut self) {
        info!("uploader dropped");
    }
}

#[cfg(test)]
mod tests {
    use super::{MAX_UPLOAD_PARTS, UPLOAD_CHUNK_SIZE, upload_chunk_size};

    #[test]
    fn must_not_exceed_max_upload_parts() {
        assert_eq!(upload_chunk_size(1), UPLOAD_CHUNK_SIZE);
        for len in [100u64 << 30, (100 << 30) + 1, 5 << 40] {
            assert!(len.div_ceil(upload_chunk_size(len) as u64) <= MAX_UPLOAD_PARTS);
        }
    }
}
