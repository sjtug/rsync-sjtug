use std::path::Path;
use std::sync::Arc;

use eyre::{Context, Result, ensure};
use opendal::Operator;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::{Semaphore, mpsc};

use rsync_core::metadata::Metadata;

use crate::consts::{BASIS_BUFFER_LIMIT, UPLOAD_CONN};
use crate::rsync::downloader::Downloader;
use crate::rsync::envelope::EnvelopeRead;
use crate::rsync::file_list::FileEntry;
use crate::rsync::generator::Generator;
use crate::rsync::idle_timeout::IdleTimeout;
use crate::rsync::outstanding::Outstanding;
use crate::rsync::progress_display::ProgressDisplay;
use crate::rsync::receiver::Receiver;
use crate::rsync::stats::Stats;
use crate::rsync::uploader::Uploader;
use crate::rsync::{TaskBuilders, finalize};

pub struct MuxConn {
    tx: OwnedWriteHalf,
    rx: EnvelopeRead<BufReader<IdleTimeout<OwnedReadHalf>>>,
    seed: i32,
}

impl MuxConn {
    pub const fn new(
        tx: OwnedWriteHalf,
        rx: EnvelopeRead<BufReader<IdleTimeout<OwnedReadHalf>>>,
        seed: i32,
    ) -> Self {
        Self { tx, rx, seed }
    }
    pub async fn recv_file_list(&mut self) -> Result<Vec<FileEntry>> {
        self.rx.recv_file_list().await
    }

    /// End both protocol 27 transfer phases without requesting files. Closing
    /// the socket immediately after the file list looks like an aborted sync.
    pub async fn finish_empty_transfer(mut self) -> Result<Stats> {
        self.tx.write_i32_le(-1).await?;
        self.tx.write_i32_le(-1).await?;
        for _ in 0..2 {
            ensure!(
                self.rx.read_i32_le().await? == -1,
                "unexpected file in empty transfer"
            );
        }
        finalize(self.tx, self.rx).await
    }

    pub fn into_task_builders(
        mut self,
        s3: Operator,
        s3_prefix: String,
        pg_tx: mpsc::Sender<(Vec<u8>, Metadata)>,
        file_list: Arc<Vec<FileEntry>>,
        temp_dir: &Path,
    ) -> Result<TaskBuilders> {
        let basis_dir = TempDir::new_in(temp_dir).context("failed to create temp dir")?;
        let permits = Arc::new(Semaphore::new(BASIS_BUFFER_LIMIT));
        let (basis_tx, basis_rx) = mpsc::channel(BASIS_BUFFER_LIMIT);
        let (upload_tx, upload_rx) = flume::bounded(UPLOAD_CONN * 2);
        let progress = ProgressDisplay::new();
        let outstanding = Arc::new(Outstanding::new(
            file_list.clone(),
            basis_dir.path().to_path_buf(),
            permits.clone(),
            progress.clone(),
        ));
        self.rx.track_outstanding(outstanding.clone());
        let downloader = Downloader::new(
            file_list.clone(),
            s3.clone(),
            s3_prefix.clone(),
            basis_dir.path().to_path_buf(),
            basis_tx,
            progress.clone(),
        );
        let generator = Generator::new(
            self.tx,
            file_list.clone(),
            self.seed,
            permits.clone(),
            outstanding.clone(),
            basis_rx,
            progress.clone(),
        );
        let receiver = Receiver::new(
            self.rx,
            upload_tx,
            file_list.clone(),
            self.seed,
            basis_dir,
            permits,
            outstanding,
            progress.clone(),
        );
        let uploader = Uploader::new(upload_rx, file_list, s3, s3_prefix, pg_tx, progress.clone());
        Ok(TaskBuilders {
            downloader,
            generator,
            receiver,
            uploader,
            progress,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::{Duration, UNIX_EPOCH};

    use rsync_core::s3::{S3Opts, build_operator};
    use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::mpsc;

    use crate::plan::TransferItem;
    use crate::rsync::TaskBuilders;
    use crate::rsync::envelope::EnvelopeRead;
    use crate::rsync::file_list::FileEntry;
    use crate::rsync::idle_timeout::IdleTimeout;
    use crate::rsync::mux_conn::MuxConn;

    async fn connect(timeout: Option<Duration>) -> (MuxConn, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).await;
        let (server, _) = listener.accept().await.unwrap();
        let (rx, tx) = client.unwrap().into_split();
        let rx = EnvelopeRead::new(BufReader::new(IdleTimeout::new(rx, timeout)));
        (MuxConn::new(tx, rx, 0), server)
    }

    async fn send_frame(server: &mut TcpStream, tag: u8, body: &[u8]) {
        let header = u32::try_from(body.len()).unwrap() | u32::from(tag) << 24;
        server.write_u32_le(header).await.unwrap();
        server.write_all(body).await.unwrap();
    }

    #[tokio::test]
    async fn must_time_out_only_when_server_is_silent() {
        const TIMEOUT: Duration = Duration::from_millis(500);

        let (conn, _server) = connect(Some(TIMEOUT)).await;
        let result = tokio::time::timeout(TIMEOUT * 20, conn.finish_empty_transfer()).await;
        assert!(result.expect("transfer hangs").is_err());

        let (conn, mut server) = connect(Some(TIMEOUT)).await;
        let server = tokio::spawn(async move {
            for _ in 0..15 {
                tokio::time::sleep(TIMEOUT / 10).await;
                send_frame(&mut server, 7, &[]).await; // keepalive
            }
            for v in [-1i32, -1, 1, 2, 3] {
                send_frame(&mut server, 7, &v.to_le_bytes()).await;
            }
            for _ in 0..3 {
                assert_eq!(server.read_i32_le().await.unwrap(), -1);
            }
        });
        assert_eq!(conn.finish_empty_transfer().await.unwrap().size, 3);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn must_finish_when_server_skips_every_file() {
        const FILES: u32 = 40; // more than BASIS_BUFFER_LIMIT

        let (conn, mut server) = connect(None).await;
        let server = tokio::spawn(async move {
            for _ in 0..FILES {
                server.read_u32_le().await.unwrap();
                server.read_exact(&mut [0; 16]).await.unwrap(); // SumHead
                send_frame(&mut server, 8, b"send_files failed to open").await;
            }
            for _ in 0..2 {
                assert_eq!(server.read_i32_le().await.unwrap(), -1);
                send_frame(&mut server, 7, &(-1i32).to_le_bytes()).await;
            }
        });

        let s3 = build_operator(&S3Opts {
            region: "test".into(),
            url: "http://127.0.0.1:1".into(),
            bucket: "test".into(),
        })
        .unwrap();
        let files = (0..FILES)
            .map(|idx| FileEntry::regular(format!("{idx}"), 1, UNIX_EPOCH, idx))
            .collect();
        let items: Vec<_> = (0..FILES)
            .map(|idx| TransferItem::new(idx.try_into().unwrap(), None))
            .collect();
        let TaskBuilders {
            downloader,
            generator,
            receiver,
            ..
        } = conn
            .into_task_builders(
                s3,
                String::new(),
                mpsc::channel(1).0,
                Arc::new(files),
                &std::env::temp_dir(),
            )
            .unwrap();

        let transfer = async {
            tokio::try_join!(
                downloader.tasks(&items),
                generator.generate_task(&items),
                receiver.recv_task()
            )
        };
        let (_, _, receiver) = tokio::time::timeout(Duration::from_secs(10), transfer)
            .await
            .expect("transfer hangs")
            .unwrap();
        assert_eq!(receiver.received(), 0);
        server.await.unwrap();
    }
}
