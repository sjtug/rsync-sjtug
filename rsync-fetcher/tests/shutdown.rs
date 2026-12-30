use std::process::Stdio;
use std::time::Duration;

use eyre::Result;
use sqlx::{ConnectOptions, PgPool};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::process::Command;
use tokio::time::{sleep, timeout};

// Signals affect the whole process, so exercise the actual fetcher in a child.
#[sqlx::test(migrations = "../tests/migrations")]
async fn stop_while_waiting_for_final_stats(pool: PgPool) -> Result<()> {
    for signal in ["-TERM", "-INT"] {
        timeout(Duration::from_secs(15), stop_fetcher(&pool, signal)).await??;
    }
    Ok(())
}

async fn stop_fetcher(pool: &PgPool, signal: &str) -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let namespace = format!("shutdown{signal}");
    let cwd = tempfile::tempdir()?;
    let child = Command::new(env!("CARGO_BIN_EXE_rsync-fetcher"))
        .kill_on_drop(true)
        .current_dir(cwd.path())
        .stderr(Stdio::piped())
        .env_clear()
        .env("RUST_LOG", "error")
        .env(
            "DATABASE_URL",
            pool.connect_options().to_url_lossy().as_str(),
        )
        .args([
            "--namespace",
            &namespace,
            "--src",
            &format!("rsync://{}/mod/", listener.local_addr()?),
        ])
        .args([
            "--s3-url",
            "http://127.0.0.1:1",
            "--s3-region",
            "test",
            "--s3-bucket",
            "test",
            "--s3-prefix",
            "test",
        ])
        .spawn()?;

    // Protocol 27, empty file list. Complete both phases but withhold statistics.
    let mut peer = BufReader::new(listener.accept().await?.0);
    peer.write_all(b"@RSYNCD: 31.0\n").await?;
    let mut line = String::new();
    peer.read_line(&mut line).await?;
    peer.read_line(&mut line).await?;
    peer.write_all(b"@RSYNCD: OK\n").await?;
    loop {
        line.clear();
        if peer.read_line(&mut line).await? <= 1 {
            break;
        }
    }
    peer.write_i32_le(0).await?; // checksum seed
    assert_eq!(peer.read_i32_le().await?, 0); // end of filters
    peer.write_all(&[5, 0, 0, 7, 0, 0, 0, 0, 0]).await?;
    for _ in 0..2 {
        assert_eq!(peer.read_i32_le().await?, -1);
        peer.write_all(&[4, 0, 0, 7, 255, 255, 255, 255]).await?;
    }

    // A live revision proves the receiver and metadata drain have finished.
    while !sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT FROM revisions JOIN repositories ON repository = repositories.id
         WHERE name = $1 AND status = 'live')",
    )
    .bind(&namespace)
    .fetch_one(pool)
    .await?
    {
        sleep(Duration::from_millis(20)).await;
    }
    let pid = child.id().expect("fetcher should still be waiting");
    assert!(
        Command::new("kill")
            .arg(signal)
            .arg(pid.to_string())
            .status()
            .await?
            .success()
    );
    let output = child.wait_with_output().await?;
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{stderr}");
    assert!(stderr.contains("terminated by signal"), "{stderr}");
    Ok(())
}
