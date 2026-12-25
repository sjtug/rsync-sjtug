use std::ffi::OsString;
use std::os::unix::ffi::OsStringExt;
use std::time::Duration;

use eyre::{Context, ContextCompat, Result, bail, ensure};
use percent_encoding::percent_decode_str;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_socks::tcp::Socks5Stream;
use tracing::info;
use url::Url;

use crate::rsync::downloader::Downloader;
use crate::rsync::envelope::RsyncReadExt;
use crate::rsync::generator::Generator;
use crate::rsync::handshake::{Auth, HandshakeConn, decode};
use crate::rsync::progress_display::ProgressDisplay;
use crate::rsync::receiver::Receiver;
use crate::rsync::stats::Stats;
use crate::rsync::uploader::Uploader;

mod checksum;
mod downloader;
mod envelope;
pub mod file_list;
pub mod filter;
mod generator;
mod handshake;
mod idle_timeout;
mod mux_conn;
mod outstanding;
mod progress_display;
mod receiver;
pub mod stats;
pub mod uploader;
mod version;

const BYE: i32 = -1;

pub struct TaskBuilders {
    pub downloader: Downloader,
    pub generator: Generator,
    pub receiver: Receiver,
    pub uploader: Uploader,
    pub progress: ProgressDisplay,
}

async fn connect_with_proxy(target: &str) -> Result<TcpStream> {
    let proxy = std::env::var("SOCKS5_PROXY")
        .ok()
        .and_then(|s| (!s.is_empty()).then_some(s))
        .or_else(|| {
            std::env::var("socks5_proxy")
                .ok()
                .and_then(|s| (!s.is_empty()).then_some(s))
        });

    if let Some(proxy) = proxy {
        let proxy = Url::parse(&proxy).context("invalid proxy URL")?;
        if proxy.scheme().to_lowercase() != "socks5" {
            bail!("unsupported proxy scheme: {}", proxy.scheme());
        }
        let proxy_addr = proxy.host_str().context("missing proxy host")?;
        let proxy_port = proxy.port().unwrap_or(1080);
        let proxy_username = decode(proxy.username());
        let proxy_password = decode(proxy.password().unwrap_or_default());

        let stream = if proxy_username.is_empty() {
            info!(
                "connecting to {} via SOCKS5 proxy {}:{}",
                target, proxy_addr, proxy_port
            );
            Socks5Stream::connect((proxy_addr, proxy_port), target)
                .await
                .context("proxy or rsync server refused connection. Are they running?")?
        } else {
            info!(
                "connecting to {} via SOCKS5 proxy {}:{} as {}",
                target, proxy_addr, proxy_port, proxy_username
            );
            Socks5Stream::connect_with_password(
                (proxy_addr, proxy_port),
                target,
                &proxy_username,
                &proxy_password,
            )
            .await
            .context("proxy or rsync server refused connection. Are they running?")?
        };

        Ok(stream.into_inner())
    } else {
        TcpStream::connect(target)
            .await
            .context("rsync server refused connection. Is it running?")
    }
}

/// Decoded module name, and path including the module.
fn remote_path(url: &Url) -> Result<(OsString, OsString)> {
    let path: Vec<u8> = percent_decode_str(url.path().trim_start_matches('/')).collect();
    ensure!(!path.contains(&b'\n'), "remote path contains a newline");
    let module = path
        .split(|c| *c == b'/')
        .next()
        .unwrap_or_default()
        .to_vec();
    ensure!(!module.is_empty(), "empty remote path");
    Ok((OsString::from_vec(module), OsString::from_vec(path)))
}

pub async fn start_handshake(url: &Url, timeout: Option<Duration>) -> Result<HandshakeConn> {
    let port = url.port().unwrap_or(873);
    let (module, path) = remote_path(url)?;
    let auth = Auth::from_url_and_env(url);

    let target = format!(
        "{}:{}",
        url.host_str().context("missing remote host")?,
        port
    );
    let connect = connect_with_proxy(&target);
    let stream = match timeout {
        Some(timeout) => tokio::time::timeout(timeout, connect)
            .await
            .context("timed out connecting to rsync server")??,
        None => connect.await?,
    };

    let mut handshake = HandshakeConn::new(stream, timeout);
    handshake
        .start_inband_exchange(&module, &path, auth)
        .await?;

    Ok(handshake)
}

pub async fn finalize(
    mut tx: impl AsyncWrite + Unpin,
    mut rx: impl AsyncRead + Unpin + Send,
) -> Result<Stats> {
    let read = rx.read_rsync_long().await?;
    let written = rx.read_rsync_long().await?;
    let size = rx.read_rsync_long().await?;

    tx.write_i32_le(BYE).await?;
    tx.shutdown().await?;

    Ok(Stats {
        read,
        written,
        size,
    })
}

#[cfg(test)]
mod tests {
    use super::remote_path;

    #[test]
    fn must_decode_remote_path() {
        let parse = |url: &str| remote_path(&url.parse().unwrap());
        let (module, path) = parse("rsync://host/mod/my%20dir/%E9/").unwrap();
        assert_eq!(module, "mod");
        assert_eq!(path.as_encoded_bytes(), b"mod/my dir/\xe9/");
        for url in ["rsync://host/", "rsync://host", "rsync://host/mod/a%0Ab"] {
            assert!(parse(url).is_err(), "{url}");
        }
    }
}
