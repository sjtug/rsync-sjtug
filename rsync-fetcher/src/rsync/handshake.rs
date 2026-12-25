//! Rsync handshake phase.
//!
//! In this stage, the client and server exchange information about the protocol version, server
//! sends the motd message, and client sends the module name, path name, options, and filter rules.

use std::ffi::OsStr;
use std::fmt::{Debug, Formatter};
use std::os::unix::ffi::OsStrExt;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose;
use digest::Digest;
use eyre::{Result, bail};
use md4::Md4;
use percent_encoding::percent_decode_str;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tracing::{debug, instrument};
use url::Url;
use zeroize::{Zeroize, ZeroizeOnDrop};

use crate::rsync::envelope::EnvelopeRead;
use crate::rsync::filter::Rule;
use crate::rsync::idle_timeout::IdleTimeout;
use crate::rsync::mux_conn::MuxConn;
use crate::rsync::version::{SUPPORTED_VERSION, Version};

#[derive(Zeroize, ZeroizeOnDrop)]
pub struct Auth {
    username: String,
    password: String,
}

impl Debug for Auth {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Auth")
            .field("username", &self.username)
            .field("password", &"********")
            .finish()
    }
}

impl Auth {
    pub fn from_url_and_env(url: &Url) -> Self {
        let username = if url.username().is_empty() {
            "nobody".to_string()
        } else {
            decode(url.username())
        };
        let password = url
            .password()
            .map(decode)
            .or_else(|| std::env::var("RSYNC_PASSWORD").ok())
            .unwrap_or_default();
        Self { username, password }
    }
    fn challenge(&self, challenge: &str) -> String {
        let mut hasher = Md4::default();
        hasher.update([0; 4]);
        hasher.update(&self.password);
        hasher.update(challenge);
        let hash = hasher.finalize();
        let response = general_purpose::STANDARD_NO_PAD.encode(hash);
        format!("{} {}", self.username, response)
    }
}

pub fn decode(s: &str) -> String {
    percent_decode_str(s).decode_utf8_lossy().into_owned()
}

/// Represents a connection that is in the handshake phase.
///
/// Note that in this stage no multiplexing is done.
#[derive(Debug)]
pub struct HandshakeConn {
    pub tx: OwnedWriteHalf,
    pub rx: BufReader<IdleTimeout<OwnedReadHalf>>,
}

impl HandshakeConn {
    pub fn new(stream: TcpStream, timeout: Option<Duration>) -> Self {
        let (rx, tx) = stream.into_split();
        Self {
            tx,
            rx: BufReader::with_capacity(256 * 1024, IdleTimeout::new(rx, timeout)),
        }
    }

    #[instrument(skip(self))]
    pub async fn start_inband_exchange(
        &mut self,
        module: &OsStr,
        path: &OsStr,
        auth: Auth,
    ) -> Result<()> {
        debug!("negotiate protocol version");
        SUPPORTED_VERSION.write_to(&mut self.tx).await?;

        let remote_protocol = Version::read_from(&mut self.rx).await?;
        if remote_protocol.major < 27 {
            bail!("server protocol version too old: {}", remote_protocol);
        }

        debug!(%remote_protocol, local_protocol = 27, "protocol negotiated");

        debug!(?module, "send module name");
        self.tx.write_all(module.as_bytes()).await?;
        self.tx.write_all(b"\n").await?;

        debug!("reading motd");
        loop {
            let mut line = vec![];
            if (&mut self.rx)
                .take(1024)
                .read_until(b'\n', &mut line)
                .await?
                == 0
            {
                bail!("server closed connection during handshake");
            }
            let line = String::from_utf8_lossy(&line); // the motd can be in any encoding

            if line.starts_with("@ERROR") {
                bail!("server error: {}", line);
            } else if line.starts_with("@RSYNCD: AUTHREQD ") {
                let challenge = line
                    .strip_prefix("@RSYNCD: AUTHREQD ")
                    .expect("challenge")
                    .trim();
                let resp = auth.challenge(challenge);
                self.tx.write_all(format!("{resp}\n").as_bytes()).await?;
            } else if line.starts_with("@RSYNCD: OK") {
                break;
            } else {
                println!("{}", line.trim_end());
            }
        }

        // -l preserve_links -t preserve_times -r recursive -p perms
        let options = ["--server", "--sender", "-ltpr", "."].map(OsStr::new);
        debug!(?options, "send options");
        for opt in options.into_iter().chain([path]) {
            self.tx.write_all(opt.as_bytes()).await?;
            self.tx.write_all(b"\n").await?;
        }
        self.tx.write_all(b"\n").await?;

        Ok(())
    }

    #[instrument(skip(self))]
    pub async fn finalize(mut self, rules: &[Rule]) -> Result<MuxConn> {
        let seed = self.rx.read_i32_le().await?;
        debug!(seed);

        self.send_filter_rules(rules).await?;

        let rx = EnvelopeRead::new(self.rx);

        Ok(MuxConn::new(self.tx, rx, seed))
    }
}

#[cfg(test)]
mod tests {
    use std::ffi::OsStr;
    use std::time::Duration;

    use tokio::io::AsyncWriteExt;
    use tokio::net::{TcpListener, TcpStream};

    use crate::rsync::handshake::{Auth, HandshakeConn};

    #[test]
    fn must_decode_credentials() {
        let url = "rsync://us%40er:p%3Dss@host/mod".parse().unwrap();
        let auth = Auth::from_url_and_env(&url);
        assert_eq!((&*auth.username, &*auth.password), ("us@er", "p=ss"));
    }

    #[tokio::test]
    async fn must_fail_when_server_closes_after_module_list() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).await;
        let (mut server, _) = listener.accept().await.unwrap();
        server
            .write_all(b"@RSYNCD: 31.0\n\xbb\xb6\xd3\xad\nmod\tcomment\n@RSYNCD: EXIT\n")
            .await
            .unwrap();
        server.shutdown().await.unwrap();

        let auth = Auth {
            username: String::new(),
            password: String::new(),
        };
        let mut conn = HandshakeConn::new(client.unwrap(), None);
        let result = tokio::time::timeout(
            Duration::from_secs(10),
            conn.start_inband_exchange(OsStr::new(""), OsStr::new(""), auth),
        )
        .await
        .expect("handshake hangs");
        let err = result.unwrap_err().to_string();
        assert!(err.contains("closed connection"), "{err}");
    }
}
