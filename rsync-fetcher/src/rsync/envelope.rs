//! Rsync has a special multiplexed protocol, where each frame is prefixed with a 4-byte header,
//! indicating the message type and the length of the frame.
//!
//! This is a wrapper around `AsyncRead` that strips the headers and returns the body.
//!
//! Adopted from arrsync.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Poll, ready};

use eyre::Result;
use tokio::io::{AsyncBufRead, AsyncRead, AsyncReadExt, ReadBuf};
use tracing::{trace, warn};

use crate::rsync::outstanding::Outstanding;

/// Strips rsync data frame headers and prints non-data frames as warning messages
#[derive(Debug)]
pub struct EnvelopeRead<T: AsyncBufRead + Unpin> {
    // TODO: rebuild with an enum of pending body, pending error, and pending header
    read: T,
    frame_remaining: usize,
    pending_error: Option<(u8, Vec<u8>)>,
    pending_header: Option<([u8; 4], u8)>,
    outstanding: Option<Arc<Outstanding>>,
}

impl<T: AsyncBufRead + Unpin> EnvelopeRead<T> {
    pub const fn new(t: T) -> Self {
        Self {
            read: t,
            frame_remaining: 0,
            pending_error: None,
            pending_header: None,
            outstanding: None,
        }
    }

    /// Report sender warnings to `outstanding`.
    pub fn track_outstanding(&mut self, outstanding: Arc<Outstanding>) {
        self.outstanding = Some(outstanding);
    }

    /// Read the pending non-data frame. `Ok` means it was a warning and has been consumed.
    fn poll_err(
        mut self: Pin<&mut Self>,
        ctx: &mut std::task::Context<'_>,
    ) -> Poll<Result<(), std::io::Error>> {
        while self.frame_remaining > 0 {
            let mut pe = self
                .pending_error
                .as_ref()
                .expect("Error expected, but not present")
                .1
                .clone();
            let pei = pe.len() - self.frame_remaining; // Ich check dich wek alter bowwochecka
            let rb = &mut ReadBuf::new(&mut pe[pei..]);
            match Pin::new(&mut self.read).poll_read(ctx, rb) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Ready(Ok(())) => {
                    if rb.filled().is_empty() {
                        break;
                    }
                    self.frame_remaining -= rb.filled().len();
                    self.pending_error.as_mut().unwrap().1 = pe;
                }
            };
        }
        let (typ, msg) = self.pending_error.take().unwrap();
        let msg = String::from_utf8_lossy(&msg);
        let msg = msg
            .strip_suffix('\n')
            .filter(|msg| msg.matches('\n').count() == 0)
            .unwrap_or(&msg)
            .to_owned();
        let e = match typ {
            // MPLEX_BASE (7) + FERROR_XFER (1) or FINFO (2). Protocols below 30 send warnings as FINFO.
            8 | 9 => {
                warn!("Sender: {}", msg);
                if let Some(outstanding) = &self.outstanding {
                    outstanding.warned(&msg);
                }
                return Poll::Ready(Ok(()));
            }
            t => eyre::eyre!("Unknown error {}: {}", t, msg),
        };
        Poll::Ready(Err(std::io::Error::new(
            std::io::ErrorKind::ConnectionAborted,
            e,
        )))
    }
}

impl<T: AsyncBufRead + Unpin> AsyncRead for EnvelopeRead<T> {
    #[allow(clippy::similar_names, clippy::cast_possible_truncation)]
    fn poll_read(
        mut self: Pin<&mut Self>,
        ctx: &mut std::task::Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<Result<(), std::io::Error>> {
        if self.pending_error.is_some() {
            ready!(self.as_mut().poll_err(ctx))?;
        }
        while self.frame_remaining == 0 {
            let no_pending_header = self.pending_header.is_none();
            let pll = Pin::new(&mut self.read).poll_fill_buf(ctx);
            match pll {
                // Starting to wonder whether it wouldn't be easier to store the future returend by read_u32_le
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Ready(Ok([])) if no_pending_header => return Poll::Ready(Ok(())),
                Poll::Ready(Ok([])) => {
                    return Poll::Ready(Err(std::io::Error::new(
                        std::io::ErrorKind::ConnectionAborted,
                        eyre::eyre!("Abort during header read"),
                    )));
                }
                Poll::Ready(Ok(slice)) => {
                    let slicehead = &mut [0u8; 4];
                    let consumable = std::cmp::min(slice.len(), 4);
                    slicehead[..consumable].copy_from_slice(&slice[..consumable]);
                    let (mut ph, phl) = self.pending_header.take().unwrap_or(([0u8; 4], 0));
                    let phl = phl as usize;
                    let consumable = std::cmp::min(ph.len() - phl, consumable);
                    ph[phl..(phl + consumable)].copy_from_slice(&slicehead[..consumable]);
                    let phl = phl + consumable;
                    Pin::new(&mut self.read).consume(consumable);
                    if phl < ph.len() {
                        self.pending_header = Some((ph, phl as u8));
                    } else {
                        let [b1, b2, b3, b4] = ph;
                        let b1 = b1 as usize;
                        let b2 = b2 as usize;
                        let b3 = b3 as usize;
                        self.frame_remaining = b1 + b2 * 0x100 + b3 * 0x0001_0000_usize;
                        trace!("Frame {} {}", b4, self.frame_remaining);
                        match b4 {
                            7 => (),
                            t => {
                                let errbuf = vec![0; self.frame_remaining];
                                self.pending_error = Some((t, errbuf));
                                ready!(self.as_mut().poll_err(ctx))?;
                            }
                        };
                    }
                }
            }
        }
        let request = std::cmp::min(buf.capacity(), self.frame_remaining);
        let mut rb = buf.take(request);
        match Pin::new(&mut self.read).poll_read(ctx, &mut rb) {
            p @ Poll::Pending => p,
            e @ Poll::Ready(Err(_)) => e,
            r @ Poll::Ready(Ok(())) => {
                let read = rb.filled().len();
                self.frame_remaining -= read;
                buf.advance(read);
                r
            }
        }
    }
}

#[async_trait::async_trait]
pub trait RsyncReadExt: AsyncRead + Unpin {
    /// For reading rsync's variable length integers… quite an odd format.
    async fn read_rsync_long(&mut self) -> Result<i64> {
        let v = self.read_i32_le().await?;
        Ok(if v == -1 {
            self.read_i64_le().await?
        } else {
            i64::from(v)
        })
    }
}

impl<T: AsyncRead + Unpin> RsyncReadExt for T {}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt, BufReader};

    use super::EnvelopeRead;

    fn frame(tag: u8, body: &[u8]) -> Vec<u8> {
        let header = u32::try_from(body.len()).unwrap() | u32::from(tag) << 24;
        [&header.to_le_bytes(), body].concat()
    }

    async fn read<const N: usize>(stream: &[u8]) -> std::io::Result<[u8; N]> {
        let mut out = [0; N];
        EnvelopeRead::new(BufReader::new(stream))
            .read_exact(&mut out)
            .await?;
        Ok(out)
    }

    #[tokio::test]
    async fn must_only_tolerate_sender_messages() {
        for (tag, ok) in [(8, true), (9, true), (10, false)] {
            let stream = [
                frame(7, b"a"),
                frame(tag, b"directory has vanished"),
                frame(7, b"b"),
            ]
            .concat();
            assert_eq!(read(&stream).await.ok(), ok.then_some(*b"ab"));
        }
    }

    #[tokio::test]
    async fn must_not_overflow_stack_on_many_warnings() {
        let mut stream = frame(8, b"opendir failed\n").repeat(200_000);
        stream.extend(frame(7, b"data"));
        assert_eq!(read(&stream).await.unwrap(), *b"data");
    }
}
