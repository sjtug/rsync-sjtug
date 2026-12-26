use std::io;
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use tokio::io::{AsyncRead, BufReader, ReadBuf};
use tokio::net::tcp::OwnedReadHalf;
use tokio::time::{Instant, Sleep, sleep};

/// Measure socket inactivity during both the handshake and multiplexed transfer.
/// Even a keepalive that produces no application data counts as progress.
pub type ServerReader = BufReader<IdleTimeout<OwnedReadHalf>>;

#[derive(Debug)]
pub struct IdleTimeout<R> {
    inner: R,
    timer: Option<IdleTimer>,
}

#[derive(Debug)]
struct IdleTimer {
    timeout: Duration,
    deadline: Pin<Box<Sleep>>,
    armed: bool,
}

impl<R> IdleTimeout<R> {
    pub fn new(inner: R, timeout: Option<Duration>) -> Self {
        Self {
            inner,
            timer: timeout.map(|timeout| IdleTimer {
                timeout,
                deadline: Box::pin(sleep(timeout)),
                armed: false,
            }),
        }
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for IdleTimeout<R> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        ctx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let result = Pin::new(&mut self.inner).poll_read(ctx, buf);
        let Some(timer) = &mut self.timer else {
            return result;
        };
        if result.is_ready() {
            timer.armed = false;
            return result;
        }
        // Count only time waiting for input, not time spent processing it.
        if !timer.armed {
            let Some(at) = Instant::now().checked_add(timer.timeout) else {
                return Poll::Pending;
            };
            timer.deadline.as_mut().reset(at);
            timer.armed = true;
        }
        ready!(timer.deadline.as_mut().poll(ctx));
        Poll::Ready(Err(io::Error::new(
            io::ErrorKind::TimedOut,
            format!("no data from rsync server for {}s", timer.timeout.as_secs()),
        )))
    }
}

#[cfg(test)]
mod tests {
    use std::pin::pin;

    use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex};

    use super::*;

    #[tokio::test]
    async fn rearm_only_when_waiting_after_progress() {
        let (rx, mut tx) = duplex(1);
        let timeout = Duration::from_millis(50);
        let mut reader = IdleTimeout::new(rx, Some(timeout));
        let mut first = pin!(reader.read_u8());
        assert!(futures::poll!(&mut first).is_pending());
        tx.write_u8(42).await.unwrap();
        assert_eq!(first.await.unwrap(), 42);
        sleep(timeout * 2).await;
        let mut second = pin!(reader.read_u8());
        assert!(futures::poll!(&mut second).is_pending());
        let err = tokio::time::timeout(timeout * 20, second)
            .await
            .expect("read hangs")
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
    }
}
