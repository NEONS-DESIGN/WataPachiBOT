//! 書き出しの止まった接続の打ち切り。
//! - 相手が受け取らず、書き出しがまったく進まない時間が上限を超えたら、書き出しを `TimedOut` で失敗させる
//! - 少しでも進めば数え直す。読み取りには関わらない
//!
//! 呼び出し方:
//! ```ignore
//! let stream = StallLimit::new(tcp, Duration::from_secs(10));
//! let tls = acceptor.accept(stream).await?;
//! ```

use std::future::Future as _;
use std::io;
use std::pin::Pin;
use std::task::{ready, Context, Poll};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::time::{sleep, Sleep};

/// 書き出しの止まりに上限を付けた接続。
pub struct StallLimit<S> {
	inner: S,
	limit: Duration,
	/// 書き出しが止まっている間の、上限までの待ち
	stalled: Option<Pin<Box<Sleep>>>,
}

impl<S> StallLimit<S> {
	/// 接続を包む。
	///
	/// # 引数
	/// - `inner`: 包む接続
	/// - `limit`: 書き出しがまったく進まないときに待つ上限
	///
	/// # 例
	/// `let stream = StallLimit::new(tcp, WRITE_LIMIT);`
	pub fn new(inner: S, limit: Duration) -> Self {
		Self {
			inner,
			limit,
			stalled: None,
		}
	}
}

impl<S: AsyncRead + Unpin> AsyncRead for StallLimit<S> {
	fn poll_read(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		buf: &mut ReadBuf<'_>,
	) -> Poll<io::Result<()>> {
		Pin::new(&mut self.inner).poll_read(cx, buf)
	}
}

impl<S: AsyncWrite + Unpin> AsyncWrite for StallLimit<S> {
	fn poll_write(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		buf: &[u8],
	) -> Poll<io::Result<usize>> {
		if let Poll::Ready(written) = Pin::new(&mut self.inner).poll_write(cx, buf) {
			self.stalled = None;
			return Poll::Ready(written);
		}
		let limit = self.limit;
		let stalled = self.stalled.get_or_insert_with(|| Box::pin(sleep(limit)));
		ready!(stalled.as_mut().poll(cx));
		Poll::Ready(Err(io::ErrorKind::TimedOut.into()))
	}

	fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
		Pin::new(&mut self.inner).poll_flush(cx)
	}

	fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
		Pin::new(&mut self.inner).poll_shutdown(cx)
	}
}

#[cfg(test)]
mod tests {
	use tokio::io::{duplex, AsyncReadExt as _, AsyncWriteExt as _};
	use tokio::time::Instant;

	use super::*;

	const LIMIT: Duration = Duration::from_secs(10);

	#[tokio::test(start_paused = true)]
	async fn only_a_write_without_progress_is_cut() {
		let (near, mut far) = duplex(4);
		let mut near = StallLimit::new(near, LIMIT);
		// 上限より短い間隔で少しずつ読まれるなら、全体が上限を超えても続く
		let slow = async {
			let mut part = [0; 4];
			for _ in 0..3 {
				sleep(LIMIT - Duration::from_secs(1)).await;
				far.read_exact(&mut part).await.unwrap();
			}
		};
		let (written, ()) = tokio::join!(near.write_all(&[0; 16]), slow);
		written.unwrap();
		let began = Instant::now();
		let error = near.write_all(&[0; 1]).await.unwrap_err();
		assert_eq!(error.kind(), io::ErrorKind::TimedOut);
		assert_eq!(began.elapsed(), LIMIT);
	}
}
