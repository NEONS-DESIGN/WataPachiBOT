//! 管理画面の待ち受け。
//! - 接続元を TLS の前に確かめ、許す範囲の外なら何も返さずに切る
//! - 同時の接続の数、TLS の開始、ヘッダーの受信、1 つの要求の処理に上限を置く
//! - 要求の本文は、大きさと時間の上限を付けて先に読み切る (少しずつ送って接続の枠をふさがせないため)
//! - 返事を読まない相手は、書き出しが `WRITE_LIMIT` の間まったく進まなければ切る
//! - 要求の処理は、相手が切っても最後まで行う (ログインの失敗の数と操作の記録を、切ることで逃れさせないため)。
//!   その間も接続の数に数える
//! - 停止の合図を受けたら新しい接続を受けず、残りは `DRAIN_LIMIT` で切る
//!
//! 呼び出し方:
//! ```ignore
//! let listener = TcpListener::bind(address.listen).await?;
//! serve(listener, tls, address.allow, router, stop).await;
//! ```

use std::convert::Infallible;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use axum::body::{to_bytes, Body};
use axum::http::{Request, Response, StatusCode};
use axum::Router;
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::{TokioIo, TokioTimer};
use rustls::ServerConfig;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{watch, OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinSet;
use tokio_rustls::TlsAcceptor;
use tower::ServiceExt as _;

use super::net::Ipv4Range;
use super::stall::StallLimit;

/// 同時に受ける接続の数。
const MAX_CONNECTIONS: usize = 32;
/// TLS の開始を待つ上限。
const TLS_LIMIT: Duration = Duration::from_secs(5);
/// 要求のヘッダーを待つ上限。何も送らない接続もこの時間で切る
const HEADER_LIMIT: Duration = Duration::from_secs(30);
/// 要求の本文の大きさの上限。
const BODY_BYTES: usize = 64 * 1024;
/// 要求の本文を待つ上限。
const BODY_LIMIT: Duration = Duration::from_secs(10);
/// 1 つの要求の処理の上限。
const REQUEST_LIMIT: Duration = Duration::from_secs(15);
/// 相手が返事を読まず、書き出しがまったく進まないときに待つ上限。
const WRITE_LIMIT: Duration = Duration::from_secs(10);
/// 停止の合図の後、残りの接続を待つ上限。
const DRAIN_LIMIT: Duration = Duration::from_secs(1);
/// 受け付けの失敗 (ハンドルの不足など) が続くときに、繰り返しを空ける時間。
const ACCEPT_RETRY: Duration = Duration::from_millis(500);

/// 接続元のアドレス。要求の拡張に入れて渡す。
#[derive(Debug, Clone, Copy)]
pub struct Peer(pub Ipv4Addr);

/// 接続を受け続ける。停止の合図で戻る。
///
/// # 引数
/// - `listener`: 待ち受け
/// - `tls`: TLS の設定
/// - `allow`: 接続を許す範囲
/// - `router`: 要求の処理
/// - `stop`: true になったら止める。送り手が消えたときも止める
///
/// # 例
/// `serve(listener, tls, allow, router, stop).await;`
pub async fn serve(
	listener: TcpListener,
	tls: Arc<ServerConfig>,
	allow: Vec<Ipv4Range>,
	router: Router,
	mut stop: watch::Receiver<bool>,
) {
	let acceptor = TlsAcceptor::from(tls);
	let slots = Arc::new(Semaphore::new(MAX_CONNECTIONS));
	let mut connections = JoinSet::new();
	loop {
		let accepted = tokio::select! {
			() = stopped(&mut stop) => break,
			Some(_) = connections.join_next() => continue,
			accepted = listener.accept() => accepted,
		};
		let (stream, peer) = match accepted {
			Ok(accepted) => accepted,
			Err(error) => {
				tracing::warn!(%error, "管理画面の接続を受け付けられません");
				tokio::time::sleep(ACCEPT_RETRY).await;
				continue;
			}
		};
		let SocketAddr::V4(peer) = peer else {
			continue;
		};
		let peer = *peer.ip();
		if !allow.iter().any(|range| range.contains(peer)) {
			tracing::debug!(%peer, "許していない接続元のため、管理画面の接続を切りました");
			continue;
		}
		let Ok(slot) = Arc::clone(&slots).try_acquire_owned() else {
			tracing::debug!(%peer, "管理画面の接続の数が上限のため、切りました");
			continue;
		};
		let acceptor = acceptor.clone();
		let router = router.clone();
		let stop = stop.clone();
		connections.spawn(serve_connection(
			stream,
			peer,
			acceptor,
			router,
			stop,
			Arc::new(slot),
		));
	}
	drop(listener);
	let drained = tokio::time::timeout(DRAIN_LIMIT, async {
		while connections.join_next().await.is_some() {}
	});
	// 残りの接続は `connections` を捨てるときに切れる
	let _ = drained.await;
}

/// 停止の合図を待つ。送り手が消えたときも戻る。
///
/// # 例
/// `tokio::select! { () = stopped(&mut stop) => break, ... }`
pub async fn stopped(stop: &mut watch::Receiver<bool>) {
	let _ = stop.wait_for(|stopped| *stopped).await;
}

/// 1 つの接続を、TLS の開始から終わりまで扱う。
async fn serve_connection(
	stream: TcpStream,
	peer: Ipv4Addr,
	acceptor: TlsAcceptor,
	router: Router,
	mut stop: watch::Receiver<bool>,
	slot: Arc<OwnedSemaphorePermit>,
) {
	let _ = stream.set_nodelay(true);
	let stream = StallLimit::new(stream, WRITE_LIMIT);
	let accepted = tokio::select! {
		accepted = tokio::time::timeout(TLS_LIMIT, acceptor.accept(stream)) => accepted,
		() = stopped(&mut stop) => return,
	};
	let Ok(Ok(stream)) = accepted else {
		tracing::debug!(%peer, "管理画面の TLS を始められません");
		return;
	};
	let service = service_fn(move |mut request: Request<Incoming>| {
		request.extensions_mut().insert(Peer(peer));
		let router = router.clone();
		let slot = Arc::clone(&slot);
		async move {
			let (parts, body) = request.into_parts();
			let body = to_bytes(Body::new(body), BODY_BYTES);
			let body = match tokio::time::timeout(BODY_LIMIT, body).await {
				Ok(Ok(body)) => body,
				Ok(Err(_)) => return Ok(empty(StatusCode::PAYLOAD_TOO_LARGE)),
				Err(_) => return Ok(empty(StatusCode::REQUEST_TIMEOUT)),
			};
			let answered = router.oneshot(Request::from_parts(parts, Body::from(body)));
			let task = tokio::spawn(async move {
				let _slot = slot;
				answered.await
			});
			Ok::<_, Infallible>(match tokio::time::timeout(REQUEST_LIMIT, task).await {
				Ok(Ok(Ok(response))) => response,
				Ok(Ok(Err(never))) => match never {},
				Ok(Err(error)) => {
					tracing::error!(%error, "管理画面の要求の処理が異常終了しました");
					empty(StatusCode::INTERNAL_SERVER_ERROR)
				}
				Err(_) => empty(StatusCode::GATEWAY_TIMEOUT),
			})
		}
	});
	let connection = http1::Builder::new()
		.timer(TokioTimer::new())
		.header_read_timeout(HEADER_LIMIT)
		.serve_connection(TokioIo::new(stream), service);
	tokio::pin!(connection);
	let ended = tokio::select! {
		ended = connection.as_mut() => ended,
		() = stopped(&mut stop) => {
			connection.as_mut().graceful_shutdown();
			connection.await
		}
	};
	if let Err(error) = ended {
		tracing::debug!(%peer, %error, "管理画面の接続が途中で終わりました");
	}
}

/// 中身の無い返事。
fn empty(status: StatusCode) -> Response<Body> {
	let mut response = Response::new(Body::empty());
	*response.status_mut() = status;
	response
}
