//! SoundCloud とニコニコ動画の解決器が共有する、HLS の目録を解決結果に付ける部分。
//!
//! - 目録を作る対象のプロトコルの名前、コード付きのエラーの作り方、目録の失敗の扱いをまとめる
//! - 想定の形から外れた (`UnexpectedShape`) ときと、初期化の断片が無い (`MissingMap`) ときは失敗にせず、
//!   目録の無い解決結果を返す (PipeInput で流れる。シークはできない)
//! - 一覧・鍵・断片の URL、鍵、Cookie はログにもエラーの文言にも出さない

use std::sync::Arc;
use std::time::Instant;

use url::Url;

use crate::audio::hls::{HlsError, HlsIndex};
use crate::domain::{ResolveError, ResolveErrorCode, ResolvedStream};

/// 断片の目録を作る対象のプロトコル (yt-dlp の HLS の取得の名前)。
pub(crate) const HLS_PROTOCOL: &str = "m3u8_native";
/// 一覧の URL を読めないときのエラーの文言。
const BAD_PLAYLIST_URL_MESSAGE: &str = "一覧の URL を読めません";

/// コード付きのエラーを作る。
///
/// # 引数
/// - `code`: エラーコード
/// - `message`: ログに出る説明 (URL や Cookie を含めない)
///
/// # 戻り値
/// `ResolveError::Worker`
///
/// # 例
/// `return Err(coded(ResolveErrorCode::UnsupportedUrl, "理由"));`
pub(crate) fn coded(code: ResolveErrorCode, message: &str) -> ResolveError {
	ResolveError::Worker {
		code,
		message: message.to_owned(),
	}
}

/// 解決結果の一覧の URL を読む。
///
/// # 引数
/// - `stream`: ワーカーの解決結果
///
/// # 戻り値
/// 一覧の URL
///
/// # エラー
/// 読めなければ `Internal` (文言に URL を含めない)
///
/// # 例
/// `let url = playlist_url(&stream)?;`
pub(crate) fn playlist_url(stream: &ResolvedStream) -> Result<Url, ResolveError> {
	Url::parse(&stream.url).map_err(|_| coded(ResolveErrorCode::Internal, BAD_PLAYLIST_URL_MESSAGE))
}

/// 目録の作成の失敗を、解決の失敗に直す。目録なしで流すものは None を返す。
///
/// - `UnexpectedShape` (`HlsError::to_resolve_error` が None) と `MissingMap` は目録なし (PipeInput で流す)。
///   `MissingMap` は初期化の断片を持たない一覧 (Opus の HLS など) で、PipeInput なら再生できる
/// - それ以外は `HlsError::to_resolve_error` の対応
///
/// # 引数
/// - `error`: 一覧の取得か目録の組み立ての失敗
///
/// # 戻り値
/// 解決の失敗。目録なしで流すなら None
///
/// # 例
/// `assert!(index_failure_to_resolve_error(&HlsError::MissingMap).is_none());`
pub(crate) fn index_failure_to_resolve_error(error: &HlsError) -> Option<ResolveError> {
	match error {
		HlsError::MissingMap => None,
		other => other.to_resolve_error(),
	}
}

/// 目録の作成の結果を解決結果に反映する。
///
/// - 成功なら作った時間・断片の数・全長を DEBUG に出し、`hls` と `filesize` (目録の全長) を設定する
/// - 目録なしで流す失敗なら WARN を出し、目録の無い解決結果を返す
/// - それ以外の失敗は解決の失敗にする
///
/// # 引数
/// - `stream`: ワーカーの解決結果
/// - `started`: 目録を作り始めた時刻
/// - `built`: 目録の作成の結果
///
/// # 戻り値
/// 目録を付けた (または付けない) 解決結果
///
/// # エラー
/// `index_failure_to_resolve_error` の対応
///
/// # 例
/// `let stream = finish_index(stream, started, self.build(&url).await)?;`
pub(crate) fn finish_index(
	mut stream: ResolvedStream,
	started: Instant,
	built: Result<HlsIndex, HlsError>,
) -> Result<ResolvedStream, ResolveError> {
	match built {
		Ok(index) => {
			tracing::debug!(
				format_id = %stream.format_id,
				elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
				segments = index.segments().len(),
				total_len = index.total_len(),
				"断片の目録を作りました"
			);
			stream.filesize = index.total_len();
			stream.hls = Some(Arc::new(index));
			Ok(stream)
		}
		Err(error) => match index_failure_to_resolve_error(&error) {
			Some(resolve) => Err(resolve),
			None => {
				// HlsError の文言は URL を含まない
				tracing::warn!(
					format_id = %stream.format_id,
					%error,
					"断片の目録を作れないため、目録なしで流します (シークはできません)"
				);
				Ok(stream)
			}
		},
	}
}
