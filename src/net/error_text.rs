//! reqwest のエラーを、原因までたどった 1 行の文言にする。
//!
//! - reqwest のエラーの `Display` は「error sending request」のように上の層の説明だけで、
//!   接続の失敗の理由 (OS のエラーなど) が見えない。`source` を順にたどってつなぐ
//! - URL は外す (署名を含みうるため)。下の層の文言が上の層と同じなら重ねない
//!
//! 呼び出し方:
//! ```ignore
//! let text = error_text(error); // "error sending request: client error (Connect): tcp connect error: ..."
//! ```

use std::error::Error;

/// 原因をつなぐときの区切り。
const SEPARATOR: &str = ": ";
/// たどる原因の深さの上限 (循環した `source` で止まらなくならないように)。
const MAX_DEPTH: usize = 8;

/// reqwest のエラーを URL を外し、原因までつないだ文言にする。
///
/// # 引数
/// - `error`: reqwest のエラー
///
/// # 戻り値
/// 「上の層: 下の層: …」の形の文言
///
/// # 呼び出し例
/// `let text = error_text(error);`
pub fn error_text(error: reqwest::Error) -> String {
	let error = error.without_url();
	let mut text = error.to_string();
	let mut source = error.source();
	let mut depth = 0;
	while let Some(cause) = source {
		if depth >= MAX_DEPTH {
			break;
		}
		let part = cause.to_string();
		if !part.is_empty() && !text.ends_with(&part) {
			text.push_str(SEPARATOR);
			text.push_str(&part);
		}
		source = cause.source();
		depth += 1;
	}
	text
}

#[cfg(test)]
mod tests {
	use super::*;

	#[tokio::test]
	async fn includes_the_cause_of_a_connect_failure() {
		// 閉じたポートへの接続は拒まれる。上の層の文言だけでなく、接続の失敗まで出る
		let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
		let port = listener.local_addr().unwrap().port();
		drop(listener);
		// 別の試験が先に入れていれば Err が返るが、入っていることに変わりはない
		let _ = rustls::crypto::ring::default_provider().install_default();
		let error = reqwest::Client::new()
			.get(format!("http://127.0.0.1:{port}/secret?sig=abc"))
			.send()
			.await
			.unwrap_err();
		let text = error_text(error);
		assert!(text.starts_with("error sending request"), "{text}");
		assert!(text.contains("connect"), "{text}");
		assert!(!text.contains("sig=abc"), "{text}");
	}
}
