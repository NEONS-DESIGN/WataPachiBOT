//! ログと操作の記録の閲覧。
//! - 受け取るのは日付だけで、ファイルの名前はここで組み立てる (ほかのファイルを読ませないため)

use std::fs::{self, File};
use std::io::{self, Read as _, Seek as _, SeekFrom};
use std::path::Path;
use std::sync::Arc;

use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::Json;
use serde::Deserialize;
use serde_json::json;
use time::macros::format_description;
use time::Date;

use super::{ApiError, ApiResult};
use crate::logging::{FILE_PREFIX, FILE_SUFFIX};
use crate::web::WebState;

/// 一度に返す行の数の上限。
const MAX_LINES: usize = 1000;
/// 末尾から読む大きさの上限 (バイト)。
const TAIL_BYTES: u64 = 2 * 1024 * 1024;
/// 一度に返す操作の記録の数。
const AUDIT_LIMIT: usize = 200;

/// ログの要求。
#[derive(Deserialize)]
pub(super) struct LogQuery {
	date: String,
	lines: Option<usize>,
}

/// `YYYY-MM-DD` の日付か。
fn is_date(text: &str) -> bool {
	Date::parse(text, format_description!("[year]-[month]-[day]")).is_ok()
}

/// ログのある日付を新しい順に返す。
pub(super) async fn dates(State(state): State<Arc<WebState>>) -> ApiResult {
	let dir = state.config.paths.logs.clone();
	let dates = tokio::task::spawn_blocking(move || list_dates(&dir))
		.await
		.map_err(|error| ApiError::internal(&error, "ログの一覧を読めません"))?;
	Ok(Json(json!({ "dates": dates })))
}

/// ログのファイル名から日付を集める。
fn list_dates(dir: &Path) -> Vec<String> {
	let mut dates: Vec<String> = fs::read_dir(dir)
		.into_iter()
		.flatten()
		.flatten()
		.filter_map(|entry| {
			let name = entry.file_name().into_string().ok()?;
			let date = name
				.strip_prefix(FILE_PREFIX)?
				.strip_prefix('.')?
				.strip_suffix(FILE_SUFFIX)?
				.strip_suffix('.')?;
			is_date(date).then(|| date.to_owned())
		})
		.collect();
	dates.sort_unstable_by(|a, b| b.cmp(a));
	dates
}

/// 1 日のログの末尾を返す。
pub(super) async fn lines(
	State(state): State<Arc<WebState>>,
	Query(query): Query<LogQuery>,
) -> ApiResult {
	if !is_date(&query.date) {
		return Err(ApiError::new(StatusCode::BAD_REQUEST, "日付の形が違います"));
	}
	let path = state
		.config
		.paths
		.logs
		.join(format!("{FILE_PREFIX}.{}.{FILE_SUFFIX}", query.date));
	let limit = query.lines.unwrap_or(MAX_LINES).clamp(1, MAX_LINES);
	let lines = tokio::task::spawn_blocking(move || tail(&path, limit))
		.await
		.map_err(|error| ApiError::internal(&error, "ログを読めません"))?;
	match lines {
		Ok(lines) => Ok(Json(json!({ "lines": lines }))),
		Err(error) if error.kind() == io::ErrorKind::NotFound => Err(ApiError::new(
			StatusCode::NOT_FOUND,
			"この日のログはありません",
		)),
		Err(error) => Err(ApiError::internal(&error, "ログを読めません")),
	}
}

/// ファイルの末尾から `limit` 行までを、古い順に返す。
fn tail(path: &Path, limit: usize) -> io::Result<Vec<String>> {
	let mut file = File::open(path)?;
	let size = file.metadata()?.len();
	let start = size.saturating_sub(TAIL_BYTES);
	file.seek(SeekFrom::Start(start))?;
	let mut bytes = Vec::new();
	// 読む間に書き足されても、上限より多くは読まない
	file.take(TAIL_BYTES).read_to_end(&mut bytes)?;
	let text = String::from_utf8_lossy(&bytes);
	// 途中から読んだときの最初の行は欠けているため捨てる
	let mut lines: Vec<&str> = text.lines().skip(usize::from(start > 0)).collect();
	let from = lines.len().saturating_sub(limit);
	Ok(lines.drain(from..).map(str::to_owned).collect())
}

/// 操作の記録を新しい順に返す。
pub(super) async fn audit(State(state): State<Arc<WebState>>) -> ApiResult {
	let entries = tokio::task::spawn_blocking(move || state.audit.recent(AUDIT_LIMIT))
		.await
		.map_err(|error| ApiError::internal(&error, "操作の記録を読めません"))?;
	Ok(Json(json!({ "entries": entries })))
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn only_dates_are_accepted() {
		assert!(is_date("2026-12-30"));
		for text in [
			"",
			"2026-13-01",
			"..",
			"2026-12-30/../x",
			"2026-12-30.log\\..\\..\\.env",
		] {
			assert!(!is_date(text), "{text}");
		}
	}

	#[test]
	fn tail_returns_the_last_lines() {
		let dir = tempfile::tempdir().unwrap();
		let path = dir.path().join("a.log");
		fs::write(&path, "1\n2\n3\n4\n").unwrap();
		assert_eq!(tail(&path, 2).unwrap(), ["3", "4"]);
		let long = format!("{}\nlast\n", "x".repeat(TAIL_BYTES as usize));
		fs::write(&path, long).unwrap();
		assert_eq!(tail(&path, 10).unwrap(), ["last"]);
	}
}
