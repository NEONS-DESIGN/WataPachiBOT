//! ログと操作の記録の閲覧。
//! - 受け取るのは日付だけで、ファイルの名前はここで組み立てる (ほかのファイルを読ませないため)

use std::fs;
use std::io;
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
use crate::domain::GuildId;
use crate::logging::{FILE_PREFIX, FILE_SUFFIX};
use crate::web::audit::AuditEntry;
use crate::web::tail::tail;
use crate::web::WebState;

/// 一度に返す行の数の上限。
const MAX_LINES: usize = 1000;
/// 操作の記録の 1 ページの件数。
const AUDIT_PAGE: usize = 50;
/// 検索の文字の長さの上限。
const MAX_QUERY_CHARS: usize = 100;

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

/// 操作の記録の要求。
#[derive(Deserialize)]
pub(super) struct AuditQuery {
	#[serde(default)]
	offset: usize,
	/// 空白で区切った、すべてを含む記録だけを返す語
	#[serde(default)]
	q: String,
}

/// 記録の対象がサーバーなら、その名前。ほかの対象と、もう入っていないサーバーは None。
fn target_name(state: &WebState, target: &str) -> Option<String> {
	let guild = target.parse().ok().and_then(GuildId::new_checked)?;
	state
		.cache
		.guild(guild)
		.map(|found| found.name().to_owned())
}

/// 画面に出す文字のどこかに、すべての語があるか。
///
/// - `words` は小文字にしておくこと
fn matches(entry: &AuditEntry, name: Option<&str>, words: &[String]) -> bool {
	if words.is_empty() {
		return true;
	}
	let text = [
		entry.at.as_str(),
		&entry.ip.to_string(),
		&entry.action,
		name.unwrap_or(&entry.target),
		if entry.ok { "成功" } else { "失敗" },
		&entry.detail,
	]
	.join("\n")
	.to_lowercase();
	words.iter().all(|word| text.contains(word))
}

/// 操作の記録を新しい順に返す。
pub(super) async fn audit(
	State(state): State<Arc<WebState>>,
	Query(query): Query<AuditQuery>,
) -> ApiResult {
	if query.q.chars().count() > MAX_QUERY_CHARS {
		return Err(ApiError::new(
			StatusCode::BAD_REQUEST,
			"検索の文字が長すぎます",
		));
	}
	let words: Vec<String> = query
		.q
		.to_lowercase()
		.split_whitespace()
		.map(str::to_owned)
		.collect();
	let offset = query.offset;
	let (total, items) = tokio::task::spawn_blocking(move || {
		let (total, found) = state.audit.search(offset, AUDIT_PAGE, |entry| {
			matches(entry, target_name(&state, &entry.target).as_deref(), &words)
		});
		let items: Vec<_> = found
			.into_iter()
			.map(|entry| {
				let name = target_name(&state, &entry.target);
				json!({
					"at": entry.at,
					"ip": entry.ip,
					"action": entry.action,
					"target": name.unwrap_or(entry.target),
					"ok": entry.ok,
					"detail": entry.detail,
				})
			})
			.collect();
		(total, items)
	})
	.await
	.map_err(|error| ApiError::internal(&error, "操作の記録を読めません"))?;
	Ok(Json(
		json!({ "total": total, "offset": offset, "page": AUDIT_PAGE, "items": items }),
	))
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn records_match_only_when_every_word_is_shown() {
		let entry = AuditEntry {
			at: "2026-12-30 23:04:30".to_owned(),
			ip: std::net::Ipv4Addr::new(192, 168, 0, 2),
			action: "音量".to_owned(),
			target: "123".to_owned(),
			ok: false,
			detail: "Volume 25%".to_owned(),
		};
		let hit = |name, words: &[&str]| {
			let words: Vec<String> = words.iter().map(|word| (*word).to_owned()).collect();
			matches(&entry, name, &words)
		};
		assert!(hit(None, &[]));
		assert!(hit(
			Some("広場"),
			&["12-30", "0.2", "音量", "広場", "失敗", "volume"]
		));
		assert!(hit(None, &["123"]));
		assert!(!hit(Some("広場"), &["音量", "成功"]));
	}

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
}
