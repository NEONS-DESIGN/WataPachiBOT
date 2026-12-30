//! 管理画面からの設定の書き換え。
//! - 値だけを差し替え、コメント・並び・改行コード・先頭の BOM を残す
//! - 保存の前に、起動時と同じ読み取りと検査を通す
//! - 開いた後に別の手段で変わっていたら (ハッシュが違ったら) 保存を断る
//! - 表示だけの項目は、変更でも履歴からの復元でも変えない
//! - ファイルを読み書きする。非同期の処理からは専用のスレッドで呼ぶこと
//!
//! 呼び出し方:
//! ```ignore
//! let editor = ConfigEditor::new(guard);
//! let view = editor.view()?;
//! let preview = editor.preview(&view.hash, &changes)?;
//! editor.save(&view.hash, &changes)?;
//! ```

use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::sync::{Mutex, PoisonError};

use serde::Serialize;
use serde_json::Value as Json;
use sha2::{Digest as _, Sha256};
use toml_edit::{Array, DocumentMut, Item as TomlItem, Table, Value};

use super::schema::{self, Item, Kind, COOKIES_BROWSER, ITEMS};
use crate::app::config_guard::{describe_config_error, ConfigGuard};
use crate::config::{Config, ConfigError};

/// 既定値を持つ設定の見本。
const EXAMPLE: &str = include_str!("../../config.example.toml");
/// メモ帳などが先頭に付ける印。
const BOM: char = '\u{feff}';

/// 変更。`節.項目` と新しい値。
pub type Changes = BTreeMap<String, Json>;

/// 書き換えられない理由。
#[derive(Debug, thiserror::Error)]
pub enum EditError {
	/// 画面を開いた後に、設定が別の手段で変わった
	#[error("画面を開いた後に設定が変わっています。読み込み直してください")]
	Stale,
	/// 表示だけの項目
	#[error("この項目は画面から変えられません")]
	ReadOnly(String),
	/// 知らない項目
	#[error("知らない項目です")]
	Unknown(String),
	/// 値が不正。`key` は `節.項目`。どの項目か分からなければ空
	#[error("{reason}")]
	Invalid { key: String, reason: String },
	/// 今の設定ファイルが壊れている
	#[error("今の設定ファイルを解釈できません: {0}")]
	Broken(String),
	/// 履歴に無い
	#[error("指定の履歴がありません")]
	NoHistory,
	/// 読み書きの失敗
	#[error("設定ファイルを読み書きできません")]
	Io(#[from] io::Error),
}

impl EditError {
	/// 原因の項目。無ければ None。
	///
	/// # 例
	/// `if let Some(key) = error.key() { println!("{key}"); }`
	pub fn key(&self) -> Option<&str> {
		match self {
			Self::ReadOnly(key) | Self::Unknown(key) => Some(key),
			Self::Invalid { key, .. } => {
				Some(key).filter(|key| !key.is_empty()).map(String::as_str)
			}
			_ => None,
		}
	}
}

/// 1 項目の今の値。
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ItemView {
	pub key: &'static str,
	/// 今の値。ファイルに無ければ既定値
	pub value: Json,
	pub default: Json,
	/// ファイルに書かれているか
	pub present: bool,
	pub editable: bool,
}

/// 設定の全体。
#[derive(Debug, Clone, Serialize)]
pub struct ConfigView {
	/// 内容のハッシュ。保存のときに返してもらう
	pub hash: String,
	pub items: Vec<ItemView>,
}

/// 1 項目の変更の前と後。
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Change {
	pub key: &'static str,
	pub label: &'static str,
	pub before: Json,
	pub after: Json,
	/// 適用するか。復元で、表示だけの項目が写しと違うときは false (今の値を保つ)
	pub applied: bool,
}

/// 読んだ設定ファイル。
struct Source {
	/// ファイルの内容そのまま
	raw: String,
	bom: bool,
	crlf: bool,
	doc: DocumentMut,
}

impl Source {
	/// 内容を解釈する。
	fn parse(raw: String) -> Result<Self, EditError> {
		let bom = raw.starts_with(BOM);
		let crlf = raw.contains("\r\n");
		let text = raw.trim_start_matches(BOM).replace("\r\n", "\n");
		let doc = text
			.parse::<DocumentMut>()
			.map_err(|error| EditError::Broken(error.message().to_owned()))?;
		Ok(Self {
			raw,
			bom,
			crlf,
			doc,
		})
	}

	/// 内容のハッシュ。
	fn hash(&self) -> String {
		hash(&self.raw)
	}

	/// 書き換えた後の内容を、元の改行コードと印で返す。
	fn render(&self) -> String {
		let mut text = self.doc.to_string();
		if self.crlf {
			text = text.replace("\r\n", "\n").replace('\n', "\r\n");
		}
		if self.bom {
			text.insert(0, BOM);
		}
		text
	}
}

/// 設定の書き換え役。
pub struct ConfigEditor {
	guard: ConfigGuard,
	defaults: DocumentMut,
	/// 起動したときの内容。今と違えば、再起動で反映される変更がある
	started: Option<String>,
	/// 保存を 1 つずつ行う (2 つの画面からの保存が、互いの確認の後に重ならないように)
	saving: Mutex<()>,
}

impl ConfigEditor {
	/// 書き換え役を作る。今の内容を、起動したときの内容として覚える。
	///
	/// # 引数
	/// - `guard`: 設定の保存と履歴
	///
	/// # 例
	/// `let editor = ConfigEditor::new(guard);`
	pub fn new(guard: ConfigGuard) -> Self {
		let started = fs::read_to_string(guard.config_path()).ok();
		Self {
			guard,
			// 見本は試験で読めることを確かめている。万一読めなければ既定値なしで出す
			defaults: EXAMPLE.replace("\r\n", "\n").parse().unwrap_or_default(),
			started,
			saving: Mutex::new(()),
		}
	}

	/// 設定の保存と履歴。
	pub fn guard(&self) -> &ConfigGuard {
		&self.guard
	}

	/// 今の設定ファイルを読む。
	fn source(&self) -> Result<Source, EditError> {
		Source::parse(fs::read_to_string(self.guard.config_path())?)
	}

	/// 起動した後に設定が変わり、再起動を待っているか。読めなければ false。
	///
	/// # 例
	/// `if editor.has_unapplied() { /* 再起動を促す */ }`
	pub fn has_unapplied(&self) -> bool {
		let now = fs::read_to_string(self.guard.config_path()).ok();
		now.is_some() && now != self.started
	}

	/// すべての項目の今の値を返す。
	///
	/// # エラー
	/// 読めない、解釈できない
	///
	/// # 例
	/// `let view = editor.view()?;`
	pub fn view(&self) -> Result<ConfigView, EditError> {
		let source = self.source()?;
		let items = ITEMS
			.iter()
			.map(|item| {
				let own = value_of(&source.doc, item.key);
				let default = value_of(&self.defaults, item.key).unwrap_or(Json::Null);
				ItemView {
					key: item.key,
					present: own.is_some(),
					value: own.unwrap_or_else(|| default.clone()),
					default,
					editable: is_editable(item, &source.doc),
				}
			})
			.collect();
		Ok(ConfigView {
			hash: source.hash(),
			items,
		})
	}

	/// 変更を確かめ、前後の値を返す。ファイルは変えない。
	///
	/// # 引数
	/// - `expected`: 画面が開いたときのハッシュ
	/// - `changes`: 変更
	///
	/// # エラー
	/// 設定が変わっている、変えられない項目、値が不正
	///
	/// # 例
	/// `let changes = editor.preview(&view.hash, &changes)?;`
	pub fn preview(&self, expected: &str, changes: &Changes) -> Result<Vec<Change>, EditError> {
		let source = self.source()?;
		self.apply(source, expected, changes)
			.map(|(_, changes)| changes)
	}

	/// 変更を確かめて保存する。それまでの内容は履歴に残る。
	///
	/// # 引数
	/// - `expected`: 画面が開いたときのハッシュ
	/// - `changes`: 変更
	///
	/// # 戻り値
	/// 適用した変更。値が変わらなければ空で、ファイルも変えない
	///
	/// # エラー
	/// `preview` と同じ。書けない
	///
	/// # 例
	/// `let applied = editor.save(&view.hash, &changes)?;`
	pub fn save(&self, expected: &str, changes: &Changes) -> Result<Vec<Change>, EditError> {
		let _turn = self.saving.lock().unwrap_or_else(PoisonError::into_inner);
		let source = self.source()?;
		let (next, applied) = self.apply(source, expected, changes)?;
		self.write(&next, applied)
	}

	/// 履歴の内容へ戻したときの前後の値を返す。ファイルは変えない。
	///
	/// - 表示だけの項目が写しと違えば、`applied` が false の変更として返す
	///
	/// # 引数
	/// - `name`: 履歴の名前
	///
	/// # エラー
	/// 履歴に無い、値が不正
	///
	/// # 例
	/// `let changes = editor.preview_restore("20261230-101500-000.toml")?;`
	pub fn preview_restore(&self, name: &str) -> Result<Vec<Change>, EditError> {
		let source = self.source()?;
		let expected = source.hash();
		let (changes, kept) = self.changes_to(&source, name)?;
		let (_, mut applied) = self.apply(source, &expected, &changes)?;
		applied.extend(kept);
		Ok(applied)
	}

	/// 履歴の内容へ戻して保存する。表示だけの項目は今の値を保つ。
	///
	/// # 引数
	/// - `expected`: 画面が開いたときのハッシュ
	/// - `name`: 履歴の名前
	///
	/// # エラー
	/// `preview_restore` と同じ。設定が変わっている、書けない
	///
	/// # 例
	/// `editor.restore(&view.hash, "20261230-101500-000.toml")?;`
	pub fn restore(&self, expected: &str, name: &str) -> Result<Vec<Change>, EditError> {
		let _turn = self.saving.lock().unwrap_or_else(PoisonError::into_inner);
		let source = self.source()?;
		let (changes, _) = self.changes_to(&source, name)?;
		let (next, applied) = self.apply(source, expected, &changes)?;
		self.write(&next, applied)
	}

	/// 書き換えた内容を保存する。
	fn write(&self, next: &Source, applied: Vec<Change>) -> Result<Vec<Change>, EditError> {
		if !applied.is_empty() {
			self.guard.save(
				&next.raw,
				&next.render(),
				self.rollback_target(next).as_deref(),
			)?;
			self.guard.dismiss_rollback();
		}
		Ok(applied)
	}

	/// 起動できなかったときの戻し先にする、最後に起動できた内容。
	///
	/// - 前の保存がまだ起動で確かめられていなければ、その戻し先を元にする。無ければ起動したときの内容を元にする
	/// - 表示だけの項目は今の値にする。起動の後に手で狭めた接続の範囲などを、巻き戻しで広げないため
	///
	/// # 引数
	/// - `now`: 保存する前に読んだ設定 (表示だけの項目は、保存で変わらない)
	///
	/// # 戻り値
	/// 戻し先の内容。元にする内容が分からない、組み合わせが検査を通らないなら None
	/// (前の保存の戻し先か、今の内容がそのまま戻し先になる)
	fn rollback_target(&self, now: &Source) -> Option<String> {
		let base = self
			.guard
			.pending_target()
			.or_else(|| self.started.clone())?;
		let mut target = Source::parse(base).ok()?;
		for item in ITEMS {
			if is_editable(item, &now.doc) {
				continue;
			}
			let own = value_of(&now.doc, item.key);
			if own == value_of(&target.doc, item.key) {
				continue;
			}
			match own {
				Some(value) => {
					let value = to_toml(item, &value).ok()?;
					set_value(&mut target.doc, item.key, value).ok()?;
				}
				None => {
					let (section, name) = split(item.key)?;
					target
						.doc
						.get_mut(section)?
						.as_table_like_mut()?
						.remove(name);
				}
			}
		}
		check(&target.doc.to_string()).ok()?;
		Some(target.render())
	}

	/// 変更を当て、起動時と同じ検査を通す。
	fn apply(
		&self,
		mut source: Source,
		expected: &str,
		changes: &Changes,
	) -> Result<(Source, Vec<Change>), EditError> {
		if source.hash() != expected {
			return Err(EditError::Stale);
		}
		let mut applied = Vec::new();
		for (key, after) in changes {
			let item = schema::find(key).ok_or_else(|| EditError::Unknown(key.clone()))?;
			if !is_editable(item, &source.doc) {
				return Err(EditError::ReadOnly(key.clone()));
			}
			let before = value_of(&source.doc, key)
				.or_else(|| value_of(&self.defaults, key))
				.unwrap_or(Json::Null);
			let value = to_toml(item, after)?;
			let after = to_json(&value);
			if before == after {
				continue;
			}
			set_value(&mut source.doc, key, value)?;
			applied.push(Change {
				key: item.key,
				label: item.label,
				before,
				after,
				applied: true,
			});
		}
		check(&source.doc.to_string())?;
		Ok((source, applied))
	}

	/// 履歴の内容にするための変更と、違っていても保つ項目を求める。
	fn changes_to(&self, source: &Source, name: &str) -> Result<(Changes, Vec<Change>), EditError> {
		let text = self
			.guard
			.history()
			.read(name)
			.map_err(|_| EditError::NoHistory)?;
		let past = Source::parse(text)?;
		let mut changes = Changes::new();
		let mut kept = Vec::new();
		for item in ITEMS {
			let default = value_of(&self.defaults, item.key).unwrap_or(Json::Null);
			let now = value_of(&source.doc, item.key).unwrap_or_else(|| default.clone());
			let then = value_of(&past.doc, item.key).unwrap_or(default);
			if now == then {
				continue;
			}
			if is_editable(item, &source.doc) && to_toml(item, &then).is_ok() {
				changes.insert(item.key.to_owned(), then);
			} else {
				kept.push(Change {
					key: item.key,
					label: item.label,
					before: now,
					after: then,
					applied: false,
				});
			}
		}
		Ok((changes, kept))
	}
}

/// 内容のハッシュを 16 進で返す。
fn hash(text: &str) -> String {
	Sha256::digest(text.as_bytes())
		.iter()
		.map(|byte| format!("{byte:02x}"))
		.collect()
}

/// 起動時と同じ読み取りと検査を通す。
fn check(text: &str) -> Result<(), EditError> {
	let checked = toml::from_str::<Config>(text)
		.map_err(|source| ConfigError::Parse {
			path: Default::default(),
			source: Box::new(source),
		})
		.and_then(|config| config.validate());
	checked.map_err(|error| match error {
		ConfigError::Invalid { key, reason } => EditError::Invalid {
			reason: with_labels(&reason),
			key,
		},
		other => EditError::Invalid {
			key: String::new(),
			reason: describe_config_error(&other),
		},
	})
}

/// 検査の文の中の `節.項目` を、画面の名前に替える。
fn with_labels(reason: &str) -> String {
	// 長い名前から替える (`db.batch_size` のような名前が、別の項目の名前の先頭と重ならないように)
	let mut items: Vec<&Item> = ITEMS.iter().collect();
	items.sort_by_key(|item| std::cmp::Reverse(item.key.len()));
	items.into_iter().fold(reason.to_owned(), |text, item| {
		text.replace(item.key, &format!("「{}」", item.label))
	})
}

/// 項目を画面から変えられるか。選択肢の外のブラウザの名前が入っているときは変えられない。
fn is_editable(item: &Item, doc: &DocumentMut) -> bool {
	if item.key != COOKIES_BROWSER {
		return item.editable;
	}
	let Kind::Choice(options) = item.kind else {
		return false;
	};
	match value_of(doc, item.key) {
		Some(Json::String(value)) => options.iter().any(|(option, _)| *option == value),
		Some(_) => false,
		None => true,
	}
}

/// `節.項目` を分ける。
fn split(key: &str) -> Option<(&str, &str)> {
	key.split_once('.')
}

/// 文書から項目の値を読む。無ければ None。
fn value_of(doc: &DocumentMut, key: &str) -> Option<Json> {
	let (section, name) = split(key)?;
	doc.get(section)?
		.as_table_like()?
		.get(name)?
		.as_value()
		.map(to_json)
}

/// TOML の値を JSON にする。日時などの使わない種類は文字列にする。
fn to_json(value: &Value) -> Json {
	match value {
		Value::String(text) => Json::from(text.value().as_str()),
		Value::Integer(number) => Json::from(*number.value()),
		Value::Float(number) => Json::from(*number.value()),
		Value::Boolean(flag) => Json::from(*flag.value()),
		Value::Array(values) => values.iter().map(to_json).collect(),
		other => Json::from(other.to_string().trim()),
	}
}

/// 画面の値を、項目の種類に合う TOML の値にする。
fn to_toml(item: &Item, value: &Json) -> Result<Value, EditError> {
	let invalid = |reason: String| EditError::Invalid {
		key: item.key.to_owned(),
		reason,
	};
	match item.kind {
		Kind::Int { min, max } => value
			.as_u64()
			.filter(|number| (min..=max).contains(number))
			.and_then(|number| i64::try_from(number).ok())
			.map(Value::from)
			.ok_or_else(|| invalid(format!("{min} から {max} の整数"))),
		Kind::Float { min, max } => value
			.as_f64()
			.filter(|number| (min..=max).contains(number))
			.map(Value::from)
			.ok_or_else(|| invalid(format!("{min} から {max} の数"))),
		Kind::Bool => value
			.as_bool()
			.map(Value::from)
			.ok_or_else(|| invalid("はい・いいえのどちらか".to_owned())),
		Kind::Text => value
			.as_str()
			.filter(|text| !text.chars().any(char::is_control))
			.map(Value::from)
			.ok_or_else(|| invalid("改行を含まない文字列".to_owned())),
		Kind::Choice(options) => value
			.as_str()
			.filter(|text| options.iter().any(|(option, _)| option == text))
			.map(Value::from)
			.ok_or_else(|| invalid("選択肢のどれか".to_owned())),
		Kind::List => value
			.as_array()
			.and_then(|values| values.iter().map(Json::as_str).collect::<Option<Array>>())
			.map(Value::from)
			.ok_or_else(|| invalid("文字列の並び".to_owned())),
	}
}

/// 文書の項目の値を差し替える。無ければ節の末尾に足し、節も無ければ作る。
fn set_value(doc: &mut DocumentMut, key: &str, mut value: Value) -> Result<(), EditError> {
	let unknown = || EditError::Unknown(key.to_owned());
	let (section, name) = split(key).ok_or_else(unknown)?;
	let table = doc
		.entry(section)
		.or_insert_with(|| TomlItem::Table(Table::new()))
		.as_table_like_mut()
		.ok_or_else(unknown)?;
	match table.get_mut(name).and_then(TomlItem::as_value_mut) {
		Some(old) => {
			// 値の後ろのコメントは、値の飾りとして付いている
			*value.decor_mut() = old.decor().clone();
			*old = value;
		}
		None => {
			table.insert(name, TomlItem::Value(value));
		}
	}
	Ok(())
}

#[cfg(test)]
mod tests {
	use serde_json::json;

	use super::*;

	/// 見本を `edit` で書き換えた設定を置く。
	fn setup(edit: impl Fn(String) -> String) -> (tempfile::TempDir, ConfigEditor) {
		let dir = tempfile::tempdir().unwrap();
		let path = dir.path().join("config.toml");
		fs::write(&path, edit(EXAMPLE.replace("\r\n", "\n"))).unwrap();
		let guard = ConfigGuard::new(&path, &dir.path().join("data"));
		(dir, ConfigEditor::new(guard))
	}

	fn text(editor: &ConfigEditor) -> String {
		fs::read_to_string(editor.guard().config_path()).unwrap()
	}

	fn changes(pairs: &[(&str, Json)]) -> Changes {
		pairs
			.iter()
			.map(|(key, value)| ((*key).to_owned(), value.clone()))
			.collect()
	}

	/// 今のハッシュで保存する。
	fn save(editor: &ConfigEditor, pairs: &[(&str, Json)]) -> Result<Vec<Change>, EditError> {
		editor.save(&editor.view().unwrap().hash, &changes(pairs))
	}

	#[test]
	fn only_the_value_changes_and_comments_stay() {
		let (_dir, editor) = setup(|text| text);
		let before = text(&editor);
		let applied = save(
			&editor,
			&[
				("bot.prefix", json!("!")),
				("playback.linger_secs", json!(0)),
			],
		)
		.unwrap();
		assert_eq!(applied.len(), 2);
		assert_eq!(
			(&applied[0].before, &applied[0].after),
			(&json!("?"), &json!("!"))
		);
		let expected = before
			.replace("prefix = \"?\"", "prefix = \"!\"")
			.replace("linger_secs = 30 ", "linger_secs = 0 ");
		assert_eq!(text(&editor), expected);
		assert!(editor.has_unapplied());
		assert_eq!(editor.guard().history().list().len(), 1);
	}

	#[test]
	fn crlf_and_bom_survive() {
		let (_dir, editor) = setup(|text| format!("{BOM}{}", text.replace('\n', "\r\n")));
		save(&editor, &[("bot.prefix", json!("!"))]).unwrap();
		let after = text(&editor);
		assert!(after.starts_with(BOM));
		assert_eq!(after.matches('\n').count(), after.matches("\r\n").count());
		assert!(Config::load(editor.guard().config_path()).is_ok());
	}

	#[test]
	fn missing_items_and_sections_are_added() {
		let (_dir, editor) = setup(|text| {
			let text = text
				.lines()
				.filter(|line| !line.starts_with("linger_secs"))
				.collect::<Vec<_>>()
				.join("\n");
			// 省略できる節 [soundcloud] から後ろを、[gateway] を残して落とす
			let start = text.find("[soundcloud]").unwrap();
			let gateway = text.find("[gateway]").unwrap();
			let web = text.find("[web]").unwrap();
			format!("{}{}", &text[..start], &text[gateway..web])
		});
		let view = editor.view().unwrap();
		let linger = view
			.items
			.iter()
			.find(|item| item.key == "playback.linger_secs")
			.unwrap();
		assert_eq!((linger.present, &linger.value), (false, &json!(30)));
		save(
			&editor,
			&[
				("playback.linger_secs", json!(5)),
				("soundcloud.enabled", json!(false)),
			],
		)
		.unwrap();
		let config = Config::load(editor.guard().config_path()).unwrap();
		assert_eq!(config.playback.linger_secs, 5);
		assert!(!config.soundcloud.enabled);
		assert_eq!(config.soundcloud.max_segments, 2000);
	}

	#[test]
	fn stale_and_unchanged_saves_do_not_write() {
		let (_dir, editor) = setup(|text| text);
		let opened = editor.view().unwrap().hash;
		assert!(save(&editor, &[("bot.prefix", json!("?"))])
			.unwrap()
			.is_empty());
		assert!(editor.guard().history().list().is_empty());
		assert!(!editor.has_unapplied());
		save(&editor, &[("bot.prefix", json!("!"))]).unwrap();
		let late = editor.save(&opened, &changes(&[("bot.prefix", json!("$"))]));
		assert!(matches!(late, Err(EditError::Stale)));
		assert!(text(&editor).contains("prefix = \"!\""));
	}

	#[test]
	fn invalid_values_name_the_key() {
		let (_dir, editor) = setup(|text| text);
		let before = text(&editor);
		for (key, value) in [
			("defaults.volume", json!(1.5)),
			("worker.worker_count", json!(0)),
			("worker.worker_count", json!("2")),
			("worker.worker_count", json!(-1)),
			("update.time", json!("25:00")),
			("bot.prefix", json!("")),
			("bot.prefix", json!("a\nb")),
			("bot.log_level", json!("loud")),
			("defaults.queue_limit", json!(20000)),
			("limits.actor_idle_timeout_secs", json!(10)),
		] {
			let error = save(&editor, &[(key, value.clone())]).unwrap_err();
			assert!(matches!(error, EditError::Invalid { .. }), "{key} {value}");
			assert_eq!(error.key(), Some(key), "{key} {value}");
		}
		assert_eq!(text(&editor), before);
	}

	#[test]
	fn reasons_use_the_labels_on_the_screen() {
		let (_dir, editor) = setup(|text| text);
		let error = save(&editor, &[("worker.worker_count", json!(1))]).unwrap_err();
		assert!(
			error.to_string().starts_with("「ワーカーの数」 未満"),
			"{error}"
		);
	}

	#[test]
	fn read_only_and_unknown_items_are_refused() {
		let (_dir, editor) = setup(|text| text);
		for key in [
			"paths.uv",
			"web.allow",
			"update.packages",
			"worker.user_agent",
		] {
			let error = save(&editor, &[(key, json!("x"))]).unwrap_err();
			assert!(matches!(error, EditError::ReadOnly(_)), "{key}");
		}
		for key in ["bot.token", "bot", "x.y"] {
			let error = save(&editor, &[(key, json!("x"))]).unwrap_err();
			assert!(matches!(error, EditError::Unknown(_)), "{key}");
		}
	}

	#[test]
	fn unlisted_cookies_browser_is_read_only() {
		let (_dir, editor) = setup(|text| {
			text.replace(
				"cookies_browser = \"firefox\"",
				"cookies_browser = \"chrome:Profile 1\"",
			)
		});
		let error = save(&editor, &[(COOKIES_BROWSER, json!("firefox"))]).unwrap_err();
		assert!(matches!(error, EditError::ReadOnly(_)));
		let (_dir, editor) = setup(|text| text);
		assert!(save(&editor, &[(COOKIES_BROWSER, json!(""))]).is_ok());
	}

	/// 起動の後に手で狭めた接続の範囲を、起動の失敗の巻き戻しで広げないこと。
	#[test]
	fn rollback_does_not_undo_hand_edited_read_only_items() {
		let (_dir, editor) =
			setup(|text| text.replace("allow = [] ", "allow = [\"192.168.0.0/16\"] "));
		let edited = text(&editor)
			.replace("192.168.0.0/16", "192.168.0.2/32")
			.replace("prefix = \"?\"", "prefix = \"#\"");
		fs::write(editor.guard().config_path(), edited).unwrap();
		save(&editor, &[("playback.linger_secs", json!(5))]).unwrap();
		// 保存した設定で起動できなかった
		let rolled = editor
			.guard()
			.before_load(|_| Err("だめ".to_owned()))
			.unwrap();
		assert!(rolled.is_some());
		let config = Config::load(editor.guard().config_path()).unwrap();
		assert_eq!(config.web.allow, ["192.168.0.2/32"]);
		// ほかの項目は、起動したときの値に戻る
		assert_eq!(
			(config.bot.prefix.as_str(), config.playback.linger_secs),
			("?", 30)
		);
	}

	/// 再起動せずに 2 回保存しても、間に手で狭めた接続の範囲を巻き戻しで広げないこと。
	#[test]
	fn second_save_carries_hand_edited_read_only_items_into_the_rollback() {
		let (_dir, editor) =
			setup(|text| text.replace("allow = [] ", "allow = [\"192.168.0.0/16\"] "));
		save(&editor, &[("bot.prefix", json!("!"))]).unwrap();
		let edited = text(&editor).replace("192.168.0.0/16", "192.168.0.2/32");
		fs::write(editor.guard().config_path(), edited).unwrap();
		save(&editor, &[("playback.linger_secs", json!(5))]).unwrap();
		let rolled = editor
			.guard()
			.before_load(|_| Err("だめ".to_owned()))
			.unwrap();
		assert!(rolled.is_some());
		let config = Config::load(editor.guard().config_path()).unwrap();
		assert_eq!(config.web.allow, ["192.168.0.2/32"]);
		assert_eq!(
			(config.bot.prefix.as_str(), config.playback.linger_secs),
			("?", 30)
		);
	}

	#[test]
	fn restore_keeps_read_only_items() {
		let (_dir, editor) = setup(|text| text);
		save(&editor, &[("bot.prefix", json!("!"))]).unwrap();
		let past = editor.guard().history().list()[0].name.clone();
		// 履歴の後に、手で管理画面の節とファイルの場所を直した
		let edited = text(&editor)
			.replace("listen = \"\"", "listen = \"192.168.0.10:8443\"")
			.replace("uv = \"uv\"", "uv = \"C:/tools/uv.exe\"");
		fs::write(editor.guard().config_path(), &edited).unwrap();

		let preview = editor.preview_restore(&past).unwrap();
		let kept: Vec<&str> = preview
			.iter()
			.filter(|change| !change.applied)
			.map(|change| change.key)
			.collect();
		assert_eq!(kept, ["paths.uv", "web.listen"]);
		let hash = editor.view().unwrap().hash;
		let applied = editor.restore(&hash, &past).unwrap();
		assert_eq!(applied.len(), 1);
		assert_eq!(
			text(&editor),
			edited.replace("prefix = \"!\"", "prefix = \"?\"")
		);
		assert!(matches!(
			editor.preview_restore("..\\.env"),
			Err(EditError::NoHistory)
		));
	}
}
