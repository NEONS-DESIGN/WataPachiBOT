//! テキストコマンドの解析。

pub mod admin;
pub mod info;
pub mod parser;

pub use parser::{parse, ParseError, ParsedCommand, SettingCommand};

/// `?vol` で受け付ける百分率の下限。ヘルプと使い方の `{vol_min}` にも差し込む
pub const VOLUME_PERCENT_MIN: u16 = 1;
/// `?vol` で受け付ける百分率の上限。ヘルプと使い方の `{vol_max}` にも差し込む
pub const VOLUME_PERCENT_MAX: u16 = 200;
