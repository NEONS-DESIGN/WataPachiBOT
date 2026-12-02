//! 利用者が渡した URL を取りに行くための通信の部品。
//! - `error_text`: reqwest のエラーを原因までたどった文言にする
//! - `guard`: LAN や loopback などの公開されていないアドレスへ要求を送らない HTTP の Client

pub mod error_text;
pub mod guard;
