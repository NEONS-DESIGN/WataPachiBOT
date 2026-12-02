//! Discord (Gateway) まわり。
//! - `attachments`: 添付のメッセージの取り直しと、その権限の判定
//! - `bot_permissions`: この Bot の、チャンネルでの権限の取り出し (役職は REST で取り直す)
//! - `shard`: Shard の受信ループ (キャッシュ、Songbird、Dispatcher への受け渡し)
//! - `dispatcher`: イベントの振り分けと、アクターを通さないコマンドの実行
//! - `route`: メッセージの振り分けと権限・時間の判定 (純粋な関数)
//! - `ready`: 起動の準備の門 (`Ready` の後、全ギルドが揃うまで待つ)
//! - `notifier`: Discord への通知の送信 (`Notifier` の実装)
//! - `cache_view`: キャッシュからの取り出し (ギルド全体の権限の計算の入力、聴者の数)
//! - `page_timers`: ページ送りのボタンを灰色にする期限の記録
//! - `permissions`: 権限の計算 (キャッシュからの取り出しは呼び出し側が行う)
//! - `voice_access`: 参加の前のボイスチャンネルの確認 (権限と満員)

pub mod attachments;
pub mod bot_permissions;
pub mod cache_view;
pub mod cooldown;
pub mod dispatcher;
pub mod notifier;
pub mod page_timers;
pub mod permissions;
pub mod ready;
pub mod requester;
pub mod route;
pub mod shard;
pub mod voice_access;
