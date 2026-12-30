<h1 align="center">WataPachiBOT</h1>
<p align="center"><img width="140" src="assets/icon/watapachi-icon-512.png" alt="WataPachiBOT"></p>
<p align="center">YouTube の音楽を再生する、Discord 用の音楽 Bot です。<br><a href="https://github.com/NEONS-DESIGN/SatouSioBOT">SatouSioBOT</a> の後継として Rust で作り直し、再生の速さと安定性を重視しています。</p>

<p align="center">
  <a href="https://www.rust-lang.org/"><img src="https://img.shields.io/badge/Rust-v1.100.1-CE422B" alt="Rust"></a>
  <a href="https://github.com/twilight-rs/twilight"><img src="https://img.shields.io/badge/Twilight-v0.18-6f42c1" alt="Twilight"></a>
  <a href="https://github.com/NEONS-DESIGN/songbird/tree/watapachi"><img src="https://img.shields.io/badge/Songbird-v0.6%20(fork)-3498db" alt="Songbird (fork)"></a>
  <a href="https://github.com/NEONS-DESIGN/davey/tree/watapachi"><img src="https://img.shields.io/badge/davey-v0.2%20(fork)-e67e22" alt="davey (fork)"></a>
  <a href="https://github.com/yt-dlp/yt-dlp"><img src="https://img.shields.io/badge/yt--dlp-latest-FF0000" alt="yt-dlp"></a>
  <a href="https://www.python.org/"><img src="https://img.shields.io/badge/Python-v3.14-ffde57" alt="Python"></a>
  <a href="https://deno.com/"><img src="https://img.shields.io/badge/Deno-v2.9-70ffaf" alt="Deno"></a>
</p>

> [!NOTE]
> 身内での使用をメインに考えた Bot のため、サポートなどはいたしません。

---

## 🎵 概要
[SatouSioBOT](https://github.com/NEONS-DESIGN/SatouSioBOT) (Python 製) を Rust で作り直した、Discord 用の音楽 Bot です。
Bot 本体は [Twilight](https://github.com/twilight-rs/twilight) (Discord との通信) と [Songbird](https://github.com/serenity-rs/songbird) (音声の送信) で動き、曲の解析は [yt-dlp](https://github.com/yt-dlp/yt-dlp) を載せた Python 製のワーカーが行います。ワーカーは Bot 本体が子プロセスとして起動・管理します。
Songbird と、音声の暗号化 (DAVE) に使う [davey](https://github.com/Snazzah/davey) は、この Bot 用に改修したフォークを使います。(詳しくは [フォークした依存](#-フォークした依存) を参照)

* 対応する音源は **YouTube**・**SoundCloud**・**ニコニコ動画**・**Bandcamp** と、音声ファイル (添付と URL) です。
* 操作は **テキストコマンド** (接頭辞は既定で `?`) で行います。スラッシュコマンドはありません。
* 動作環境は **Windows 11** です。

## ✨ 主な機能

* **YouTube の URL・曲名検索に対応**: 動画・プレイリストの URL と、曲名での検索から再生できます。(ライブ配信には対応していません)
* **SoundCloud に対応**: 曲とプレイリスト (アルバムを含む `/sets/`) の URL、限定公開の共有リンク、アプリの共有の短縮リンク (`on.soundcloud.com`) から再生できます。YouTube の曲と同じく、先読みと、再起動や `?rejoin` の後の続きからの再生に対応し、2 時間ほどのミックスでも後ろの方の位置から数秒で鳴り出します。(SoundCloud の取得に Cookie は使いません)
* **ニコニコ動画に対応**: 動画 (`sm`・`so`・`nm`) とマイリストの URL、スマホのサイトとショート動画の URL、短縮リンク (`nico.ms`) から再生できます。先読みと、再起動や `?rejoin` の後の続きからの再生に対応します。(`so` の動画には、続きからの再生ができず先頭から鳴るものがあります) 有料の動画・チャンネル会員限定の動画・プレミアム会員限定の動画は再生せず、知らせて飛ばします。センシティブな動画は、Firefox のニコニコ動画のアカウントで表示を許しているときだけ再生の対象になります。(曲名の検索は今までどおり YouTube を探します)
* **速い再生開始**: 音声を小分けにして取得し、曲の始めとシークの直後は小さな単位で取得して、最初の音を早く出します。キューの先の曲 (既定 2 曲) は前もって準備しておきます。
* **解析を別プロセスで並列に実行**: yt-dlp のワーカーを複数 (既定 2 台) 常駐させ、解析中も Bot の応答が止まりません。YouTube の再生用の署名の解読には、ワーカーに常駐させた Deno を使います。
* **再生方式の自動切り替え**: 再生に問題が起きたときは、別の方式で最初から再生し直します。
* **検索・プレイリストの結果を保存 (SQLite)**: プレイリストの曲順 (既定 4 時間)、曲名の検索結果 (既定 30 日)、曲の情報 (既定 183 日)、再生履歴 (既定 90 日) をデータベースに保存します。
* **再起動の後に続きから再生**: 再生中の曲と位置を定期的に保存し、Bot を起動し直すと続きから再生します。一時停止中だった場合は、一時停止のまま復元します。
* **音声の接続の監視**: 接続の不調を検知すると自動で入り直します。不調が続く場合は一時停止し、`?rejoin` で再接続できることを知らせます。
* **yt-dlp の毎日の自動更新**: 毎日決まった時刻 (既定 4:00) に、[uv](https://github.com/astral-sh/uv) で新しい環境を作って yt-dlp を入れ、検査に通ってからワーカーを切り替えます。失敗した場合は元の環境のまま動き続けます。
* **サーバーごとの設定**: 再生音量、キューの最大曲数、プレイリストから追加する曲数、自動退出までの秒数、表示言語 (日本語・English)、Bot 管理者をサーバー単位で保存します。
* **見やすい UI**: Embed による再生カード、ページ送りボタン付きのキュー一覧・再生履歴。Bot をメンションすると `?help` の案内を表示します。Bot のステータスには `?help` を表示します。
* **Web の管理画面** (任意): 同じ LAN の PC のブラウザから、サーバーごとの再生状況の確認、再生の操作、退出と再参加、設定の変更、再起動、ログの閲覧ができます。HTTPS とパスワードで守り、LAN の外からの接続は受け付けません。(詳しくは [Web の管理画面](#-web-の管理画面-任意) を参照)
* **日付ごとのログ保存**: ログを日付ごとに `logs` フォルダへ保存します。(既定 30 日分を保持)

---

## 💬 コマンド一覧
接頭辞 (既定 `?`) に続けて、通常のメッセージとして送信します。コマンド名の大文字と小文字は区別しません。`/` で並べたコマンドは、どちらの名前でも同じ働きをします。

### 再生・基本操作
| コマンド | 説明 |
|---|---|
| `?help` | コマンドの一覧と使い方を表示します。 |
| `?p` / `?play [URL・曲名]` | 曲を再生します。再生中の場合はキューに追加します。YouTube の動画・プレイリストの URL と、曲名の検索に対応しています。音声ファイルを添付して引数なしで送ると、添付の曲を順に再生します。音声ファイルの URL と、Bandcamp の曲・アルバムの URL、SoundCloud の曲・プレイリストの URL (限定公開の共有リンクと短縮リンクを含む)、ニコニコ動画の動画・マイリストの URL (短縮リンクを含む) も再生できます。 |
| `?pause` / `?ps` | 再生中の曲を一時停止します。 |
| `?resume` / `?rs` | 一時停止中の曲を再開します。 |
| `?replay` / `?rp` | 現在再生中の曲を最初から再生し直します。 |
| `?skip` / `?s` | 再生中の曲をスキップします。 |

### キュー・音量・履歴
| コマンド | 説明 |
|---|---|
| `?qlist` / `?ql` | キューに入っている曲を一覧表示します。(ページ送り付き) |
| `?history` | 再生履歴を表示します。(ページ送り付き) |
| `?pnow` / `?pn [番号]` | キューの指定した番号 (`?qlist` の番号) の曲を今すぐ再生します。再生中だった曲は次の曲に回り、最初から再生し直します。 |
| `?clear [開始] [終了]` | キューの曲を削除します。引数なしで全件、`?clear 5` で先頭から 5 件、`?clear 3 8` で 3〜8 番目を削除します。 |
| `?loop` | キューのループ再生を切り替えます。 |
| `?sh` / `?shuffle` | キューの中身をシャッフルします。 |
| `?vol` / `?volume [1-200]` | 再生音量 (%) を変更します。再生中の曲にもすぐ反映され、設定はサーバーごとに保存されます。 |

### Bot 管理・設定
| コマンド | 説明 | 必要な権限 |
|---|---|---|
| `?move` | Bot を自分のいるボイスチャンネルへ移動させます。 | - |
| `?rejoin` / `?rj` | Bot をボイスチャンネルから退出させて入り直させ、続きから再生します。 | - |
| `?leave` | Bot をボイスチャンネルから退出させ、キューを削除します。 | - |
| `?setting admin add/remove [メンバー]` | Bot 管理者の付与・剥奪を行います。 | サーバー管理者 または Bot 管理者 |
| `?setting limit queue [値]` | キューの最大曲数を設定します。(1〜10000) | サーバー管理者 または Bot 管理者 |
| `?setting limit playlist [値]` | プレイリストの URL から追加する最大曲数を設定します。(1〜5000) | サーバー管理者 または Bot 管理者 |
| `?setting autoleave [0-600]` | 聴者がいなくなってから自動で退出するまでの秒数を設定します。(0 で自動退出しない) | サーバー管理者 または Bot 管理者 |
| `?setting lang [ja/en]` | Bot の表示言語を切り替えます。(ja: 日本語、en: English) | サーバー管理者 または Bot 管理者 |

> [!TIP]
> * 「サーバー管理者」は、サーバーの所有者か「管理者」権限を持つメンバーです。タイムアウト中のメンバーは、サーバー管理者でなければ `?setting` を使えません。
> * `?setting limit` と `?setting autoleave` の上限は `config.toml` の `[limits]` で変更できます。
> * `?setting admin` のメンバーは、メンションかユーザー ID で指定します。

---

## 🛠 準備

### 1. 外部ソフトウェアのインストール
以下をインストールし、uv と Deno は環境変数 `PATH` を通してください。

| ソフトウェア | 用途 |
|---|---|
| [**Rust**](https://www.rust-lang.org/tools/install) (rustup) | Bot 本体のビルド。版は `rust-toolchain.toml` で 1.100.1 に固定しています。 |
| [**Visual Studio Build Tools**](https://visualstudio.microsoft.com/visual-cpp-build-tools/) | C/C++ のビルドツール (MSVC) と CMake。依存ライブラリのビルドに使います。 |
| [**uv**](https://github.com/astral-sh/uv) | ワーカーの環境 (Python の venv) の作成と、yt-dlp のインストール・更新 |
| [**Python 3.14**](https://www.python.org/downloads/) | ワーカーの実行。(`uv python install 3.14` で入れることもできます) |
| [**Deno**](https://deno.com/) | YouTube の再生用の署名の解読 (yt-dlp が使用) |
| [**Firefox**](https://www.mozilla.org/firefox/) | Cookie の参照元。**YouTube にログインした状態**にしておいてください。 |

> [!IMPORTANT]
> * ビルドは MSVC で行ってください。C のコードが gcc でビルドされるとリンクに失敗します。(`___chkstk_ms` が未解決になる) 環境変数 `CC` を設定している場合は、ビルドする端末で解除してください。
> * `cmake` が `PATH` に無い場合は、Visual Studio Build Tools に同梱されている `Common7\IDE\CommonExtensions\Microsoft\CMake\CMake\bin` を `PATH` に追加してください。
> * `.cargo/config.toml` で CPU の命令 (`x86-64-v3` と AES-NI・PCLMULQDQ) を有効にしてビルドします。これらに対応しない CPU (Intel の Haswell・AMD の Zen より前など) では、起動の直後に不正な命令で落ちます。そのような CPU で動かす場合は、環境変数 `RUSTFLAGS` を設定してビルドしてください。(設定すると `.cargo/config.toml` の指定は使われません)

### 2. Discord Bot の作成
1. [Discord Developer Portal](https://discord.com/developers/applications) でアプリケーションを作成し、「Bot」ページでトークンを発行します。
2. 同じページの **Privileged Gateway Intents** で **MESSAGE CONTENT INTENT** を有効にします。(テキストコマンドの読み取りに必要です)
3. 「OAuth2」ページでスコープに `bot` を選び、以下の権限を付けた招待 URL でサーバーに招待します。

| 権限 | 用途 |
|---|---|
| チャンネルを見る | コマンドの受け取り |
| メッセージを送信 | 応答の送信 |
| 埋め込みリンク | Embed (再生カード・キュー一覧など) の表示 |
| 接続 | ボイスチャンネルへの接続 |
| 発言 | 音声の再生 |
| メッセージ履歴を読む (任意) | 添付の曲を、24 時間ほど過ぎても流し続けるため |
| メンバーを移動 (任意) | 人数の上限まで埋まったボイスチャンネルにも入るため |

> [!TIP]
> 招待 URL の `permissions` の値は、必須の権限だけなら `3165184`、「メッセージ履歴を読む」を足すと `3230720`、任意の権限をすべて足すと `20007936` です。
> ```
> https://discord.com/oauth2/authorize?client_id=<アプリケーション ID>&scope=bot&permissions=3230720
> ```
> 任意の権限が無くても動きます。無いときは、24 時間ほど過ぎた添付の曲を飛ばして知らせ、満員のボイスチャンネルには入りません。

### 3. 取得とビルド
```powershell
git clone https://github.com/NEONS-DESIGN/WataPachiBOT.git
cd WataPachiBOT
cargo build --release
New-Item -ItemType Directory -Force bin
Copy-Item target\release\watapachi-bot.exe bin\
```
起動スクリプト (`tools\start.ps1`) などは `bin\watapachi-bot.exe` を実行します。ビルドの出力で上書きされないよう、`target` の外に置いています。

### 4. 設定ファイルの作成
`.env.example` を `.env` に、`config.example.toml` を `config.toml` にコピーし、`.env` にトークンを書きます。

```powershell
Copy-Item .env.example .env
Copy-Item config.example.toml config.toml
```

### 5. ワーカーの環境の作成
Bot を止めている状態で、以下を実行します。uv で `worker\envs` に Python の環境を作り、yt-dlp を入れて検査します。

```powershell
bin\watapachi-bot.exe update-worker
```

> [!NOTE]
> 2 回目以降は、Bot が毎日決まった時刻 (`[update]` の `time`) に自動で更新します。

---

## ⚙️ 設定ファイル

### `.env`
| キー | 内容 |
|---|---|
| `DISCORD_TOKEN` | Discord Bot のトークン |

### `config.toml`
`config.example.toml` に全項目と既定値、説明があります。主な節は以下のとおりです。

| 節 | 主な内容 |
|---|---|
| `[bot]` | コマンドの接頭辞 (`prefix`)、ログの水準と保持日数、ステータスに出す名前と種類 (`activity_type`)、Bot の CPU の優先度 (`priority_class`、省略すると `high`) |
| `[paths]` | データベース・ログ・yt-dlp のキャッシュ・ワーカーの環境の場所、uv の実行ファイル |
| `[defaults]` | サーバーごとの設定の既定値 (音量 25%、キュー 5000 曲、プレイリスト 200 曲、自動退出 10 秒、言語 `ja`) |
| `[limits]` | `?setting` で設定できる上限 (キュー 10000 曲、プレイリスト 5000 曲、自動退出 600 秒) など |
| `[worker]` | ワーカーの台数、解析の上限時間、Cookie を読むブラウザ (`cookies_browser`、空欄で Cookie を使わない)、ワーカーの CPU の優先度 (`priority_class`、省略すると `above_normal`) など |
| `[update]` | yt-dlp の自動更新の時刻 (`time`、空欄で更新しない)、入れるパッケージ、Python の版、検査に使う動画 |
| `[playback]` | 音声の取得の大きさ・上限時間、先読みする曲数、「準備中」の表示を切り替えるまでの秒数、取得の不調で曲を飛ばすのが続いたときに再生を止める回数 (`skip_streak_limit`) と、その回数を数え直すまでに曲が流れる秒数 (`skip_streak_reset_secs`、省略すると 30 秒)、キューを流し終えた後に退出せずボイスチャンネルに残る秒数 (`linger_secs`、省略すると 30 秒。0 ですぐ退出。残っている間の `?p` は接続を省いてすぐ再生します) など |
| `[health]` | 音声の接続の監視と、自動で入り直す回数の上限 |
| `[voice]` | ボイスチャンネルへの接続の上限時間 |
| `[cache]` | プレイリスト・検索結果・曲の情報・再生履歴の保存期間 |
| `[db]` | データベースの書き込みと読み取りの設定 |
| `[shutdown]` | 終了処理の上限時間 |
| `[restore]` | 再起動の後に複数のサーバーの再生を復元するときの間隔 |
| `[ui]` | サムネイルや動画のリンクの URL、添付のメッセージへのリンク (`message_url`)、ページ送りのボタンを受け付ける期間、画像の付いたカードを送ってから Discord が画像を取れたか確かめるまでの秒数 (`image_recheck_secs`、省略すると 5 秒。取れていなければ 1 回だけ取り直させます。0 で確かめません) |
| `[direct]` | 音声ファイルの URL と添付の再生の設定 (省略できます) |
| `[soundcloud]` | SoundCloud の再生の設定 (省略できます。項目は下の表) |
| `[niconico]` | ニコニコ動画の再生の設定 (省略できます。項目は下の表) |
| `[gateway]` | Discord への接続の直後の待ち時間など |
| `[web]` | Web の管理画面 (省略できます。省略時は無効。項目は下の表) |

#### `[soundcloud]`
節ごと省略でき、省略した項目は既定値で動きます。

| 項目 | 既定値 | 内容 |
|---|---|---|
| `enabled` | `true` | `false` にすると SoundCloud の URL を断り、キューに残った SoundCloud の曲も飛ばします。 |
| `segment_hosts` | `["playback.media-streaming.soundcloud.cloud"]` | 音声の一覧と断片の取得を許すホスト。https で、ホストが完全に一致するものだけに要求を送ります。(小文字で 1 件以上) |
| `header_bytes` | `4096` | 各断片の最初の取得の大きさ (バイト)。`mdat` の見出しに届かなければ足りない分を取り直す。(1024〜65536) |
| `index_concurrency` | `16` | 再生の前に断片の見出しを読む通信の同時の数。(1〜64) |
| `index_timeout_secs` | `15` | 断片の見出しを読み終えるまでの上限時間 (秒)。 |
| `max_segments` | `2000` | 1 曲で扱う断片の数の上限。(1〜10000。約 10 秒の断片で 2000 は約 5.5 時間) 超える曲は「長すぎる」として飛ばします。 |
| `short_link_timeout_secs` | `5` | 短縮リンク (`on.soundcloud.com`) の転送の先を調べる通信の上限時間 (秒)。 |

#### `[niconico]`
節ごと省略でき、省略した項目は既定値で動きます。

| 項目 | 既定値 | 内容 |
|---|---|---|
| `enabled` | `true` | `false` にするとニコニコ動画の URL を断り、キューに残ったニコニコ動画の曲も飛ばします。 |
| `segment_hosts` | `["delivery.domand.nicovideo.jp", "asset.domand.nicovideo.jp"]` | 音声の一覧・鍵・断片の取得を許すホスト。https で、ホストが完全に一致するものだけに要求を送ります。(小文字で 1 件以上) |
| `header_bytes` | `4096` | 各断片の最初の取得の大きさ (バイト)。使うときに 16 の倍数へ切り上げます。(1024〜65536) |
| `index_concurrency` | `16` | 再生の前に断片の見出しを読む通信の同時の数。(1〜64) |
| `index_timeout_secs` | `15` | 一覧と鍵の取得を含め、断片の見出しを読み終えるまでの上限時間 (秒)。 |
| `max_segments` | `2000` | 1 曲で扱う断片の数の上限。(1〜10000。約 6 秒の断片で 2000 は約 3.3 時間) 超える動画は「長すぎる」として飛ばします。 |

#### `[web]`
節ごと省略でき、省略すると管理画面を開きません。

| 項目 | 既定値 | 内容 |
|---|---|---|
| `enabled` | `false` | `true` にすると `https://<listen>/` で管理画面を開きます。 |
| `listen` | `""` | Bot を動かす PC の LAN の IPv4 アドレスとポート。(例: `"192.168.0.10:8443"`) プライベートアドレスとループバックだけを使えます。 |
| `allow` | `[]` | 接続を許す範囲。(例: `["192.168.0.0/24"]`、1 台だけなら `["192.168.0.2"]`) プライベートアドレスとループバックだけを使えます。 |
| `hostname` | `""` | IP アドレスのほかに使うホスト名。空欄で使いません。 |

> [!NOTE]
> * 知らないキーがあると起動時にエラーになります。(綴りの誤りを見逃さないため)
> * 時間の設定 (`*_secs`) は 604800 (7 日) 以下にしてください。`shutdown.timeout_secs` は 600 以下です。
> * ログの水準は、環境変数 `RUST_LOG` があればそちらが優先されます。

---

## 🚀 実行方法
相対パスはカレントディレクトリが基準になるため、**リポジトリの直下で** 実行してください。

### コマンドから起動する
```powershell
bin\watapachi-bot.exe run
```
`Ctrl + C` を押すか、ウィンドウを閉じると、再生位置の保存などの終了処理を行ってから終了します。同じ PC で二重には起動しません。

### 実行ファイルのサブコマンド
| サブコマンド | 内容 |
|---|---|
| `run` | コンソールで実行します。(省略時も同じ) |
| `update-worker` | Bot を止めている間に、yt-dlp のワーカーの環境を作ります。 |
| `web-setup` | 管理画面のパスワードと証明書を作ります。(`--password-only` を付けると、パスワードだけを替えます) |
| `stop` | 動いている Bot に終了処理をさせ、止まるまで待ちます。(別のセッションからも送れます) |
| `service install` | Windows サービスとして登録します。(管理者権限が必要) |
| `service uninstall` | Windows サービスを解除します。(管理者権限が必要) |

### 起動スクリプト (異常終了時に自動で起動し直す)
```powershell
pwsh -NoProfile -ExecutionPolicy Bypass -File tools\start.ps1
```
* Bot が異常終了した場合は、待ってから起動し直します。待ち時間は続けて失敗するたびに 10 秒 → 60 秒 → 300 秒と延びます。
* 管理画面から再起動した場合は、待たずに起動し直します。
* `Ctrl + C` などで正常に終了した場合は、起動し直しません。
* 同じ Bot が既に起動している場合は、何もせずに終わります。

### 🔁 サインイン時に自動で起動する (任意)
管理者の端末で以下を実行すると、今のユーザーがサインインしたときに `tools\start.ps1` を実行するタスクをタスクスケジューラに登録します。

```powershell
# 登録 (既にあれば置き換える)
pwsh -NoProfile -ExecutionPolicy Bypass -File tools\autostart.ps1
# 解除 (起動中の Bot は止めない)
pwsh -NoProfile -ExecutionPolicy Bypass -File tools\autostart.ps1 -Unregister
```
* ウィンドウはサインインしたユーザーのデスクトップに表示されます。Firefox の Cookie を読めるよう、ユーザーのセッションで起動します。
* PowerShell 7 (`pwsh`) が無い場合は、Windows PowerShell 5.1 で登録します。PowerShell を入れ替えた後は、もう一度実行して登録し直してください。

### Windows サービスとして動かす (任意)
管理者の端末で、リポジトリの直下から以下を実行します。カレントディレクトリが作業ディレクトリとして登録されます。

```powershell
bin\watapachi-bot.exe service install
sc start WataPachiBOT
```
* 登録時に、今のユーザーの Windows のパスワードを尋ねます。(保存はしません)
* 登録の前に `config.toml` を検証し、誤りがあれば登録しません。
* 次回の Windows の起動からは自動で起動します。

### OS の再起動の前に終了処理をさせる (任意)
`tools\stop-before-reboot.ps1` は、タスクスケジューラで定期的に OS を再起動する場合に使うスクリプトです。`shutdown /r /t 60 /f` の後に実行すると、待ってから `bin\watapachi-bot.exe stop` を送り、Bot に終了処理をさせます。再起動が取り消された場合は、タスク `WataPachiBOT` で Bot を起動し直します。結果は `logs\stop-before-reboot.log` に記録します。

### 🌐 Bot の通信を優先する (任意)
`tools\net_priority.bat` をダブルクリックすると、メニューから切り替えられます。(管理者権限の確認が表示されます)

| 引数 | 内容 |
|---|---|
| `on` | Bot 本体とワーカーの通信に優先の印 (DSCP) を付け、Windows Update などの配信の最適化が使う帯域を制限する |
| `off` | 有効にする前の状態に戻す |
| `status` | 現在の設定を表示する |
| `check` | Bot の通信に実際に印が付いているかを、パケットで確かめる |

* 優先の印はルーターが対応している場合にだけ効きます。配信の最適化の帯域制限は PC の中で完結するため、ルーターに関係なく効きます。
* 実行にはワーカーの環境の Python を使います。(無ければ `py` ランチャー) 先に `update-worker` で環境を作っておくと確実です。
* SatouSioBOT の同名のツールの設定が残っている場合は、`on` と `off` の最初に引き継ぎます。

---

## 🖥 Web の管理画面 (任意)
同じ LAN の PC のブラウザから、Bot の様子を見て操作できます。既定では無効です。

* **サーバー**: 入っているサーバーの一覧 (カード) と再生状況。「詳細」を開くと、一時停止、スキップ、音量、ループ、再参加、移動、退出 (キューを残すか選べます)、参加 (残したキューの続きを流します)、キューの削除とシャッフル、履歴、サーバーごとの設定を使えます。
* **設定**: `config.toml` の項目の変更。保存の前に検査し、変わる内容を確かめてから保存します。反映には再起動が必要です。(画面から再起動できます)
* **ログ**・**状態**: ログの閲覧 (自動で更新)、ワーカーと yt-dlp の状態、操作の記録 (検索できます)

保存した設定で Bot が起動できなかったときは、最後に起動できた設定へ自動で戻します。保存する前の内容は `data\config-history` に残り、画面から戻せます。

### 準備
1. Bot を動かす PC の `config.toml` に `[web]` の節を足し、`listen` と `allow` を書きます。
2. Bot を動かす PC で、パスワードと証明書を作ります。表示された指紋を控えます。
   ```powershell
   bin\watapachi-bot.exe web-setup
   ```
3. 管理者の端末で、同じサブネットからの接続だけを許す規則を Windows ファイアウォールに足します。
   ```powershell
   pwsh -NoProfile -ExecutionPolicy Bypass -File tools\web-firewall.ps1
   ```
4. `[web]` の `enabled` を `true` にし、`tools\start.ps1` から起動し直します。
5. `data\web\ca.crt` を画面を開く PC に写し、信頼させます。表示された指紋が手順 2 と同じことを確かめて、確認のウィンドウで「はい」を押します。
   ```powershell
   pwsh -NoProfile -ExecutionPolicy Bypass -File tools\web-trust.ps1 -Certificate <ca.crt のパス>
   ```
6. ブラウザで `https://<listen>/` を開きます。

> [!IMPORTANT]
> * ルーターでこのポートを転送しないでください。LAN の中だけで使うための画面です。
> * 証明書は、`listen` の IP アドレスと `hostname` にだけ使えます。認証局の秘密鍵は作った直後に捨てるため、どこにも残りません。
> * IP アドレスを変えたときと、証明書の期限 (5 年) が近いときは、手順 2 と 5 をやり直してください。Bot を動かす PC の IP アドレスは、ルーターで固定しておくことをお勧めします。
> * ファイルの場所、入れるパッケージ、通信先、`[web]` などの項目は、安全のため画面からは変えられません。
> * 起動スクリプトを使わずに起動した場合 (サービスを含む) は、画面から再起動できません。

---

## 🧪 試験
Bot 本体の試験は、[cargo-nextest](https://nexte.st/) と `cargo test` のどちらでも走らせられます。nextest は試験ごとに別のプロセスで並べて動かすため、早く終わります。

```powershell
# nextest の導入 (初回だけ)
cargo install cargo-nextest --locked
# Bot 本体 (nextest)
cargo nextest run
# Bot 本体 (cargo test)
cargo test --all-targets
# doc コメントの中の例 (nextest と --all-targets では走らない)
cargo test --doc
# ワーカー
cd worker; uv run --frozen pytest
# 処理時間のベンチ (criterion。--quick で短く測る)
cargo bench -- --quick
```
* nextest の設定は `.config/nextest.toml` にあります。15 秒を超えた試験は `SLOW` と表示し、2 分で打ち切ります。
* CI では `cargo nextest run --profile ci` を使います。失敗した試験を 1 回だけやり直し、結果を `target\nextest\ci\junit.xml` に書き出します。

---

## 🩺 トラブルシューティング
| 症状 | 対処 |
|---|---|
| 起動時に Discord との接続がコード `4014` で切れる | Developer Portal で MESSAGE CONTENT INTENT を有効にしてください。 |
| ビルド時に `___chkstk_ms` が未解決でリンクに失敗する | C のコードが gcc でビルドされています。環境変数 `CC` を解除し、MSVC でビルドしてください。 |
| ビルド時に `cmake` が見つからない | Visual Studio Build Tools 同梱の `Common7\IDE\CommonExtensions\Microsoft\CMake\CMake\bin` を `PATH` に追加してください。 |
| `start.ps1` で「実行ファイルがありません」と出る | `cargo build --release` の後、`target\release\watapachi-bot.exe` を `bin\` にコピーしてください。 |
| `update-worker` が失敗する | Bot が起動中だと実行できません。Bot を止めてから実行してください。uv に `PATH` が通っているか (`uv --version`) も確認してください。 |
| SoundCloud の曲が飛ばされる | 試聴しか取れない曲と、暗号化 (DRM) された形式しか無い曲は再生できません。有料会員向けの曲は、日本からは地域の制限 (再生できない地域) として扱われます。 |
| ニコニコ動画の動画が飛ばされる | 有料の動画・チャンネル会員限定の動画・プレミアム会員限定の動画は再生できません。センシティブな動画は、Firefox のニコニコ動画のアカウントで表示を許しているときだけ再生の対象になります。 |
| 再生に失敗する・読み込みエラーが続く | YouTube 側の仕様変更の可能性があります。Bot を止めて `bin\watapachi-bot.exe update-worker` を実行し、yt-dlp を更新してください。 |
| YouTube の取得が遅い・失敗する | Firefox で YouTube にログインしているか、Deno に `PATH` が通っているか (`deno --version`) を確認してください。 |
| 起動時に設定ファイルのエラーが出る | `config.toml` の綴りと値の範囲を、`config.example.toml` と見比べて確認してください。 |
| 管理画面が開かない | `logs` のログに「管理画面を開けません」と理由が出ます。パスワードか証明書が無い、`listen` と証明書のアドレスが違う場合は `web-setup` を実行してください。ログに出ない場合は、`allow` の範囲とファイアウォールの規則を確認してください。 |
| 管理画面で証明書の警告が出る | 画面を開く PC で `tools\web-trust.ps1` を実行し、ブラウザを開き直してください。 |
| 保存した設定が前に戻っている | 保存した設定で起動できなかったため、自動で戻しました。理由は管理画面の上に出ます。 |
| エラーの詳細を確認したい | `logs` フォルダのログファイル (`watapachi-bot.YYYY-MM-DD.log`) を確認してください。`config.toml` の `log_level` を `"debug"` にすると、詳細も出力します。 |

---

## 🍴 フォークした依存
音声まわりの 2 つのライブラリは、上流の版をそのまま使わず、この Bot 用に改修したフォークを使います。どちらも crates.io ではなく、GitHub から Git の依存として取得します。

| ライブラリ | フォーク (ブランチ) | 上流 | 指定している場所 | ライセンス |
|---|---|---|---|---|
| Songbird (音声の送信) | [NEONS-DESIGN/songbird](https://github.com/NEONS-DESIGN/songbird/tree/watapachi) (`watapachi`) | [serenity-rs/songbird](https://github.com/serenity-rs/songbird) | この Bot の `Cargo.toml` の `[patch.crates-io]` | ISC |
| davey (DAVE の暗号化) | [NEONS-DESIGN/davey](https://github.com/NEONS-DESIGN/davey/tree/watapachi) (`watapachi`) | [Snazzah/davey](https://github.com/Snazzah/davey) | Songbird のフォークの `Cargo.toml` | MIT |

### 主な変更点
* **Songbird**: 上流の未公開のブランチ `serenity-next` から切り、以下などを加えています。
	* Twilight 0.18 への対応と、使わない依存 (serenity、aws-lc-rs、HTTP・HLS・yt-dlp の入力など) の除外
	* シークの不具合の修正 (終端の後の後方シーク、入力の準備中に受けたシーク)
	* DAVE の鍵の切り替え・再初期化の修正と、鍵が無い間に未暗号化の音声を送らないこと
	* 音声の接続 (WebSocket) の心拍の監視と、再接続 (resume) の強化
	* 暗号化した送信の数を返す `Driver::dave_tx_stats()` の追加
* **davey**: 上流の `master` (0.2 系) から切り、openmls 0.9.2 への更新と、DAVE のグループの扱いの不具合の修正 (映像のフレームでの panic、Welcome を断った後の状態の保持など) を加えています。

### 使う版と更新
* 使うコミットは `Cargo.lock` で固定しています。フォークの先頭が進んでも、`cargo build` で取得するコミットは変わりません。
* フォークの新しいコミットを取り込むときは、以下を実行します。`-p` を付けずに `cargo update` を実行すると、ほかの依存と一緒にフォークの先頭も取り込まれます。

```powershell
cargo update -p songbird
```

```powershell
cargo update -p davey
```

### 手元の複製で試す
フォークを手元に複製して試すときは、`.cargo/config.local.toml` に `[patch]` を書きます。Git に載っている `.cargo/config.toml` がこのファイルを読み込み、`Cargo.toml` の指定より優先されます。

```toml
# .cargo/config.local.toml (コミットしない)
[patch.crates-io]
songbird = { path = "../songbird" }

[patch."https://github.com/NEONS-DESIGN/davey"]
davey = { path = "../davey/davey" }
```

> [!WARNING]
> 使っている間は `Cargo.lock` も手元のパスに書き換わります。試し終えたら `.cargo/config.local.toml` を消し、`Cargo.lock` を元に戻してください。

> [!NOTE]
> フォークは上流の変更を取り込むだけで、上流へは変更を送っていません。上流の版とは挙動が異なるため、この Bot で起きた不具合を上流へ報告しないでください。

---

## ⚠️ 注意事項・セキュリティに関する重要なお知らせ
本ボットを利用する際は、以下の点に十分ご注意ください。
* **YouTube・SoundCloud・ニコニコ動画の制限**: YouTube や SoundCloud、ニコニコ動画側の仕様変更により、再生に失敗する場合があります。yt-dlp は毎日自動で更新しますが、すぐに直したい場合は手動で `update-worker` を実行してください。
* **認証情報の取り扱いについて**: Bot トークン (`.env`) や Cookie は、あなたの本人確認を行うための非常に重要な情報です。これらが第三者に渡ると、アカウントの不正利用や個人情報の流出につながる恐れがあります。スクリーンショットやログ、ソースコードの共有時にこれらが含まれないよう、厳重に管理してください。
* **Bot を動かす PC のアカウント**: Bot は Firefox に保存された YouTube のログイン情報を使用して動画を取得します。Bot 経由での利用も、ログイン中の Google アカウントでの視聴として扱われます。ニコニコ動画も、Firefox にログインしていればそのアカウントで取得します。
* **免責事項**: 本ソフトウェアの使用によって生じた、いかなる損害 (データの損失、アカウントの停止、金銭的被害など) についても、開発者は一切の責任を負いません。全て利用者の自己責任において使用するものとします。
* **非公式ツールであることの理解**: 本ツールは公式のサービス提供者が提供するものではありません。仕様変更により突然利用できなくなったり、予期せぬ挙動が発生したりする可能性があることをあらかじめご了承ください。
* **サポートについて**: 身内での使用をメインに考えた Bot のため、サポートなどはいたしません。

---

## 📄 ライセンス
このプロジェクトは [**MIT ライセンス**](LICENSE) に基づいて公開されています。  
Copyright © 2026 NEONS-DESIGN

音声に使う [NEONS-DESIGN/songbird](https://github.com/NEONS-DESIGN/songbird) は [Songbird](https://github.com/serenity-rs/songbird) に変更を加えたもので、[ISC ライセンス](https://github.com/NEONS-DESIGN/songbird/blob/watapachi/LICENSE.md) に従います。  
DAVE の暗号化に使う [NEONS-DESIGN/davey](https://github.com/NEONS-DESIGN/davey) は [davey](https://github.com/Snazzah/davey) に変更を加えたもので、[MIT ライセンス](https://github.com/NEONS-DESIGN/davey/blob/watapachi/LICENSE) に従います。
