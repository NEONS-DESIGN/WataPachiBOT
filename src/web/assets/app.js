// 管理画面。外から来る文字 (曲名、サーバー名、ログなど) は、必ず文字として入れる (el の子の文字列は textContent になる)

const POLL_MS = 2000; // サーバーの一覧を開いているときの更新の間隔
const SLOW_POLL_MS = 10000; // ほかの画面を開いているときの間隔
const LOG_POLL_MS = 5000; // ログの自動の更新の間隔
const LOG_END_PX = 40; // 末尾を見ているとみなす、下端からの距離
const TOP_BUTTON_PX = 300; // これより下へ進んだら、上へ戻るボタンを出す
const SEARCH_WAIT_MS = 300; // 検索の文字を打ち終えたとみなすまでの時間
const VOLUME_WAIT_MS = 300; // 音量を動かし終えたとみなすまでの時間
const TOAST_MS = 5000; // 知らせを出しておく時間
const TOAST_MAX = 4; // 続けて出しておく知らせの数。超えたら一番下 (最も古いもの) から消す
const TOAST_FADE_MS = 200; // 知らせが薄れて消えるまでの時間。app.css の .toast と合わせる
const RESTART_CHECK_MS = 1500; // 再起動の後に、戻ったか確かめる間隔
const RESTART_LIMIT_MS = 120000; // 再起動の後に、戻るのを待つ上限
const LATE_RESULT_SECS = 60; // 受け付けた操作の結果を出しておく時間
const VOLUME = { min: 1, max: 200, minor: 10, major: 50, normal: 100 }; // 音量の範囲、目盛りの間隔、標準の値 (百分率)

const STATES = {
	idle: ["未接続", ""],
	connecting: ["接続中", "warn"],
	preparing: ["準備中", "warn"],
	playing: ["再生中", "ok"],
	paused: ["一時停止中", "warn"],
	recovering: ["回復中", "warn"],
	busy: ["応答待ち", "warn"],
};

const state = { csrf: null, overview: null, fetchedAt: 0, online: true, restarting: false, timer: 0, lost: false, trouble: "", banners: "", asking: false, cards: new Map(), detail: null, view: "", opened: 0, leaveView: null };
const $ = (id) => document.getElementById(id);

/** 要素を作る。props の on で始まる名前は聞き手、ほかは属性かプロパティ。children の文字列は文字として入る。 */
function el(tag, props = {}, ...children) {
	const node = document.createElement(tag);
	for (const [name, value] of Object.entries(props)) {
		if (value === undefined || value === null) continue;
		if (name.startsWith("on")) node.addEventListener(name.slice(2), value);
		else if (name === "class") node.className = value;
		else if (name in node && name !== "list") node[name] = value;
		else node.setAttribute(name, value);
	}
	node.append(...children.flat().filter((child) => child !== null && child !== undefined));
	return node;
}

/** アイコン。index.html の雛形から写す。読み上げの対象にせず、必ず文字と並べて使う。 */
function icon(name) {
	return $("icons").content.querySelector(`[data-icon="${name}"]`).cloneNode(true);
}

class ApiFailure extends Error {
	constructor(status, message, key) {
		super(message);
		this.status = status;
		this.key = key;
	}
}

/** 要求を 1 回送る。body があれば POST。つながらなければ status が 0 の ApiFailure。 */
async function send(path, body) {
	const options = { headers: {}, credentials: "same-origin" };
	if (body !== undefined) {
		options.method = "POST";
		options.headers["content-type"] = "application/json";
		if (state.csrf) options.headers["x-csrf-token"] = state.csrf;
		options.body = JSON.stringify(body);
	}
	let response;
	try {
		response = await fetch(path, options);
	} catch {
		setOnline(false);
		throw new ApiFailure(0, "Bot に接続できません");
	}
	setOnline(true);
	return response;
}

/** ほかのタブのログインで合言葉が替わっていれば、新しいものを受け取る。替わっていたら true。 */
async function renewCsrf() {
	const response = await send("/api/session");
	const session = response.ok ? await response.json().catch(() => ({})) : {};
	if (!state.csrf || !session.csrf || session.csrf === state.csrf) return false;
	state.csrf = session.csrf;
	return true;
}

/** API を呼ぶ。body があれば POST。失敗は ApiFailure (つながらないときは status が 0)。 */
async function api(path, body) {
	let response = await send(path, body);
	if (response.status === 403 && body !== undefined && state.csrf && await renewCsrf()) response = await send(path, body);
	const data = await response.json().catch(() => ({}));
	// 再起動を待つ間は、戻ったことを確かめる側がログインの画面へ移す
	if (response.status === 401 && path !== "/api/login" && !state.restarting) showLogin();
	if (!response.ok) throw new ApiFailure(response.status, data.error ?? "操作に失敗しました。状態の表示で確かめてください", data.key);
	return data;
}

/** 画面の中央の下に知らせを出す。新しいものほど上に積む。 */
function toast(text, bad = false) {
	const box = $("toasts");
	if (document.querySelector("dialog[open]")) {
		// 開いている窓より手前に出し直す
		box.hidePopover();
		box.showPopover();
	}
	const node = el("div", { class: bad ? "toast bad" : "toast" }, text);
	box.append(node);
	// 窓の外は読み上げられないため、窓の中にも同じ文を入れる
	state.detail?.say(text);
	const staying = [...box.children].filter((child) => !child.classList.contains("leaving"));
	for (const old of staying.slice(0, Math.max(0, staying.length - TOAST_MAX))) dismiss(old);
	setTimeout(() => dismiss(node), TOAST_MS);
}

function dismiss(node) {
	node.classList.add("leaving");
	setTimeout(() => node.remove(), TOAST_FADE_MS);
}

/** 失敗を知らせる。ログインの切れは、ログインの画面で分かるので出さない。 */
function report(error) {
	if (error instanceof ApiFailure && (error.status === 401 || error.status === 0)) return;
	toast(error.message, true);
	if (!(error instanceof ApiFailure)) console.error(error);
}

/**
 * 押している間は二重に押せないようにして、非同期の処理を行うボタン。
 * disabled にするとキーボードの位置が失われるため、aria-disabled で示して押しても何もしない。
 */
function button(label, action, props = {}, name) {
	const node = el("button", { type: "button", ...props }, name ? icon(name) : null, el("span", {}, label));
	let running = false;
	node.addEventListener("click", async () => {
		if (running) return;
		running = true;
		node.setAttribute("aria-disabled", "true");
		node.setAttribute("aria-busy", "true");
		try {
			await action();
		} catch (error) {
			report(error);
		} finally {
			running = false;
			node.removeAttribute("aria-disabled");
			node.removeAttribute("aria-busy");
		}
	});
	return node;
}

/** change で並びの中のボタンが隠れてキーボードの位置を失うなら、最も近い見えているボタンへ移す。 */
function keepFocus(buttons, change) {
	// 隠した後では、どこにあったか分からない
	const at = buttons.indexOf(document.activeElement);
	change();
	if (at < 0 || !buttons[at].hidden) return;
	const near = buttons.map((node, to) => ({ node, far: Math.abs(to - at) })).filter(({ node }) => !node.hidden).sort((a, b) => a.far - b.far);
	near[0]?.node.focus({ preventScroll: true });
}

/** 窓を出し、押されたボタンの値を返す。Esc で閉じたら null。先に出した窓の答えを待っている間は、出さずに null。 */
function ask({ title, body = [], actions }) {
	if (state.asking) return Promise.resolve(null);
	state.asking = true;
	const dialog = $("dialog");
	return new Promise((resolve) => {
		const form = el("form", { method: "dialog" },
			el("h2", { id: "dialog-title" }, title),
			body,
			el("div", { class: "actions" },
				el("button", { value: "", formNoValidate: true }, "キャンセル"),
				...actions.map(({ label, value, kind, disabled }) => el("button", { value, class: kind ?? "primary", disabled: disabled ?? false }, label))));
		dialog.replaceChildren(form);
		dialog.setAttribute("aria-labelledby", "dialog-title");
		dialog.returnValue = "";
		dialog.addEventListener("close", () => {
			state.asking = false;
			resolve(dialog.returnValue || null);
		}, { once: true });
		dialog.showModal();
	});
}

function duration(secs) {
	if (secs === null || secs === undefined) return "--:--";
	const whole = Math.max(0, Math.floor(secs));
	const [h, m, s] = [Math.floor(whole / 3600), Math.floor(whole / 60) % 60, whole % 60];
	const pad = (n) => String(n).padStart(2, "0");
	return h ? `${h}:${pad(m)}:${pad(s)}` : `${m}:${pad(s)}`;
}

function uptime(secs) {
	const [d, h, m] = [Math.floor(secs / 86400), Math.floor(secs / 3600) % 24, Math.floor(secs / 60) % 60];
	return d ? `${d}日${h}時間` : h ? `${h}時間${m}分` : `${m}分`;
}

const when = (unix) => new Date(unix * 1000).toLocaleString("ja-JP");

function badge(node, text, kind) {
	node.textContent = text;
	node.className = `badge ${kind}`;
}

function shown(value) {
	if (value === "") return "(空欄)";
	if (value === true) return "はい";
	if (value === false) return "いいえ";
	if (Array.isArray(value)) return value.length ? value.join(", ") : "(なし)";
	return String(value ?? "(なし)");
}

// ---- 接続とログイン ----

function setOnline(online) {
	if (state.online === online) return;
	state.online = online;
	renderBanners();
	state.detail?.setOnline(online);
}

function showLogin() {
	clearTimeout(state.timer);
	state.csrf = null;
	state.overview = null;
	state.cards.clear();
	openView("");
	if ($("dialog").open) $("dialog").close();
	$("app").hidden = true;
	$("login").hidden = false;
	$("password").value = "";
	$("password").focus();
}

function showApp(session) {
	// 開いたままの間に Bot の版が替わっていたら、画面の部品も新しくする
	if (session.version !== PAGE_VERSION) {
		location.reload();
		return;
	}
	state.csrf = session.csrf;
	$("login").hidden = true;
	$("app").hidden = false;
	state.view = "";
	route();
	poll();
}

async function login(event) {
	event.preventDefault();
	const submit = event.target.querySelector("button");
	submit.disabled = true;
	$("login-error").textContent = "";
	try {
		const session = await api("/api/login", { password: $("password").value });
		$("password").value = "";
		showApp(session);
	} catch (error) {
		$("login-error").textContent = error.message;
		$("password").select();
	} finally {
		submit.disabled = false;
	}
}

async function start() {
	$("toasts").showPopover();
	setupDetail();
	$("login-form").addEventListener("submit", login);
	$("restart").addEventListener("click", () => restart().catch(report));
	$("logout").addEventListener("click", async () => {
		await api("/api/logout", {}).catch(report);
		showLogin();
	});
	window.addEventListener("hashchange", route);
	document.addEventListener("visibilitychange", () => {
		if (!document.hidden && state.csrf) poll();
	});
	setInterval(tick, 1000);
	try {
		showApp(await api("/api/session"));
	} catch (error) {
		showLogin();
		if (error.status === 0) $("login-error").textContent = "Bot に接続できません。動いているか確かめてください";
	}
}

/** 一覧を読み、次の読み取りを予約する。画面が隠れている間は止める。 */
async function poll() {
	clearTimeout(state.timer);
	if (!state.csrf || state.restarting) return;
	try {
		const overview = await api("/api/overview");
		state.overview = overview;
		state.fetchedAt = Date.now();
		state.trouble = "";
		renderTop();
		renderBanners();
		if (state.view === "guilds") renderGuilds();
	} catch (error) {
		// 更新のたびに知らせが積まれないよう、画面の上に出す
		if (!(error instanceof ApiFailure)) console.error(error);
		else if (error.status !== 0 && error.status !== 401) state.trouble = error.message;
		renderBanners();
	}
	if (state.csrf && !document.hidden && !state.restarting) {
		clearTimeout(state.timer);
		state.timer = setTimeout(poll, state.view === "guilds" ? POLL_MS : SLOW_POLL_MS);
	}
}

function renderTop() {
	const { version, uptime_secs, connected, accepting, can_restart } = state.overview;
	$("bot-summary").textContent = `v${version} ・ 稼働 ${uptime(uptime_secs)}`;
	const [text, kind] = !connected ? ["Discord に未接続", "bad"] : accepting ? ["正常", "ok"] : ["起動の準備中", "warn"];
	badge($("bot-state"), text, kind);
	$("restart").disabled = !can_restart;
	$("restart").title = can_restart ? "" : "起動スクリプト (tools/start.ps1) から起動していないため使えません";
}

/** 画面の上の知らせ。中身が前と同じなら作り直さない (ボタンのフォーカスを保ち、読み上げを繰り返させないため)。 */
function renderBanners() {
	const { restarting, lost, online, trouble } = state;
	const content = JSON.stringify([restarting, lost, online, trouble, state.overview?.rollback, state.overview?.unapplied, state.overview?.can_restart]);
	if (content === state.banners) return;
	state.banners = content;
	const banners = [];
	if (lost) {
		banners.push(el("div", { class: "banner bad" },
			el("span", {}, "再起動の後、画面に戻れません。Bot を動かしている PC の窓と logs のログを確かめてください"),
			el("button", { type: "button", onclick: () => location.reload() }, "もう一度つなぐ")));
	} else if (restarting) banners.push(el("div", { class: "banner" }, "再起動しています。戻るまでお待ちください"));
	else if (!online) banners.push(el("div", { class: "banner bad" }, "Bot に接続できません。再接続しています"));
	else if (trouble) banners.push(el("div", { class: "banner bad" }, `サーバーの一覧を更新できません。${trouble}`));
	const overview = state.overview;
	if (overview?.rollback) {
		banners.push(el("div", { class: "banner bad" },
			el("span", {}, `保存した設定で起動できなかったため、前の設定に戻しました (${when(overview.rollback.at)})。理由: ${overview.rollback.reason}`),
			button("閉じる", async () => {
				await api("/api/config/rollback/dismiss", {});
				await poll();
			})));
	}
	if (overview?.unapplied && !restarting) {
		banners.push(el("div", { class: "banner" }, el("span", {}, "まだ反映されていない設定があります。再起動すると反映されます"),
			overview.can_restart ? button("再起動する", restart) : null));
	}
	$("banners").replaceChildren(...banners);
}

async function restart() {
	const playing = (state.overview?.guilds ?? []).filter((guild) => ["playing", "paused", "preparing"].includes(guild.state)).length;
	const answer = await ask({
		title: "Bot を再起動しますか?",
		body: [
			el("p", {}, playing ? `今 ${playing} つのサーバーで再生しています。音が一度止まり、再起動の後に続きから流れます。` : "再生中のサーバーはありません。"),
			el("p", { class: "muted" }, "戻ったら、もう一度ログインしてください。"),
			unsavedNote(),
		],
		actions: [{ label: "再起動する", value: "yes" }],
	});
	if (answer === "yes") await restartNow();
}

async function restartNow() {
	await api("/api/restart", {});
	state.restarting = true;
	clearTimeout(state.timer);
	renderBanners();
	// 前の Bot が答えている間は待つ。ログインの印が無くなったら、新しい Bot に替わっている
	const limit = Date.now() + RESTART_LIMIT_MS;
	for (;;) {
		if (Date.now() > limit) {
			state.lost = true;
			renderBanners();
			return;
		}
		await new Promise((done) => setTimeout(done, RESTART_CHECK_MS));
		try {
			const response = await fetch("/api/session", { credentials: "same-origin" });
			if (response.status === 401) break;
		} catch {
			// 起動の途中
		}
	}
	state.restarting = false;
	state.online = true;
	renderBanners();
	showLogin();
	toast("再起動が終わりました。もう一度ログインしてください");
}

// ---- 画面の切り替え ----

const VIEWS = { guilds: openGuilds, config: openConfig, logs: openLogs, status: openStatus };

function openView(name) {
	state.leaveView?.();
	state.leaveView = null;
	closeDetail();
	state.view = name;
	state.opened += 1;
	document.body.dataset.view = name;
	$("view").replaceChildren();
}

function route() {
	if (!state.csrf) return;
	// 「#config/bot」のように、画面の名前の後に画面の中の場所が付くことがある
	const [wanted] = location.hash.slice(1).split("/");
	const name = Object.hasOwn(VIEWS, wanted) ? wanted : "guilds";
	if (name === state.view) return;
	if (state.view === "config" && configDirty() && !confirm("保存していない変更があります。破棄しますか?")) {
		history.replaceState(null, "", "#config");
		return;
	}
	openView(name);
	for (const link of document.querySelectorAll(".tabs a")) {
		if (link.hash === `#${name}`) link.setAttribute("aria-current", "page");
		else link.removeAttribute("aria-current");
	}
	VIEWS[name]();
}

// ---- サーバー ----

function openGuilds() {
	state.cards.clear();
	if (state.overview) renderGuilds();
	else $("view").append(el("p", { class: "muted" }, "読み込んでいます"));
	if (state.overview) poll();
}

function renderGuilds() {
	const { guilds } = state.overview;
	const nodes = guilds.map((guild) => {
		if (!state.cards.has(guild.id)) state.cards.set(guild.id, guildCard(guild.id));
		const card = state.cards.get(guild.id);
		card.update(guild);
		return card.node;
	});
	for (const id of state.cards.keys()) if (!guilds.some((guild) => guild.id === id)) state.cards.delete(id);
	if (state.detail) {
		const shownGuild = findGuild(state.detail.id);
		if (shownGuild) state.detail.update(shownGuild);
		else closeDetail();
	}
	const now = [...($("view").querySelector(".cards")?.children ?? [])];
	// 並びが同じなら差し替えない (押しかけのボタンとフォーカスを保つ)
	if (now.length && now.length === nodes.length && nodes.every((node, at) => node === now[at])) return;
	$("view").replaceChildren(nodes.length ? el("div", { class: "cards" }, nodes) : el("p", { class: "muted" }, "入っているサーバーがありません"));
}

const findGuild = (id) => state.overview?.guilds.find((guild) => guild.id === id);

/** 1 秒ごとに、再生中の位置を手元で進める。 */
function tick() {
	for (const card of state.cards.values()) card.tick();
	state.detail?.tick();
}

/** サーバーへの操作を送り、結果を知らせる。 */
async function sendOperation(id, body) {
	const result = await api(`/api/guilds/${id}/operate`, body);
	toast(result.message, result.outcome === "rejected");
}

/** サーバーへの操作を送り、結果を知らせて一覧を読み直す。 */
async function operateGuild(id, body) {
	await sendOperation(id, body);
	await poll();
}

/** カードと詳細の両方に出す部分 (名前、状態、曲、よく使う操作、後から届く結果)。 */
function guildBasics(id) {
	let guild = null;
	const name = el("h2");
	const status = el("span", { class: "badge" });
	const place = el("p", { class: "muted place" });
	const title = el("p", { class: "track-title" });
	const time = el("p", { class: "muted time" });
	const bar = el("progress", { max: 1, value: 0, "aria-label": "再生の位置" });
	const track = el("div", { class: "track" }, title, time, bar);
	const late = el("p", { class: "result" });
	const pause = button("一時停止", () => operateGuild(id, { op: "pause" }), {}, "pause");
	const resume = button("再開", () => operateGuild(id, { op: "resume" }), {}, "play");
	const skip = button("スキップ", () => operateGuild(id, { op: "skip" }), {}, "skip");

	function showTime() {
		const playing = guild?.track;
		if (!playing) return;
		const passed = guild.state === "playing" && playing.started ? (Date.now() - state.fetchedAt) / 1000 : 0;
		const at = Math.min(playing.position_secs + passed, playing.duration_secs ?? Infinity);
		time.textContent = playing.started ? `${duration(at)} / ${duration(playing.duration_secs)}` : "準備しています";
		bar.hidden = !playing.duration_secs;
		bar.value = playing.duration_secs ? at / playing.duration_secs : 0;
	}

	function update(next) {
		guild = next;
		name.textContent = guild.name;
		badge(status, ...(guild.lingering ? ["次の曲を待っています", ""] : STATES[guild.state] ?? [guild.state, ""]));
		place.textContent = guild.voice ? `${guild.voice.name} (${guild.voice.listeners}人)` : "";
		track.hidden = !guild.track;
		title.textContent = guild.track?.title ?? "";
		showTime();
		pause.hidden = guild.state !== "playing";
		resume.hidden = guild.state !== "paused";
		skip.hidden = !guild.track || guild.state === "recovering";
		const result = guild.last_result;
		const fresh = result && Date.now() / 1000 - result.at < LATE_RESULT_SECS;
		late.hidden = !fresh;
		late.className = `result ${result?.ok ? "ok" : "bad"}`;
		late.textContent = fresh ? result.message : "";
	}
	return { name, status, place, track, late, transport: [pause, resume, skip], update, tick: showTime };
}

/** 一覧に並べるカード。詳しい操作は詳細の窓に置く。 */
function guildCard(id) {
	const basics = guildBasics(id);
	const facts = el("p", { class: "muted" });
	const more = el("button", { type: "button", class: "more", "aria-haspopup": "dialog", onclick: () => openDetail(id) }, icon("more"), el("span", {}, "詳細"));
	const node = el("section", { class: "panel card" },
		el("div", { class: "card-head" }, basics.name, basics.status),
		basics.place, basics.track, basics.late,
		el("div", { class: "card-foot" }, facts, el("div", { class: "row" }, basics.transport, more)));
	const update = (guild) => {
		keepFocus([...basics.transport, more], () => basics.update(guild));
		facts.textContent = `キュー ${guild.queue ?? 0}曲 ・ 音量 ${guild.volume_percent ?? 100}%${guild.loop ? " ・ ループ中" : ""}`;
		more.setAttribute("aria-label", `${guild.name} の詳細`);
	};
	return { node, update, tick: basics.tick };
}

function openDetail(id) {
	const guild = findGuild(id);
	const dialog = $("detail");
	if (!guild || dialog.open) return;
	state.detail = guildDetail(id);
	dialog.replaceChildren(state.detail.node);
	state.detail.update(guild);
	dialog.showModal();
}

function closeDetail() {
	if ($("detail").open) $("detail").close();
}

/** 詳細の窓の開け閉めの準備。枠の外で押して離したときだけ閉じる (音量のつまみを枠の外で離しても閉じないように)。 */
function setupDetail() {
	const dialog = $("detail");
	let pressedOutside = false;
	dialog.addEventListener("pointerdown", (event) => { pressedOutside = event.target === dialog; });
	dialog.addEventListener("click", (event) => { if (pressedOutside && event.target === dialog) dialog.close(); });
	dialog.addEventListener("close", () => {
		state.detail?.stop();
		state.detail = null;
		dialog.replaceChildren();
	});
}

/** サーバーの詳細。上に再生と操作、下にキュー・履歴・設定のタブ。 */
function guildDetail(id) {
	let guild = null;
	const path = `/api/guilds/${id}`;
	const operate = (body) => operateGuild(id, body);
	const basics = guildBasics(id);
	basics.name.id = "detail-title";
	const offline = el("p", { class: "error", hidden: state.online }, "Bot に接続できません。再接続しています");
	const live = el("p", { class: "sr-only", role: "status" });
	const loop = button("ループ", () => operate({ op: "loop" }), {}, "loop");
	const rejoin = button("再参加", () => operate({ op: "rejoin" }));
	const move = button("移動", () => chooseChannel("move"));
	const join = button("参加", () => chooseChannel("join"), { class: "primary" });
	const leave = button("退出", leaveGuild, {}, "leave");
	const volume = volumeControl((percent) => operate({ op: "volume", percent }));

	/** キューを変える操作。状態の更新が曲数の変化に気付いて一覧を読み直したら、ここでは重ねて読まない。 */
	const changeQueue = async (body) => {
		await sendOperation(id, body);
		const turn = queue.turn();
		await poll();
		if (queue.turn() === turn) await queue.reload();
	};
	const queue = pagedList("キュー", `${path}/queue`, (item, number) => el("li", {},
		el("span", { class: "number" }, String(number)),
		el("span", { class: "grow" }, item.title, el("span", { class: "muted" }, ` ${duration(item.duration_secs)}${item.requester ? ` ・ ${item.requester}` : ""}`)),
		button("削除", () => changeQueue({ op: "remove", id: item.id }), { "aria-label": `${item.title} をキューから削除` })), "キューに曲はありません");
	queue.tools.append(
		button("シャッフル", () => changeQueue({ op: "shuffle" })),
		button("すべて削除", async () => {
			const answer = await ask({ title: "キューの曲をすべて消しますか?", body: el("p", {}, "今流れている曲は消えません。消した曲は戻せません。"), actions: [{ label: "すべて消す", value: "yes", kind: "danger" }] });
			if (answer === "yes") await changeQueue({ op: "clear" });
		}, { class: "danger" }));
	const past = pagedList("履歴", `${path}/history`, (item) => el("li", {},
		el("span", { class: "grow" }, item.title, el("span", { class: "muted" }, ` ${duration(item.duration_secs)}${item.requester ? ` ・ ${item.requester}` : ""}`)),
		el("span", { class: "muted" }, when(item.played_at))), "履歴はありません");
	const settings = guildSettings(path);
	const tabs = tabView("サーバーの詳細の切り替え", [
		{ label: "キュー", node: queue.node, load: queue.load },
		{ label: "履歴", node: past.node, load: past.load },
		{ label: "設定", node: settings.node, load: settings.load },
	]);

	const close = el("button", { type: "button", onclick: closeDetail }, icon("close"), el("span", {}, "閉じる"));
	const node = el("div", { class: "detail" },
		el("div", { class: "detail-top" },
			el("div", { class: "detail-head" }, el("div", { class: "detail-name" }, basics.name, basics.status), close),
			offline, basics.place, basics.track,
			el("div", { class: "row" }, basics.transport, loop, join, rejoin, move, leave),
			volume.node, basics.late, live),
		tabs.bar, ...tabs.panels);

	async function leaveGuild() {
		const answer = await ask({
			title: "通話から退出しますか?",
			body: [
				el("p", {}, "キューを残すと、後で「参加」を押したときに続けて流せます。(今の曲は先頭からになります)"),
			],
			actions: [
				{ label: "キューも消して退出", value: "clear", kind: "danger" },
				{ label: "キューを残して退出", value: "keep" },
			],
		});
		if (answer === "keep" || answer === "clear") await operate({ op: "leave", keep_queue: answer === "keep" });
	}

	async function chooseChannel(op) {
		const [channels, own] = await Promise.all([api(`${path}/channels`), api(`${path}/settings`)]);
		// 読んでいる間に詳細を閉じたら出さない
		if (state.detail?.id !== id) return;
		const canBeAlone = own.alone_timeout_secs === 0;
		const remembered = `notice-channel-${id}`;
		const voice = el("select", { required: true }, channels.voice.map((channel) => el("option", {
			value: channel.id,
			disabled: (channel.listeners === 0 && !canBeAlone) || channel.id === guild.voice?.id,
		}, `${channel.name} (${channel.listeners}人)`)));
		const usable = [...voice.options].find((option) => !option.disabled);
		if (usable) voice.value = usable.value;
		const body = [el("label", {}, "通話", voice)];
		let text = null;
		if (op === "join") {
			text = el("select", { required: true }, channels.text.map((channel) => el("option", { value: channel.id }, `${channel.voice ? "通話のチャット: " : "# "}${channel.name}`)));
			const last = localStorage.getItem(remembered);
			const known = channels.text.some((channel) => channel.id === last);
			text.value = known ? last : voice.value;
			// 前に選んだ通知先が無ければ、選んだ通話のチャットに合わせる
			if (!known) voice.addEventListener("change", () => { text.value = voice.value; });
			body.push(el("label", {}, "曲の通知を送るチャンネル", text));
		}
		if (!canBeAlone) body.push(el("p", { class: "muted" }, "誰も居ない通話は選べません。(自動退出でキューが消えるため)"));
		if (!usable) body.push(el("p", { class: "error" }, "選べる通話がありません。先に誰かが入ってください。"));
		const answer = await ask({
			title: op === "join" ? "どの通話に参加しますか?" : "どの通話へ移動しますか?",
			body,
			actions: [{ label: op === "join" ? "参加する" : "移動する", value: "yes", disabled: !usable }],
		});
		if (answer !== "yes") return;
		if (text) localStorage.setItem(remembered, text.value);
		await operate(op === "join" ? { op, voice: voice.value, text: text.value } : { op, voice: voice.value });
	}

	function update(next) {
		const before = guild;
		guild = next;
		keepFocus([...basics.transport, loop, join, rejoin, move, leave], () => {
			basics.update(guild);
			const idle = guild.state === "idle";
			join.hidden = !idle || !guild.queue;
			rejoin.hidden = move.hidden = !["playing", "paused", "preparing"].includes(guild.state);
			leave.hidden = idle || guild.state === "busy";
		});
		loop.classList.toggle("on", Boolean(guild.loop));
		loop.setAttribute("aria-pressed", String(Boolean(guild.loop)));
		volume.update(guild.volume_percent ?? 100);
		tabs.rename(0, `キュー ${guild.queue ?? 0}曲`);
		if (!before) tabs.select(0);
		else if (before.queue !== guild.queue || before.track?.title !== guild.track?.title) {
			for (const list of [queue, past]) if (!list.node.hidden) list.reload().catch(report);
		}
	}
	return {
		id, node, update,
		tick: basics.tick,
		stop: volume.stop,
		setOnline: (online) => { offline.hidden = online; },
		say: (text) => { live.textContent = text; },
	};
}

/**
 * 目盛りの付いた音量のバー。動かし終えたら change へ百分率を渡す。
 * 続けて動かしたら最後の値だけを、前の操作が終わってから渡す。つまみを持っている間と渡し終えるまでは、届いた値で動かさない。
 */
function volumeControl(change) {
	let known = VOLUME.normal; // Bot の今の値
	let wanted = null; // まだ渡していない値
	let held = false;
	let sending = false;
	let waiting = 0;
	const level = el("output");
	const input = el("input", {
		type: "range", min: VOLUME.min, max: VOLUME.max, step: 1, "aria-label": "音量",
		oninput: () => show(),
		onpointerdown: () => { held = true; },
		onchange: () => {
			wanted = Number(input.value);
			clearTimeout(waiting);
			waiting = setTimeout(flush, VOLUME_WAIT_MS);
		},
	});
	// つまみはバーの外でも離せる
	const release = new AbortController();
	for (const name of ["pointerup", "pointercancel"]) window.addEventListener(name, () => { held = false; }, { signal: release.signal });
	const ratio = (percent) => (percent - VOLUME.min) / (VOLUME.max - VOLUME.min);
	const show = () => {
		level.textContent = `${input.value}%`;
		input.setAttribute("aria-valuetext", `${input.value}%`);
		input.style.setProperty("--ratio", ratio(Number(input.value)));
	};
	const settle = () => {
		if (held || sending || wanted !== null) return;
		input.value = known;
		show();
	};
	async function flush() {
		if (sending) return;
		sending = true;
		while (wanted !== null) {
			const percent = wanted;
			wanted = null;
			await change(percent).catch(report);
		}
		sending = false;
		settle();
	}
	const mark = (percent) => {
		const major = percent === VOLUME.min || percent % VOLUME.major === 0;
		const node = el("span", { class: `${major ? "major" : ""} ${percent === VOLUME.normal ? "normal" : ""}` }, major ? String(percent) : null);
		// 要素の style 属性は CSP で効かないため、スクリプトから値を入れる
		node.style.left = `${ratio(percent) * 100}%`;
		return node;
	};
	const marks = [mark(VOLUME.min)];
	for (let percent = VOLUME.minor; percent <= VOLUME.max; percent += VOLUME.minor) marks.push(mark(percent));
	const node = el("div", { class: "volume" }, el("span", {}, "音量"),
		el("div", { class: "slider" }, input, el("div", { class: "scale", "aria-hidden": "true" }, marks)), level);
	return {
		node,
		update: (percent) => {
			known = percent;
			settle();
		},
		stop: () => release.abort(),
	};
}

/** タブの並び。選んだタブの中身だけを出し、選ぶたびに load で読み直す。左右の矢印と Home・End でも移れる。 */
function tabView(label, items) {
	const buttons = items.map((item, at) => el("button", {
		type: "button", role: "tab", id: `detail-tab-${at}`, "aria-controls": `detail-panel-${at}`, onclick: () => select(at),
	}, item.label));
	const panels = items.map((item, at) => {
		item.node.id = `detail-panel-${at}`;
		item.node.setAttribute("role", "tabpanel");
		item.node.setAttribute("aria-labelledby", `detail-tab-${at}`);
		return item.node;
	});
	const bar = el("div", {
		class: "detail-tabs", role: "tablist", "aria-label": label,
		onkeydown: (event) => {
			const now = buttons.indexOf(document.activeElement);
			const last = buttons.length - 1;
			const wanted = { ArrowRight: now === last ? 0 : now + 1, ArrowLeft: now === 0 ? last : now - 1, Home: 0, End: last }[event.key];
			if (now < 0 || wanted === undefined) return;
			event.preventDefault();
			buttons[wanted].focus();
			select(wanted);
		},
	}, buttons);
	function select(wanted) {
		buttons.forEach((node, at) => {
			node.setAttribute("aria-selected", String(at === wanted));
			node.tabIndex = at === wanted ? 0 : -1;
			panels[at].hidden = at !== wanted;
		});
		items[wanted].load().catch(report);
	}
	return { bar, panels, select, rename: (at, text) => { buttons[at].textContent = text; } };
}

/** ページ番号の並び。now は 1 から。0 は「…」を表す。最大で 7 つ。 */
function pageNumbers(now, last) {
	if (last <= 7) return Array.from({ length: last }, (_, at) => at + 1);
	if (now <= 4) return [1, 2, 3, 4, 5, 0, last];
	if (now >= last - 3) return [1, 0, last - 4, last - 3, last - 2, last - 1, last];
	return [1, 0, now - 1, now, now + 1, 0, last];
}

/**
 * 一覧のページ送り。pathAt は offset から要求先を作る関数、draw は読んだ 1 ページ分を描く関数。
 * draw の 2 つ目の引数は、ページを移ったかどうか。
 */
function pagination(label, pathAt, draw) {
	const node = el("nav", { class: "row pager", "aria-label": label });
	let offset = 0;
	let target = 0; // 読んでいる、または出しているページの位置
	let newest = 0;

	async function load(from = 0) {
		const turn = newest += 1;
		target = from;
		const data = await api(pathAt(from)).catch((error) => {
			if (turn === newest) target = offset;
			throw error;
		});
		// 後から頼んだ読み取りがあれば、古い方の返事は捨てる
		if (turn !== newest) return;
		const end = Math.max(0, Math.ceil(data.total / data.page) - 1) * data.page;
		// 読む間に減って範囲の外になったら、最後のページを出す
		if (!data.items.length && from > end) {
			await load(end);
			return;
		}
		const moved = data.offset !== offset;
		offset = target = data.offset;
		draw(data, moved);
		show(data);
	}

	function show({ total, page, items }) {
		const now = Math.floor(offset / page) + 1;
		const last = Math.max(1, Math.ceil(total / page));
		const held = node.contains(document.activeElement);
		const go = (text, to, props = {}) => button(text, () => load((to - 1) * page), props);
		const numbers = pageNumbers(now, last).map((number) => (number === 0
			? el("span", { class: "muted", "aria-hidden": "true" }, "…")
			: go(String(number), number, { class: "page", "aria-label": `${number} ページ目`, "aria-current": number === now ? "page" : null })));
		node.replaceChildren(
			...(last > 1 ? [go("前へ", now - 1, { disabled: now === 1 }), ...numbers, go("次へ", now + 1, { disabled: now === last })] : []),
			el("span", { class: "muted" }, total ? `${offset + 1}〜${offset + items.length} / ${total}` : ""));
		// 押したボタンは作り直しで無くなるため、キーボードの位置を今のページへ移す
		if (held) node.querySelector("[aria-current]")?.focus({ preventScroll: true });
	}
	return { node, load, reload: () => load(target), turn: () => newest };
}

/** 詳細の窓の、ページに分けた一覧。 */
function pagedList(label, path, row, empty) {
	const list = el("ul", { class: "list" });
	const tools = el("div", { class: "row" });
	let ids = [];
	const pages = pagination(`${label}のページ`, (offset) => `${path}?offset=${offset}`, (data, moved) => {
		const held = [...list.children].findIndex((line) => line.contains(document.activeElement));
		const heldTools = tools.contains(document.activeElement);
		const heldId = ids[held];
		ids = data.items.map((item) => item.id);
		list.replaceChildren(...data.items.map((item, at) => row(item, data.offset + at + 1)));
		if (!data.items.length) list.append(el("li", { class: "muted" }, empty));
		if (moved) {
			list.scrollTop = 0;
			// 高さの低い画面では、一覧でなく窓の全体がスクロールしている
			node.scrollIntoView();
		}
		tools.hidden = !data.total;
		if (held < 0 && !(heldTools && tools.hidden)) return;
		// キーボードの位置を同じ曲へ戻す。消えていたら同じ場所の曲、一覧が空ならタブへ移す
		const same = ids.indexOf(heldId);
		const line = list.children[same < 0 ? Math.min(held, ids.length - 1) : same];
		(line?.querySelector("button") ?? document.querySelector(".detail-tabs [aria-selected=true]"))?.focus({ preventScroll: !moved });
	});
	const node = el("div", { class: "tab-panel" }, tools, list, pages.node);
	return { node, tools, load: () => pages.load(0), reload: pages.reload, turn: pages.turn };
}

/** サーバーごとの設定の欄。load で今の値を読む。 */
function guildSettings(path) {
	const body = el("div", { class: "tab-panel fields" });
	const save = async (item, value) => {
		toast((await api(`${path}/settings`, { item, value })).message);
	};
	async function load() {
		const own = await api(`${path}/settings`);
		const number = (label, item, value, min, max, unit) => {
			const input = el("input", { type: "number", value, min, max, required: true, "aria-label": label });
			return el("div", { class: "field" }, el("div", {}, el("p", { class: "name" }, label), el("p", { class: "muted" }, `${min}〜${max}`)),
				el("div", { class: "control" }, input, el("span", { class: "unit" }, unit), button("保存", async () => {
					if (input.reportValidity()) await save(item, Number(input.value));
				})));
		};
		let savedLang = own.lang;
		const lang = el("select", { "aria-label": "表示言語", onchange: async () => {
			const chosen = lang.value;
			try {
				await save("lang", chosen);
				savedLang = chosen;
			} catch (error) {
				lang.value = savedLang;
				report(error);
			}
		} },
			el("option", { value: "ja" }, "日本語"), el("option", { value: "en" }, "English"));
		lang.value = savedLang;
		const admin = el("input", { inputMode: "numeric", pattern: "[0-9]{17,20}", placeholder: "ユーザー ID", "aria-label": "Bot 管理者にするユーザーの ID", required: true });
		const admins = el("ul", { class: "list" });
		const showAdmins = (users) => {
			const held = admins.contains(document.activeElement);
			admins.replaceChildren(...users.map((user) => el("li", {}, el("span", { class: "grow" }, user.name ?? user.id),
				button("外す", () => changeAdmin("admin_remove", user.id), { "aria-label": `${user.name ?? user.id} を Bot 管理者から外す` }))));
			if (held) admin.focus({ preventScroll: true });
		};
		// ほかの欄の保存していない入力を消さないよう、管理者の一覧だけを読み直す
		const changeAdmin = async (item, user) => {
			await save(item, user);
			showAdmins((await api(`${path}/settings`)).admins);
		};
		showAdmins(own.admins);
		body.replaceChildren(
			number("キューの最大曲数", "queue_limit", own.queue_limit, 1, own.queue_limit_max, "曲"),
			number("プレイリストから追加する曲数", "playlist_limit", own.playlist_limit, 1, own.playlist_limit_max, "曲"),
			number("自動退出までの秒数 (0 で退出しない)", "alone_timeout_secs", own.alone_timeout_secs, 0, own.alone_timeout_max_secs, "秒"),
			el("div", { class: "field" }, el("p", { class: "name" }, "表示言語"), el("div", { class: "control" }, lang)),
			el("div", { class: "field" }, el("p", { class: "name" }, "Bot 管理者"), el("div", { class: "stack" },
				admins,
				el("div", { class: "control" }, admin, button("追加", async () => {
					if (!admin.reportValidity()) return;
					await changeAdmin("admin_add", admin.value.trim());
					admin.value = "";
				})))));
	}
	return { node: body, load };
}

// ---- 設定 ----

let config = null;
const configDirty = () => Boolean(config && Object.keys(config.changes).length);
/** 保存していない変更があるときに、確認の窓へ足す注意。無ければ null。 */
const unsavedNote = () => (configDirty() ? el("p", { class: "error" }, "保存していない設定の変更は消えます。") : null);

async function openConfig() {
	const view = $("view");
	const turn = state.opened;
	view.append(el("p", { class: "muted" }, "読み込んでいます"));
	const warn = (event) => { if (configDirty()) event.preventDefault(); };
	window.addEventListener("beforeunload", warn);
	window.addEventListener("scroll", showToTop, { passive: true });
	state.leaveView = () => {
		window.removeEventListener("beforeunload", warn);
		window.removeEventListener("scroll", showToTop);
		config = null;
	};
	try {
		const data = await api("/api/config");
		if (turn !== state.opened) return;
		renderConfig(data);
		const place = document.getElementById(location.hash.slice(1));
		if (place) {
			openSection(place);
			place.scrollIntoView();
		}
	} catch (error) {
		// 読んでいる間にほかの画面へ移ったら、そちらを書き換えない
		if (turn !== state.opened) return;
		view.replaceChildren(el("p", { class: "error" }, error.message));
	}
}

/** 上へ戻るボタンを、下へ進んだときだけ出す。 */
function showToTop() {
	const node = $("to-top");
	if (node) node.hidden = window.scrollY < TOP_BUTTON_PX;
}

/** 畳んである節なら開く。 */
function openSection(node) {
	if (node.tagName === "DETAILS") node.open = true;
}

/** 設定の目次。項目は、節の id への普通のリンク。 */
function configToc(basic, advanced) {
	const link = (node, label) => el("li", {}, el("a", { href: `#${node.id}`, onclick: () => openSection(node) }, label));
	return el("nav", { class: "toc", "aria-label": "設定の目次" },
		el("h2", {}, "目次"), el("ul", {}, basic.map(([node, label]) => link(node, label))),
		el("h3", {}, "詳細"), el("ul", {}, advanced.map(([node, label]) => link(node, label))));
}

function renderConfig(data) {
	const form = { hash: data.hash, changes: {}, fields: new Map() };
	config = form;
	const count = el("span");
	const review = button("確認へ", () => reviewChanges(form), { class: "primary" });
	const undo = button("変更を取り消す", () => {
		renderConfig(data);
		// 押したボタンは作り直しで無くなるため、キーボードの位置を目次へ移す
		document.querySelector(".toc a")?.focus({ preventScroll: true });
	});
	const bar = el("div", { class: "savebar", hidden: true }, count, el("div", { class: "row" }, undo, review));
	form.refresh = () => {
		const size = Object.keys(form.changes).length;
		bar.hidden = !size;
		count.textContent = `${size} 項目を変更しています`;
	};
	const panel = (section) => {
		const fields = section.items.map((item) => configField(form, item));
		const props = { class: "panel", id: `config/${section.name}` };
		return [section.advanced
			? el("details", props, el("summary", {}, section.label), ...fields)
			: el("section", props, el("h2", {}, section.label), ...fields), section.label];
	};
	const basic = data.sections.filter((section) => !section.advanced).map(panel);
	const advanced = data.sections.filter((section) => section.advanced).map(panel);
	const past = configHistory(form);
	const toTop = el("button", {
		type: "button", id: "to-top", hidden: true,
		onclick: () => {
			window.scrollTo({ top: 0 });
			// ボタンが隠れてもキーボードの位置を失わないように、目次へ移す
			document.querySelector(".toc a")?.focus({ preventScroll: true });
		},
	}, icon("up"), el("span", {}, "上へ戻る"));
	$("view").replaceChildren(el("div", { class: "with-toc" },
		configToc(basic, [...advanced, [past, "設定の履歴"]]),
		el("div", { class: "toc-body" },
			el("p", { class: "muted" }, "変更は、保存した後に Bot を再起動すると反映されます。サーバーごとの設定は「サーバー」の画面で変えられます。"),
			...basic.map(([node]) => node),
			el("h2", {}, "詳細 (ふだんは変えなくてよい項目)"),
			...advanced.map(([node]) => node),
			past, bar)), toTop);
	showToTop();
}

/** 設定の 1 項目の欄。変えた値は form.changes に入る。 */
function configField(form, item) {
	const { key, kind, value } = item;
	const id = `config-${key}`;
	const error = el("p", { class: "error", role: "alert" });
	const about = el("div", {},
		el(item.editable ? "label" : "p", item.editable ? { htmlFor: id } : { class: "name" }, item.label),
		el("p", { class: "muted" }, [item.help, kind.type === "int" || kind.type === "float" ? `範囲: ${kind.min}〜${kind.max}。` : "", `既定: ${kind.type === "choice" ? kind.options.find((option) => option.value === item.default)?.label ?? shown(item.default) : shown(item.default)}`].filter(Boolean).join(" ")));
	if (!item.editable) {
		return el("div", { class: "field" }, about, el("div", {}, el("p", { class: "fixed" }, shown(value)), el("p", { class: "muted" }, "安全のため、画面からは変えられません")));
	}
	let input;
	let read;
	if (kind.type === "bool") {
		input = el("input", { id, type: "checkbox", checked: value });
		read = () => input.checked;
	} else if (kind.type === "choice") {
		input = el("select", { id }, kind.options.map((option) => el("option", { value: option.value }, option.label)));
		input.value = value;
		read = () => input.value;
	} else if (kind.type === "int" || kind.type === "float") {
		input = el("input", { id, type: "number", min: kind.min, max: kind.max, step: kind.type === "int" ? 1 : "any", value, required: true });
		read = () => (input.value === "" ? null : Number(input.value));
	} else {
		input = el("input", { id, type: "text", value });
		read = () => input.value;
	}
	const node = el("div", { class: "field" }, about, el("div", { class: "control" }, input, item.unit ? el("span", { class: "unit" }, item.unit) : null), error);
	input.addEventListener("input", () => {
		const now = read();
		error.textContent = input.validity.valid ? "" : input.validationMessage;
		if (now === value) delete form.changes[key];
		else form.changes[key] = now;
		node.classList.toggle("changed", now !== value);
		form.refresh();
	});
	form.fields.set(key, { input, error });
	return node;
}

function changeTable(changes) {
	return el("div", { class: "scroll" }, el("table", {},
		el("thead", {}, el("tr", {}, el("th", {}, "項目"), el("th", {}, "前"), el("th", {}, "後"))),
		el("tbody", {}, changes.map((change) => el("tr", {},
			el("td", {}, change.label, el("br"), el("span", { class: "muted" }, change.applied ? change.key : `${change.key} (戻しません)`)),
			el("td", {}, shown(change.before)), el("td", {}, shown(change.after)))))));
}

/** 誤りのある項目を示す。どの項目か分からなければ、そのまま投げる。 */
function showConfigError(form, error) {
	const field = form.fields.get(error.key);
	if (!field) throw error;
	field.error.textContent = error.message;
	field.input.closest("details")?.setAttribute("open", "");
	field.input.focus();
	toast("入力を確かめてください", true);
}

/** 保存の後、再起動するか画面を読み直す。 */
async function afterSave(answer) {
	config = null;
	if (answer === "restart") {
		try {
			await restartNow();
			return;
		} catch (error) {
			if (error.status === 401) return;
			toast(`保存は済みました。再起動できませんでした: ${error.message}`, true);
		}
	} else {
		toast("保存しました。再起動すると反映されます");
	}
	if (state.view === "config") {
		openView("config");
		await openConfig();
	}
	await poll();
}

function saveActions() {
	const actions = [{ label: "保存だけ", value: "save", kind: "" }];
	if (state.overview?.can_restart) actions.push({ label: "保存して再起動", value: "restart" });
	return actions;
}

async function reviewChanges(form) {
	const { hash, changes, fields } = form;
	for (const [key, { input }] of fields) {
		if (key in changes && !input.validity.valid) {
			showConfigError(form, new ApiFailure(422, input.validationMessage, key));
			return;
		}
	}
	for (const { error } of fields.values()) error.textContent = "";
	try {
		const preview = await api("/api/config/preview", { hash, changes });
		if (!preview.changes.length) {
			toast("変わる値がありません");
			return;
		}
		// 読んでいる間に画面を離れたら出さない
		if (config !== form) return;
		const answer = await ask({ title: "この内容で保存しますか?", body: changeTable(preview.changes), actions: saveActions() });
		if (!answer) return;
		await api("/api/config/save", { hash, changes });
		await afterSave(answer);
	} catch (error) {
		showConfigError(form, error);
	}
}

function configHistory(form) {
	const list = el("ul", { class: "list" });
	async function load() {
		const { items } = await api("/api/config/history");
		list.replaceChildren(...items.map((item) => el("li", {},
			el("span", { class: "grow" }, item.at, item.failed ? el("span", { class: "error" }, " 起動できなかった設定") : null),
			button("この内容へ戻す", async () => {
				const { changes } = await api("/api/config/history/preview", { name: item.name });
				if (config !== form) return;
				const usable = changes.some((change) => change.applied);
				const answer = await ask({
					title: `${item.at} の内容へ戻しますか?`,
					body: [changes.length ? changeTable(changes) : el("p", {}, "今の設定と同じです。"), usable ? unsavedNote() : null],
					actions: usable ? saveActions() : [],
				});
				if (!answer) return;
				await api("/api/config/history/restore", { name: item.name, hash: form.hash });
				await afterSave(answer);
			}))));
		if (!items.length) list.append(el("li", { class: "muted" }, "履歴はありません"));
	}
	const node = el("details", { class: "panel", id: "config/history", ontoggle: () => { if (node.open) load().catch(report); } },
		el("summary", {}, "設定の履歴"), el("p", { class: "muted" }, "画面から保存する前の内容です。新しい 30 件を残します。"), list);
	return node;
}

// ---- ログ ----

/** 前の行の並びの先頭をいくつ捨てれば、後の並びの頭に重なるか。重ならなければ -1。 */
function droppedLines(before, after) {
	for (let drop = 0; drop < before.length; drop += 1) {
		const kept = before.length - drop;
		if (kept <= after.length && before[drop] === after[0] && before.every((line, at) => at < drop || line === after[at - drop])) return drop;
	}
	return -1;
}

async function openLogs() {
	const date = el("select", { "aria-label": "日付" });
	const level = el("select", { "aria-label": "表示する行" },
		el("option", { value: "" }, "すべて"), el("option", { value: "WARN" }, "警告とエラー"), el("option", { value: "ERROR" }, "エラーだけ"));
	const word = el("input", { type: "search", placeholder: "文字で絞り込む", "aria-label": "文字で絞り込む" });
	const auto = el("input", { type: "checkbox", checked: true });
	const log = el("pre", { class: "log", tabIndex: 0, "aria-label": "ログの本文" });
	const jump = el("button", { type: "button", class: "jump", hidden: true, onclick: () => { toEnd(); log.focus(); } }, icon("down"), el("span", {}, "最新へ"));
	const note = el("p", { class: "muted" });
	let rows = []; // 出している行。{ line, kind, node }
	let latest = true; // 一番新しい日付を選んでいるか
	let open = true;
	let timer = 0;
	const kindOf = (line) => (/\sERROR\s/.test(line) ? "ERROR" : /\sWARN\s/.test(line) ? "WARN" : "");
	const atEnd = () => log.scrollHeight - log.scrollTop - log.clientHeight < LOG_END_PX;
	const showJump = () => { jump.hidden = atEnd(); };
	const toEnd = () => {
		log.scrollTop = log.scrollHeight;
		showJump();
	};
	const filter = () => {
		const stick = atEnd();
		const text = word.value.toLowerCase();
		let count = 0;
		for (const row of rows) {
			const wanted = (!level.value || row.kind === "ERROR" || row.kind === level.value) && row.line.toLowerCase().includes(text);
			row.node.hidden = !wanted;
			if (wanted) count += 1;
		}
		note.textContent = `末尾の ${rows.length} 行のうち ${count} 行`;
		if (stick) toEnd();
		else showJump();
	};
	const put = (lines) => {
		const added = lines.map((line) => {
			const kind = kindOf(line);
			return { line, kind, node: el("span", { class: { ERROR: "bad", WARN: "warn" }[kind] ?? "" }, `${line}\n`) };
		});
		log.append(...added.map((row) => row.node));
		rows.push(...added);
	};
	/** 増えた行だけを足し、消えた行だけを外す。上を読んでいるときは、見ている行の位置を保つ。 */
	const apply = (lines) => {
		const drop = droppedLines(rows.map((row) => row.line), lines);
		if (drop < 0) {
			log.replaceChildren();
			rows = [];
			put(lines);
			filter();
			toEnd();
			return;
		}
		const top = log.getBoundingClientRect().top;
		const anchor = atEnd() ? null : rows.slice(drop).find((row) => !row.node.hidden && row.node.getBoundingClientRect().bottom > top)?.node;
		const from = anchor?.getBoundingClientRect().top;
		const stick = atEnd();
		for (const row of rows.splice(0, drop)) row.node.remove();
		put(lines.slice(rows.length));
		filter();
		if (stick) toEnd();
		else if (anchor) log.scrollTop += anchor.getBoundingClientRect().top - from;
	};
	const load = async () => {
		const wanted = date.value;
		if (!wanted) return;
		const { lines } = await api(`/api/logs?date=${encodeURIComponent(wanted)}`);
		// 読んでいる間に日付が替わったら、古い方の返事は捨てる
		if (open && date.value === wanted) apply(lines);
	};
	/** 日付の一覧を読む。一番新しい日の末尾を見ているときは、日が替わったら新しい日へ移る。 */
	const loadDates = async () => {
		const { dates } = await api("/api/logs/dates");
		const known = new Set([...date.options].map((option) => option.value));
		const chosen = date.value;
		date.prepend(...dates.filter((day) => !known.has(day)).map((day) => el("option", { value: day }, day)));
		date.value = latest && atEnd() ? dates[0] ?? "" : chosen;
		if (!dates.length) note.textContent = "ログはありません";
	};
	const refresh = async () => {
		if (latest) await loadDates();
		await load();
	};
	const loop = async () => {
		if (auto.checked && !document.hidden) {
			try {
				await refresh();
			} catch (error) {
				// 5 秒ごとに知らせが積まれないよう、欄の上に出す
				note.textContent = error.message;
			}
		}
		if (open) timer = setTimeout(loop, LOG_POLL_MS);
	};
	state.leaveView = () => {
		open = false;
		clearTimeout(timer);
	};
	log.addEventListener("scroll", showJump);
	date.addEventListener("change", () => {
		latest = date.selectedIndex === 0;
		load().catch(report);
	});
	level.addEventListener("change", filter);
	word.addEventListener("input", filter);
	$("view").append(el("section", { class: "panel stack" }, el("div", { class: "row" }, date, level, word,
		el("label", { class: "row" }, auto, "自動で更新"), button("更新", refresh)), note, el("div", { class: "log-box" }, log, jump)));
	try {
		await refresh();
	} catch (error) {
		report(error);
	}
	if (open) timer = setTimeout(loop, LOG_POLL_MS);
}

// ---- 状態 ----

async function openStatus() {
	const facts = el("dl", { class: "facts" });
	const audit = el("tbody");
	const word = el("input", { type: "search", maxLength: 100, placeholder: "操作の記録を検索", "aria-label": "操作の記録を検索" });
	const pages = pagination("操作の記録のページ", (offset) => `/api/audit?${new URLSearchParams({ offset, q: word.value })}`, ({ items }, moved) => {
		audit.replaceChildren(...items.map((entry) => el("tr", {},
			el("td", {}, entry.at), el("td", {}, entry.ip), el("td", {}, entry.action), el("td", {}, entry.target),
			el("td", {}, el("span", { class: `badge ${entry.ok ? "ok" : "bad"}` }, entry.ok ? "成功" : "失敗"), " ", entry.detail))));
		if (!items.length) audit.append(el("tr", {}, el("td", { colSpan: 5, class: "muted" }, word.value.trim() ? "見つかりません" : "記録はありません")));
		if (moved && items.length) records.scrollIntoView();
	});
	let typing = 0;
	const search = (event) => {
		clearTimeout(typing);
		// 変換の途中の文字では探さない。確定は compositionend で届く
		if (!event.isComposing) typing = setTimeout(() => pages.load(0).catch(report), SEARCH_WAIT_MS);
	};
	word.addEventListener("input", search);
	word.addEventListener("compositionend", search);
	state.leaveView = () => clearTimeout(typing);
	const records = el("section", { class: "panel stack" }, el("div", { class: "row spread" }, el("h2", {}, "操作の記録"), word),
		el("p", { class: "muted" }, "日時、接続元、操作、サーバーの名前、結果から探します。空白で区切ると、すべてを含む記録に絞ります。"),
		el("div", { class: "scroll" }, el("table", { class: "records" },
			el("thead", {}, el("tr", {}, ["日時", "接続元", "操作", "対象", "結果"].map((name) => el("th", {}, name)))), audit)), pages.node);
	const load = async () => {
		const [now] = await Promise.all([api("/api/status"), pages.reload()]);
		const mark = (text, kind) => el("span", { class: `badge ${kind}` }, text);
		const fact = (name, ...value) => [el("dt", {}, name), el("dd", {}, ...value)];
		facts.replaceChildren(
			...fact("版", `v${now.version}`),
			...fact("稼働時間", uptime(now.uptime_secs)),
			...fact("Discord", now.connected ? mark("接続中", "ok") : mark("未接続", "bad")),
			...fact("コマンドの受付", now.accepting ? mark("受付中", "ok") : mark("準備中", "warn")),
			...fact("解析のワーカー", el("span", { class: "row" }, now.workers.map((worker, at) => mark(`${at + 1}: ${worker.label}`, worker.ok ? "ok" : "bad")))),
			...fact("YouTube の利用制限", now.paused_secs === null ? "なし" : mark(`停止中 (あと ${duration(now.paused_secs)})`, "warn")),
			...fact("yt-dlp", now.yt_dlp ?? "不明"),
			...fact("自動更新", now.update_time ? `毎日 ${now.update_time}` : "しない"),
			...fact("証明書", now.cert_days_left < 30 ? mark(`あと ${now.cert_days_left} 日。web-setup で作り直してください`, "warn") : `あと ${now.cert_days_left} 日`),
			...fact("証明書の指紋", el("span", { class: "muted" }, now.cert_fingerprint)));
	};
	$("view").append(
		el("section", { class: "panel stack" }, el("div", { class: "row spread" }, el("h2", {}, "Bot の状態"), button("更新", load)), facts),
		records);
	await load().catch(report);
}

start();
