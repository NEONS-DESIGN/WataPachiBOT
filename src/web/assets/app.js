"use strict";
// 管理画面。外から来る文字 (曲名、サーバー名、ログなど) は、必ず文字として入れる (el の子の文字列は textContent になる)

const POLL_MS = 2000; // サーバーの一覧を開いているときの更新の間隔
const SLOW_POLL_MS = 10000; // ほかの画面を開いているときの間隔
const LOG_POLL_MS = 5000; // ログの自動の更新の間隔
const TOAST_MS = 5000; // 知らせを出しておく時間
const RESTART_CHECK_MS = 1500; // 再起動の後に、戻ったか確かめる間隔
const RESTART_LIMIT_MS = 120000; // 再起動の後に、戻るのを待つ上限
const LATE_RESULT_SECS = 60; // 受け付けた操作の結果を出しておく時間

const STATES = {
	idle: ["未接続", ""],
	connecting: ["接続中", "warn"],
	preparing: ["準備中", "warn"],
	playing: ["再生中", "ok"],
	paused: ["一時停止中", "warn"],
	recovering: ["回復中", "warn"],
	busy: ["応答待ち", "warn"],
};

const state = { csrf: null, overview: null, fetchedAt: 0, online: true, restarting: false, timer: 0, cards: new Map(), view: "", leaveView: null };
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

/** API を呼ぶ。body があれば POST。失敗は ApiFailure (つながらないときは status が 0)。 */
async function api(path, body) {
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
	const data = await response.json().catch(() => ({}));
	if (response.status === 401 && path !== "/api/login") showLogin();
	if (!response.ok) throw new ApiFailure(response.status, data.error ?? "操作に失敗しました。状態の表示で確かめてください", data.key);
	return data;
}

/** 画面の隅に知らせを出す。 */
function toast(text, bad = false) {
	const node = el("div", { class: bad ? "toast bad" : "toast" }, text);
	$("toasts").append(node);
	setTimeout(() => node.remove(), TOAST_MS);
}

/** 失敗を知らせる。ログインの切れは、ログインの画面で分かるので出さない。 */
function report(error) {
	if (error instanceof ApiFailure && (error.status === 401 || error.status === 0)) return;
	toast(error.message, true);
	if (!(error instanceof ApiFailure)) console.error(error);
}

/** 押している間は二重に押せないようにして、非同期の処理を行うボタン。 */
function button(label, action, props = {}, name) {
	const node = el("button", { type: "button", ...props }, name ? icon(name) : null, el("span", {}, label));
	node.addEventListener("click", async () => {
		node.disabled = true;
		node.setAttribute("aria-busy", "true");
		try {
			await action();
		} catch (error) {
			report(error);
		} finally {
			node.disabled = false;
			node.removeAttribute("aria-busy");
		}
	});
	return node;
}

/** 窓を出し、押されたボタンの値を返す。Esc で閉じたら null。 */
function ask({ title, body = [], actions }) {
	const dialog = $("dialog");
	return new Promise((resolve) => {
		const form = el("form", { method: "dialog" },
			el("h2", { id: "dialog-title" }, title),
			...[body].flat(),
			el("div", { class: "actions" },
				el("button", { value: "", formNoValidate: true }, "キャンセル"),
				...actions.map(({ label, value, kind, disabled }) => el("button", { value, class: kind ?? "primary", disabled: disabled ?? false }, label))));
		dialog.replaceChildren(form);
		dialog.setAttribute("aria-labelledby", "dialog-title");
		dialog.returnValue = "";
		dialog.addEventListener("close", () => resolve(dialog.returnValue || null), { once: true });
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
		showApp(await api("/api/login", { password: $("password").value }));
	} catch (error) {
		$("login-error").textContent = error.message;
		$("password").select();
	} finally {
		submit.disabled = false;
	}
}

async function start() {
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
		renderTop();
		renderBanners();
		if (state.view === "guilds") renderGuilds();
	} catch (error) {
		report(error);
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

function renderBanners() {
	const banners = [];
	if (state.restarting) banners.push(el("div", { class: "banner" }, "再起動しています。戻るまでお待ちください"));
	else if (!state.online) banners.push(el("div", { class: "banner bad" }, "Bot に接続できません。再接続しています"));
	const overview = state.overview;
	if (overview?.rollback) {
		banners.push(el("div", { class: "banner bad" },
			el("span", {}, `保存した設定で起動できなかったため、前の設定に戻しました (${when(overview.rollback.at)})。理由: ${overview.rollback.reason}`),
			button("閉じる", async () => {
				await api("/api/config/rollback/dismiss", {});
				await poll();
			})));
	}
	if (overview?.unapplied && !state.restarting) {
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
		],
		actions: [{ label: "再起動する", value: "yes" }],
	});
	if (answer) await restartNow();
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
			$("banners").replaceChildren(el("div", { class: "banner bad" },
				el("span", {}, "再起動の後、画面に戻れません。Bot を動かしている PC の窓と logs のログを確かめてください"),
				el("button", { type: "button", onclick: () => location.reload() }, "もう一度つなぐ")));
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
	state.view = name;
	$("view").replaceChildren();
}

function route() {
	if (!state.csrf) return;
	const wanted = location.hash.slice(1);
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
	const now = [...$("view").children];
	// 並びが同じなら差し替えない (入力と開いた欄を保つ)
	if (now.length === nodes.length && nodes.every((node, at) => node === now[at])) return;
	$("view").replaceChildren(...(nodes.length ? nodes : [el("p", { class: "muted" }, "入っているサーバーがありません")]));
}

/** 1 秒ごとに、再生中の位置を手元で進める。 */
function tick() {
	for (const card of state.cards.values()) card.tick();
}

function guildCard(id) {
	let guild = null;
	const path = `/api/guilds/${id}`;
	const operate = async (body) => {
		const result = await api(`${path}/operate`, body);
		toast(result.message, result.outcome === "rejected");
		await poll();
	};

	const name = el("h2");
	const status = el("span", { class: "badge" });
	const place = el("span", { class: "muted" });
	const title = el("p", { class: "track-title" });
	const time = el("span", { class: "muted time" });
	const bar = el("progress", { max: 1, value: 0, "aria-label": "再生の位置" });
	const track = el("div", { class: "track" }, title, el("div", { class: "row spread" }, time), bar);
	const late = el("p", { class: "result" });

	const pause = button("一時停止", () => operate({ op: "pause" }), {}, "pause");
	const resume = button("再開", () => operate({ op: "resume" }), {}, "play");
	const skip = button("スキップ", () => operate({ op: "skip" }), {}, "skip");
	const loop = button("ループ", () => operate({ op: "loop" }), {}, "loop");
	const rejoin = button("再参加", () => operate({ op: "rejoin" }));
	const move = button("移動", () => chooseChannel("move"));
	const join = button("参加", () => chooseChannel("join"), { class: "primary" });
	const leave = button("退出", leaveGuild, {}, "leave");
	const level = el("output");
	const volume = el("input", {
		type: "range", min: 1, max: 200, step: 1, "aria-label": "音量",
		oninput: () => { level.textContent = `${volume.value}%`; },
		onchange: () => operate({ op: "volume", percent: Number(volume.value) }).catch(report),
	});

	const queue = pagedList("キュー", `${path}/queue`, (item, number, reload) => el("li", {},
		el("span", { class: "number" }, String(number)),
		el("span", { class: "grow" }, item.title, el("span", { class: "muted" }, ` ${duration(item.duration_secs)}${item.requester ? ` ・ ${item.requester}` : ""}`)),
		button("削除", async () => {
			await operate({ op: "remove", id: item.id });
			await reload();
		}, { "aria-label": `${item.title} をキューから削除` })), "キューに曲はありません");
	queue.tools.append(
		button("シャッフル", async () => {
			await operate({ op: "shuffle" });
			await queue.reload();
		}),
		button("すべて削除", async () => {
			const answer = await ask({ title: "キューの曲をすべて消しますか?", body: el("p", {}, "今流れている曲は消えません。消した曲は戻せません。"), actions: [{ label: "すべて消す", value: "yes", kind: "danger" }] });
			if (!answer) return;
			await operate({ op: "clear" });
			await queue.reload();
		}, { class: "danger" }));
	const past = pagedList("履歴", `${path}/history`, (item) => el("li", {},
		el("span", { class: "grow" }, item.title, el("span", { class: "muted" }, ` ${duration(item.duration_secs)}${item.requester ? ` ・ ${item.requester}` : ""}`)),
		el("span", { class: "muted" }, when(item.played_at))), "履歴はありません");
	const settings = guildSettings(path);

	const node = el("section", { class: "panel guild" },
		el("div", { class: "row spread" }, name, el("div", { class: "row" }, place, status)),
		track,
		el("div", { class: "row" }, pause, resume, skip, loop, el("label", { class: "volume" }, "音量", volume, level)),
		el("div", { class: "row" }, join, rejoin, move, leave),
		late, queue.node, past.node, settings);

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
		if (answer) await operate({ op: "leave", keep_queue: answer === "keep" });
	}

	async function chooseChannel(op) {
		const [channels, own] = await Promise.all([api(`${path}/channels`), api(`${path}/settings`)]);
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
		if (!answer) return;
		if (text) localStorage.setItem(remembered, text.value);
		await operate(op === "join" ? { op, voice: voice.value, text: text.value } : { op, voice: voice.value });
	}

	function showTime() {
		const playing = guild.track;
		if (!playing) return;
		const passed = guild.state === "playing" && playing.started ? (Date.now() - state.fetchedAt) / 1000 : 0;
		const at = Math.min(playing.position_secs + passed, playing.duration_secs ?? Infinity);
		time.textContent = playing.started ? `${duration(at)} / ${duration(playing.duration_secs)}` : "準備しています";
		bar.hidden = !playing.duration_secs;
		bar.value = playing.duration_secs ? at / playing.duration_secs : 0;
	}

	function update(next) {
		const before = guild;
		guild = next;
		name.textContent = guild.name;
		badge(status, ...(guild.lingering ? ["次の曲を待っています", ""] : STATES[guild.state] ?? [guild.state, ""]));
		place.textContent = guild.voice ? `${guild.voice.name} (${guild.voice.listeners}人)` : "";
		track.hidden = !guild.track;
		title.textContent = guild.track?.title ?? "";
		showTime();
		const idle = guild.state === "idle";
		const busy = guild.state === "busy";
		pause.hidden = guild.state !== "playing";
		resume.hidden = guild.state !== "paused";
		skip.hidden = !guild.track || guild.state === "recovering";
		join.hidden = !idle || !guild.queue;
		rejoin.hidden = move.hidden = !["playing", "paused", "preparing"].includes(guild.state);
		leave.hidden = idle || busy;
		loop.classList.toggle("on", Boolean(guild.loop));
		loop.setAttribute("aria-pressed", String(Boolean(guild.loop)));
		if (document.activeElement !== volume) {
			volume.value = guild.volume_percent ?? 100;
			level.textContent = `${volume.value}%`;
		}
		const result = guild.last_result;
		const fresh = result && Date.now() / 1000 - result.at < LATE_RESULT_SECS;
		late.hidden = !fresh;
		late.className = `result ${result?.ok ? "ok" : "bad"}`;
		late.textContent = fresh ? result.message : "";
		queue.count(guild.queue ?? 0);
		if (before && (before.queue !== guild.queue || before.track?.title !== guild.track?.title)) {
			queue.refresh();
			past.refresh();
		}
	}
	return { node, update, tick: showTime };
}

/** 開いたときに読み、50 件ずつ送る一覧。 */
function pagedList(label, path, row, empty) {
	const summary = el("summary", {}, label);
	const list = el("ul", { class: "list" });
	const range = el("span", { class: "muted" });
	const tools = el("div", { class: "row" });
	let offset = 0;
	const back = button("前へ", () => load(offset - page));
	const next = button("次へ", () => load(offset + page));
	let page = 50;
	const node = el("details", { ontoggle: () => { if (node.open) load(0).catch(report); } }, summary,
		el("div", { class: "stack" }, tools, list, el("div", { class: "row" }, back, next, range)));

	async function load(from) {
		const data = await api(`${path}?offset=${Math.max(0, from)}`);
		if (!data.items.length && data.total && data.offset) return load(data.offset - data.page);
		({ offset, page } = data);
		list.replaceChildren(...data.items.map((item, at) => row(item, offset + at + 1, () => load(offset))));
		if (!data.items.length) list.append(el("li", { class: "muted" }, empty));
		back.hidden = offset === 0;
		next.hidden = offset + data.items.length >= data.total;
		range.textContent = data.total ? `${offset + 1}〜${offset + data.items.length} / ${data.total}` : "";
		tools.hidden = !data.total;
	}
	return {
		node, tools,
		reload: () => load(offset),
		refresh: () => { if (node.open) load(offset).catch(report); },
		count: (n) => { summary.textContent = `${label} ${n}曲`; },
	};
}

function guildSettings(path) {
	const body = el("div", { class: "stack" });
	const save = async (item, value) => {
		toast((await api(`${path}/settings`, { item, value })).message);
		await load();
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
		const lang = el("select", { "aria-label": "表示言語", onchange: () => save("lang", lang.value).catch(report) },
			el("option", { value: "ja" }, "日本語"), el("option", { value: "en" }, "English"));
		lang.value = own.lang;
		const admin = el("input", { inputMode: "numeric", pattern: "[0-9]{17,20}", placeholder: "ユーザー ID", "aria-label": "Bot 管理者にするユーザーの ID", required: true });
		body.replaceChildren(
			number("キューの最大曲数", "queue_limit", own.queue_limit, 1, own.queue_limit_max, "曲"),
			number("プレイリストから追加する曲数", "playlist_limit", own.playlist_limit, 1, own.playlist_limit_max, "曲"),
			number("自動退出までの秒数 (0 で退出しない)", "alone_timeout_secs", own.alone_timeout_secs, 0, own.alone_timeout_max_secs, "秒"),
			el("div", { class: "field" }, el("p", { class: "name" }, "表示言語"), el("div", { class: "control" }, lang)),
			el("div", { class: "field" }, el("p", { class: "name" }, "Bot 管理者"), el("div", { class: "stack" },
				el("ul", { class: "list" }, own.admins.map((user) => el("li", {}, el("span", { class: "grow" }, user.name ?? user.id),
					button("外す", () => save("admin_remove", user.id), { "aria-label": `${user.name ?? user.id} を Bot 管理者から外す` })))),
				el("div", { class: "control" }, admin, button("追加", async () => {
					if (admin.reportValidity()) await save("admin_add", admin.value.trim());
				})))));
	}
	const node = el("details", { ontoggle: () => { if (node.open) load().catch(report); } }, el("summary", {}, "サーバーの設定"), body);
	return node;
}

// ---- 設定 ----

let config = null;
const configDirty = () => Boolean(config && Object.keys(config.changes).length);

async function openConfig() {
	const view = $("view");
	view.append(el("p", { class: "muted" }, "読み込んでいます"));
	const warn = (event) => { if (configDirty()) event.preventDefault(); };
	window.addEventListener("beforeunload", warn);
	state.leaveView = () => {
		window.removeEventListener("beforeunload", warn);
		config = null;
	};
	try {
		const data = await api("/api/config");
		if (state.view === "config") renderConfig(data);
	} catch (error) {
		view.replaceChildren(el("p", { class: "error" }, error.message));
	}
}

function renderConfig(data) {
	config = { hash: data.hash, changes: {}, fields: new Map() };
	const count = el("span");
	const review = button("確認へ", () => reviewChanges(), { class: "primary" });
	const undo = button("変更を取り消す", () => renderConfig(data));
	const bar = el("div", { class: "savebar", hidden: true }, count, el("div", { class: "row" }, undo, review));
	config.refresh = () => {
		const size = Object.keys(config.changes).length;
		bar.hidden = !size;
		count.textContent = `${size} 項目を変更しています`;
	};
	const panel = (section) => {
		const fields = section.items.map((item) => configField(item));
		return section.advanced
			? el("details", { class: "panel" }, el("summary", {}, section.label), ...fields)
			: el("section", { class: "panel" }, el("h2", {}, section.label), ...fields);
	};
	$("view").replaceChildren(
		el("p", { class: "muted" }, "変更は、保存した後に Bot を再起動すると反映されます。サーバーごとの設定は「サーバー」の画面で変えられます。"),
		...data.sections.filter((section) => !section.advanced).map(panel),
		el("h2", {}, "詳細 (ふだんは変えなくてよい項目)"),
		...data.sections.filter((section) => section.advanced).map(panel),
		configHistory(), bar);
}

function configField(item) {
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
		if (now === value) delete config.changes[key];
		else config.changes[key] = now;
		node.classList.toggle("changed", now !== value);
		config.refresh();
	});
	config.fields.set(key, { input, error });
	return node;
}

function changeTable(changes) {
	return el("div", { class: "scroll" }, el("table", {},
		el("thead", {}, el("tr", {}, el("th", {}, "項目"), el("th", {}, "前"), el("th", {}, "後"))),
		el("tbody", {}, changes.map((change) => el("tr", {},
			el("td", {}, change.label, el("br"), el("span", { class: "muted" }, change.applied ? change.key : `${change.key} (戻しません)`)),
			el("td", {}, shown(change.before)), el("td", {}, shown(change.after)))))));
}

/** 誤りのある項目を示す。 */
function showConfigError(error) {
	const field = config?.fields.get(error.key);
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
		await restartNow();
		return;
	}
	toast("保存しました。再起動すると反映されます");
	openView("config");
	await openConfig();
	await poll();
}

function saveActions() {
	const actions = [{ label: "保存だけ", value: "save", kind: "" }];
	if (state.overview?.can_restart) actions.push({ label: "保存して再起動", value: "restart" });
	return actions;
}

async function reviewChanges() {
	const { hash, changes, fields } = config;
	for (const [key, { input }] of fields) {
		if (key in changes && !input.validity.valid) {
			showConfigError(new ApiFailure(422, input.validationMessage, key));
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
		const answer = await ask({ title: "この内容で保存しますか?", body: changeTable(preview.changes), actions: saveActions() });
		if (!answer) return;
		await api("/api/config/save", { hash, changes });
		await afterSave(answer);
	} catch (error) {
		showConfigError(error);
	}
}

function configHistory() {
	const list = el("ul", { class: "list" });
	async function load() {
		const { items } = await api("/api/config/history");
		list.replaceChildren(...items.map((item) => el("li", {},
			el("span", { class: "grow" }, item.at, item.failed ? el("span", { class: "error" }, " 起動できなかった設定") : null),
			button("この内容へ戻す", async () => {
				const { changes } = await api("/api/config/history/preview", { name: item.name });
				const usable = changes.some((change) => change.applied);
				const answer = await ask({
					title: `${item.at} の内容へ戻しますか?`,
					body: changes.length ? changeTable(changes) : el("p", {}, "今の設定と同じです。"),
					actions: usable ? saveActions() : [],
				});
				if (!answer) return;
				await api("/api/config/history/restore", { name: item.name, hash: config.hash });
				await afterSave(answer);
			}))));
		if (!items.length) list.append(el("li", { class: "muted" }, "履歴はありません"));
	}
	const node = el("details", { class: "panel", ontoggle: () => { if (node.open) load().catch(report); } },
		el("summary", {}, "設定の履歴"), el("p", { class: "muted" }, "画面から保存する前の内容です。新しい 30 件を残します。"), list);
	return node;
}

// ---- ログ ----

async function openLogs() {
	const date = el("select", { "aria-label": "日付" });
	const level = el("select", { "aria-label": "表示する行" },
		el("option", { value: "" }, "すべて"), el("option", { value: "WARN" }, "警告とエラー"), el("option", { value: "ERROR" }, "エラーだけ"));
	const word = el("input", { type: "search", placeholder: "文字で絞り込む", "aria-label": "文字で絞り込む" });
	const auto = el("input", { type: "checkbox" });
	const log = el("pre", { class: "log", tabIndex: 0 });
	const note = el("p", { class: "muted" });
	let lines = [];
	let timer = 0;
	const kind = (line) => (/\sERROR\s/.test(line) ? "ERROR" : /\sWARN\s/.test(line) ? "WARN" : "");
	const draw = () => {
		const wanted = lines.filter((line) => (!level.value || kind(line) === level.value || (level.value === "WARN" && kind(line) === "ERROR")) && line.toLowerCase().includes(word.value.toLowerCase()));
		const atEnd = log.scrollHeight - log.scrollTop - log.clientHeight < 40;
		log.replaceChildren(...wanted.map((line) => el("span", { class: { ERROR: "bad", WARN: "warn" }[kind(line)] ?? "" }, `${line}\n`)));
		note.textContent = `末尾の ${lines.length} 行のうち ${wanted.length} 行`;
		if (atEnd) log.scrollTop = log.scrollHeight;
	};
	const load = async () => {
		if (!date.value) return;
		({ lines } = await api(`/api/logs?date=${encodeURIComponent(date.value)}`));
		draw();
	};
	const loop = async () => {
		if (auto.checked && !document.hidden) await load().catch(report);
		timer = setTimeout(loop, LOG_POLL_MS);
	};
	state.leaveView = () => clearTimeout(timer);
	date.addEventListener("change", () => load().catch(report));
	level.addEventListener("change", draw);
	word.addEventListener("input", draw);
	$("view").append(el("section", { class: "panel stack" }, el("div", { class: "row" }, date, level, word,
		el("label", { class: "row" }, auto, "自動で更新"), button("更新", load)), note, log));
	try {
		const { dates } = await api("/api/logs/dates");
		date.append(...dates.map((day) => el("option", { value: day }, day)));
		if (!dates.length) note.textContent = "ログはありません";
		await load();
		log.scrollTop = log.scrollHeight;
	} catch (error) {
		report(error);
	}
	if (state.view === "logs") timer = setTimeout(loop, LOG_POLL_MS);
}

// ---- 状態 ----

async function openStatus() {
	const facts = el("dl", { class: "facts" });
	const audit = el("tbody");
	const load = async () => {
		const [now, { entries }] = await Promise.all([api("/api/status"), api("/api/audit")]);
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
		audit.replaceChildren(...entries.map((entry) => el("tr", {},
			el("td", {}, entry.at), el("td", {}, entry.ip), el("td", {}, entry.action),
			el("td", {}, state.overview?.guilds.find((guild) => guild.id === entry.target)?.name ?? entry.target),
			el("td", {}, el("span", { class: `badge ${entry.ok ? "ok" : "bad"}` }, entry.ok ? "成功" : "失敗"), " ", entry.detail))));
	};
	$("view").append(
		el("section", { class: "panel stack" }, el("div", { class: "row spread" }, el("h2", {}, "Bot の状態"), button("更新", load)), facts),
		el("section", { class: "panel stack" }, el("h2", {}, "操作の記録"), el("div", { class: "scroll" }, el("table", {},
			el("thead", {}, el("tr", {}, ["日時", "接続元", "操作", "対象", "結果"].map((name) => el("th", {}, name)))), audit))));
	await load().catch(report);
}

start();
