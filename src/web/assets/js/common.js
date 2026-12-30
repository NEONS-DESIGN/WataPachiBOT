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

/** 文字と、name があればアイコンを並べたボタン。 */
function plainButton(label, name, props = {}) {
	return el("button", { type: "button", ...props }, name ? icon(name) : null, el("span", {}, label));
}

/**
 * 押している間は二重に押せないようにして、非同期の処理を行うボタン。
 * disabled にするとキーボードの位置が失われるため、aria-disabled で示して押しても何もしない。
 */
function button(label, action, props = {}, name) {
	const node = plainButton(label, name, props);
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
