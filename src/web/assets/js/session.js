// 接続、ログイン、一覧の更新、画面の上の知らせ、再起動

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
