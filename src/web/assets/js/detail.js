// サーバーの詳細の窓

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
	const move = button("移動", () => chooseChannel(id, "move"));
	const join = button("参加", () => chooseChannel(id, "join"), { class: "primary" });
	const leave = button("退出", () => leaveGuild(id), {}, "leave");
	const volume = volumeControl((percent) => operate({ op: "volume", percent }));

	const queue = queueList(id, path);
	const past = historyList(path);
	const settings = guildSettings(path);
	const tabs = tabView("サーバーの詳細の切り替え", [
		{ label: "キュー", node: queue.node, load: queue.load },
		{ label: "履歴", node: past.node, load: past.load },
		{ label: "設定", node: settings.node, load: settings.load },
	]);

	const close = plainButton("閉じる", "close", { onclick: closeDetail });
	const node = el("div", { class: "detail" },
		el("div", { class: "detail-top" },
			el("div", { class: "detail-head" }, el("div", { class: "detail-name" }, basics.name, basics.status), close),
			offline, basics.place, basics.track,
			el("div", { class: "row" }, basics.transport, loop, join, rejoin, move, leave),
			volume.node, basics.late, live),
		tabs.bar, ...tabs.panels);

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

/** キューを残すか選んでから退出する。 */
async function leaveGuild(id) {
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
	if (answer === "keep" || answer === "clear") await operateGuild(id, { op: "leave", keep_queue: answer === "keep" });
}

/** 通話を選んで、参加 (op が join) か移動 (move) をする。 */
async function chooseChannel(id, op) {
	const path = `/api/guilds/${id}`;
	const [channels, own] = await Promise.all([api(`${path}/channels`), api(`${path}/settings`)]);
	// 読んでいる間に詳細を閉じたら出さない
	if (state.detail?.id !== id) return;
	const canBeAlone = own.alone_timeout_secs === 0;
	const remembered = `notice-channel-${id}`;
	const voice = el("select", { required: true }, channels.voice.map((channel) => el("option", {
		value: channel.id,
		disabled: (channel.listeners === 0 && !canBeAlone) || channel.id === findGuild(id)?.voice?.id,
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
	await operateGuild(id, op === "join" ? { op, voice: voice.value, text: text.value } : { op, voice: voice.value });
}

/** 一覧の行に出す、曲名と長さと依頼者。 */
function trackLabel(item) {
	return el("span", { class: "grow" }, item.title, el("span", { class: "muted" }, ` ${duration(item.duration_secs)}${item.requester ? ` ・ ${item.requester}` : ""}`));
}

/** 詳細のキューの一覧。曲の削除、シャッフル、全件の削除ができる。 */
function queueList(id, path) {
	/** キューを変える操作。状態の更新が曲数の変化に気付いて一覧を読み直したら、ここでは重ねて読まない。 */
	const changeQueue = async (body) => {
		await sendOperation(id, body);
		const turn = queue.turn();
		await poll();
		if (queue.turn() === turn) await queue.reload();
	};
	const queue = pagedList("キュー", `${path}/queue`, (item, number) => el("li", {},
		el("span", { class: "number" }, String(number)),
		trackLabel(item),
		button("削除", () => changeQueue({ op: "remove", id: item.id }), { "aria-label": `${item.title} をキューから削除` })), "キューに曲はありません");
	queue.tools.append(
		button("シャッフル", () => changeQueue({ op: "shuffle" })),
		button("すべて削除", async () => {
			const answer = await ask({ title: "キューの曲をすべて消しますか?", body: el("p", {}, "今流れている曲は消えません。消した曲は戻せません。"), actions: [{ label: "すべて消す", value: "yes", kind: "danger" }] });
			if (answer === "yes") await changeQueue({ op: "clear" });
		}, { class: "danger" }));
	return queue;
}

/** 詳細の再生履歴の一覧。 */
function historyList(path) {
	return pagedList("履歴", `${path}/history`, (item) => el("li", {},
		trackLabel(item),
		el("span", { class: "muted" }, when(item.played_at))), "履歴はありません");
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
