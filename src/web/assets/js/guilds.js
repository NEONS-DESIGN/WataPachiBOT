// サーバーの一覧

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
	const more = plainButton("詳細", "more", { class: "more", "aria-haspopup": "dialog", onclick: () => openDetail(id) });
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
