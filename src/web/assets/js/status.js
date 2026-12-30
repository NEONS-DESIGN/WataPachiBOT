// 状態と操作の記録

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
