// ログ

/** 前の行の並びの先頭をいくつ捨てれば、後の並びの頭に重なるか。重ならなければ -1。 */
function droppedLines(before, after) {
	for (let drop = 0; drop < before.length; drop += 1) {
		const kept = before.length - drop;
		if (kept <= after.length && before[drop] === after[0] && before.every((line, at) => at < drop || line === after[at - drop])) return drop;
	}
	return -1;
}

/**
 * ログの行を出す欄。matches は行 ({ line, kind }) を出すかどうか、counted は全体と出した行の数を受け取る関数。
 * apply で行の並びを替え、filter で条件を当て直す。
 */
function logView(matches, counted) {
	const log = el("pre", { class: "log", tabIndex: 0, "aria-label": "ログの本文" });
	const jump = plainButton("最新へ", "down", { class: "jump", hidden: true, onclick: () => { toEnd(); log.focus(); } });
	let rows = []; // 出している行。{ line, kind, node }
	const kindOf = (line) => (/\sERROR\s/.test(line) ? "ERROR" : /\sWARN\s/.test(line) ? "WARN" : "");
	const atEnd = () => log.scrollHeight - log.scrollTop - log.clientHeight < LOG_END_PX;
	const showJump = () => { jump.hidden = atEnd(); };
	const toEnd = () => {
		log.scrollTop = log.scrollHeight;
		showJump();
	};
	/** 条件に合う行だけを出す。 */
	const filter = () => {
		const stick = atEnd();
		let count = 0;
		for (const row of rows) {
			const wanted = matches(row);
			row.node.hidden = !wanted;
			if (wanted) count += 1;
		}
		counted(rows.length, count);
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
	log.addEventListener("scroll", showJump);
	return { node: el("div", { class: "log-box" }, log, jump), apply, filter, atEnd };
}

/** ログの画面。日付と水準と文字で絞り、開いている間は自動で更新する。 */
async function openLogs() {
	const date = el("select", { "aria-label": "日付" });
	const level = el("select", { "aria-label": "表示する行" },
		el("option", { value: "" }, "すべて"), el("option", { value: "WARN" }, "警告とエラー"), el("option", { value: "ERROR" }, "エラーだけ"));
	const word = el("input", { type: "search", placeholder: "文字で絞り込む", "aria-label": "文字で絞り込む" });
	const auto = el("input", { type: "checkbox", checked: true });
	const note = el("p", { class: "muted" });
	const view = logView(
		({ line, kind }) => (!level.value || kind === "ERROR" || kind === level.value) && line.toLowerCase().includes(word.value.toLowerCase()),
		(total, count) => { note.textContent = `末尾の ${total} 行のうち ${count} 行`; });
	let latest = true; // 一番新しい日付を選んでいるか
	let open = true;
	let timer = 0;
	const load = async () => {
		const wanted = date.value;
		if (!wanted) return;
		const { lines } = await api(`/api/logs?date=${encodeURIComponent(wanted)}`);
		// 読んでいる間に日付が替わったら、古い方の返事は捨てる
		if (open && date.value === wanted) view.apply(lines);
	};
	/** 日付の一覧を読む。一番新しい日の末尾を見ているときは、日が替わったら新しい日へ移る。 */
	const loadDates = async () => {
		const { dates } = await api("/api/logs/dates");
		const known = new Set([...date.options].map((option) => option.value));
		const chosen = date.value;
		date.prepend(...dates.filter((day) => !known.has(day)).map((day) => el("option", { value: day }, day)));
		date.value = latest && view.atEnd() ? dates[0] ?? "" : chosen;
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
	date.addEventListener("change", () => {
		latest = date.selectedIndex === 0;
		load().catch(report);
	});
	level.addEventListener("change", view.filter);
	word.addEventListener("input", view.filter);
	$("view").append(el("section", { class: "panel stack" }, el("div", { class: "row" }, date, level, word,
		el("label", { class: "row" }, auto, "自動で更新"), button("更新", refresh)), note, view.node));
	try {
		await refresh();
	} catch (error) {
		report(error);
	}
	if (open) timer = setTimeout(loop, LOG_POLL_MS);
}
