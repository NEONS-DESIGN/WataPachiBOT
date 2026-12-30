// 設定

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
	const toTop = plainButton("上へ戻る", "up", {
		id: "to-top", hidden: true,
		onclick: () => {
			window.scrollTo({ top: 0 });
			// ボタンが隠れてもキーボードの位置を失わないように、目次へ移す
			document.querySelector(".toc a")?.focus({ preventScroll: true });
		},
	});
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
