// 画面の切り替え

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
