// 起動。ほかのファイルの後に読む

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

start();
