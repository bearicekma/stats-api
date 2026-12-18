// APIキー付きで fetch する共通関数（ocr / transcribe / drive_files の各画面で使う）
// キーは初回に入力してもらい、このブラウザにだけ保存する
const API_KEY_STORAGE = "stats_api_key";

async function authFetch(url, options = {}) {
  let retry = false;
  while (true) {
    const key     = localStorage.getItem(API_KEY_STORAGE) || "";
    const headers = { ...(options.headers || {}), "X-API-Key": key };
    const res     = await fetch(url, { ...options, headers });

    // サーバー側でキーが未設定
    if (res.status === 503) {
      const body = await res.clone().json().catch(() => ({}));
      throw new Error(body.detail || "サーバーが一時的に利用できません");
    }
    if (res.status !== 401) return res;

    // キーが未入力、または間違っているので入力してもらう
    const input = prompt(retry || key ? "APIキーが違います。もう一度入力してください" : "APIキーを入力してください");
    if (!input || !input.trim()) throw new Error("APIキーが必要です");
    // 半角英数記号以外はヘッダーで送れないので、保存せずに知らせる
    if (!/^[\x21-\x7e]+$/.test(input.trim())) throw new Error("APIキーは半角の英数字・記号で入力してください");
    localStorage.setItem(API_KEY_STORAGE, input.trim());
    retry = true;
  }
}
