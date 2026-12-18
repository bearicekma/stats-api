# Stats API メインファイル

from fastapi           import FastAPI, BackgroundTasks
from fastapi.responses import JSONResponse, HTMLResponse, ORJSONResponse, Response
from fastapi.middleware.gzip import GZipMiddleware
from pathlib           import Path
from datetime          import datetime
from app.database      import get_stats
from app.collector     import (
    run_all_collections,
    run_d_kanko_collection,
    run_n_roudou_collection,
    run_enecho_collection,
    run_jma_collection,
    run_hellowork_collection,
)
from app.routers import estat, boj, eia, ndl, fred, d_kanko, n_roudou, enecho, jma, edinet, master, kabuka, ocr, transcribe, drive_rename, ipss, hellowork, chizai, zairyu
from app.mcp_server import mcp
import contextlib

# MCPのセッションマネージャをアプリのライフサイクルに接続する（Streamable HTTPで必須）
@contextlib.asynccontextmanager
async def lifespan(app: FastAPI):
    async with mcp.session_manager.run():
        yield


app = FastAPI(title="Stats API", default_response_class=ORJSONResponse, lifespan=lifespan)

# レスポンスをgzip圧縮する（1KB未満は対象外）
# compresslevel=3: 大量データのストリーミング時、圧縮CPUが送信律速になるのを避ける
# （レベル9比で圧縮率の劣化は数%、CPU負荷は約1/4〜1/5）
app.add_middleware(GZipMiddleware, minimum_size=1000, compresslevel=3)

# 各データソースのルーターを登録する
app.include_router(d_kanko.router)
app.include_router(estat.router)
app.include_router(boj.router)
app.include_router(eia.router)
app.include_router(ndl.router)
app.include_router(fred.router)
app.include_router(n_roudou.router)
app.include_router(enecho.router)
app.include_router(jma.router)
app.include_router(edinet.router)
app.include_router(master.router)
app.include_router(kabuka.router)
app.include_router(ocr.router)
app.include_router(transcribe.router)
app.include_router(drive_rename.router)
app.include_router(ipss.router)
app.include_router(hellowork.router)
app.include_router(chizai.router)
app.include_router(zairyu.router)

GUIDE_HTML = Path(__file__).parent / "templates" / "guide.html"
AUTH_JS    = Path(__file__).parent / "templates" / "auth.js"

COLLECTION_TARGETS = {
    "d_kanko":         run_d_kanko_collection,
    "n_roudou":        run_n_roudou_collection,
    "enecho_gasoline": run_enecho_collection,
    "jma_nagano":      run_jma_collection,
    "hellowork":       run_hellowork_collection,
}


@app.get("/")
def root():
    # 死活確認エンドポイント
    return {"status": "ok", "timestamp": str(datetime.now())}


@app.get("/guide", response_class=HTMLResponse)
def guide():
    # 利用者向けAPIガイドページを返す
    return HTMLResponse(GUIDE_HTML.read_text(encoding="utf-8"))


@app.get("/auth.js", include_in_schema=False)
def auth_js():
    # 各画面が共通で使うAPIキー入力用スクリプトを返す（キー自体は含まない）
    return Response(AUTH_JS.read_text(encoding="utf-8"), media_type="text/javascript")


@app.get("/stats/{collection_name}", summary="統計データ取得（汎用）")
def get_collection(collection_name: str):
    """
    GCSに保存された統計データを取得します。
    各データソース専用のエンドポイントが存在する場合はそちらを使用してください。
    """
    data = get_stats(collection_name)
    return {"collection": collection_name, "updated_at": str(datetime.now()), "count": len(data), "data": data}


@app.post("/collect", summary="データ収集トリガー")
async def trigger_collection(background_tasks: BackgroundTasks, target: str = None):
    """
    データ収集をバックグラウンドで開始します。

    **クエリパラメータ:**
    - `target` (任意) 収集対象を指定。省略時は全ソースを一括収集します

    **利用可能な target 値:**
    - `d_kanko` デジタル観光統計（毎月第2木曜）
    - `n_roudou` 長野労働局 求人統計（毎月末）
    - `enecho_gasoline` 資源エネルギー庁 ガソリン価格（毎週水曜、GitHub Actions経由）
    - `jma_nagano` 気象庁 長野県天気予報（毎朝6:00 JST）
    - `hellowork` ハローワーク 長野県新着求人（毎晩 20:00〜21:45 に15分おき・8回）

    **URL例:**
    - `/collect` 全ソース一括収集
    - `/collect?target=jma_nagano` 天気予報のみ収集
    """
    if target is None:
        background_tasks.add_task(run_all_collections)
        return {"message": "全データソースの収集を開始しました", "timestamp": str(datetime.now())}

    func = COLLECTION_TARGETS.get(target)
    if func is None:
        return JSONResponse(status_code=400, content={
            "error":   f"不正なtarget値: {target}",
            "hint":    f"有効な値: {', '.join(COLLECTION_TARGETS.keys())}",
            "example": "/collect?target=jma_nagano",
        })

    # jma_naganoは同期実行する。
    # GCS接続断に備えて関数内で最大約5.5分リトライするため、バックグラウンドではなく
    # リクエスト内で完走させ、結果に応じて200/500を返す（Cloud Run timeout / Scheduler
    # attempt-deadline を 600s に設定済み。失敗時メールは関数内で1通だけ送られる）。
    if target == "jma_nagano":
        count = await func()
        if count and count > 0:
            return {"message": f"{target} 収集成功", "count": count, "timestamp": str(datetime.now())}
        return JSONResponse(status_code=500, content={
            "error":     f"{target} 収集失敗（リトライ上限まで到達）",
            "timestamp": str(datetime.now()),
        })

    # hellowork も同期実行する（1回最大約8分。バックグラウンドだとレスポンス後にCPUが絞られ止まるため）。
    # 取得済み・休日の0件は正常。例外時は関数内でメール通知し None が返る。
    if target == "hellowork":
        count = await func()
        if count is not None:
            return {"message": f"{target} 収集成功", "count": count, "timestamp": str(datetime.now())}
        return JSONResponse(status_code=500, content={"error": f"{target} 収集失敗", "timestamp": str(datetime.now())})

    background_tasks.add_task(func)
    return {"message": f"{target} の収集を開始しました", "timestamp": str(datetime.now())}


# MCPサーバーのルートを登録する（エンドポイント: /mcp）
app.router.routes.extend(mcp.streamable_http_app().routes)
