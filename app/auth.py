# 非公開機能（OCR・文字起こし・Drive リネーム）のAPIキー認証
#  - 呼び出し側は、リクエストヘッダー X-API-Key にキーを付ける
#  - 正しいキーは環境変数 STATS_API_KEY で設定する（GitHub Secrets → deploy.yml 経由）
#  - 未設定のときは誰も使えない状態にする（設定漏れで公開されるのを防ぐため）

import os
import hmac
from fastapi          import HTTPException, Security
from fastapi.security import APIKeyHeader

# auto_error=False：ヘッダーがないときのエラーも、下の関数でまとめて返す
_api_key_header = APIKeyHeader(name="X-API-Key", auto_error=False)


def require_api_key(key: str | None = Security(_api_key_header)) -> None:
    # 正しいキーが付いていなければエラーを返す（各エンドポイントの dependencies に指定する）
    expected = os.environ.get("STATS_API_KEY", "").strip()
    if not expected:
        raise HTTPException(status_code=503, detail="STATS_API_KEY が未設定のため利用できません")

    # compare_digest：文字列の一致度から正解を推測されないようにする比較
    if not hmac.compare_digest((key or "").encode(), expected.encode()):
        raise HTTPException(status_code=401, detail="APIキーが必要です（ヘッダー X-API-Key）")
