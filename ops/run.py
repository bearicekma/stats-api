# 目的：12月4日夜の hellowork 収集エラーの詳細を Cloud Run のログで確認する（読み取りのみ）
# 内容：20:00〜21:50 JST の hellowork 関連ログと、/collect?target=hellowork のリクエスト結果を表示する

import os
import subprocess

key = os.environ["GOOGLE_APPLICATION_CREDENTIALS"]
subprocess.run(["gcloud", "auth", "activate-service-account", f"--key-file={key}", "--quiet"], check=True, capture_output=True)

def read(flt, limit=60):
    r = subprocess.run(["gcloud", "logging", "read", flt, "--project=stats-api-491107", f"--limit={limit}", "--order=asc",
                        "--format=value(timestamp,httpRequest.status,httpRequest.latency,textPayload)"], capture_output=True, text=True)
    print((r.stdout or "").strip()[-6000:] or "(なし)", (r.stderr or "").strip()[-400:])

base = 'resource.type="cloud_run_revision" AND timestamp>="2026-12-04T10:55:00Z" AND timestamp<="2026-12-04T12:50:00Z"'
print("== hellowork を含むログ ==")
read(base + ' AND textPayload:"hellowork"')
print("== /collect のリクエスト ==")
read(base + ' AND httpRequest.requestUrl:"target=hellowork"')
print("== エラー・例外 ==")
read(base + ' AND severity>=ERROR', 40)
