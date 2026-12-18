# 目的：/drive_rename/ を呼ぶ Cloud Scheduler のジョブに、APIキーのヘッダーを追加する（APIキー認証の導入に合わせた設定）
# 内容：ジョブ一覧から対象を探し、ヘッダー X-API-Key を設定する。キーの値は出力しない
#       （対象がなければ何も変更しない。ほかのヘッダーや実行時刻は変えない）

import json
import os
import subprocess
import sys

api_key = os.environ.get("STATS_API_KEY", "").strip()
if not api_key:
    sys.exit("STATS_API_KEY が GitHub Secrets に未登録のため中止しました（変更なし）")

key = os.environ["GOOGLE_APPLICATION_CREDENTIALS"]
subprocess.run(["gcloud", "auth", "activate-service-account", f"--key-file={key}", "--quiet"], check=True, capture_output=True)
common = ["--project=stats-api-491107", "--location=asia-northeast1"]

# ジョブ一覧を取得する
r = subprocess.run(["gcloud", "scheduler", "jobs", "list", *common, "--format=json"], capture_output=True, text=True)
if r.returncode != 0:
    sys.exit("ジョブ一覧を取得できませんでした: " + (r.stderr or "").strip()[-300:])
jobs    = json.loads(r.stdout or "[]")
targets = [j["name"].split("/")[-1] for j in jobs if "/drive_rename/" in j.get("httpTarget", {}).get("uri", "")]
print(f"ジョブ数: {len(jobs)} / 対象: {targets or 'なし'}")

# 対象のジョブにヘッダーを追加する（失敗時もキーが出力されないよう、伏せ字にして表示する）
failed = False
for name in targets:
    u = subprocess.run(["gcloud", "scheduler", "jobs", "update", "http", name, *common,
                        f"--update-headers=X-API-Key={api_key}", "--quiet"], capture_output=True, text=True)
    ok = u.returncode == 0
    failed = failed or not ok
    print(f"{name}: {'設定しました' if ok else '失敗 ' + (u.stderr or '').replace(api_key, '***').strip()[-300:]}")
sys.exit(1 if failed else 0)
