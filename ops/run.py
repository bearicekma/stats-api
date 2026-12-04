# 目的：ハローワーク夜間収集を一時停止する（12月4日夜から Cloud Run のアクセスが 403 で拒否されているため）
# 内容：Cloud Scheduler のジョブ hellowork-collect を pause し、停止後の状態を表示する（再開は resume）

import os
import subprocess

key = os.environ["GOOGLE_APPLICATION_CREDENTIALS"]
subprocess.run(["gcloud", "auth", "activate-service-account", f"--key-file={key}", "--quiet"], check=True, capture_output=True)
common = ["--project=stats-api-491107", "--location=asia-northeast1"]

r = subprocess.run(["gcloud", "scheduler", "jobs", "pause", "hellowork-collect", *common, "--quiet"], capture_output=True, text=True)
print("pause exit:", r.returncode, (r.stderr or "").strip()[-400:])
d = subprocess.run(["gcloud", "scheduler", "jobs", "describe", "hellowork-collect", *common, "--format=value(state,schedule,timeZone)"], capture_output=True, text=True)
print("describe:", d.stdout.strip(), (d.stderr or "").strip()[-300:])
