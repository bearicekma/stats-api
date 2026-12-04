# 目的：12月4日の夜間収集がどこまで進んだかを確認する（GCS を読むだけで書き込まない）
# 内容：直近の一覧キャッシュの件数、12月ファイルの取得日別件数、今日の一覧のうち未取得の件数を表示する

import io
import os
import re

import pandas as pd
from google.cloud import storage

bucket = storage.Client().bucket(os.environ.get("GCS_BUCKET_NAME", "stats-api-491107-data"))
digits = lambda s: re.sub(r"\D", "", str(s))

lists = sorted(bucket.list_blobs(prefix="hellowork/_list/"), key=lambda b: b.name)[-6:]
for b in lists:
    l = pd.read_parquet(io.BytesIO(b.download_as_bytes()))
    print(f"{b.name}: 一覧 {len(l)}件 / 種別 {l['kind'].value_counts().to_dict()} / 作成 {b.time_created.astimezone().strftime('%m-%d %H:%M')} UTC")

for m in ["202611", "202612"]:
    blob = bucket.blob(f"hellowork/kyujin/{m}.parquet")
    if not blob.exists():
        print(m, "なし"); continue
    blob.reload()
    df = pd.read_parquet(io.BytesIO(blob.download_as_bytes()), columns=["求人番号", "取得日", "求人種別"])
    print(f"{m}: {len(df)}件 / 更新 {blob.updated.strftime('%m-%d %H:%M')} UTC / 取得日別(直近7日):", df["取得日"].astype(str).value_counts().sort_index().tail(7).to_dict())

today = bucket.blob("hellowork/_list/20261204.parquet")
if today.exists():
    l = pd.read_parquet(io.BytesIO(today.download_as_bytes()))
    saved = set()
    for m in ["202611", "202612"]:
        b = bucket.blob(f"hellowork/kyujin/{m}.parquet")
        if b.exists():
            saved |= set(pd.read_parquet(io.BytesIO(b.download_as_bytes()), columns=["求人番号"])["求人番号"].map(digits))
    rest = l[~l["kjno"].isin(saved)]
    print(f"今日の一覧 {len(l)}件のうち未取得 {len(rest)}件 / 種別 {rest['kind'].value_counts().to_dict()}")
else:
    print("今日（12/04）の一覧キャッシュはありません → 今夜は一覧の取得段階で失敗している")
