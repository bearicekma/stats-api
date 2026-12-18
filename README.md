# stats-api

## 認証

統計データの取得は認証不要です。次の機能は、ヘッダー `X-API-Key` にAPIキーが必要です。

- `POST /ocr`、`POST /ocr/to_xlsx`
- `POST /transcribe`、`POST /transcribe/summarize`、`GET /transcribe/history`、`GET /transcribe/history/{filename}`
- `POST /drive_rename/run`、`GET /drive_rename/files`、`POST /drive_rename/favorite`

キーは GitHub Secrets の `STATS_API_KEY` に登録します（未登録の間、上の機能は 503 を返します）。
Cloud Scheduler から上の機能を呼ぶジョブには、同じキーのヘッダーを設定してください。
