# Protection Gateway — Neon 雙閘自動監測系統

本專案將 **第一道閘（全美股普通股 52W 新高/新低 MBG Ratio）** 與 **第二道閘（強勢股相對表現 Spread）** 全面自動化：

`Polygon.io (免費版) → Neon Postgres → GitHub Actions → dashboard_data.json → GitHub Pages (index.html)`

## 5 分鐘上線步驟（全程網頁操作，免打 Git 指令）

1. **建立 Repo**：在 GitHub 建立名為 `protection-gateway` 的 **Public** Repository。
2. **上傳檔案**：將本壓縮包解壓後的全部檔案（含 `index.html`、`dashboard_data.json`、三個 `.py`、`requirements.txt`）拖曳上傳至 Repo 根目錄。
   - 若網頁上傳略過隱藏資料夾 `.github`，可按 **Add file → Create new file**，輸入 `.github/workflows/sync_gates.yml` 並貼上壓縮包內同名檔案的內容。
3. **填入 Secrets**：前往 **Settings → Secrets and variables → Actions → New repository secret**，新增：
   - `POLYGON_API_KEY`：你的 Polygon.io API Key
   - `NEON_DATABASE_URL`：你的 Neon Postgres 連線字串（`postgresql://...`）
4. **開啟寫入權限**：前往 **Settings → Actions → General → Workflow permissions**，勾選 **Read and write permissions** 並儲存。
5. **開啟免費網頁**：前往 **Settings → Pages**，將 Branch 設為 `main`、資料夾為 `/ (root)` 並儲存，約 1 分鐘後即可打開專屬 Web App 網址。

## 首次初始化（在 GitHub Actions 頁面一鍵完成）

前往 Repo 頂部的 **Actions → Sync Dual Gates → Run workflow**：
1. 第一次選擇 **`import_legacy`**（約 15 秒）：將 2023–2026 年歷史數據匯入 Neon，建立完整 3 年 P05 門檻線。
2. 第二次選擇 **`backfill_1y`**（Polygon 免費版約需 55 分鐘，掛在雲端自動跑即可）：補齊近一年全美股普通股日線底表。
3. 完成後系統會於**逢美股交易日晚上 22:30 ET** 自動執行 `daily_sync` 並更新網頁。
