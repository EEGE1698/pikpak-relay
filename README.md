# pikpak-relay

### PikPak 分享連結 → 分批轉存 → 串流到 Google Drive，確認傳完才記帳

![python](https://img.shields.io/badge/Python-3-3776ab) ![needs](https://img.shields.io/badge/needs-rclone-555) ![delete](https://img.shields.io/badge/PikPak%20copy-deleted%20after%20verify-d73a49)

**[介紹](#介紹)** · **[系統需求](#系統需求)** · **[快速開始](#快速開始)** · **[設定](#設定)** · **[已知限制](#已知限制)**

---

## 介紹

別人分享的 PikPak 連結裡檔案很多，PikPak 的空間裝不下，也不想手動一批批搬。pikpak-relay 把這件事自動化：每一輪先把一批檔案轉存進你的 PikPak，再用 `rclone copyurl` 串流到 Google Drive，確認 Drive 上的大小對了，才寫進帳本，然後把 PikPak 上那份永久刪掉，騰出空間給下一批。下面依痛點列出做法；程式是單一檔案 `relay.py`，括號裡是對應的函式。

- **一批裝不下** — 每批的總量不得超過 PikPak 與 Drive 兩邊的剩餘空間（另可設兩邊各自預留多少不用），同一批內檔名不可重複（PikPak 的暫存資料夾是平面的）（`take_batch`）。
- **傳到一半當機，帳對不上** — 帳本 `ledger.db` 要等 Drive 上的大小驗證無誤才寫，而且只增不減（`mark`）。每輪開頭先拿 Drive 現況對帳，補記當機前已傳完卻來不及記帳的檔案（包含你先前手動備份過的），再清掉 PikPak 暫存資料夾裡上次留下的轉存副本（`sync_ledger`、`purge`）。
- **重複下載、重複啟動** — 去重看「檔名＋大小」完全相同；你從 Drive 刪掉的檔案，帳本仍記得，不會再下載（`known`）。`relay.lock` 確保同時只有一個實例，可放心用排程器每隔幾分鐘重新啟動（`acquire_lock`）。
- **空間滿了、檔案一直失敗** — Drive 或 PikPak 滿了就自動暫停，隔一段時間再試（`Pause`）；同一個檔案連續失敗到上限就先擱著，過一段時間再試（`fail_note`）。

> [!WARNING]
> 驗證完上傳後，程式會把 PikPak 上的副本**永久刪除（不進回收站）**。這是設計行為，不是 bug；不想要的話不要用這個工具。

## 系統需求

| 項目 | 需求 | 備註 |
|---|---|---|
| Python | 3 | 程式裡沒有標最低版本；除了標準函式庫，只用到 `pikpakapi` |
| `pikpakapi` | `pip install pikpakapi` | 用來登入 PikPak、轉存與刪除 |
| rclone | 已安裝並加入 `PATH` | 找不到會直接停止；要先設好一個 Google Drive 的 remote（預設名稱 `gdrive:`） |
| PikPak 帳號 | 帳號與密碼 | 寫在 `config.json`；登入後的憑證存在 `session.json` |
| 磁碟 | 本機只放帳本、紀錄與設定 | 檔案用 `rclone copyurl` 從 PikPak 的下載連結串流到 Drive |

## 快速開始

```sh
pip install pikpakapi
cp config.example.json config.json    # 填入分享連結、PikPak 帳密
python relay.py scan                  # 只列出待傳清單（pending.csv）
python relay.py run                   # 常駐執行，直到全部完成
```

| 指令 | 作用 |
|---|---|
| `run` | 常駐執行直到全部完成；空間滿了自動暫停並定時重試 |
| `run --once` | 只跑一輪；結束碼 `0` 表示完成、`10` 表示暫停 |
| `scan` | 只列出待傳清單 `pending.csv` |
| `status` | 顯示帳本統計 |
| `seed` | 只做帳本對帳 |

## 設定

設定都在 `config.json`（範本是 [`config.example.json`](config.example.json)），沒寫的欄位用預設值。

| 欄位 | 預設 | 說明 |
|---|---|---|
| `share_link`、`share_pass` | — | PikPak 分享連結與提取碼 |
| `pikpak_user`、`pikpak_password` | — | PikPak 帳號與密碼 |
| `gdrive_remote`、`gdrive_dest` | `gdrive:`、`PikPak備份` | rclone 的 Drive remote 與目的資料夾 |
| `gdrive_cap_gb` | `400` | Drive 用量上限（rclone 讀得到容量時，也會參考實際剩餘） |
| `drive_safety_gb`、`pikpak_reserve_gb` | `2.0`、`1.0` | Drive、PikPak 各預留多少空間不用 |
| `batch_max_files` | `100` | 每批最多幾個檔案 |
| `pause_sleep_min`、`error_retry_s` | `30`、`60` | 暫停多久再試、出錯後多久重試 |
| `max_fail`、`retry_failed_after_h` | `3`、`24` | 失敗幾次就擱置、擱置多久後再試 |
| `rclone_flags` | `[]` | 額外傳給 rclone 的參數 |

不想傳的檔案：在同一個資料夾放 `ignore.txt`，每行一個檔名樣式（可用 `*`、`?`），`#` 開頭是註解。

## 已知限制

- **會永久刪除 PikPak 上的副本。**
- 去重只看檔名加大小：不同資料夾裡同名同大小的檔案會被當成同一個。
- `config.json` 與 `session.json` 裡有帳號、密碼與登入憑證，已列入 `.gitignore`，不要手動加進 git。
- 帳本也會記住你後來從 Drive 刪掉的檔案；想重傳要自己處理帳本。
