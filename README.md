# Quant Research Workbench

台股數據管理與單因子研究工作台（v4）。以 Agno 協助討論、定義及建構因子，再由 Docker 隔離執行器與固定評估器計算結果。

專案只有兩個業務系統：**數據管理系統**、**因子分析系統**。本儲存庫包含原始碼與測試，不包含任何使用者對話、模型憑證、股票池、研究資料快照或個人研究結果；首次啟動為空白工作台。

## 功能

- 股票池：歷史成分、多層標籤、條件篩選及刪除封存。
- 研究資料：欄位選擇、官方資料下載、品質檢查、數值快照與時間切分。編輯欄位保持期間與切分不變。
- 因子建構：聊天介面討論抽象規格，確認後生成 Python 與資料需求規格；修改產生新版本。
- 因子分析：相容性檢查、訓練期隔離、固定評估器、單因子報告與最多十因子共同樣本比較。
- 報告：Coverage、RankIC、Pearson IC、HAC t-stat、相關矩陣與 PDF 匯出。
- 背景任務：最多五個並行，其餘排隊；可取消、查看狀態，完成後更新列表。
- Agno AgentOS：官方網頁連接本機，查看 Sessions、Runs 與 Traces。

## 安裝與啟動（Windows）

需求：Python 3.12、[uv](https://docs.astral.sh/uv/)、Docker Desktop。PDF 中文匯出使用 Windows 的 Microsoft JhengHei 字型。

```powershell
uv sync --frozen
Copy-Item .env.example .env
docker build -t finance-factor-python:1 docker
```

在本機 `.env` 填入自行部署的 EasyCLI 相容服務之模型名稱與金鑰。端點僅允許 loopback HTTP `/v1`，預設 `http://127.0.0.1:8317/v1`；儲存庫不提供服務或憑證。未設定模型時不能使用 Agent 建構功能。

```powershell
.\start.ps1
# 背景啟動，不開瀏覽器：.\start.ps1 -NoBrowser
# 停止：.\stop.ps1
```

工作台：<http://127.0.0.1:8844>。也可雙擊 `啟動 v4.cmd`／`停止 v4.cmd`。此專案是本機單人工作台，沒有面向公網的身分驗證部署方案。

1. 數據管理：建立基礎股票池，再按標籤建立篩選池。
2. 選擇欄位與研究期間，下載資料並建立 6:2:2 時間切分。
3. 因子建構：提出想法、確認規格、生成函數並保存。
4. 建立因子研究、選因子、執行分析，再由評估明細點選單因子報告。

首次下載需要網路與時間；目前不保證已涵蓋 1998–2026 完整歷史。請先以小範圍驗證來源可用性。

## 設定與本機資料

| 環境變數 | 預設／用途 |
|---|---|
| `V4_PORT` | `8844` |
| `V4_STATE_ROOT` | 專案 `.runtime`，包含工作台狀態、對話、快照與紀錄 |
| `V4_SOURCE_ROOT` | `.runtime/official-data`；可指定既有官方資料快取 |
| `V4_MODEL_ENV` | 專案 `.env`；可指定其他本機設定檔 |
| `V4_FACTOR_IMAGE` | `finance-factor-python:1` |

上述 `V4_*` 變數需在啟動 shell 設定；`.env` 讀取的是 `EASYCLI_*` 模型設定。環境變更後需重啟。勿由多台電腦同時開啟同一組 SQLite 狀態資料。

Agno 監控：在 <https://os.agno.com/> 加入本機端點 `http://127.0.0.1:8844`。AgentOS 的 Run 與 Trace 狀態不同，應用任務狀態以工作台為準。對話與追蹤資料位於本機 `.runtime`，不應加入版本控制。

## 評估與資料限制

- 僅分析訓練資料；驗證與測試資料保持封存。預熱也在訓練區間內完成。
- 預設 5／10／20／40 個市場交易日；訊號日 `t`，`t+1` 開盤進場，`t+h` 收盤出場。
- 未來報酬以進場日收盤／開盤乘上後續每日含息報酬連乘；不包含進場日前一晚的報酬。
- 不跨訓練邊界、不把缺值當零，不壓縮停牌日期。每日最少 20 個有效配對。
- RankIC 使用平均排名；HAC t-stat 使用 `h−1` 落後項，IR 不年化。
- 歷史產業標籤發布時點、歷史母體完整性與部分公司行動仍有限制；可能存在選擇／存活者偏誤。
- 不含交易成本或成交能力檢驗。公開文獻依據與正 IC 都不等於樣本外有效或可獲利。

## 專案結構

```text
v4app/          後端、Agent、執行器、評估器及前端靜態檔
vendor/twdata/  隨附的官方台股資料處理模組
docker/         因子執行映像
tests/          合成資料測試與前端狀態測試
scripts/        初始化與公開文獻因子範例、數值驗證
docs/           架構、研究設計與發布隱私說明
```

## 驗證

```powershell
uv run pytest -q
node --test tests/test_api_cache.mjs tests/test_catalog_updates.mjs tests/test_run_updates.mjs tests/test_study_datasets.mjs
# 需要 Docker：十個文獻因子對照獨立 NumPy 數值
uv run python -m scripts.public_factor_study.validate
```

[系統架構](docs/ARCHITECTURE.md) · [十因子文獻與適配規格](docs/RESEARCH_PROTOCOL.md) · [隱私與發布範圍](docs/PRIVACY.md)
