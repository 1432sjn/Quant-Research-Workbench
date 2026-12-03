# v4 模組協作與資料契約

## 系統邊界

兩個系統以「研究資料集」銜接；Agent 負責因子建構，執行器與評估器負責計算。

```mermaid
flowchart TB
  subgraph DATA[數據管理系統]
    direction TB
    D1[股票池管理] --> D2[欄位與研究期間規劃]
    D2 --> D3[下載、品質檢查與時間切分]
    D3 --> D4[研究資料集與數值快照]
  end

  subgraph FACTOR[因子分析系統]
    direction TB
    F1[Agent 輔助因子建構] --> F2[因子版本管理]
    F2 --> F3[因子研究與相容性檢查]
    F3 --> F4[因子執行與固定評估]
    F4 --> F5[分析報告與結果比較]
  end

  D4 -->|提供研究資料| F3

  classDef data fill:#eef7f3,stroke:#418875,color:#183e35
  classDef factor fill:#eef3fc,stroke:#6485bb,color:#243b60
  class D1,D2,D3,D4 data
  class F1,F2,F3,F4,F5 factor
  style DATA fill:#f8fcfa,stroke:#418875,stroke-width:2px
  style FACTOR fill:#f8faff,stroke:#6485bb,stroke-width:2px
```

### 職責與交接

| 範圍 | 負責內容 | 交付內容 |
|---|---|---|
| 數據管理系統 | 股票池、欄位、期間、品質與切分 | 資料規格、數值快照、訓練／驗證／測試資料 |
| 因子分析系統 | 因子建構、版本管理、研究、評估與比較 | 因子函數、需求規格、分析結果與報告 |
| AgentOS 監控 | 觀察 Agent 對話、執行與追蹤紀錄 | 本機 AgentOS 連接官方監控網頁；不是第三個業務系統 |

### 數據取得流程

```mermaid
flowchart TB
  SOURCE[官方來源唯讀快取與 v4 新增來源]
  SOURCE --> POOL[歷史基礎股票池]
  POOL --> FILTER[標籤條件與人工清單篩選]
  FILTER --> PLAN[規劃欄位、期間、歷史需求與時間切分]
  PLAN --> QUALITY[下載資料、品質檢查與公司行動核對]
  QUALITY --> SNAPSHOT[保存數值、成分與資料規格快照]
  SNAPSHOT --> SPLIT[建立訓練／驗證／測試資料]
```

### 因子建構流程

```mermaid
flowchart TB
  IDEA[使用者想法] --> DESIGN[Agno 協助定義與討論抽象規格]
  DESIGN --> CONFIRM[使用者確認確切規格版本]
  CONFIRM --> BUILD[Agno 生成 Python 因子函數]
  BUILD --> CHECK[Docker 隔離試跑與契約檢查]
  CHECK --> SAVE[使用者儲存不可變因子版本]
```

### 因子研究流程

```mermaid
flowchart TB
  DATASET[選擇研究資料] --> STUDY[建立因子研究]
  FACTOR[選擇因子版本] --> COMPAT[比對資料規格與因子需求]
  STUDY --> COMPAT
  COMPAT --> EXEC[因子執行器：計算逐日因子值]
  EXEC --> EVAL[固定評估器：評估與未來報酬的關係]
  EVAL --> RESULT[保存分析結果與明細]
  RESULT --> REPORT[單筆分析報告]
  RESULT --> COMPARE[共同樣本比較與相關矩陣]
```

Agno 不直接讀取研究面板。計算因子與金融評估由可測試的確定性程式負責；生成程式的 AST 檢查是契約檢查，Docker 才是執行隔離邊界。

## 版本物件

| 物件 | 固定內容 | 參照 |
|---|---|---|
| pool | 每日證券身分、狀態、標籤、來源、時間範圍、條件 | parent / root pool |
| dataset | 欄位型別、單位、調整方式、交易日曆、品質、實際數值與成分雜湊 | pool |
| split | 三段交易日清單與比例 | dataset |
| factor | 抽象規格、Python 函數、已確認 revision、契約檢查結果 | parent factor / conversation |
| study | dataset、split、完整評估器設定 | dataset / split |
| run | 因子值與標籤、每日評估、聚合指標、輸入稽核、映像 ID | study / factor / dataset / split |

不可變物件以內容及檔案 SHA-256 產生版本 ID。目錄透過 SQLite 交易提交；資料檔案與快照先寫入 staging，取消前不發布版本。檔案讀取會核對固定雜湊。取消若晚於成功提交，任務保留完成狀態。

移出列表是封存；既有研究仍能取得原引用，不進行連鎖刪除。重新建構需要數值快照，單靠規格不保證能重建相同歷史供應商數值。

## 資料規格與因子需求

資料提供規格包含 `fields.{name}.dtype/unit/frequency/adjustment/available_at`、`calendar`、`start/end`、`limitations`、`files` 與來源 references。

因子需求包含欄位清單、最低 `history_bars`、參數、計算公式與缺值／異常值規則。相容性比對欄位存在、型別、單位、頻率、調整方式及可用訓練長度。通過不代表每檔每天都有完整值，執行時仍保留每檔缺值。

因子函數介面：

```python
def compute(history, parameters):
    # history: {security_id: [{"date": "YYYY-MM-DD", "宣告欄位": value_or_none}, ...]}
    # 每個視窗只到訊號當日；市場交易日的缺值不壓縮。
    # parameters: {name: numeric_value}
    return {security_id: finite_number_or_none}
```

資料中的資格 `eligible` 與價格路徑分開存放。產業退出會停止新增合格訊號，但不會提前截斷原訊號的報酬路徑。證券缺價、身分未明或公司行動無法核對則排除標籤，附原因。

## Agent 生命週期

1. 討論任務啟動時，清除舊確認與舊實例化程式。
2. 使用本機 `.env`（或 `V4_MODEL_ENV` 指定檔案）的 EasyCLI 設定建立該任務專屬模型 client，避免不同 async loop 重用連線。
3. Agno 使用嚴格輸出 schema；保留原生文字串流，完成後由 Pydantic 驗證。
4. 使用者確認與確切規格 hash 綁定；舊 hash 或執行中的對話不可再次確認。
5. 建構 Agent 僅接收已確認規格；生成後在 Docker 執行輸出契約探針。
6. 通過後可儲存新因子。修改以 `parent_id` 保留譜系。
7. 取消會設定協作旗標、取消 async 任務及關閉 client；Docker 計算由輪詢取消旗標中止並移除專屬容器。
8. 服務重啟後，未完成應用任務標示 interrupted，不假裝完成；對話可重新送出。

契約探針是明確標記的合成輸入，只驗證呼叫契約與輸出合法性。不能因此宣稱任意 Agent 生成公式的金融意義正確；本次 5／20 日含息動能另以真實資料獨立核對。

## 評估與比較

日頻標籤以市場日曆定位。原始明細保存 `date/security_id/horizon/factor/return/return_reason`，分析結果保存逐日有效數量與排除原因。`input_audit` 記錄每次 worker 的視窗起迄與欄位。

v4-evaluator-2 固定 12 位小數的排名精度，避免浮點複利乘法順序改變等值排名；Pearson IC 使用原始有限值。舊評估器研究可閱讀已存報告，新執行與共同樣本重算需建立新版研究，防止默默混用評估定義。

比較只接受同一 study 的 2–10 個結果，以 `(date, security_id, horizon)` 合併所有有效因子與標籤交集，再逐日重算指標。相關矩陣為共同樣本每日 Spearman 的平均。不同報酬期間各有自己的共同樣本，不跨研究硬比。

研究頁直接呈現因子比較工作區：排名長條圖、評估明細、相關矩陣，以及選取結果後展開的單因子報告。進入研究或變更比較結果時自動派發背景比較；最多預選最新 10 筆，超過時須縮小選取範圍。只有一筆結果時顯示原始樣本指標，不宣稱有共同樣本比較。

比較快取以排序後的結果 ID、研究資料與切分、評估設定及比較程式版本識別。相同組合重用完成任務；未完成任務去重，失敗或取消的任務不作快取。共用背景任務池最多同時執行 5 個任務，其餘排隊。

比較完成後可匯出比較 PDF；選取單筆結果後可匯出單因子 PDF。PDF 從保存的結果產生，不重新執行因子，包含四個報酬期間、訓練期間與版本追溯、資料限制；單筆含每日 IC 圖，比較含共同樣本指標與相關矩陣。使用 ReportLab 與本機 Microsoft JhengHei 嵌入字型，確保繁體中文可攜。

## 首版尚未覆蓋

- 1998–2026 全部歷史每日母體與證券異動的完整性認證。
- 嚴格的當時可得產業／行情／財報時間戳及完整 ETF 子分類。
- TWSE 以外的全面公司行動含息核對、低頻基本面欄位、交易成本與可成交性模擬。
- 多因子、條件因子、驗證／測試上的模型選擇或最終績效評估。

以上不以模擬行情補齊；目前真實資料適合流程與數值功能驗收。
