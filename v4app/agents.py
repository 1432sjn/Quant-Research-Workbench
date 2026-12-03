"""Agno-native conversations, version-bound confirmation and isolated code trials."""
import asyncio
import json
import uuid
from agno.agent import Agent
from agno.db.sqlite import SqliteDb
from agno.models.openai import OpenAIResponses
from pydantic import BaseModel

from .config import model_settings
from .contracts import DraftReply, CodeReply, FactorSpec
from .jobs import Cancelled
from .sandbox import trial
from .store import digest, now
from .fields import agent_catalog, specification, CATALOG


def validate_factor_contract(spec):
    FactorSpec.model_validate(spec)
    for requirement in spec['requirements']:
        field = requirement['field']
        if field not in CATALOG:
            raise ValueError('未知因子欄位：'+field)
        expected = specification(field)
        for key in ('dtype','unit','frequency','adjustment'):
            if requirement[key] != expected[key]:
                raise ValueError(f'{field} 的 {key} 必須為 {expected[key]}；條件說明請放入 description 或 missing_policy。')

DRAFT_INSTRUCTIONS = """你是台灣股票單因子研究助手，使用繁體中文，以清楚自然的對話協助使用者定義因子。
第一輪先依想法提出抽象因子結構草案，再與使用者討論。回答拿什麼資料、怎麼計算、回傳什麼。可合理提出的參數標明建議預設，待確認問題寫在 message；只有連公式方向都無法判定時才用 spec=null 並提簡短問題。
requirements 的 field/dtype/unit/frequency/adjustment 必須逐字使用欄位目錄，不得在機器欄位中加入分號、註解、單位確認條件或別名。條件放在 description 或 missing_policy。
foreign.net 的 unit 是 share_or_unit，不是張、千股或金額；raw.close 是 TWD/share。此系統對個股以股、單位型證券以報價單位計量，淨買賣數量乘同證券當日價格可作金額估計，但不是真實逐筆成交金額。不要擅自乘 1000。
資料來源、單位與時間對齊由資料規格與相容性檢查負責。函數只取得 date 和必要欄位數值，不會取得單位證明或發布時間旗標；不要設計要求不存在旗標的規則。若使用者要求嚴格 PIT 而資料無法證明，明確說明阻礙，不能悄悄放寬成事後研究。
絕不自行確認規格或執行研究。修改視為新版本。這裡的官方資料是事後探索資料，不宣稱嚴格 PIT 或完整歷史。
可用欄位詳見下列欄位目錄。使用者研究資料未必已下載全部欄位，需依實際資料規格檢查相容性。
月營收與財報保留原生月／季觀測，因子只能讀已按版本可得時間對齊的日資料；未知發布時點不能回填歷史，沒有可用值時不可宣稱因子可執行。
建議累積含息動能使用 adjusted.total_return。N 日含息動能為最近 N 個日報酬連乘 (1+r)-1，history_bars=N。
raw.close 的 N 日價格變動需要 N+1 筆價格並說明未調整價格的公司行動限制。不可混淆兩者。
每個因子只回傳每個證券一個有限數值或 None。寫明缺值、零分母、異常值規則。無擅自填補或中性化。
parameters 為 name/value 的列表；沒有參數可空列表。output 為 dict[security_id, float | None]。
請依提供的 JSON 結構回覆，message 是對使用者的完整自然語言回覆。""" + "\n欄位目錄：\n" + agent_catalog()

CODE_INSTRUCTIONS = """你是因子 Python 實例化 Agent。依已確認規格精確實作，不擅自更動公式、欄位、歷史筆數、參數或缺值規則。
完整且有效的輸入必須實際執行公式並回傳計算值。禁止以單位證明、發布時間或其他未提供的中繼資料為理由，固定回傳 None 或留 TODO。None 只用於規格定義且可由輸入判定的無效情況。
規格中的資料單位已由相容性檢查驗證，不需在 compute 中再尋找單位旗標。若已確認規格本身不可由介面實現，請在 explanation 明確指出，不能產出假裝完成的空函數。
生成前自行用一組完整數值手算預期結果，並核對程式會得到相同值。負買賣超與零買賣超都是有效資料，不能用 if not value 判斷缺值。
唯一介面 def compute(history, parameters): -> dict[str, float | None]。
history 是 {security_id: [{"date":"YYYY-MM-DD", "欄位名稱":float或None}, ...]}，每檔由舊到新、只有截至訊號日的 history_bars 個市場交易日。
parameters 是規格中的 name/value 字典，數字可能為 float，需要 range/slice 時轉 int。
僅可匯入 math/statistics。不可使用 pandas/numpy、檔案、網路、print、eval/exec、private/dunder 屬性。不要型別註記。
一般內建函數可用。不使用 getattr/hasattr。回傳所有提供證券的有限值或 None，不輸出 NaN/inf。
code 欄位只放可執行 Python 原碼，不含 Markdown 圍欄。explanation 用繁體中文。不得查詢或存取未來/驗證/測試資料。
同時完成缺值檢查與不足歷史檢查，讓函數即使在不完整輸入也能安全回傳 None。"""


class AgentService:
    def __init__(self, store, jobs):
        self.store, self.jobs = store, jobs
        self.db = SqliteDb(db_file=str(store.root/"agentos.sqlite3"),id="v4-agent-db")
        self.agents = []
        self.setup_error = None
        try:
            config = model_settings()
            for identifier,name,instructions,schema in [("v4-factor-designer","因子規格討論",DRAFT_INSTRUCTIONS,DraftReply),
                                                        ("v4-factor-builder","因子 Python 建構",CODE_INSTRUCTIONS,CodeReply)]:
                model=OpenAIResponses(id=config["model"],api_key=config["api_key"],base_url=config["base_url"],store=False,
                                      use_previous_response_id=False,timeout=180,max_retries=1,max_output_tokens=6000,reasoning_effort="low")
                self.agents.append(Agent(id=identifier,name=name,model=model,db=self.db,instructions=instructions,
                                         output_schema=schema,parse_response=False,add_history_to_context=False,store_events=True,telemetry=False))
        except ValueError as e:
            self.setup_error=str(e)

    def create(self, request):
        parent = self.store.get("factors",request["parent_id"]) if request.get("parent_id") else None
        return self.store.put("conversations",{"name":request.get("name") or ("修改 · "+parent["name"] if parent else "新的因子想法"),
                      "messages":[],"spec":parent["spec"] if parent else None,"revision":digest(parent["spec"]) if parent else None,
                      "confirmed_revision":None,"code":None,"trial":None,"parent_id":parent["id"] if parent else None,"active_job":None})

    def idle(self, conversation):
        if conversation.get("active_job"):
            job=self.store.get("jobs",conversation["active_job"])
            if job["status"] in {"running","queued","cancelling"}: raise ValueError("此對話仍在執行，請等待或取消。")

    def confirm(self, identifier, revision):
        with self.store.lock:
            c=self.store.get("conversations",identifier)
            self.idle(c)
            if not c["spec"] or revision!=c["revision"]: raise ValueError("規格已變更，請重新查看並確認目前版本。")
            validate_factor_contract(c['spec'])
            return self.store.put("conversations",{**c,"confirmed_revision":revision},identifier)

    async def _stream(self, agent, prompt, session_id, job_id, check, progress):
        async def consume():
            final=None
            async for event in agent.arun(prompt,session_id=session_id,run_id=job_id,stream=True,stream_events=True,yield_run_output=True,
                                          metadata={"conversation_id":session_id,"job_id":job_id,"application":"v4"}):
                check()
                kind=getattr(event,"event","")
                if kind=="RunContent" and isinstance(getattr(event,"content",None),str):
                    self.store.event(job_id,{"type":"delta","text":event.content})
                if kind in {"RunStarted","RunCompleted","RunError","RunCancelled"}:
                    self.store.event(job_id,{"type":"agent_event","event":kind})
                if kind in {"RunError","RunCancelled"}: raise ValueError("模型執行未完成，請重試。")
                if getattr(event,"content",None) is not None and (kind=="RunCompleted" or event.__class__.__name__=="RunOutput"):
                    final=event.content
            return final
        task=asyncio.create_task(consume())
        try:
            while not task.done():
                check()
                await asyncio.wait({task},timeout=.15)
            return await task
        except BaseException:
            if not task.done(): agent.cancel_run(job_id)
            task.cancel()
            try: await task
            except BaseException: pass
            raise
        finally:
            if agent.model.async_client is not None:
                await agent.model.async_client.close()

    def start(self, identifier, request):
        if not self.agents: raise ValueError(self.setup_error or "Agent 尚未設定")
        action=request.get("action","message")
        if action not in {"message","instantiate"}: raise ValueError("未知對話操作")
        with self.store.lock:
            c=self.store.get("conversations",identifier)
            self.idle(c)
            if action=="instantiate":
                validate_factor_contract(c['spec'])
                if not c["revision"] or c["confirmed_revision"]!=c["revision"] or request.get("revision")!=c["revision"]:
                    raise ValueError("請先確認目前這一版抽象因子規格。")
                prompt="已確認的規格：\n"+json.dumps(c["spec"],ensure_ascii=False)
                agent,schema=self.agents[1],CodeReply
            else:
                message=request.get("message","").strip()
                if not message or len(message)>12000: raise ValueError("請輸入 1 至 12000 字的想法。")
                c={**c,"confirmed_revision":None,"code":None,"trial":None,
                   "messages":[*c["messages"],{"role":"user","text":message,"at":now()}]}
                if c["name"]=="新的因子想法": c["name"]=message[:30]
                prompt=json.dumps({"current_spec":c["spec"],"conversation":c["messages"][-20:]},ensure_ascii=False)
                agent,schema=self.agents[0],DraftReply
            revision=c["revision"]
            def task(check,progress,job_id):
                progress("Agent 正在生成程式" if action=="instantiate" else "Agent 正在討論規格")
                try:
                    config=model_settings()
                    # Agno deep_copy can retain provider clients. A new model owns this task's loop.
                    model=OpenAIResponses(id=config["model"],api_key=config["api_key"],base_url=config["base_url"],store=False,
                                          use_previous_response_id=False,timeout=180,max_retries=1,max_output_tokens=6000,reasoning_effort="low")
                    local_agent=Agent(id=agent.id,name=agent.name,model=model,db=self.db,
                                      instructions=CODE_INSTRUCTIONS if action=="instantiate" else DRAFT_INSTRUCTIONS,
                                      output_schema=schema,parse_response=False,add_history_to_context=False,store_events=True,telemetry=False)
                    output=asyncio.run(self._stream(local_agent,prompt,identifier,job_id,check,progress))
                    reply=schema.model_validate_json(output) if isinstance(output,str) else schema.model_validate(output.model_dump() if isinstance(output,BaseModel) else output)
                except Cancelled: raise
                except Exception as e:
                    # Provider exception strings may contain credential-bearing HTTP details.
                    raise ValueError("Agent 回覆失敗或格式不符（"+type(e).__name__+"）；可重試並查看 AgentOS 紀錄。") from None
                check()
                probe=None
                if action=="instantiate":
                    progress("Docker 隔離驗證因子輸出")
                    probe=trial(reply.code,c["spec"],check)
                with self.store.lock:
                    check()
                    current=self.store.get("conversations",identifier)
                    if action=="instantiate":
                        if current["confirmed_revision"]!=revision: raise ValueError("規格確認已失效")
                        current.update(code=reply.code,trial=probe)
                        text=reply.explanation+"\n\n程式已通過隔離環境的輸出契約檢查。可儲存為因子版本。"
                    else:
                        spec=reply.spec.model_dump() if reply.spec else None
                        if spec: validate_factor_contract(spec)
                        current.update(spec=spec,revision=digest(spec) if spec else None,confirmed_revision=None)
                        text=reply.message
                    current["messages"].append({"role":"assistant","text":text,"at":now(),"run_id":job_id})
                    self.store.put("conversations",current,identifier)
                return {"conversation_id":identifier,"revision":current["revision"],"action":action}
            job=self.jobs.start("建構因子" if action=="instantiate" else "討論因子",task,"conversation:"+identifier)
            c["active_job"]=job["id"]
            self.store.put("conversations",c,identifier)
            return job

    def save(self, identifier):
        with self.store.lock:
            c=self.store.get("conversations",identifier)
            self.idle(c)
            if not c["revision"] or c["confirmed_revision"]!=c["revision"] or not c["code"] or not (c["trial"] or {}).get("passed"):
                raise ValueError("需要已確認的規格及通過隔離檢查的實例化程式。")
            validate_factor_contract(c["spec"])
            item=self.store.put("factors",{"name":c["spec"]["name"],"spec":c["spec"],"code":c["code"],"trial":c["trial"],
                "parent_id":c["parent_id"],"conversation_id":identifier,"confirmed_revision":c["revision"],"engine":"v4-factor-1"},immutable=True,reactivate=True)
            self.store.put("conversations",{**c,"saved_factor_id":item["id"]},identifier)
            return item
