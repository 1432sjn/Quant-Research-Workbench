import json
import sqlite3
from pathlib import Path
from urllib.parse import urlsplit
from fastapi import FastAPI, Request, Body
from fastapi.responses import FileResponse, JSONResponse, Response
from fastapi.staticfiles import StaticFiles
from agno.os import AgentOS

from . import ROOT
from .config import STATE, PORT, LIMITATIONS, model_status
from .store import Store
from .data import DataService, DEFAULT_CONDITIONS, interval, split_dates
from .jobs import Jobs
from .agents import AgentService
from .evaluation import ResearchService
from .fields import CATALOG
from .sandbox import docker_status

store=Store(STATE)
store.sync_study_datasets()
jobs=Jobs(store)
data=DataService(store)
agents=AgentService(store,jobs)
research=ResearchService(store,data)
base=FastAPI(title="模塊協作測試 v4",version="4.0.0")
KINDS={"pools","datasets","splits","conversations","factors","studies","runs","jobs"}


@base.middleware("http")
async def local_writes(request,call_next):
    if request.url.path.startswith("/api/") and request.method not in {"GET","HEAD","OPTIONS"}:
        origin=request.headers.get("origin")
        if origin and origin not in {f"http://127.0.0.1:{PORT}",f"http://localhost:{PORT}"}:
            return JSONResponse({"detail":"請從本機 v4 工作台操作。"},status_code=403)
    response=await call_next(request)
    if request.url.path=="/" or request.url.path.startswith(("/assets/","/api/")):
        response.headers["Cache-Control"]="no-store"
        response.headers["X-Content-Type-Options"]="nosniff"
    return response


@base.exception_handler(ValueError)
async def invalid(request,error): return JSONResponse({"detail":str(error)},status_code=400)


@base.exception_handler(KeyError)
async def missing(request,error): return JSONResponse({"detail":str(error)},status_code=404)


@base.get("/")
def index(): return FileResponse(ROOT/"v4app/static/index.html")


@base.get("/api/health")
def health():
    trace_counts={}
    path=STATE/"agentos.sqlite3"
    if path.exists():
        with sqlite3.connect(path) as con:
            names={r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            for name in ("agno_traces","agno_spans","agno_sessions"):
                if name in names: trace_counts[name]=con.execute('SELECT COUNT(*) FROM "'+name+'"').fetchone()[0]
    return {"version":"4.0.0","model":model_status(),"sandbox":docker_status(),"monitor":"https://os.agno.com/",
            "agentos_url":f"http://127.0.0.1:{PORT}","native_records":trace_counts,"limitations":LIMITATIONS,"systems":["數據管理系統","因子分析系統"]}


def valid_kind(kind):
    if kind not in KINDS: raise KeyError("未知資源")


@base.get("/api/updates")
def updates():
    return store.updates()


@base.get("/api/catalog/{kind}")
def listing(kind:str):
    valid_kind(kind)
    skip={"references","taxonomy","daily","input_audit","messages","code","files","return_evidence","spec","calendar","result"}
    rows = store.listing(kind,omit=sorted(skip))
    if kind == "pools":
        # Same selectable catalog as DataService.fields; no snapshot scan needed.
        return [{**row, "field_count": len(CATALOG)} for row in rows]
    return rows


@base.get("/api/catalog/{kind}/{identifier}")
def item(kind:str,identifier:str,view:str="full"):
    valid_kind(kind)
    return store.get(kind,identifier,omit=("references",) if kind=="pools" and view=="ui" else ())


@base.post("/api/catalog/{kind}/{identifier}/archive")
def archive(kind:str,identifier:str):
    if kind not in {"pools","datasets","splits","factors","studies","conversations","runs"}: raise ValueError("此項目不可刪除")
    if kind=="conversations": agents.idle(store.get(kind,identifier))
    return store.archive(kind,identifier)


@base.get("/api/pools/{identifier}/preview")
def preview(identifier:str,day:str|None=None,offset:int=0,status:str="included"): return data.preview(identifier,day,200,max(0,offset),status)


@base.get("/api/pools/{identifier}/fields")
def fields(identifier:str): return data.fields(identifier)


@base.post("/api/pools/base")
def base_pool(body:dict=Body(...)):
    interval(body.get("start","2025-01-01"),body.get("end","2025-12-31"))
    return jobs.start("建立基礎股票池",lambda c,p,j:data.create_base(body,c,p),"base-download")


@base.post("/api/pools/filter")
def filter_pool(body:dict=Body(...)): return data.filter_pool(body)


@base.post("/api/pools/filter/jobs")
def filter_pool_job(body:dict=Body(...)):
    from twdata.security_tags import conditions
    from .store import digest
    parent=store.get("pools",body["parent_id"])
    conditions(body.get("conditions",DEFAULT_CONDITIONS),parent["taxonomy"])
    return jobs.start("建立篩選股票池",lambda c,p,j:data.filter_pool(body,c,p),"filter:"+digest(body))


@base.post("/api/datasets/plan")
def plan(body:dict=Body(...)):
    pool=store.get("pools",body["pool_id"])
    start,end=body["start"],body["end"]
    interval(start,end)
    if not pool["start"]<=start<=end<=pool["end"]: raise ValueError("資料期間不得超過股票池。")
    from twdata.research import Inputs
    from datetime import date
    inputs=Inputs(data.client,("twse_calendar",),date.fromisoformat(start),date.fromisoformat(end))
    dates=sorted({str(r["年月日"]) for _,r,_ in inputs.rows("twse_calendar") if start<=str(r["年月日"])<=end})
    parts=split_dates(dates,body.get("ratios",[6,2,2]))
    bars=int(body.get("history_bars",20))
    if not 1<=bars<=1000: raise ValueError("歷史筆數需介於 1 與 1000。")
    return {"parts":parts,"history_bars":bars,"warmup":"訓練區間內預熱；前 history_bars-1 個交易日不產生因子值。",
            "usable_signal_days":{str(h):max(0,parts["train"]["days"]-bars+1-h) for h in [5,10,20,40]},"limitations":LIMITATIONS}


@base.post("/api/datasets")
def build(body:dict=Body(...)):
    plan(body)
    def task(check,progress,job):
        dataset=data.build_dataset(body,check,progress)
        split=data.split({"dataset_id":dataset["id"],"ratios":body.get("ratios",[6,2,2])})
        return {"dataset_id":dataset["id"],"split_id":split["id"]}
    return jobs.start("下載與建立研究資料",task,"dataset:"+body["pool_id"])


@base.post("/api/splits")
def split(body:dict=Body(...)): return data.split(body,save=not body.get("preview",False))


@base.post("/api/datasets/{identifier}/fields")
def edit_dataset_fields(identifier:str,body:dict=Body(...)):
    store.get("datasets",identifier)
    if set(body)-{"fields","fetch_extra"}: raise ValueError("只能增刪欄位，不能變更期間或分割。")
    return jobs.start("編輯研究資料欄位",lambda check,progress,job:data.edit_fields(identifier,body,check,progress),"dataset-edit:"+identifier)


@base.post("/api/datasets/{identifier}/restore")
def restore(identifier:str): return data.restore(identifier)


@base.get("/api/export/{kind}/{identifier}/{artifact}")
def export(kind:str,identifier:str,artifact:str):
    valid_kind(kind)
    obj=store.get(kind,identifier)
    if artifact=="spec.json":
        content=obj["spec"] if kind=="factors" else obj
        return JSONResponse(content,headers={"Content-Disposition":f'attachment; filename="{kind}-{identifier[:10]}.json"'})
    if (kind,artifact) not in {("datasets","snapshot.zip"),("datasets","field-observations.parquet"),("runs","observations.parquet")}:
        raise ValueError("未知匯出檔案")
    if artifact=='field-observations.parquet' and artifact not in obj['files']:
        raise ValueError('此版本沒有原生補充欄位觀測。')
    return FileResponse(store.directory(kind,identifier)/artifact,filename=artifact)


@base.post("/api/conversations")
def conversation(body:dict=Body(...)): return agents.create(body)


@base.post("/api/conversations/{identifier}/run")
def chat(identifier:str,body:dict=Body(...)): return agents.start(identifier,body)


@base.post("/api/conversations/{identifier}/confirm")
def confirm(identifier:str,body:dict=Body(...)): return agents.confirm(identifier,body["revision"])


@base.post("/api/conversations/{identifier}/save")
def save(identifier:str): return agents.save(identifier)


@base.post("/api/studies")
def study(body:dict=Body(...)): return research.create_study(body)


@base.post("/api/compatibility")
def compatibility(body:dict=Body(...)): return research.compatibility(body["study_id"],body["factor_id"])


@base.post("/api/runs")
def run(body:dict=Body(...)):
    return jobs.start("因子分析",lambda c,p,j:research.run(body,c,p),"study:"+body["study_id"]+":"+body["factor_id"])


@base.post('/api/runs/archive')
def archive_runs(body:dict=Body(...)):
    return store.archive_runs(body['study_id'],body['run_ids'])


@base.post("/api/compare")
def compare(body:dict=Body(...)): return research.compare(body["study_id"],body["run_ids"])


@base.post("/api/comparisons")
def compare_job(body:dict=Body(...)):
    return research.start_comparison(jobs, body["study_id"], body.get("run_ids"))


@base.get("/api/reports/{kind}/{identifier}.pdf")
def report_pdf(kind: str, identifier: str):
    from .reports import render_pdf
    content = render_pdf(store, kind, identifier)
    return Response(content, media_type="application/pdf", headers={
        "Content-Disposition": f'attachment; filename="factor-{kind}-{identifier[:12]}.pdf"'})


@base.get("/api/jobs/{identifier}/events")
def events(identifier:str,after:int=0): return store.events(identifier,after)


@base.post("/api/jobs/{identifier}/cancel")
def cancel(identifier:str): return jobs.cancel(identifier)


base.mount("/assets",StaticFiles(directory=ROOT/"v4app/static",check_dir=False),name="assets")
agent_os=AgentOS(id="factor-workbench-v4",name="模塊協作測試 v4",agents=agents.agents,db=agents.db,base_app=base,on_route_conflict="preserve_base_app",
                 tracing=True,telemetry=False,cors_allowed_origins=[f"http://127.0.0.1:{PORT}",f"http://localhost:{PORT}","https://os.agno.com"])
app=agent_os.get_app()
