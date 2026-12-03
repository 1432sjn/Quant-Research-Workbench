import json
from pathlib import Path
import queue
import subprocess
import threading
import time
import uuid

from .config import IMAGE
from .sandbox_worker import validate_code


def docker_status():
    try:
        r=subprocess.run(["docker","image","inspect",IMAGE,"--format","{{.Id}}"],capture_output=True,text=True,timeout=10)
        return {"available":r.returncode==0,"image":IMAGE,"image_id":r.stdout.strip() if r.returncode==0 else None}
    except (OSError,subprocess.TimeoutExpired):
        return {"available":False,"image":IMAGE}


class Sandbox:
    def __init__(self,code,check=lambda:None):
        validate_code(code)
        self.check=check
        self.name="factor-v4-"+uuid.uuid4().hex
        worker=Path(__file__).with_name("sandbox_worker.py").resolve()
        command=["docker","run","--rm","-i","--name",self.name,"--network","none","--read-only","--cap-drop","ALL",
                 "--security-opt","no-new-privileges","--pids-limit","64","--memory","256m","--cpus","1",
                 "--user","65532:65532","--tmpfs","/tmp:rw,noexec,nosuid,size=16m",
                 "--mount",f"type=bind,source={worker},target=/worker.py,readonly",
                 "--entrypoint","python",IMAGE,"-I","-u","/worker.py"]
        self.proc=subprocess.Popen(command,stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,encoding="utf-8",bufsize=1)
        self.queue=queue.Queue()
        self.errors=[]
        def read():
            for line in self.proc.stdout:
                self.queue.put(line)
            self.queue.put(None)
        def stderr():
            for line in self.proc.stderr:
                if len(self.errors)<20:self.errors.append(line)
        threading.Thread(target=read,daemon=True).start()
        threading.Thread(target=stderr,daemon=True).start()
        try:
            self.send({"code":code})
            response=self.receive(30)
            if not response.get("ready"):
                raise ValueError("因子沙箱啟動失敗")
        except BaseException:
            self.close()
            raise

    def send(self,payload):
        self.check()
        self.proc.stdin.write(json.dumps(payload,ensure_ascii=False,allow_nan=False)+"\n")
        self.proc.stdin.flush()

    def receive(self,timeout=12):
        deadline=time.monotonic()+timeout
        while time.monotonic()<deadline:
            self.check()
            try:line=self.queue.get(timeout=.1)
            except queue.Empty:continue
            if line is None:
                raise RuntimeError("Docker 因子執行器中斷："+"".join(self.errors)[-300:])
            try:return json.loads(line)
            except json.JSONDecodeError:raise ValueError("因子輸出協定錯誤") from None
        raise TimeoutError("因子逐日計算超時")

    def compute(self,history,parameters):
        self.send({"history":history,"parameters":parameters})
        r=self.receive()
        if "error" in r:raise ValueError(r["error"])
        return r["values"]

    def close(self):
        try:
            if self.proc.stdin:self.proc.stdin.close()
            self.proc.wait(timeout=2)
        except Exception:
            subprocess.run(["docker","rm","-f",self.name],capture_output=True,timeout=15)
            if self.proc.poll() is None:self.proc.kill()

    def __enter__(self):return self
    def __exit__(self,*args):self.close()


def trial(code,spec,check=lambda:None):
    fields=[r["field"] for r in spec["requirements"]]
    n=spec["history_bars"]
    history={"contract-probe":[{"date":f"row-{i:04d}",**{f:float(100+i) for f in fields}} for i in range(n)]}
    parameters={p["name"]:p["value"] for p in spec["parameters"]}
    with Sandbox(code,check) as worker:
        result=worker.compute(history,parameters)
        outputs=[result]
        for sign in (1,-1):
            sample={'contract-probe':[{"date":f"row-{i:04d}",**{f:(sign*(i%3-1)*(i+1.) if f.endswith('.net') else (0.01*(i%3-1) if f=='adjusted.total_return' else float(100+(i%3)*7+i))) for f in fields}} for i in range(n)]}
            outputs.append(worker.compute(sample,parameters))
    if not any(value is not None for output in outputs for value in output.values()):
        raise ValueError('完整合成資料測試全部回傳 None，無法驗證有效計算；請修正函數或提供適合此公式的測試案例。')
    return {"passed":True,"kind":"synthetic_contract_probe_not_market_result","output":result,"valid_output_probe":True}
