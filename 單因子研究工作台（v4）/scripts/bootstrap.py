import sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from v4app.store import Store
from v4app.config import STATE
from v4app.data import DataService, DEFAULT_CONDITIONS, REQUIRED

s=Store(STATE)
d=DataService(s)
def progress(*args): print(args,flush=True)
bases=[p for p in s.listing('pools') if p['kind']=='base']
p=bases[0] if bases else d.create_base({'start':'2025-01-01','end':'2025-12-31','name':'基礎股票池 · 2025 官方觀測'},lambda:None,progress)
filtered=[f for f in s.listing('pools') if f.get('parent_id')==p['id']]
f=filtered[0] if filtered else d.filter_pool({'parent_id':p['id'],'name':'上市科技個股 · 2025','conditions':DEFAULT_CONDITIONS})
print({'base':p['id'],'filtered':f['id'],'securities':f['securities']},flush=True)
if '--dataset' in sys.argv:
    existing=[a for a in s.listing('datasets') if a['pool_id']==f['id']]
    a=existing[0] if existing else d.build_dataset({'pool_id':f['id'],'start':'2025-01-01','end':'2025-12-31','fields':[*REQUIRED,'raw.high','raw.low','volume'],'name':'2025 上市科技 · 開盤含息研究資料'},lambda:None,progress)
    sp=d.split({'dataset_id':a['id']})
    print({'dataset':a['id'],'split':sp['id'],'rows':a['rows'],'valid':a['valid_counts'],'parts':{k:{a:b for a,b in v.items() if a!='dates'} for k,v in sp['parts'].items()}},flush=True)
