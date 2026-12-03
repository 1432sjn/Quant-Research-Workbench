"""Independent NumPy reference checks against the Docker-executed factor code."""
import copy
import json
import numpy as np
from v4app.sandbox import Sandbox
from v4app.agents import validate_factor_contract
from scripts.public_factor_study.definitions import DEFINITIONS, code_for, spec_for


def validate_all():
    rng=np.random.default_rng(20261203)
    n=270;market=rng.normal(.0002,.008,n)
    histories={}
    for i in range(30):
        returns=(.3+i/20)*market+rng.normal(0,.012,n)
        opening=rng.uniform(50,150,n);closing=opening*(1+rng.normal(0,.01,n))
        histories[str(i)]=[{'date':str(j),'adjusted.total_return':float(returns[j]),'raw.open':float(opening[j]),'raw.close':float(closing[j]),'volume':float(rng.integers(1,1000000)),'trading.amount':float(rng.uniform(1e6,1e8))} for j in range(n)]
    proofs=[]
    for d in DEFINITIONS:
        spec=spec_for(d);validate_factor_contract(spec)
        window={sid:rows[-d['n']:] for sid,rows in histories.items()}
        result={};mode=d['key'];returns=np.array([[row['adjusted.total_return'] for row in rows] for rows in window.values()])
        for index,(sid,rows) in enumerate(window.items()):
            r=returns[index]
            if mode=='momentum':v=np.prod(1+r[:-21])-1
            elif mode=='reversal':v=-(np.prod(1+r)-1)
            elif mode=='lowvol':v=-np.std(r,ddof=1)
            elif mode=='max':v=-np.max(r)
            elif mode=='amihud':v=np.mean(np.abs(r)/np.array([x['trading.amount'] for x in rows]))*1e8
            elif mode=='volume':
                vol=np.array([x['volume'] for x in rows]);v=np.mean((vol[:-1]<vol[-1])+.5*(vol[:-1]==vol[-1]))
            elif mode=='high52':
                wealth=np.r_[1,np.cumprod(1+r)];v=wealth[-1]/wealth.max()
            elif mode=='overnight':v=-np.mean((1+r)*np.array([x['raw.open']/x['raw.close'] for x in rows])-1)
            else:
                m=np.delete(returns,index,axis=0).mean(axis=0)
                if mode=='lowbeta':v=-np.cov(r,m,ddof=1)[0,1]/np.var(m,ddof=1)
                else:
                    y=r[4:];x0=np.c_[np.ones(len(y)),m[4:]];x1=np.column_stack([np.ones(len(y))]+[m[4-j:len(m)-j] for j in range(5)])
                    r2=lambda x:1-np.sum((y-x @ np.linalg.lstsq(x,y,rcond=None)[0])**2)/np.sum((y-y.mean())**2)
                    v=1-r2(x0)/r2(x1)
            result[sid]=float(v)
        with Sandbox(code_for(d)) as worker:
            actual=worker.compute(window,{})
            errors=[abs(actual[sid]-v) for sid,v in result.items()]
            assert max(errors)<1e-7,(mode,max(errors))
            assert worker.compute({sid:rows[:-1] for sid,rows in window.items()},{})=={sid:None for sid in window}
            damaged=copy.deepcopy(window);damaged['0'][-1][d['fields'][0]]=None
            assert worker.compute(damaged,{})['0'] is None
            damaged=copy.deepcopy(window);damaged['0'][-1][d['fields'][0]]=True
            assert worker.compute(damaged,{})['0'] is None
            assert all(v is None for v in worker.compute(window,{'unexpected':1}).values())
            if mode in ['lowbeta','delay']:
                assert all(v is None for v in worker.compute(dict(list(window.items())[:20]),{}).values())
        proof={'key':mode,'passed':True,'independent_numeric_cases':30,'max_abs_error':max(errors),'short_missing_bool_unexpected_parameters':'passed','kind':'docker_vs_numpy_reference_not_market_result'}
        proofs.append(proof);print(json.dumps(proof),flush=True)
    return proofs

if __name__=='__main__':validate_all()
