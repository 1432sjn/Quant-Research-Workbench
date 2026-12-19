"""Training-only execution; next-open labels on an uncompressed exchange calendar."""
from collections import Counter
import json
import math
import numpy as np
import pandas as pd
from scipy.stats import rankdata

from .contracts import DEFAULT_EVALUATION, FactorSpec
from .data import REQUIRED
from .sandbox import Sandbox, docker_status
from .store import digest, file_sha, write_json

# Bump when common-sample or correlation calculation semantics change.
COMPARISON_VERSION = "v4-comparison-2"


def mean_rank_matrix(frame, columns, minimum, check=lambda: None):
    """Rank each date once, retaining the same pairwise constant-value exclusions."""
    size = len(columns)
    sums, counts = np.zeros((size,size)), np.zeros((size,size),dtype=int)
    for _, group in frame.groupby('date'):
        check()
        if len(group) < minimum:
            continue
        ranks = rankdata(np.round(group[columns].to_numpy(dtype=float),12),axis=0)
        with np.errstate(invalid='ignore',divide='ignore'):
            corr = np.corrcoef(ranks,rowvar=False)
        valid = np.isfinite(corr)
        sums += np.where(valid,corr,0)
        counts += valid
    return [[float(sums[i,j]/counts[i,j]) if counts[i,j] else None for j in range(size)] for i in range(size)]


def finite(value):
    return value is not None and isinstance(value, (float, int, np.number)) and math.isfinite(value)


def correlation(x, y, rank=False):
    x, y = np.asarray(x, dtype=float), np.asarray(y, dtype=float)
    if len(x) < 2 or np.ptp(x) == 0 or np.ptp(y) == 0:
        return None
    if rank:
        # Equivalent compounding orders can differ by ~1e-15. Quantize before
        # ranking so mathematical ties do not become spurious ordering signals.
        x, y = rankdata(np.round(x,12)), rankdata(np.round(y,12))
        if np.ptp(x)==0 or np.ptp(y)==0: return None
    return float(np.corrcoef(x, y)[0, 1])


def hac_t(values, lag):
    """Missing IC dates stay in calendar positions; Bartlett covariance of the mean."""
    a = np.array([float(v) if finite(v) else np.nan for v in values])
    valid = np.isfinite(a)
    n = int(valid.sum())
    if n < 2:
        return None
    mean = float(np.nanmean(a))
    residual = np.where(valid, a - mean, 0)
    variance_sum = float(residual @ residual)
    for k in range(1, min(lag, len(a)-1)+1):
        variance_sum += 2 * (1-k/(lag+1)) * float(residual[k:] @ residual[:-k])
    se = math.sqrt(max(variance_sum, 0)) / n
    return mean / se if se > 1e-14 else None


def forward_label(prices, dates, index, sid, horizon):
    if index + horizon >= len(dates):
        return None, "training_boundary"
    entry = prices.get((dates[index+1], sid))
    if entry is None:
        return None, "missing_entry_session"
    if not entry.get("entry_units_ok", False):
        return None, "unresolved_entry_units"
    opening, closing = entry.get("raw.open"), entry.get("raw.close")
    if not finite(opening) or not finite(closing) or min(opening, closing) <= 0:
        return None, "missing_entry_price"
    wealth = closing/opening
    # Entry-day overnight cash/share adjustment is deliberately excluded.
    for j in range(index+2, index+horizon+1):
        row = prices.get((dates[j], sid))
        if row is None:
            return None, "missing_path_session"
        r = row.get("adjusted.total_return")
        if not finite(r) or r <= -1:
            return None, "missing_path_return"
        wealth *= 1+r
    return wealth-1, "valid"


def summarize(observations, dates, horizons, minimum=20):
    metrics, daily = [], []
    for h in horizons:
        subset = observations[observations.horizon == h]
        by_date = {d:g for d,g in subset.groupby("date")}
        rows = []
        for day in dates:
            g = by_date.get(day, subset.iloc[:0])
            valid = g.dropna(subset=["factor", "return"])
            reason, ric, pic = "ok", None, None
            if len(valid) < minimum:
                reason = "small_cross_section"
            else:
                ric = correlation(valid.factor, valid["return"], True)
                pic = correlation(valid.factor, valid["return"])
                if ric is None: reason = "constant_values"
            rows.append({"date":day,"horizon":h,"eligible":len(g),"factor_valid":int(g.factor.notna().sum()),
                         "label_valid":int(g["return"].notna().sum()),"paired":len(valid),"rank_ic":ric,"pearson_ic":pic,"reason":reason})
        values = [r["rank_ic"] for r in rows if r["rank_ic"] is not None]
        pearson = [r["pearson_ic"] for r in rows if r["pearson_ic"] is not None]
        mean = float(np.mean(values)) if values else None
        std = float(np.std(values, ddof=1)) if len(values)>1 else None
        denom = len(subset)
        metrics.append({"horizon":h,"coverage":float(subset.factor.notna().sum()/denom) if denom else None,
                        "pair_coverage":float(subset[["factor","return"]].notna().all(axis=1).sum()/denom) if denom else None,
                        "rank_ic_mean":mean,"rank_ic_std":std,"rank_ic_ir":mean/std if std and std>1e-14 else None,
                        "rank_ic_t_stat":hac_t([r["rank_ic"] for r in rows],h-1),
                        "pearson_ic":float(np.mean(pearson)) if pearson else None,"ic_days":len(values),"eligible":denom,
                        "label_exclusions":dict(Counter(subset.loc[subset["return"].isna(),"return_reason"]))})
        daily.extend(rows)
    return metrics, daily


class ResearchService:
    def __init__(self, store, data):
        self.store, self.data = store, data

    def create_study(self, request):
        split = self.store.get("splits", request["split_id"])
        dataset = self.store.get("datasets",split["dataset_id"])
        return self.store.put("studies",{"name":request.get("name") or "單因子研究", "dataset_id":dataset["id"],
                                        "split_id":split["id"],"evaluation":DEFAULT_EVALUATION,"limitations":dataset["limitations"]},immutable=True,reactivate=True)

    def compatibility(self, study_id, factor_id, *, study=None):
        study = study if study is not None else self.store.get("studies",study_id)
        factor = self.store.get("factors",factor_id)
        spec = FactorSpec.model_validate(factor["spec"])
        dataset = self.store.get("datasets",study["dataset_id"])
        split = self.store.get("splits",study["split_id"])
        issues = []
        if study["evaluation"]["version"]!=DEFAULT_EVALUATION["version"]:
            issues.append("此研究的評估器版本已封存，請建立新的研究再執行。")
        for req in spec.requirements:
            provided = dataset["fields"].get(req.field)
            if provided is None:
                issues.append("缺少欄位："+req.field)
            else:
                if dataset.get('field_quality',{}).get(req.field,{}).get('factor_available') is False:
                    issues.append(req.field+' 沒有可供因子使用的日資料；請檢查來源或公告時點。')
                for key in ("dtype","unit","frequency","adjustment"):
                    if provided[key] != getattr(req,key): issues.append(f"{req.field} 的 {key} 不相容")
        for field in REQUIRED:
            if field not in dataset["fields"]: issues.append("評估器缺少："+field)
        if split["parts"]["train"]["days"] < spec.history_bars + min(study["evaluation"]["horizons"]):
            issues.append("訓練交易日不足以涵蓋預熱與至少一個評估期間")
        if len({p.name for p in spec.parameters}) != len(spec.parameters): issues.append("重複計算參數")
        return {"compatible":not issues,"issues":issues,"warnings":dataset["limitations"],
                "history_bars":spec.history_bars,"training_days":split["parts"]["train"]["days"],"partition":"train"}

    def run(self, request, check, progress):
        study = self.store.get("studies",request["study_id"])
        result = self.compatibility(request["study_id"],request["factor_id"], study=study)
        if not result["compatible"]: raise ValueError("；".join(result["issues"]))
        isolation = docker_status()
        if not isolation["available"]: raise ValueError("Docker 隔離執行器不可用；因子執行已阻擋。")
        factor = self.store.get("factors",request["factor_id"])
        split = self.store.get("splits",study["split_id"])
        dates = split["parts"]["train"]["dates"]
        # Drop holdouts before building any worker input or forward label lookup.
        panel = self.data.frame("datasets",study["dataset_id"],"prices.parquet")
        panel = panel[panel.date.isin(dates)]
        prices = {(r["date"],r["security_id"]):r for r in panel.to_dict("records")}
        eligible = {d:sorted(g[g.eligible].security_id) for d,g in panel.groupby("date")}
        spec = factor["spec"]
        fields = [r["field"] for r in spec["requirements"]]
        parameters = {p["name"]:p["value"] for p in spec["parameters"]}
        records, audit = [], []
        with Sandbox(factor["code"],check) as worker:
            for i, day in enumerate(dates):
                check()
                sids = eligible.get(day,[])
                window = dates[max(0,i-spec["history_bars"]+1):i+1]
                values = {}
                if len(window) >= spec["history_bars"] and sids:
                    history = {sid:[{"date":d,**{f:(float(prices[d,sid][f]) if (d,sid) in prices and finite(prices[d,sid].get(f)) else None) for f in fields}} for d in window] for sid in sids}
                    values = worker.compute(history,parameters)
                    audit.append({"signal_date":day,"input_start":window[0],"input_end":window[-1],"fields":fields,"securities":len(sids)})
                for sid in sids:
                    for h in study["evaluation"]["horizons"]:
                        value,reason = forward_label(prices,dates,i,sid,h)
                        records.append({"date":day,"security_id":sid,"horizon":h,"factor":values.get(sid),"return":value,"return_reason":reason})
                if i%5==0 or i==len(dates)-1: progress("逐日計算因子與訓練報酬",i+1,len(dates),"交易日")
        observations = pd.DataFrame(records,columns=["date","security_id","horizon","factor","return","return_reason"])
        metrics,daily = summarize(observations,dates,study["evaluation"]["horizons"],study["evaluation"]["min_cross_section"])
        check()
        identity = {"name":factor["name"],"study_id":study["id"],"factor_id":factor["id"],"dataset_id":study["dataset_id"],"split_id":study["split_id"],
                    "evaluation":study["evaluation"],"metrics":metrics,"daily":daily,"compatibility":result,"isolation":isolation,"input_audit":audit,
                    "code_sha256":digest(factor["code"]),"engine":"v4-run-2"}
        return self.data._publish("runs",identity,{"observations.parquet":observations},check=check)

    def start_comparison(self, jobs, study_id, run_ids):
        if not isinstance(run_ids, list) or any(not isinstance(i, str) for i in run_ids) or not 2 <= len(set(run_ids)) <= 10:
            raise ValueError("請選擇 2 至 10 個不同結果。")
        ids = sorted(set(run_ids))
        study = self.store.get("studies", study_id)
        runs = [self.store.get("runs", i, omit=('daily', 'input_audit')) for i in ids]
        if study['archived'] or any(r['archived'] for r in runs):
            raise ValueError("研究或分析結果已刪除，請重新選擇。")
        if any(r['study_id'] != study_id for r in runs):
            raise ValueError("只能比較同一研究內的結果。")
        key = digest({'version': COMPARISON_VERSION, 'study_id': study_id,
                      'dataset_id': study['dataset_id'], 'split_id': study['split_id'],
                      'evaluation': study['evaluation'], 'run_ids': ids})
        def calculate(check, progress, job_id):
            result = self.compare(study_id, ids, check, progress, study=study)
            return {**result, 'comparison_version': COMPARISON_VERSION, 'cache_key': key}
        return jobs.start('因子分析比較', calculate, 'compare:' + key, reuse_completed=True)

    def compare(self, study_id, run_ids, check=lambda: None, progress=lambda *args: None, *, study=None):
        check()
        if len(set(run_ids)) < 2 or len(run_ids)>10: raise ValueError("請選擇 2 至 10 個不同結果。")
        runs = [self.store.get("runs",r) for r in dict.fromkeys(run_ids)]
        if any(r["study_id"]!=study_id for r in runs): raise ValueError("只能比較同一個固定研究內的結果。")
        study = study if study is not None else self.store.get("studies",study_id)
        if study["evaluation"]["version"]!=DEFAULT_EVALUATION["version"]:
            raise ValueError("舊版評估結果仍可查看報告；共同樣本重算請使用新版研究。")
        dates = self.store.get("splits",study["split_id"])["parts"]["train"]["dates"]
        frames = []
        for i, r in enumerate(runs):
            progress("讀取分析結果", i, len(runs), "個")
            frames.append(self.data.frame("runs",r["id"],"observations.parquet"))
        key=["date","security_id","horizon"]
        merged = frames[0].dropna(subset=["factor","return"])[key+["factor","return"]].rename(columns={"factor":"factor_0"})
        for i,f in enumerate(frames[1:],1):
            progress("對齊共同股日樣本", i, len(frames), "個")
            merged=merged.merge(f.dropna(subset=["factor","return"])[key+["factor"]].rename(columns={"factor":f"factor_{i}"}),on=key,validate="one_to_one")
        common=[]
        for i,r in enumerate(runs):
            progress("重算共同樣本指標", i, len(runs), "個")
            frame=merged[key+[f"factor_{i}","return"]].rename(columns={f"factor_{i}":"factor"}).copy()
            frame["return_reason"]="valid"
            metrics,daily=summarize(frame,dates,study["evaluation"]["horizons"],study["evaluation"]["min_cross_section"])
            common.append({"run_id":r["id"],"name":r["name"],"metrics":metrics,"daily":daily})
        matrices=[]
        for h in study["evaluation"]["horizons"]:
            progress(f"計算 {h} 日因子相關矩陣")
            matrix=mean_rank_matrix(merged[merged.horizon==h], [f'factor_{i}' for i in range(len(runs))], study['evaluation']['min_cross_section'], check)
            matrices.append({"horizon":h,"matrix":matrix,"pairs":int((merged.horizon==h).sum())})
        check()
        return {"study_id":study_id,"runs":[{"id":r["id"],"name":r["name"],"metrics":r["metrics"]} for r in runs],
                "common":common,"correlations":matrices,"correlation_method":"共同股日樣本的每日 Spearman 相關平均",
                "common_sample_rows":len(merged)}
