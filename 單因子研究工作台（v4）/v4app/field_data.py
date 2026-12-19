"""Additional official data; keep native observations and never backdate filings."""
from collections import Counter
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo
import json
import math
import pandas as pd
import pyarrow as pa
import pyarrow.feather as feather
import pyarrow.parquet as pq
from twdata.capabilities import price_value, signed
from twdata.pool_fields import OBSERVATION_SCHEMA
from twdata.stock_evidence import OfficialEvidence
from twdata.pool_fields import required_columns, month_end
from .fields import CATALOG, SOURCE_FIELDS, ROUTES

TAIPEI=ZoneInfo('Asia/Taipei')

def source_summary(client,start,end):
    result={}
    for category in ('institutional','revenue','financial'):
        rows=[r for source in set(ROUTES[category].values()) for r in client.store.read(source)
              if r['status']=='complete' and r['anchor'][:7]>=start[:7] and r['anchor']<=end]
        result[category]={'cached_reports':len(rows),'cached_from':min((r['anchor'] for r in rows),default=None),
                          'cached_to':max((r['anchor'] for r in rows),default=None)}
    return result

def align_native(base,observations,field):
    """Daily reports are retrospective; filings start strictly after capture/publication."""
    values=pd.Series(float('nan'),index=base.index,dtype='float64')
    rows=[r for r in observations if r['field_id']==field]
    if not rows:return values
    if CATALOG[field]['native_frequency']=='day':
        book={}
        for row in rows:
            key=(str(row['date']),row['security_id'])
            value=row['value'] if row['status']=='available' else None
            if key in book and book[key]!=value:book[key]=None
            else:book[key]=value
        return pd.Series([book.get((d,s),float('nan')) for d,s in zip(base.date,base.security_id)],index=base.index,dtype='float64')
    events={}
    for row in rows:
        known=max(datetime.fromisoformat(str(row[k])) for k in ('available_at','retrieved_at'))
        if known.tzinfo is None:continue
        available=(known.astimezone(TAIPEI).date()+timedelta(days=1)).isoformat()
        events.setdefault(row['security_id'],[]).append((available,str(row['date']),row))
    expiry=62 if CATALOG[field]['native_frequency']=='month' else 190
    for sid,group in base.groupby('security_id',sort=False):
        stream=sorted(events.get(sid,[]),key=lambda e:(e[0],e[1],e[2]['source_revision']))
        i=0;latest=None;conflict=False
        for index,day in group.date.sort_values().items():
            while i<len(stream) and stream[i][0]<=day:
                event=stream[i];i+=1
                if latest is None or event[1]>latest[1] or (event[1]==latest[1] and event[0]>latest[0]):
                    latest=event;conflict=False
                elif event[:2]==latest[:2] and event[2]['value']!=latest[2]['value']:
                    conflict=True
            if latest and not conflict and latest[2]['status']=='available' and 0<=(date.fromisoformat(day)-date.fromisoformat(latest[1])).days<=expiry:
                values.at[index]=latest[2]['value']
    return values

def quote_values(client,base,fields,check,progress):
    values={f:pd.Series(float('nan'),index=base.index,dtype='float64') for f in fields}
    wanted=set(base.source_revision.dropna());records={}
    for source in ('twse_market_day','tpex_market_day','tpex_legacy_market_day'):
        for record in client.store.read(source)+client.store.revisions(source):
            if record['sha'] in wanted:records[record['sha']]=record
    refs=[]
    for number,(revision,group) in enumerate(base.groupby('source_revision'),1):
        check();progress('讀取成交金額與筆數',number,len(wanted),'份來源')
        record=records.get(revision)
        if not record:continue
        path=client.store.checked(record['product'],record['product_sha'])
        if not path:continue
        book={}
        for row in feather.read_table(path).to_pylist():
            key=(str(row['年月日']),row['市場'],row['代號'])
            if key in book:book[key]=None
            else:book[key]=row
        for row in group.itertuples():
            quote=book.get((row.date,row.market,row.symbol))
            if not quote:continue
            raw=json.loads(quote['原始欄位'] or '{}')
            for field in fields:
                try:
                    value=price_value('成交金額',quote,raw) if field=='trading.amount' else signed(raw.get('成交筆數',raw.get('成交筆數(筆)')))
                    value=float(value) if value is not None else float('nan')
                    if math.isfinite(value) and value>=0:values[field].at[row.Index]=value
                except (ValueError,TypeError):pass
        refs.append(reference(record))
    return values,refs

def reference(record):
    return {'dataset':record['dataset'],'url':record['url'],'sha256':record['sha'],'retrieved_at':record['observed']}

def download_sources(client,base,fields,start,end,check,progress):
    attempts=0;issues=[]
    for category in sorted({CATALOG[f]['category'] for f in fields if f in SOURCE_FIELDS}):
        wanted=[f for f in fields if CATALOG[f]['category']==category]
        for market,part in base.groupby('market'):
            source=ROUTES[category].get(market)
            if not source:continue
            codes=sorted(part.loc[part['product']=='common','symbol'].unique()) if category=='financial' else [None]
            for code in codes:
                check()
                lower=str(date.fromisoformat(start)-timedelta(days=240 if category=='financial' else 62 if category=='revenue' else 0))
                group={'dataset':source,'field_ids':wanted}
                required=required_columns(group)
                for unit in client.plan(source,lower,end,code=code,market=market,required_fields=required):
                    if unit['action'] not in {'download','rebuild'}:continue
                    if attempts>=100:return [{'reason':'download_limit_100','count':1}]
                    check();attempts+=1;progress('下載補充資料來源',attempts,100,'份')
                    report=client.fetch(source,lower,end,code=code,market=market,unit_keys={unit['unit']},required_fields=required,
                        progress=lambda *_:check(),notice=lambda *_:check())
                    issues.extend({'reason':'source_'+r['status'],'count':1} for r in report['units'] if r['status'] not in {'complete','official_no_data'})
    return issues

def extra_fields(client,base,fields,start,end,check,progress,observation_path,fetch=False):
    values={};refs=[];counts=Counter();gaps=Counter();writer=None
    quote=[f for f in fields if CATALOG[f]['category']=='quote_extra']
    if quote:
        values,new_refs=quote_values(client,base,quote,check,progress);refs.extend(new_refs)
    native=[f for f in fields if f in SOURCE_FIELDS]
    if not native:return values,refs,{},[]
    # Read one month and up to 128 securities at a time. Native observations are
    # streamed to the snapshot, not accumulated for all years in Python objects.
    values.update({f:pd.Series(float('nan'),index=base.index,dtype='float64') for f in native})
    service=OfficialEvidence(client);source_records={};native_low=[]
    if fetch:
        for issue in download_sources(client,base,native,start,end,check,progress):gaps[('',issue['reason'])]+=issue['count']
    months=list(base.groupby(base.date.str[:7],sort=True))
    try:
        for mi,(month,part) in enumerate(months,1):
            check();progress('讀取法人、營收與財報',mi,len(months),'月份')
            ids=part.security_id.unique()
            for offset in range(0,len(ids),128):
                check();chunk=part[part.security_id.isin(ids[offset:offset+128])]
                members=chunk[[c for c in ('date','market','symbol','security_id','issuer_id','product') if c in chunk]].to_dict('records')
                # Sources were downloaded above; these bounded reads reuse the cache.
                upper=min(end,str(month_end(date.fromisoformat(month+'-01'))))
                output=service.observations(chunk.date.min(),upper,members,native,check,progress,
                    fetch=False,retain_unverified=True)
                rows=output['rows']
                for gap in output['gaps']:gaps[(gap.get('field',''),gap['reason'])]+=gap.get('count',1)
                if rows:
                    # Stable Arrow types also when an entire batch lacks issuer facts.
                    schema=pa.schema([(name,pa.float64() if name=='value' else pa.string()) for name in OBSERVATION_SCHEMA.names])
                    table=pa.Table.from_pylist([{k:(float(r[k]) if k=='value' and r[k] is not None else str(r[k]) if r.get(k) is not None else None) for k in schema.names} for r in rows],schema=schema)
                    if writer is None:writer=pq.ParquetWriter(observation_path,schema)
                    writer.write_table(table)
                for field in native:
                    selected=[r for r in rows if r['field_id']==field]
                    counts[field]+=len(selected)
                    if CATALOG[field]['native_frequency']=='day':values[field].loc[chunk.index]=align_native(chunk,selected,field)
                    else:native_low.extend(selected)
                for row in rows:source_records[(row['source'],row['source_revision'])]=None
    finally:
        if writer:writer.close()
    for field in native:
        if CATALOG[field]['native_frequency']!='day':values[field]=align_native(base,native_low,field)
    for source in {s for s,_ in source_records}:
        for record in client.store.read(source)+client.store.revisions(source):
            if (source,record['sha']) in source_records:refs.append(reference(record))
    if not observation_path.exists():
        pd.DataFrame(columns=OBSERVATION_SCHEMA.names).to_parquet(observation_path,index=False)
    return values,list({r['sha256']:r for r in refs}.values()),dict(counts),[{'field':f,'reason':reason,'count':n} for (f,reason),n in gaps.items()]
