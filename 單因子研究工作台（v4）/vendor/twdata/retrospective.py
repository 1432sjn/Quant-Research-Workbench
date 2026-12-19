"""Rebuild observed historical membership from dated official reports.

A price/report observation is hindsight evidence. It never asserts an
exhaustive eligible universe or that a row was known by the opening bell.
"""
from bisect import bisect_right
from collections import Counter, defaultdict
import csv
from datetime import date
import hashlib
import json
from pathlib import Path
from shutil import copyfile
from tempfile import TemporaryDirectory
import zipfile

import pyarrow as pa
import pyarrow.parquet as pq

from .forward_prices import ALGORITHM, OHLC, positive
from .historical_industry import normalized_name
from .products import REGISTRY
from .research import Inputs
from .research_api import ApiError, fingerprint, sha256_file, timestamp
from .research_pool import HOURS, parse_day, raw, roster_entry
from .security_tags import MARKETS, PRODUCTS, labels, match, taxonomy
from .stock_evidence import ESB_START, dates
from .storage import write_json
from .universe import full_halts, halt_intervals

POLICY = 'retrospective'
INDUSTRY = ('twse_historical_industry', 'tpex_historical_industry')
QUOTES = ('twse_market_day', 'tpex_market_day', 'tpex_legacy_market_day')
REGISTRIES = tuple(s for values in REGISTRY.values() for s in values)
EXITS = ('twse_delisting', 'tpex_delisting')
HALTS = {'TWSE':'twse_halts', 'TPEx':'tpex_halts'}
QUOTE_COLUMNS = tuple('raw_' + field for field in OHLC)
EXTRA_COLUMNS = [(key, pa.string()) for key in (*QUOTE_COLUMNS, 'quote_known', 'source_revision', 'industry_source')]
EXTRA_COLUMNS += [('volume', pa.int64())]
PRICE_COLUMNS = dict(zip(QUOTE_COLUMNS, ('開盤價', '最高價', '最低價', '收盤價')))


def year_spans(start, end):
    for year in range(int(start[:4]), int(end[:4]) + 1):
        yield str(year), max(start, f'{year}-01-01'), min(end, f'{year}-12-31')


def origin(record):
    return {'dataset': record['dataset'], 'url': record['url'], 'sha256': record['sha'],
            'retrieved_at': record['observed']}


def make_report(counts, coverage):
    from .data_management import quality
    return quality((), coverage, counts=counts)


def official_rows(client, start, end, check, references):
    """Yield one day of observations at a time, pinning the quote and classification."""
    lower, upper = date.fromisoformat(start), date.fromisoformat(end)
    history = Inputs(client, (*REGISTRIES, *EXITS, *HALTS.values(), 'twse_calendar'), lower, upper)
    registry, exits = defaultdict(set), defaultdict(set)
    for dataset in REGISTRIES:
        for record, row, known in history.rows(dataset):
            if (identity := roster_entry(row, known)) and identity['product'] in PRODUCTS:
                references[record['sha']] = origin(record)
                registry[row['市場'], row['代號'], normalized_name(row['個股名稱'])].add(
                    (identity['listing_date'], identity['security_id'], identity['product']))
    for dataset in EXITS:
        for record, row, _ in history.rows(dataset):
            if (day := parse_day(raw(row).get('DelistingDate'))) and row['代號']:
                references[record['sha']] = origin(record)
                exits[row['市場'], row['代號']].add(day)
    exits = {key: sorted(value) for key, value in exits.items()}
    halts = {}
    for market, dataset in HALTS.items():
        records = []
        for record, row, _ in history.rows(dataset):
            references[record['sha']] = origin(record)
            records.append(row)
        halts[market] = halt_intervals(records)
    for record in history.records('twse_calendar'):
        if record['status'] == 'complete' and history.path(record):
            references[record['sha']] = origin(record)
    sessions = {r['年月日'] for _, r, _ in history.rows('twse_calendar')}
    months = history.calendar_window()
    dated_industry = Inputs(client, INDUSTRY, lower.replace(day=1), upper)
    classes = defaultdict(set)
    for dataset in INDUSTRY:
        for record, row, _ in dated_industry.rows(dataset):
            if category := raw(row).get('產業類別'):
                references[record['sha']] = origin(record)
                classes[row['市場'], row['年月日'], row['代號'], normalized_name(row['個股名稱'])].add((category, record['sha']))

    def historical_id(market, code, name, episode):
        return 'observed:' + market + ':' + code + ':' + episode + ':' + hashlib.sha256(name.encode()).hexdigest()[:16]

    quote_records = defaultdict(list)
    quote_inputs = Inputs(client, QUOTES, lower, upper)
    for dataset in QUOTES:
        for record in quote_inputs.records(dataset):
            if record['status'] == 'complete' and quote_inputs.path(record):
                quote_records[record['market'], record['anchor']].append(record)
    import pyarrow.feather as feather
    columns = ['年月日', '市場', '代號', '個股名稱', *PRICE_COLUMNS.values(), '成交股數', '有報價', '發布時間']
    for day in dates(start, end):
        check()
        key = day.isoformat()
        observations, coverage = [], []
        for market in MARKETS:
            records = quote_records[market, key]
            if market == 'ESB':
                state, reason = ('not_established', 'market_not_established') if day < ESB_START else ('unknown', 'missing_historical_market_report')
            elif records:
                state, reason = 'unknown', 'observed_report_not_exhaustive'
            elif day not in sessions and day < min(history.today, months.get(day.replace(day=1), date.min)):
                state, reason = 'closed', 'official_calendar'
            else:
                state, reason = 'unknown', 'missing_historical_market_report'
            coverage.append({'date': key, 'market': market, 'status': state, 'reason': reason})
            # Two reports about the same market-day need an explicit precedence rule.
            if len(records) != 1:
                if len(records) > 1:
                    coverage[-1]['reason'] = 'conflicting_historical_market_reports'
                continue
            record, = records
            references[record['sha']] = origin(record)
            seen = defaultdict(list)
            for q in feather.read_table(quote_inputs.path(record), columns=columns).to_pylist():
                if q['市場'] == market and q['年月日'] == day:
                    seen[q['代號']].append(q)
            for code, quotes in seen.items():
                if len(quotes) != 1:
                    coverage[-1]['reason'] = 'conflicting_historical_market_reports'
                    continue
                q, = quotes
                name = normalized_name(q['個股名稱'])
                dated = classes.get((market, day.replace(day=1), code, name), ())
                categories = {entry[0] for entry in dated}
                industry = next(iter(categories)) if len(categories) == 1 else None
                stop_dates = exits.get((market, code), ())
                boundary = bisect_right(stop_dates, day)
                last_exit = stop_dates[boundary-1] if boundary else date.min
                identities = {(isin, product) for listed, isin, product in registry.get((market, code, name), ())
                              if last_exit < listed <= day}
                if len(identities) == 1:
                    sid, product = next(iter(identities))
                elif not identities and len(categories) == 1:
                    # Dated company class and identical quote name prove an observed stock.
                    # An observation ID is not advertised as an official ISIN.
                    sid, product = historical_id(market, code, name, last_exit.isoformat()), 'common'
                else:
                    continue  # These reports also contain warrants and unidentified securities.
                volume = q['成交股數']
                possible = (volume is not None and volume > 0) or q['有報價'] is True
                if last_exit == day:
                    possible = False
                halted = full_halts(halts[market].get(code, ()), day, HOURS)
                if halted:
                    status, reason = ('unknown', 'halt_quote_conflict') if possible else ('excluded', 'official_full_day_halt')
                elif last_exit == day:
                    status, reason = 'unknown', 'delisting_quote_conflict'
                else:
                    status, reason = ('included', 'official_historical_trade_or_quote') if possible else ('unknown', 'no_confirmed_trade_or_quote')
                observations.append({'date': key, 'market': market, 'symbol': code, 'security_id': sid,
                    'name': q['個股名稱'], 'product': product, 'industry': industry,
                    'status': status, 'reason': reason,
                    'cutoff': None, 'source': record['url'], 'source_revision': record['sha'],
                    'industry_source': next(iter(dated))[1] if industry else None,
                    'quote_known': q['發布時間'].isoformat() if q['發布時間'] is not None else None,
                    'volume': volume, **{field: str(q[label]) if q[label] is not None else None for field, label in PRICE_COLUMNS.items()}})
        yield observations, coverage


def parquet_batches(service, pool, year, *, batch_size=8192, filters=None):
    name = f'members-{year}.parquet'
    if name not in pool['files']:
        return
    path = service.file('pools', pool, name)
    if filters is not None:
        import pyarrow.dataset as ds
        yield from ds.dataset(path, format='parquet').to_batches(filter=filters, batch_size=batch_size)
    else:
        yield from pq.ParquetFile(path).iter_batches(batch_size=batch_size)


def pool_version(service, request, check, progress, *, preview=False):
    from .data_management import ENGINE, MEMBER_SCHEMA, selected_markets, unverified_quality
    parent_id = request['parent_version_id']
    parent = service.read('pools', parent_id) if parent_id else None
    prior = service.read('pools', request['previous_version_id']) if request['previous_version_id'] else None
    refs = {r['sha256']: r for r in parent['references']} if parent else {}
    tree = parent['taxonomy'] if parent else None
    markets = sorted(set(parent['markets']) & set(selected_markets(request['conditions'], tree))) if parent else sorted(MARKETS)
    start, end = request['start'], request['end']
    # Preview reports a clearly labeled sample, and never builds the entire cache in a web request.
    if preview:
        from datetime import timedelta
        end = min(end, (date.fromisoformat(start) + timedelta(days=6)).isoformat())
    coverage = [r for r in service.document('pools', parent, 'coverage.json')
                if start <= r['date'] <= end and r['market'] in markets] if parent else []
    fetch_issues = service.evidence.collect(start, end, check, progress, retrospective=True) if request['fetch'] and not preview else []
    source = None if parent else official_rows(service.client, start, end, check, refs)
    counts, industries, latest, sample = Counter(), set(), None, []
    schema = pa.schema([*MEMBER_SCHEMA, *EXTRA_COLUMNS])
    spans = list(year_spans(start, end))
    with TemporaryDirectory(dir=service.root, prefix='retro-') as temp:
        staged = Path(temp)
        pending = next(source, None) if source is not None else None
        for i, (year, first, last) in enumerate(spans, 1):
            check()
            def groups():
                nonlocal pending
                if parent:
                    if not markets:
                        return
                    import pyarrow.dataset as ds
                    mask = ((ds.field('date') >= first) & (ds.field('date') <= last) & ds.field('market').isin(markets))
                    for batch in parquet_batches(service, parent, year, filters=mask):
                        yield batch.to_pylist()
                else:
                    while pending is not None and pending[1][0]['date'] <= last:
                        rows, daily = pending
                        coverage.extend(daily)
                        yield rows
                        pending = next(source, None)
            path = staged / f'members-{year}.parquet'
            buffer = []
            with pq.ParquetWriter(path, schema, compression='zstd') as writer:
                for group in groups():
                    check()
                    for row in group:
                        if not parent:
                            row['tags'] = labels(row)
                            if row['industry']:
                                industries.add(row['industry'])
                        elif row['status'] != 'excluded':
                            status, reason = match(row, request['conditions'], tree)
                            if status != 'included':
                                row.update(status=status, reason=reason)
                        counts[row['status']] += 1
                        if row['status'] == 'included':
                            latest = max(latest or row['date'], row['date'])
                        if len(sample) < 20:
                            sample.append(row)
                    buffer.extend(group)
                    if len(buffer) >= 8192:
                        writer.write_table(pa.Table.from_pylist(buffer, schema=schema))
                        buffer = []
                if buffer:
                    writer.write_table(pa.Table.from_pylist(buffer, schema=schema))
            progress('building_pool', i, len(spans), 'years')
        tree = tree if parent else taxonomy(industries)
        if preview:
            quality = make_report(counts, coverage)
            return {**request, 'quality': quality, 'sample': sample, 'taxonomy': tree, 'markets': markets,
                    'coverage_days': len(coverage), 'preview_period': [start, end]}
        write_json(staged / 'coverage.json', coverage)
        write_json(staged / 'source-gaps.json', {'fetch_issues': fetch_issues})
        identity = {'engine': ENGINE, **request, 'fixture': False, 'taxonomy': tree, 'markets': markets,
                    'references': sorted(refs.values(), key=lambda r: r['sha256']),
                    'content_hash': fingerprint({p.name: sha256_file(p) for p in sorted(staged.iterdir())}),
                    'lineage_id': prior['lineage_id'] if prior else fingerprint(request),
                    'source_family_id': parent['lineage_id'] if parent else None, 'quality': unverified_quality(counts)}
        if request['fetch']:
            identity['fetch_issues'] = fetch_issues
        def writer(destination):
            for file in staged.iterdir():
                check()
                copyfile(file, destination / file.name)
            return {'pool_version_id': fingerprint(identity), 'latest_member_date': latest}
        return service.publish('pools', identity, writer, check)


def member_rows(service, pool, request, *, only_included=False):
    import pyarrow.dataset as ds
    mask = (ds.field('date') >= request['start']) & (ds.field('date') <= request['end'])
    if only_included:
        mask = mask & (ds.field('status') == 'included')
    for year, _, _ in year_spans(request['start'], request['end']):
        yield from parquet_batches(service, pool, year, filters=mask)


def plan_count(service, pool, request):
    return sum(batch.num_rows for batch in member_rows(service, pool, request, only_included=True))


def price_basis(service, root, request, check):
    # Global for all descendants of this version over the same request period.
    basis = {}
    for batch in member_rows(service, root, request, only_included=True):
        check()
        cols = batch.select(['security_id', 'date', 'volume', *QUOTE_COLUMNS]).to_pylist()
        for row in cols:
            sid, day = row['security_id'], row['date']
            if (sid not in basis or day < basis[sid]) and row['volume'] != 0 and all(positive(row[f]) for f in QUOTE_COLUMNS):
                basis[sid] = day
    return basis


def price_download(service, pool, request, check, progress):
    from .data_management import ENGINE, EXTRA_FIELDS
    root = pool
    while root['parent_version_id']:
        root = service.read('pools', root['parent_version_id'])
    # Retrospective price reports are pinned in the base version. Changing the
    # quote revision requires building a new base, not silently rewriting prices.
    if request['fetch']:
        raise ApiError('PINNED_HISTORICAL_PRICES', '事後重建版已固定原始行情。若要補抓行情，請建立基礎池新版，再選新版下載。', 422)
    basis = price_basis(service, root, {**request, "start": request.get("basis_start", request["start"])}, check)
    used_basis = {}
    price_fields = [f for f in request['fields'] if f not in EXTRA_FIELDS]
    other_fields = [f for f in request['fields'] if f in EXTRA_FIELDS]
    returns, return_evidence = {}, None
    if 'adjusted.total_return' in price_fields:
        from .reconciled_returns import build
        return_rows = [row for batch in member_rows(service, pool, request, only_included=True) for row in batch.to_pylist()]
        returns, return_evidence = build(service.client, return_rows, root, request['start'], request['end'], check)
    series_id = fingerprint({'algorithm': ALGORITHM, 'root_pool': root['version_id'],
                             'start': request['start'], 'end': request['end'], 'basis': basis,
                             'event_coverage': 'unverified', 'return_evidence': return_evidence})
    counts, missing, extras = Counter(), Counter(), []
    coverage = service.document('pools', pool, 'coverage.json')
    gaps = [{**r, 'layer': 'membership'} for r in coverage if request['start'] <= r['date'] <= request['end'] and r['status'] == 'unknown']
    progress('building_prices', 0, pool['quality']['counts']['included'], 'member_days')
    with TemporaryDirectory(dir=service.root, prefix='retro-data-') as temp:
        staged = Path(temp)
        fields = ['date', 'security_id', 'market', 'symbol', *price_fields, 'status', 'reason', 'price_series_version',
                  'basis_date', 'factor', 'raw_available_at', 'adjusted_available_at', 'source_revision']
        with (staged / 'prices.csv').open('w', encoding='utf-8-sig', newline='') as stream:
            writer = csv.DictWriter(stream, fieldnames=fields)
            writer.writeheader()
            for batch in member_rows(service, pool, request):
                check()
                for row in batch.to_pylist():
                    day, market, sid = row['date'], row['market'], row['security_id']
                    if row['status'] == 'unknown':
                        missing['membership', day, market, row['reason']] += 1
                    if row['status'] != 'included':
                        continue
                    if other_fields:
                        extras.append({k: row[k] for k in ('date','market','symbol','security_id','issuer_id','product','name','status')})
                    anchor = basis.get(sid)
                    if anchor:
                        used_basis[sid] = anchor
                    has_raw = all(positive(row[field]) for field in QUOTE_COLUMNS)
                    has_adjusted = has_raw and anchor == day and row['volume'] != 0
                    no_trade = row['volume'] == 0 and not has_raw
                    item = {k: row[k] for k in ('date','market','symbol','security_id','source_revision')}
                    item.update(price_series_version=series_id, basis_date=anchor, factor='1' if has_adjusted else None,
                                raw_available_at=row['quote_known'], adjusted_available_at=row['quote_known'] if has_adjusted else None)
                    for field in price_fields:
                        prefix, stem = field.split('.')
                        item[field] = returns.get((day, sid), (None, 'missing'))[0] if field == 'adjusted.total_return' else row['raw_' + stem] if prefix == 'raw' or has_adjusted else None
                    absent = any(item[f] is None for f in price_fields)
                    reason = ('no_trade' if no_trade else 'verified' if not absent else
                              'missing_raw_ohlc' if not has_raw else 'unverified_factor_chain')
                    if absent and not no_trade:
                        missing['prices', day, market, reason] += 1
                    item.update(status='no_trade' if no_trade else 'missing' if absent else 'verified', reason=reason)
                    counts['rows'] += 1
                    counts['missing'] += absent and not no_trade
                    writer.writerow(item)
                    if counts['rows'] % 100000 == 0:
                        progress('building_prices', counts['rows'], pool['quality']['counts']['included'], 'member_days')
        gaps.extend({'layer':layer, 'date':day, 'market':market, 'reason':reason, 'affected_rows':n}
                    for (layer, day, market, reason), n in sorted(missing.items()))
        if not counts['rows']:
            gaps.append({'layer':'membership', 'reason':'no_verified_member_rows'})
        observations = service.evidence.observations(request['start'], request['end'], extras, other_fields, check, progress) if other_fields else {'rows': [], 'gaps': []}
        gaps.extend(observations['gaps'])
        complete = not gaps
        if not request['allow_partial'] and not complete:
            raise ApiError('INCOMPLETE_DATA', '仍有必要證據缺口；請允許下載已驗證部分及缺口報告。', 422)
        quality = {'complete':complete, 'status':'verified' if complete else 'incomplete', 'gap_count':len(gaps),
                   'row_count':counts['rows'], 'missing_value_rows':counts['missing']}
        observation_keys = ['date','period_start','available_at','security_id','issuer_id','market','field_id','value','source',
                            'source_revision','retrieved_at','filing_scope','dimensions','currency','unit','native_frequency',
                            'status','raw_value','period_kind','context_id']
        with (staged / 'observations.csv').open('w', encoding='utf-8-sig', newline='') as stream:
            writer = csv.DictWriter(stream, fieldnames=observation_keys)
            writer.writeheader()
            writer.writerows(observations['rows'])
        write_json(staged / 'gaps.json', {'complete':complete, 'gaps':gaps, 'fetch_issues':[],
            'counts_note':'同市場、同日、同類缺口合列；affected_rows 為受影響證券日數。個別缺值見 prices.csv。'})
        identity = {'engine':ENGINE, **request, 'fixture':False, 'membership_mode':POLICY,
                    'price_series_version':series_id, 'price_algorithm':ALGORITHM, 'basis_dates':used_basis,
                    'content_hash':fingerprint({p.name:sha256_file(p) for p in sorted(staged.iterdir())}), 'quality':quality}
        write_json(staged / 'provenance.json', {**identity, 'source_references':root['references'],
            'return_evidence': return_evidence,
            'timing':'事後歷史重建，逐日行情與歷史月報不能視為開盤前已知。',
            'adjustments':'尚未核驗完整除權息事件流；因子 1 僅認列固定基準日，其後留空。'})
        with zipfile.ZipFile(staged / 'download.zip', 'w', compression=zipfile.ZIP_DEFLATED) as archive:
            for name in ('prices.csv','observations.csv','gaps.json','provenance.json'):
                archive.write(staged / name, name)
        progress('publishing', counts['rows'], counts['rows'], 'member_days')
        def writer(destination):
            # Keep the large CSVs inside the ZIP; the small reports stay independently downloadable.
            for name in ('download.zip', 'gaps.json', 'provenance.json'):
                check()
                copyfile(staged / name, destination / name)
            return {'dataset_version_id': fingerprint(identity)}
        return service.publish('downloads', identity, writer, check)
