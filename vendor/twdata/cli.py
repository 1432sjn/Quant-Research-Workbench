import json
import sys
from collections import Counter
from contextlib import ExitStack
from pathlib import Path
from typing import Annotated

import typer

from .catalog import ALIASES, DATASETS, PROVIDERS, inventory
from .core import INSTITUTIONAL_SHARE_FIELD, SUCCESS, Client
from .library import DEFAULT_CACHE_WORKERS, MAX_CACHE_WORKERS
from .progress import Progress
from .acquisition import catalog_status, options as listing_options, plan_get, run_get
from .request import field_names, identity_plan, refresh_identity, symbols
from .universe import build, export_pool


app = typer.Typer(no_args_is_help=True, pretty_exceptions_show_locals=False)
universe = typer.Typer(no_args_is_help=True, help="建立每日可交易股票池及匯入官方快取。")
app.add_typer(universe, name="universe")
research = typer.Typer(no_args_is_help=True, help="V5.3 每日股票池、公司行動與進階處理。")
app.add_typer(research, name="research")
Start = Annotated[str | None, typer.Option(help="起日 YYYY-MM-DD（含）")]
End = Annotated[str | None, typer.Option(help="迄日 YYYY-MM-DD（含）")]
Code = Annotated[str | None, typer.Option(help="證券代號，如 2330")]
Market = Annotated[str | None, typer.Option(help="市場：TWSE 或 TPEx")]
CacheWorkers = Annotated[int, typer.Option("--cache-workers", min=1, max=MAX_CACHE_WORKERS, help="本機檔案盤點執行緒數")]
Symbol = Annotated[str | None, typer.Option(help="上市、上櫃證券代號，如 3711 或 0050")]
SelectedFields = Annotated[str | None, typer.Option(help="以逗號分隔欄名，如 開盤價,收盤價")]
Grain = Annotated[str | None, typer.Option(help="native、day、week、month、quarter、year、event、snapshot；依欄位而定")]
ISIN = Annotated[str | None, typer.Option(help="代號曾重用時指定官方證券身分")]
ApplyUniverse = Annotated[bool, typer.Option("--apply-universe", help="回測時依逐日可交易股票池篩選；預設保留官方紀錄")]


@app.callback()
def root(context: typer.Context, data_root: Annotated[Path | None, typer.Option(help="覆寫 DATA_ROOT")] = None):
    """台股金融資料管理。輸入 twdata help 查看中文快速入門。"""
    if context.invoked_subcommand not in {"help", "tree-check"}:
        context.obj = Client(data_root)


GET_EXAMPLE = 'uv run twdata get --symbol 3711 --fields "開盤價,成交股數" --grain day'
OPTIONS_EXAMPLE = 'uv run twdata options --symbol 3711 --fields "開盤價,成交股數"'
GET_HELP = f"""互動選擇：uv run twdata get
預覽缺口：{GET_EXAMPLE} --dry-run
執行匯出：{GET_EXAMPLE}

市場固定台股，支援上市、上櫃的股票與基金等現貨證券。時間從 2000 年起依掛牌身分及已發布資料取數。
取數保留官方紀錄；匯出時用 export 或 split 的 --apply-universe 依逐日股票池篩選。
非互動執行請提供 --symbol、--fields、--grain。進度在 stderr；結果 JSON 在 stdout。
"""


@app.command("help")
def show_help(context: typer.Context,
              command: Annotated[list[str] | None, typer.Argument(help="要查的指令，例如 get 或 universe build")] = None):
    """查看中文快速入門，或查指定指令的完整參數。"""
    with ExitStack() as stack:
        target = context.parent
        for name in command or []:
            lookup = getattr(target.command, "get_command", None)
            child = lookup(target, name) if lookup else None
            if child is None:
                path = " ".join(command)
                typer.echo(f"找不到指令：{path}。請執行 uv run twdata help 查看指令清單。", err=True)
                raise typer.Exit(2)
            target = stack.enter_context(child.make_context(name, [], parent=target, resilient_parsing=True))

        if not command:
            typer.echo(f"台股資料快速入門\n\n查共同粒度：{OPTIONS_EXAMPLE}\n{GET_HELP}"
                       "\n查詳細參數：uv run twdata help get\n"
                       "查股票池指令：uv run twdata help universe build\n")
        rendered = target.get_help()
        if rendered:
            typer.echo(rendered)
        if command == ["get"]:
            typer.echo(f"\n{GET_HELP}")
        elif command == ["options"]:
            typer.echo(f"\n查標的：uv run twdata options\n查標的欄位：uv run twdata options --symbol 3711\n"
                       f"查共同粒度：{OPTIONS_EXAMPLE}\n只讀取本機資料。")


def emit(value):
    encoded = json.dumps(value, ensure_ascii=False, indent=2, default=str)
    try:
        encoded.encode(sys.stdout.encoding or "utf-8")
    except UnicodeEncodeError:
        # Windows legacy encodings cannot emit every official symbol; retain valid JSON escapes.
        encoded = json.dumps(value, ensure_ascii=True, indent=2, default=str)
    typer.echo(encoded)


def emit_result(result):
    emit(result)
    code = {"no_data": 1, "partial": 3, "failed": 4}.get(result["status"])
    if code is not None:
        raise typer.Exit(code)


@app.command("options")
def list_options(context: typer.Context, symbol: Symbol = None,
                 fields: SelectedFields = None, isin: ISIN = None,
                 products: Annotated[bool, typer.Option("--products", help="列出品項分類")] = False,
                 product: Annotated[str | None, typer.Option(help="依品項列出有本機證據的標的")] = None,
                 only: Annotated[str | None, typer.Option(help="只顯示 fields 或 grains")] = None):
    """從本機官方資料查標的、欄位與可選粒度。"""
    if not symbol and (fields is not None or isin is not None or only is not None):
        raise ValueError("查欄位、粒度或 ISIN 時必須指定 --symbol")
    if (products and (symbol or product)) or (product and symbol):
        raise ValueError("--products、--product、--symbol 請擇一")
    if only not in {None, "fields", "grains"}:
        raise ValueError("--only 只支援 fields、grains")
    result = listing_options(context.obj, symbol, fields, isin, include_other=only is None, product=product, products=products)
    if only == "fields":
        emit({"symbol": symbol, "status": result.get("status", "已驗證身分"),
              "fields": [{key: row[key] for key in ("field", "status", "unit", "type")} for row in result["fields"]]})
    elif only == "grains":
        if fields is None:
            raise ValueError("查共同粒度請一併指定 --fields")
        emit({"symbol": symbol, "grains": result["grains"]})
    else:
        emit(result)


def can_prompt():
    return sys.stdin.isatty() and sys.stderr.isatty()


def prompt(label, default=None):
    typer.echo(f"{label}{f' [{default}]' if default is not None else ''}：", nl=False, err=True)
    try:
        value = sys.stdin.readline()
    except KeyboardInterrupt as error:
        raise typer.Abort() from error
    if not value:
        raise typer.Abort()
    value = value.strip()
    return value if value or default is None else default


def complete_request(client, symbol, fields, grain, isin):
    interactive = any(value is None for value in (symbol, fields, grain))
    if interactive and not can_prompt():
        raise ValueError("非互動模式請提供 --symbol、--fields、--grain")
    if symbol is None:
        typer.echo("市場：台股｜工具：上市、上櫃現貨證券｜起點：2000-01-01", err=True)
        symbol = prompt("輸入股票代號（可先用 twdata options 查詢）")
    if interactive and isin is None:
        identities = symbols(client, symbol).get(symbol, {})
        if len(identities) > 1:
            typer.echo("可用證券身分：" + "、".join(sorted(identities)), err=True)
            isin = prompt("輸入 ISIN")
    if fields is None:
        choices = listing_options(client, symbol, isin=isin, include_other=False)
        offered = [item["field"] for item in choices["fields"] if item["status"] == "可使用"]
        if not offered:
            raise ValueError(f"{symbol} 待驗證：沒有已確認可使用的欄位")
        typer.echo("可用欄位：" + "、".join(offered), err=True)
        fields = prompt("輸入欄位（以逗號分隔）", default=",".join(offered[:4]))
    selected = field_names(fields)
    if grain is None:
        choices = listing_options(client, symbol, fields, isin, include_other=False)["grains"]
        if not choices:
            raise ValueError("所選欄位沒有共同可使用的粒度")
        typer.echo("可用粒度：" + "、".join(choices), err=True)
        grain = prompt("輸入粒度", default="day" if "day" in choices else "native")
    return symbol, selected, grain.strip(), isin, interactive


@app.command("get")
def get(context: typer.Context, symbol: Symbol = None, fields: SelectedFields = None,
        grain: Grain = None, isin: ISIN = None, start: Start = None, end: End = None,
        apply_universe: Annotated[bool, typer.Option("--apply-universe", hidden=True)] = False,
        dry_run: Annotated[bool, typer.Option("--dry-run", help="僅規劃，不下載或寫入資料")] = False):
    """依商品與欄位下載缺口並匯出 Feather。"""
    client = context.obj
    if apply_universe:
        raise ValueError("get 保留官方資料；請先取數，再用 export 或 split --apply-universe 進行研究匯出")
    progress = Progress()
    symbol, selected, grain, isin, interactive = complete_request(client, symbol, fields, grain, isin)
    plan = plan_get(client, symbol, selected, grain, isin, start=start, end=end)
    if dry_run:
        emit(plan)
        return
    if interactive:
        typer.echo(f"{plan['symbol']} {plan['name']}｜{', '.join(plan['fields'])}｜{plan['grain']}｜{len(plan['units'])} 工作單位｜{plan['actions']}", err=True)
        answer = prompt("執行並匯出？（Y/n）", default="y").lower()
        while answer not in {"y", "yes", "n", "no"}:
            answer = prompt("請輸入 y 或 n").lower()
        if answer in {"n", "no"}:
            emit({"status": "cancelled"})
            return
    try:
        result = run_get(client, plan, progress, explicit_isin=isin)
    finally:
        progress.finish()
    emit_result(result)


@app.command("inventory")
def capability_inventory(markdown: Annotated[bool, typer.Option("--markdown", help="輸出可閱讀的欄位參考 Markdown")] = False):
    """列出候選來源、實作處置與下一步。"""
    from .capabilities import ALL_FIELDS, markdown_reference, pending_fields

    if markdown:
        typer.echo(markdown_reference(), nl=False)
    else:
        emit({"fields": [item.describe() for item in ALL_FIELDS], "pending_fields": pending_fields(), "sources": catalog_status()})


def fetch_result(report):
    counts = Counter(row["status"] for row in report["units"])
    gaps = [{"dataset": row["dataset"], "market": row["market"], "unit": row["unit"], "status": row["status"], "reason": row["reason"]}
            for row in report["units"] if row["status"] not in SUCCESS]
    verified = [row["anchor"] for row in report["units"] if row["status"] == "complete"]
    status = "partial" if verified and gaps else "complete" if verified else "failed" if counts["failed"] else "no_data"
    emit_result({"status": status, "downloads": report["downloads"], "statuses": counts, "gaps": gaps,
                 "rows": report["precision"]["target_rows"] if "precision" in report else sum(row["rows"] for row in report["units"] if row["status"] == "complete"),
                 "first_verified_unit": min(verified, default=None), "last_verified_unit": max(verified, default=None),
                 **({"precision": report["precision"]} if "precision" in report else {})})


def run_acquisition(client, dataset, start, end, code, market, *, offline=False, force=False, required_fields=()):
    units = client.plan(dataset, start, end, code, market, required_fields=required_fields)
    for unit in units:
        name = unit.setdefault("dataset", dataset)
        source = client.source(name, unit["market"])
        unit.update(dataset=ALIASES.get(name, name), provider=source["provider"])
        if unit["action"] not in {"outside_source", "skip_closed"}:
            if offline:
                unit["action"] = "rebuild"
            elif force:
                unit["action"] = "download"
    progress = Progress()
    progress.start(units)

    def notice(stage, items, _metrics):
        if stage == "calendar":
            progress.stage(f"核對官方交易日曆：{len(items)} 個月份；日報數暫估")
        else:
            for item in items:
                item.update(dataset="twse_institutional", provider="TWSE")
            progress.start(items)

    try:
        return client.fetch(dataset, start, end, code, market, offline=offline, force=force, progress=progress.unit,
                            required_fields=required_fields, notice=notice)
    finally:
        progress.finish()


@app.command("sources")
def sources(all_entries: Annotated[bool, typer.Option("--all")] = False):
    """列出正式資料集；--all 同時列出原始盤點處置。"""
    emit({"datasets": DATASETS, "inventory": list(inventory())} if all_entries else DATASETS)


@app.command("fields")
def fields(dataset: str):
    """查詢標準化與來源原始欄位。"""
    implementation = Client().source(dataset) if dataset == "ohlc" else DATASETS.get(dataset)
    source_id = implementation.get("catalog_id", dataset) if implementation else dataset
    row = next((row for row in inventory() if row["id"] == source_id), None)
    if row is None and implementation is None:
        raise ValueError("未知資料集")
    standardized = {INSTITUTIONAL_SHARE_FIELD: {"type": "int64", "unit": "股", "source_field": "投信買進股數"}} if ALIASES.get(dataset, dataset) == "twse_institutional" else {}
    from .capabilities import ALL_FIELDS
    from .regulatory import KEYS

    route = ALIASES.get(dataset, dataset)
    if route in DATASETS and DATASETS[route].get("format", "").startswith("product_"):
        category = DATASETS[route]["format"].removeprefix("product_")
        standardized.update({name: {"type": kind, "role": "日期或主鍵"} for name, kind in KEYS.get(category, ())})
        for field in ALL_FIELDS:
            info = field.describe()
            if route in info["sources"]:
                standardized[field.field] = {**standardized.get(field.field, {}), "type": field.type, "unit": field.unit, "source_fields": field.raw}
    emit({"dataset": dataset, "implementation": implementation, "source": row, "standardized_fields": standardized})


@app.command("plan")
def plan(context: typer.Context, dataset: str, start: Start = None, end: End = None, code: Code = None, market: Market = None,
         select: Annotated[str | None, typer.Option("--fields", help="上市法人單一標的：檢查選定欄位的下載計畫")] = None):
    """預覽本機讀取、離線重建、下載和來源缺口。"""
    units = context.obj.plan(dataset, start, end, code, market, required_fields=precision_fields(dataset, code, select))
    detail = {}
    if ALIASES.get(dataset, dataset) == "twse_institutional":
        pending = sorted({item["calendar"] for item in units if item.get("calendar_action") in {"download", "rebuild"}})
        downloads = [item for item in units if item["action"] == "download"]
        detail["precision"] = {"calendar_months": pending, "estimated": bool(pending),
                               "unknown_dates": sum(item.get("calendar_status") == "unknown" for item in units),
                               "sector_requests": sum(item["route"] == "sector" for item in downloads),
                               "market_requests": sum(item["route"] == "market" for item in downloads),
                               "estimated_initial_seconds": (len(downloads) + len(pending)) * PROVIDERS["TWSE"]["interval"]}
    emit({"actions": Counter(unit["action"] for unit in units), **context.obj.plan_summary(dataset, units), "units": units, **detail})


@app.command("fetch")
def fetch(context: typer.Context, dataset: str, start: Start = None, end: End = None, code: Code = None, market: Market = None,
          refresh: Annotated[bool, typer.Option(help="重查指定來源，若資料改變則保留版本")] = False,
          select: Annotated[str | None, typer.Option("--fields", help="上市法人單一標的：檢查官方報表是否含選定欄位")] = None):
    """下載未完成的官方資料單位。"""
    required = precision_fields(dataset, code, select)
    fetch_result(run_acquisition(context.obj, dataset, start, end, code, market, force=refresh, required_fields=required))


def precision_fields(dataset, code, select):
    if select is None:
        return ()
    from .acquisition import raw_field_groups
    from .capabilities import BY_NAME
    if ALIASES.get(dataset, dataset) != "twse_institutional" or not code:
        raise ValueError("--fields 僅支援 twse_institutional 搭配 --code")
    entry = next(item for item in inventory() if item["id"] == "historical:twse_t86")
    allowed = {item["name"] for item in entry.get("fields", [])} | {label for label, item in BY_NAME.items() if item.category == "institutional"}
    allowed |= {"年月日", "代號", INSTITUTIONAL_SHARE_FIELD}
    selected = [label.strip() for label in select.replace("，", ",").split(",")]
    if any(label not in allowed for label in selected):
        raise ValueError("未知法人欄位；請用 twdata fields twse_institutional")
    return raw_field_groups(label for label in selected if label not in {"年月日", "代號"})


@app.command("rebuild")
def rebuild(context: typer.Context, dataset: str, start: Start = None, end: End = None, code: Code = None, market: Market = None):
    """以通過雜湊驗證的本機原始檔重建。"""
    fetch_result(run_acquisition(context.obj, dataset, start, end, code, market, offline=True, force=True))


@app.command("validate")
def validate(context: typer.Context, dataset: str, market: Market = None):
    """檢查已提交的成品及原始檔。"""
    rows = context.obj.validate(dataset, market)
    emit(rows)
    if not rows or not all(row["valid"] for row in rows):
        raise typer.Exit(1)


@app.command("coverage")
def coverage(context: typer.Context, dataset: str, market: Market = None,
             revisions: Annotated[bool, typer.Option(help="查詢已保存的原始版本索引")] = False):
    """列出本機實際涵蓋與來源證據。"""
    if dataset == "universe":
        report = context.obj.store.meta / "universe" / "last-build.json"
        emit(json.loads(report.read_text(encoding="utf-8")) if report.exists() else {"status": "unbuilt"})
    else:
        emit(context.obj.revisions(dataset, market) if revisions else context.obj.coverage(dataset, market))


@app.command("export")
def export(context: typer.Context, dataset: str, start: Start = None, end: End = None,
           code: Code = None, market: Market = None,
           select: Annotated[str | None, typer.Option("--fields", help="以逗號分開欄名")] = None,
           grain: Annotated[str | None, typer.Option(help="例如 day、week、month、year")] = None,
           update: Annotated[bool, typer.Option("--update", help="固定匯出檔，按年月日與代號合併每日資料")] = False,
           allow_empty: Annotated[bool, typer.Option("--allow-empty", help="無資料時也產生空 Feather")] = False,
           apply_universe: ApplyUniverse = False):
    """匯出官方紀錄；可選擇套用逐日股票池。"""
    if dataset == "universe":
        if apply_universe:
            raise ValueError("匯出股票池本身不需要 --apply-universe")
        if update:
            raise ValueError("universe 不支援 --update")
        if code or market or select or grain:
            raise ValueError("universe 匯出固定全市場日粒度與三個欄位")
        emit_result(export_pool(context.obj, start, end, allow_empty=allow_empty, report=True))
        return
    selected = [field.strip() for field in select.replace("，", ",").split(",")] if select is not None else None
    emit_result(context.obj.export(dataset, start, end, code, market, selected, grain, update=update, allow_empty=allow_empty,
                                   report=True, apply_universe=apply_universe))


@app.command("split")
def split(context: typer.Context, dataset: str, code: Code = None, market: Market = None, apply_universe: ApplyUniverse = False):
    """依 2000–2020、2021–2023、2024–2026 匯出資料。"""
    groups = context.obj.split(dataset, code, market, apply_universe=apply_universe)
    status = "complete" if groups and all(group["status"] == "complete" for group in groups.values()) else (
        "partial" if any(group["rows"] for group in groups.values()) else "failed" if any(group["status"] == "failed" for group in groups.values()) else "no_data")
    emit_result({"status": status, "rows": sum(group["rows"] for group in groups.values()), "groups": groups})


@app.command("delete")
def delete(context: typer.Context, dataset: str, start: Start = None, end: End = None, code: Code = None,
           market: Market = None, execute: Annotated[bool, typer.Option()] = False,
           plan_id: Annotated[str | None, typer.Option(help="預覽回傳的 plan_id，可核對清單是否變更")] = None):
    """預覽或刪除下載單位；非指定 --execute 不會刪除。"""
    if execute and not plan_id:
        raise ValueError("請先以相同參數預覽，再加上 --execute --plan-id <預覽回傳的 plan_id>")
    emit({"executed": execute, **context.obj.delete(dataset, start, end, code, market, execute=execute, detailed=True, expected=plan_id)})


@app.command("audit")
def audit(context: typer.Context, start: Start = None, end: End = None, code: Code = "2330"):
    """在 metadata/verification 保存股票池與上市個股 OHLC 驗收結果。"""
    from .audit import acceptance

    path, report = acceptance(context.obj, code, start, end)
    emit({"path": path, "ohlc_rows": report["ohlc"]["rows"], "unit_gaps": len(report["ohlc"]["unit_gaps"])})


@universe.command("refresh-identities")
def universe_refresh_identities(context: typer.Context):
    """只更新官方身分名冊，不抓全市場歷史行情。"""
    client = context.obj
    progress = Progress()
    units = identity_plan(client)
    try:
        refresh_identity(client, units, progress)
    finally:
        progress.finish()
    failures = progress.gaps
    emit_result({"status": "complete" if not failures else "partial" if failures < len(units) else "failed",
                 "downloads": progress.downloads, "gap_count": failures,
                 "sources": [{"dataset": item["dataset"], "attempts": client.coverage(item["dataset"], item["market"])[-1:]}
                             for item in units]})


@universe.command("build")
def universe_build(context: typer.Context, start: Start = None, end: End = None,
                   fetch: Annotated[bool, typer.Option(help="先下載官方行情與股別證據")] = False):
    """建立每日股票池及逐市場缺口稽核。"""
    emit(build(context.obj, start, end, fetch=fetch))


@universe.command("import-cache")
def universe_import_cache(context: typer.Context, dataset: str, directory: Path):
    """重新驗證已知格式的官方上櫃舊檔快取。"""
    from .recovery import import_cache

    emit(import_cache(context.obj, dataset, directory))


@app.command("tree-check")
def tree_check(live: Annotated[bool, typer.Option("--live", help="連線取一個最小官方下載單位；預設只列清單")] = False,
               case: Annotated[list[str] | None, typer.Option("--case", help="指定案例，可重複指定")] = None):
    """列出案例或執行官方驗收。退出碼 1 表示失敗，3 表示有案例無法判定。"""
    from .tree_checks import check_tree

    result = check_tree(case, live=live)
    emit(result)
    if any(item["status"] == "failed" for item in result["cases"]):
        raise typer.Exit(1)
    if any(item["status"] == "inconclusive" for item in result["cases"]):
        raise typer.Exit(3)


@research.command("history")
def research_history(context: typer.Context, date: Annotated[str, typer.Option(help="查詢日期 YYYY-MM-DD")],
                     market: Annotated[str, typer.Option(help="TWSE 或 TPEx")],
                     symbol: Annotated[str, typer.Option(help="證券代號")], output_root: Path | None = None):
    """核對歷史候選、異動與已公告的時點；結果不授予正式股票池資格。"""
    emit(context.obj.research(output_root=output_root).historical_evidence(date, market, symbol))


def research_rule(rule):
    return json.loads(rule) if rule.lstrip().startswith("{") else rule


@research.command("preview")
def research_preview(context: typer.Context, start: Start = None, end: End = None,
                     rule: str = "technology", mode: str = "adjusted", warmup_days: int = 180, tail_days: int = 70):
    """預覽依賴、可重用資料和需要補充的報表。"""
    emit(context.obj.research().preview(start, end, rule=research_rule(rule), mode=mode,
                                        warmup_days=warmup_days, tail_days=tail_days))


@research.command("run")
def research_run(context: typer.Context, start: Start = None, end: End = None, rule: str = "technology",
                 mode: str = "adjusted", warmup_days: int = 180, tail_days: int = 70,
                 output_root: Path | None = None, action_file: Path | None = None,
                 fetch: Annotated[bool, typer.Option("--fetch")] = False):
    """建置主要池、篩選池與金融資料；相同設定重跑會接續進度。"""
    actions = json.loads(action_file.read_text(encoding="utf-8-sig")) if action_file else []
    if not isinstance(actions, list) or any(not isinstance(item, dict) for item in actions):
        raise ValueError("事件檔須為事件物件清單")
    service = context.obj.research(output_root=output_root)
    result = service.run(start, end, rule=research_rule(rule), mode=mode, actions=actions,
                         warmup_days=warmup_days, tail_days=tail_days, fetch=fetch,
                         progress=lambda message: typer.echo(message, err=True))
    result["outputs"] = [str(service.output.root / artifact["path"]) for partition in result["partitions"]
                         for artifact in partition["artifacts"].values()]
    emit(result)
    if result["status"] == "partial":
        raise typer.Exit(3)


@research.command("report")
def research_report(context: typer.Context, run_id: str, output_root: Path | None = None):
    """查看股票池、行情、事件與覆蓋成果。"""
    service = context.obj.research(output_root=output_root)
    result = service.report(run_id)
    result["outputs"] = [str(service.output.root / artifact["path"]) for partition in result["partitions"]
                         for artifact in partition["artifacts"].values()]
    emit(result)


@app.command("ui-cache")
def ui_cache(context: typer.Context, cache_workers: CacheWorkers = DEFAULT_CACHE_WORKERS,
             max_files: Annotated[int | None, typer.Option(min=1, help="本階段最多保存幾份新增或更新的檔案索引")] = None):
    """先盤點指定資料根目錄，建立可供工作台直接讀取的快取。"""
    import sqlite3
    from filelock import Timeout as FileLockTimeout
    from .library import LocalLibrary, database_busy

    try:
        emit(LocalLibrary(context.obj, cache_workers=cache_workers).refresh_snapshot(max_files=max_files))
    except (sqlite3.Error, FileLockTimeout) as error:
        if not database_busy(error):
            raise
        raise ValueError("本機資料庫或瀏覽索引正被其他作業占用，請等其他工作台或 CLI 作業結束後重試") from error


@app.command("ui")
def workbench(context: typer.Context, port: Annotated[int, typer.Option(min=0, max=65535, help="本機連接埠；0 自動選擇")] = 8765,
              open_browser: Annotated[bool, typer.Option("--open/--no-open", help="自動開啟瀏覽器")] = True,
              cache_workers: CacheWorkers = DEFAULT_CACHE_WORKERS,
              state_root: Annotated[Path | None, typer.Option(help="股票池與任務的工作目錄")] = None,
              allow_fetch: Annotated[bool, typer.Option("--allow-fetch", help="允許股票池與資料任務下載官方公開資料")] = False,
              legacy: Annotated[bool, typer.Option("--legacy", help="改開既有資料瀏覽與維護介面")] = False):
    """啟動股票池清單管理、股票池資料管理及當前任務。"""
    from .workbench_server import serve, serve_pools

    if legacy:
        if state_root is not None or allow_fetch:
            raise ValueError("--state-root 與 --allow-fetch 只用於股票池工作台。")
        serve(context.obj, port, open_browser, cache_workers=cache_workers)
    else:
        serve_pools(context.obj, port, open_browser, state_root=state_root, allow_fetch=allow_fetch)


def main():
    try:
        app()
    except (ValueError, OSError) as error:
        typer.echo(str(error), err=True)
        raise SystemExit(2) from error


if __name__ == "__main__":
    main()
