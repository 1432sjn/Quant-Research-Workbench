"""MOPS public form gateway and typed report extraction."""
import base64
import hashlib
import json
import re
from datetime import date
from decimal import Decimal
from urllib.parse import urlencode, urlsplit

from .catalog import check_url
from .parsing import Unconfirmed, as_date, candidate_code, clean, html_document
from .reit import distribution_dates


GATEWAY = "https://mops.twse.com.tw/mops/api/redirectToOld"
BOOKS = "https://doc.twse.com.tw/server-java/p_t112sb12"
TDR_LABELS = ("公司名稱", "公司代號", "初次申請時發行單位數", "再次發行單位數", "盈轉發行單位數", "其他原因發行單位數",
              "買回臺灣存託憑證單位數", "合計數(A)", "每單位存託憑證表彰原股股數(B)", "原股已發行股數(C)", "控管比例(A*B/C)")


def field_pairs(doc):
    return {clean(label.text_content()): clean(label.xpath("following-sibling::td[1]")[0].text_content())
            for label in doc.xpath("//th[following-sibling::td]")}


def documents_from(doc, code):
    for line in doc.xpath("//tr[td]"):
        cells = line.xpath("./td")
        if len(cells) != 8 or clean(cells[0].text_content()) != code:
            continue
        href = cells[5].xpath("string(.//a/@href)")
        match = re.fullmatch(r'javascript:readfile\("([A-Z])","([A-Za-z0-9_]+\.pdf)"\);?', href)
        if not match or clean(cells[5].text_content()) != match[2]:
            raise Unconfirmed("REIT 電子書附件名稱不符")
        yield {"證券簡稱": clean(cells[1].text_content()), "文件類型": clean(cells[2].text_content()),
               "文件名稱": match[2], "檔案大小": clean(cells[6].text_content()), "_文件類型碼": match[1],
               "報告期間原文": clean(cells[3].text_content()), "資料細節說明": clean(cells[4].text_content()),
               "官方上傳日期": str(as_date(clean(cells[7].text_content())))}


def book_data(client, http, unit, params, outputs, metrics, *, latest_pdf):
    url = BOOKS + "?" + urlencode({"step": 0, "key": "", "id": "", **params})
    check_url(url, "TWSE")
    payload = client.download(http, url, "TWSE", metrics)
    outputs.append({"api": "reit_book_index", "parameters": params, "url": url, "payload": base64.b64encode(payload).decode("ascii")})
    if not latest_pdf:
        return
    candidates = [book for book in documents_from(html_document(payload), unit.code) if book["文件類型"] == "財務報告書"]
    if not candidates:
        return
    # The official catalog gives an upload day, but no time of day.
    chosen = max(candidates, key=lambda book: (book["官方上傳日期"], book["文件名稱"]))
    target = BOOKS + "?" + urlencode({"step": 9, "mtype": chosen["_文件類型碼"], "filename": chosen["文件名稱"]})
    redirect = client.download(http, target, "TWSE", metrics)
    stem = re.escape(chosen["文件名稱"][:-4])
    path = re.search(rf"URL=(/pdf/{stem}_[0-9_]+\.pdf)", redirect.decode("ascii", errors="ignore"), re.I)
    if not path:
        raise Unconfirmed("REIT 電子書沒有回傳對應的官方 PDF 路徑")
    pdf_url = "https://doc.twse.com.tw" + path[1]
    check_url(pdf_url, "TWSE")
    pdf = client.download(http, pdf_url, "TWSE", metrics)
    if not pdf.startswith(b"%PDF-") or len(pdf) != int(chosen["檔案大小"].replace(",", "")):
        raise Unconfirmed("REIT 電子書 PDF 格式或檔案大小與目錄不符")
    outputs.append({"api": "reit_book_pdf", "parameters": chosen, "url": pdf_url, "payload": base64.b64encode(pdf).decode("ascii")})


def query(client, http, unit, source, metrics):
    outputs = []

    def request(api, **params):
        reply = client.download(http, GATEWAY, "MOPS", metrics, form={"apiName": api, "parameters": params})
        info = json.loads(reply)
        if info.get("code") != 200:
            raise Unconfirmed("MOPS 未提供可核對的報表")
        url = info["result"]["url"]
        check_url(url, "MOPS")
        target = urlsplit(url)
        if target.path != f"/mops/web/{api}" or not re.fullmatch(r"parameters=[0-9a-f]+", target.query):
            raise Unconfirmed("MOPS 回傳的報表路徑不符")
        payload = client.download(http, url, "MOPS", metrics)
        outputs.append({"api": api, "parameters": params, "gateway": info, "payload": base64.b64encode(payload).decode("ascii")})
        return html_document(payload)

    def select_reit(listing):
        buttons = listing.xpath(f'//input[@type="button"][@value="{unit.code}"][@onclick]')
        venue = "上市" if unit.market == "TWSE" else "上櫃"
        for button in buttons:
            cells = button.xpath("ancestor::tr[1]/td")
            if len(cells) < 4 or clean(cells[3].text_content()) != venue:
                continue
            action = button.get("onclick")
            issuer = re.search(r"ISSUER_STOCK_CODE\.value='([A-Z0-9]+)'", action)
            bond = re.search(r"BOND_ID\.value='([0-9A-Z]+)'", action)
            kind = re.search(r"KIND\.value='([0-9]+)'", action)
            if issuer and bond and bond[1] == unit.code and kind:
                return dict(ISSUER_STOCK_CODE=issuer[1], BOND_ID=bond[1], KIND=kind[1])
        return None

    fmt = source["format"]
    if fmt == "product_tdr_ratio":
        request("ajax_t132sb05_5", encodeURIComponent=1, step=1, firstin=True, off=1,
                TYPEK="sii" if unit.market == "TWSE" else "otc")
    elif fmt == "product_tdr_underlying":
        request("ajax_t132sb05_1", step=1, firstin=1, off=1, TYPEK="sii" if unit.market == "TWSE" else "otc")
    elif fmt == "product_preferred_terms":
        # The issuer prefix chooses a lookup only; every returned series must match the requested security.
        listing = request("ajax_t47sb12", encodeURIComponent=1, step=1, firstin=1, off=1, TYPEK="all", co_id=unit.code[:4])
        for form in listing.xpath('//form[@action="/mops/web/ajax_t47sb12"]'):
            params = {field.get("name"): field.get("value", "") for field in form.xpath('./input[@type="hidden"][@name]')}
            if (params.get("co_id") == unit.code and params.get("step") == "2" and params.get("seq_no", "").isdecimal()
                    and params.get("TYPEK") == ("sii" if unit.market == "TWSE" else "otc")):
                request("ajax_t47sb12", **params)
    elif fmt in {"product_reit_assets", "product_reit_reports", "product_reit_documents", "product_reit_latest_pdf"}:
        params = select_reit(request("p_t112sb03", firstin=1))
        if params and fmt in {"product_reit_documents", "product_reit_latest_pdf"}:
            book_data(client, http, unit, params, outputs, metrics, latest_pdf=fmt == "product_reit_latest_pdf")
        elif params:
            params.update(key="", id="", COMP="", deb="", firstin="1")
            if fmt == "product_reit_assets":
                request("ajax_p_t56sb25_1", **params, step=0, FROM="p_t112sb09")
            else:
                month = unit.anchor.year * 12 + unit.anchor.month - 3
                first = date(month // 12, month % 12 + 1, 1)
                # The list is small and current. Underlying attachments are not inferred from headlines.
                listing = request("ajax_p_t112sb10", **params, step=1, yy=first.year - 1911, mm=f"{first.month:02d}",
                                  yy2=unit.anchor.year - 1911, mm2=f"{unit.anchor.month:02d}")
                for line in listing.xpath("//tr[td]"):
                    cells = line.xpath("./td")
                    if len(cells) != 5 or clean(cells[0].text_content()) != unit.code or "收益分配" not in cells[3].text_content():
                        continue
                    day = as_date(clean(cells[2].text_content()))
                    action = cells[4].xpath("string(.//input/@onclick)")
                    seq = re.search(r'SEQ_NO\.value="([0-9]+)"', action)
                    if seq and f'DATE1.value="{day:%Y%m%d}"' in action and first <= day <= unit.anchor:
                        request("ajax_p_t112sb10", **params, step=2, DATE1=f"{day:%Y%m%d}", SEQ_NO=seq[1],
                                COMPANY_ID=params["ISSUER_STOCK_CODE"])
    return json.dumps(outputs, ensure_ascii=False, sort_keys=True).encode()


def rows(payload, source, unit):
    retrieved = json.loads(payload)
    documents = [(item, html_document(base64.b64decode(item["payload"], validate=True))) for item in retrieved if item["api"] != "reit_book_pdf"]
    kind = source["format"]
    if kind in {"product_reit_documents", "product_reit_latest_pdf"}:
        matching = [(item, doc) for item, doc in documents if item["api"] == "reit_book_index" and item["parameters"]["BOND_ID"] == unit.code]
        if len(matching) != 1:
            return
        books = list(documents_from(matching[0][1], unit.code))
        if kind == "product_reit_documents":
            for book in books:
                yield unit.code, book["證券簡稱"], book
        else:
            for item in retrieved:
                if item["api"] == "reit_book_pdf" and item["parameters"] in books:
                    yield unit.code, item["parameters"]["證券簡稱"], {**item["parameters"], "PDF原始內容": item["payload"],
                        "PDF_SHA256": hashlib.sha256(base64.b64decode(item["payload"], validate=True)).hexdigest()}
        return
    if kind == "product_tdr_ratio":
        if len(documents) != 1 or documents[0][0]["api"] != "ajax_t132sb05_5":
            raise Unconfirmed("TDR 報表證據不符")
        for table in documents[0][1].xpath("//table[not(.//table)]"):
            headings = [re.sub(r"\s+", "", item.text_content()) for item in table.xpath(".//th")]
            if not set(TDR_LABELS) <= set(headings):
                continue
            for line in table.xpath(".//tr[td]"):
                cells = [clean(cell.text_content()) for cell in line.xpath("./td")]
                if len(cells) == len(TDR_LABELS) and candidate_code(cells[1]):
                    yield cells[1], cells[0], dict(zip(TDR_LABELS, cells, strict=True))
        return
    if kind == "product_tdr_underlying":
        labels = ("存託憑證代號", "存託憑證原股上市證券市場及證券代碼", "公司名稱", "公司英文名稱", "原股掛牌交易所網址", "備註")
        if len(documents) != 1 or documents[0][0]["api"] != "ajax_t132sb05_1":
            raise Unconfirmed("TDR 原股代號報表證據不符")
        for table in documents[0][1].xpath("//table[not(.//table)]"):
            headings = [clean(cell.text_content()) for cell in table.xpath(".//th")]
            if not set(labels) <= set(headings):
                continue
            for line in table.xpath(".//tr[td]"):
                cells = line.xpath("./td")
                if len(cells) not in {len(labels) - 1, len(labels)}:
                    continue
                values = [clean(cell.text_content()) for cell in cells]
                if len(values) < len(labels):
                    values.append("")
                code = values[0]
                if not candidate_code(code):
                    continue
                values[1] = " ".join(" ".join(cells[1].itertext()).split())
                values[4] = cells[4].xpath("string(.//a/@href)") or values[4]
                yield code, values[2], dict(zip(labels, values, strict=True))
        return
    if kind == "product_reit_reports":
        details = {}
        for item, doc in documents[2:]:
            params = item["parameters"]
            detail = field_pairs(doc)
            if detail.get("證券代號") != unit.code or detail.get("公告序號") != params["SEQ_NO"]:
                continue
            announced = doc.xpath('//td[normalize-space()="公告日期："]/following-sibling::td[1]')
            if len(announced) != 1 or as_date(clean(announced[0].text_content())) != as_date(params["DATE1"]):
                continue
            details[params["DATE1"], params["SEQ_NO"]] = detail.get("2.內容", "")
    for item, doc in documents[1:]:
        if kind == "product_preferred_terms":
            raw = field_pairs(doc)
            if raw.get("股票代號") != unit.code or not {"發行日期", "股息", "轉換權(有/無)", "是否收回(是/否)"} <= raw.keys():
                raise Unconfirmed("特別股權利明細的代號或欄位不符")
            if as_date(raw["發行日期"]) > unit.anchor:
                raise ValueError("特別股發行日期超出擷取日")
            yield unit.code, raw.get("特別股名稱"), {**raw, "發行期別": str(item["parameters"]["seq_no"])}
        elif kind == "product_reit_assets":
            raw = field_pairs(doc)
            if raw.get("受益證券代號") != unit.code or not raw.get("國際編碼"):
                raise Unconfirmed("REIT 資產報表的代號或 ISIN 不符")
            group = None
            assets = {}
            for line in doc.xpath("//tr[th and td]"):
                headings = [clean(cell.text_content()) for cell in line.xpath("./th")]
                values = [clean(cell.text_content()) for cell in line.xpath("./td")]
                if len(headings) == 2 and re.fullmatch(r"標的[一二三四五六七八九十]+", headings[0]):
                    group = headings.pop(0)
                if group and len(headings) == len(values) == 1 and headings[0] in {"名稱", "地點", "型式", "樓層", "面積", "估價金額", "備註"}:
                    assets.setdefault(group, {})[headings[0]] = values[0]
            for key, data in assets.items():
                if data.get("名稱"):
                    yield unit.code, raw.get("中文簡稱"), {**data, "資產編號": key, "ISIN": raw["國際編碼"]}
        elif kind == "product_reit_reports" and item["parameters"]["step"] == 1:
            for line in doc.xpath("//tr[td]"):
                cells = line.xpath("./td")
                if len(cells) != 5 or clean(cells[0].text_content()) != unit.code:
                    continue
                day = as_date(clean(cells[2].text_content()))
                action = cells[4].xpath("string(.//input/@onclick)")
                reference = re.search(r'SEQ_NO\.value="([0-9]+)"', action)
                requested = item["parameters"]
                first = date(int(requested["yy"]) + 1911, int(requested["mm"]), 1)
                if not reference or not first <= day <= unit.anchor or f'DATE1.value="{day:%Y%m%d}"' not in action:
                    raise Unconfirmed("REIT 公告日期或序號無法核對")
                subject = " ".join(cells[3].text_content().split())
                body = details.get((f"{day:%Y%m%d}", reference[1]), "")
                normalized = re.sub(r"\s+", "", body)
                amount = re.search(r"每(壹仟|一千|1000|一|1)(?:個|一個)?受益權單位分配現金收益(?:新[臺台]幣)?([0-9,]+(?:\.[0-9]+)?)元", normalized)
                cash = None
                if amount:
                    cash = str(Decimal(amount[2].replace(",", "")) / (1000 if amount[1] in {"壹仟", "一千", "1000"} else 1))
                yield unit.code, clean(cells[1].text_content()), {"主旨": subject, "公告序號": reference[1],
                    "分配明細": body or None, "每單位現金分配": cash,
                    **{label: value.isoformat() for label, value in distribution_dates({"分配明細": body}).items()},
                    "公告類別": "收益分配" if "收益分配" in subject else "信託／資產公告" if any(term in subject for term in ("信託財產", "鑑估", "資產", "績效報告")) else "其他重大訊息",
                    "session_date": str(day)}
