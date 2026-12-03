"""Versioned security taxonomy. Independent from the financial field catalog."""

from hashlib import sha256
import json

from .products import PRODUCTS

MARKETS = {"TWSE": "上市", "TPEx": "上櫃", "ESB": "興櫃"}
STOCK_PRODUCTS = {"common", "preferred"}
TECHNOLOGY = ("半導體業", "電腦及週邊設備業", "光電業", "通信網路業", "電子零組件業", "電子通路業", "資訊服務業", "其他電子業")
INDUSTRIES = (*TECHNOLOGY, "電子工業", "金融保險業", "塑膠工業", "食品工業", "水泥工業", "紡織纖維", "電機機械", "其他業")


def industry_id(label):
    return "industry:" + sha256(label.encode()).hexdigest()[:16]


def taxonomy(extra=()):
    nodes = [{"id": "securities", "label": "證券", "parent_id": None, "dimension": None},
             {"id": "market", "label": "市場", "parent_id": "securities", "dimension": "market"},
             {"id": "product", "label": "證券種類", "parent_id": "securities", "dimension": "product"},
             {"id": "industry", "label": "產業", "parent_id": "securities", "dimension": "industry"},
             {"id": "technology", "label": "科技", "parent_id": "industry", "dimension": "industry"}]
    nodes += [{"id": "market:" + key, "label": name, "parent_id": "market", "dimension": "market"} for key, name in MARKETS.items()]
    nodes += [{"id": "product:stock", "label": "個股", "parent_id": "product", "dimension": "product"}]
    nodes += [{"id": "product:" + key, "label": name,
               "parent_id": "product:stock" if key in STOCK_PRODUCTS else "product", "dimension": "product"}
              for key, name in PRODUCTS.items()]
    nodes += [{"id": industry_id(name), "label": name, "dimension": "industry",
               "parent_id": "technology" if name in (*TECHNOLOGY, "電子工業") else "industry"}
              for name in sorted(set(INDUSTRIES) | {name for name in extra if name})]
    version = sha256(json.dumps(nodes, ensure_ascii=False, sort_keys=True).encode()).hexdigest()
    return {"version": version, "nodes": nodes}


def labels(row):
    """Do not infer an issuer's historical industry from a current classification."""
    result = ["securities"]
    for dimension in ("market", "product"):
        if row.get(dimension):
            result.extend((dimension, dimension + ":" + row[dimension]))
    product = row.get("product")
    if product in STOCK_PRODUCTS:
        result.append("product:stock")
    if row.get("industry") and (product in STOCK_PRODUCTS or product is None):
        result.extend(("industry", industry_id(row["industry"])))
        if row["industry"] in (*TECHNOLOGY, "電子工業"):
            result.append("technology")
    return sorted(set(result))


def conditions(value, tree):
    if not isinstance(value, list) or len(value) > 32:
        raise ValueError("篩選條件必須是最多 32 列的清單。")
    nodes = {item["id"]: item for item in tree["nodes"]}
    output = []
    seen = set()
    for entry in value:
        if not isinstance(entry, dict) or set(entry) != {"tags"} or not isinstance(entry["tags"], list) or not 1 <= len(entry["tags"]) <= 64:
            raise ValueError("每列條件須選取 1–64 個同類標籤。")
        tags = entry["tags"]
        if any(not isinstance(tag, str) or tag not in nodes or not nodes[tag]["dimension"] for tag in tags):
            raise ValueError("未知的證券標籤。")
        if len({nodes[tag]["dimension"] for tag in tags}) != 1:
            raise ValueError("同一條件列請選同類標籤；不同類請新增條件列。")
        dimension = nodes[tags[0]]["dimension"]
        if dimension in seen:
            raise ValueError("條件類別不可重複，請在同一列選取多個標籤。")
        seen.add(dimension)
        output.append({"tags": sorted(set(tags))})
    return output


def match(row, filters, tree):
    present = set(row["tags"] if "tags" in row else labels(row))
    nodes = {item["id"]: item for item in tree["nodes"]}
    unknown = False
    for clause in filters:
        if present.intersection(clause["tags"]):
            continue
        dimension = nodes[clause["tags"][0]]["dimension"]
        if dimension == "industry" and row.get("product") in PRODUCTS.keys() - STOCK_PRODUCTS:
            return "excluded", "tag_condition"
        if not row.get(dimension) or (dimension == "industry" and not row.get("product")):
            unknown = True
        else:
            return "excluded", "tag_condition"
    return ("unknown", "missing_historical_tag") if unknown else ("included", "eligible")
