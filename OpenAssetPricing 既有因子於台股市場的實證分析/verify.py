"""Check the public aggregate results using only Python's standard library."""

import csv
from collections import Counter
from math import isclose, isfinite
from pathlib import Path
from statistics import median

RESULTS = Path(__file__).resolve().parent / "results"
HORIZONS = (5, 10, 15, 20, 40, 60, 80, 100, 120, 240)
TARGETS = ("Forward", "MFE", "MAE", "MDD", "TB")
PERIODS = ("2014–2019", "2020–2024")
N = 128
ALPHA = 0.05


def require(condition, context):
    if not condition:
        raise ValueError(f"Check failed: {context}")


def load(filename, *keys):
    records = {}
    with (RESULTS / filename).open(encoding="utf-8", newline="") as stream:
        for row in csv.DictReader(stream, delimiter="\t"):
            key = tuple(row[field] for field in keys)
            require(key not in records, (filename, "duplicate", key))
            records[key] = row
    return records


def adjusted(p_values):
    """Use all 128 hypotheses, including p=1 for insufficient samples."""
    ordered = sorted(p_values, key=p_values.get)
    bh, holm = {}, {}
    cumulative_min, cumulative_max = 1.0, 0.0
    for i in reversed(range(len(ordered))):
        k = ordered[i]
        cumulative_min = min(cumulative_min, p_values[k] * N / (i + 1))
        bh[k] = cumulative_min
    for i, k in enumerate(ordered):
        cumulative_max = max(cumulative_max, p_values[k] * (N - i))
        holm[k] = min(1.0, cumulative_max)
    return bh, holm


def persistence(factors, rows, setting):
    comparable, consistent = set(), set()
    p_values = {}
    for k in factors:
        pair = [rows[k, setting, period] for period in PERIODS]
        eligible = all(row["eligible"] == "1" for row in pair)
        p_values[k] = max(float(row["p_positive"]) for row in pair) if eligible else 1.0
        require(0.0 <= p_values[k] <= 1.0, (k, setting, "p"))
        if eligible:
            comparable.add(k)
            if all(int(r["windows"]) >= 10 and
                   int(r["aligned_years"]) >= 0.75 * int(r["eligible_years"]) for r in pair):
                consistent.add(k)

    bh, holm = adjusted(p_values)
    passed = {k for k in consistent if bh[k] < ALPHA}
    return comparable, passed, bh, holm


def main():
    factors = {k: r for (k,), r in load("primary.tsv", "factor").items()}
    periods = load("periods.tsv", "factor", "setting", "period")
    ic = load("rank_ic.tsv", "factor", "horizon")
    require(len(factors) == N and len(periods) == 4 * N, "sample sizes")
    require(len(ic) == N * len(HORIZONS), "IC grid size")

    full = Counter()
    for k, row in factors.items():
        for h in HORIZONS:
            for target in TARGETS:
                value = float(ic[k, str(h)][target])
                require(isfinite(value) and abs(value) <= 1, (k, h, target))
        raw = float(row["raw_ic"])
        forward = float(ic[k, row["horizon"]]["Forward"])
        require(isclose(raw, forward, abs_tol=1e-12), (k, "main IC"))
        if row["p_two_sided"]:
            p = float(row["p_two_sided"])
            require(0 <= p <= 1, (k, "two-sided p"))
            corrected = min(1.0, N * p)
            require(isclose(corrected, float(row["p_bonferroni"])), (k, "Bonferroni"))
            aligned = raw * int(row["expected_sign"]) > 0
            label = "未達顯著"
            if corrected < ALPHA:
                label = "同向顯著" if aligned else "反向顯著"
        else:
            require(not row["p_bonferroni"] and int(row["windows"]) < 5, k)
            label = "無檢定值"
        require(label == row["full_result"], (k, "classification"))
        full[label] += 1

    comparable, stable, bh, _ = persistence(factors, periods, "基準")
    _, conservative, _, holm = persistence(factors, periods, "加嚴")
    strict = {k for k in stable & conservative if holm[k] < ALPHA}
    for k, row in factors.items():
        require(isclose(bh[k], float(row["q_bh"])), (k, "BH"))
        require(isclose(holm[k], float(row["p_strict_holm"])), (k, "Holm"))
        require((k in comparable) == (row["persistence"] != "兩期樣本不足"), (k, "sample"))
        require((k in stable) == (row["persistence"] == "兩期持續有效"), (k, "stability"))
        require((k in strict) == (row["strict_pass"] == "是"), (k, "strict"))

    medians = [median(abs(float(ic[k, "20"][t])) for k in factors) for t in TARGETS]
    require([round(v, 4) for v in medians] == [0.0172, 0.0291, 0.0447, 0.0704, 0.0121],
            "20-day median absolute IC")
    require(full == {"同向顯著": 29, "反向顯著": 10, "未達顯著": 86, "無檢定值": 3}, full)
    require((len(comparable), len(stable), len(strict)) == (97, 9, 5), "cross-period totals")
    print(f"{len(ic) * len(TARGETS):,} RankICs verified. Significant: "
          f"{full['同向顯著']} aligned, {full['反向顯著']} opposite.")
    print(f"Comparable: {len(comparable)}. Persistent: {len(stable)}. Strict: {len(strict)}.")
    print("Strict candidates:", ", ".join(sorted(strict)))


if __name__ == "__main__":
    main()
