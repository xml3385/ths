#!/usr/bin/env python3
"""
同花顺金融数据（hithink-finance）定时采集脚本（并发加速版）
仅使用 Python 3 标准库，零外部依赖，4 线程并发拉取（远低于 15 QPS 限流），适合在 GitHub Actions 中运行并同步至 Google Drive。
"""


import argparse
import concurrent.futures
import datetime
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

BASE_URL = "https://fuyao.aicubes.cn"
USER_AGENT = "hithink-github-actions-bridge/1.2"
SHANGHAI_TZ = datetime.timezone(datetime.timedelta(hours=8))
MAX_WORKERS = 4

# 核心宽基与行业指数（用于大盘与板块快照，共 7 只 <= 10 批量上限）
CORE_INDICES = "000001.SH,399001.SZ,399006.SZ,000688.SH,899050.BJ,000300.SH,000852.SH"
# 核心宽基与行业 ETF（用于周度量价与折溢价追踪）
CORE_ETF_LIST = [
    "510300.SH",  # 沪深300ETF
    "510500.SH",  # 中证500ETF
    "560010.SH",  # 中证1000ETF广发
    "588000.SH",  # 科创50ETF
    "159915.SZ",  # 创业板ETF
    "512480.SH",  # 半导体ETF
    "515070.SH",  # 人工智能AIETF
    "512880.SH",  # 证券ETF
    "510880.SH",  # 红利ETF
    "159992.SZ",  # 创新药ETF
    "518880.SH",  # 黄金ETF
    "516160.SH",  # 新能源ETF
]
CORE_ETFS = ",".join(CORE_ETF_LIST)


def now_shanghai() -> datetime.datetime:
    return datetime.datetime.now(SHANGHAI_TZ)


def api_get(path: str, params: dict | None, api_key: str, retries: int = 3) -> dict:
    url = f"{BASE_URL}{path}"
    if params:
        query = urllib.parse.urlencode({k: v for k, v in params.items() if v is not None})
        if query:
            url = f"{url}?{query}"

    last_err = None
    for attempt in range(retries):
        req = urllib.request.Request(
            url,
            headers={
                "X-api-key": api_key,
                "User-Agent": USER_AGENT,
                "Accept": "application/json",
            },
        )
        try:
            with urllib.request.urlopen(req, timeout=20) as resp:
                raw = resp.read().decode("utf-8", errors="replace")
                data = json.loads(raw)
                code = data.get("code")
                if code == 0:
                    return {"ok": True, "data": data.get("data"), "request_id": data.get("request_id")}
                if code in (4001, 5001, 5002, 5003) and attempt < retries - 1:
                    time.sleep(1.5 * (2 ** attempt))
                    continue
                return {
                    "ok": False,
                    "code": code,
                    "message": data.get("message"),
                    "request_id": data.get("request_id"),
                }
        except urllib.error.HTTPError as e:
            last_err = f"HTTP {e.code}"
            if e.code in (429, 500, 502, 503, 504) and attempt < retries - 1:
                time.sleep(1.5 * (2 ** attempt))
                continue
            return {"ok": False, "error": last_err}
        except Exception as e:
            last_err = f"{type(e).__name__}: {e}"
            if attempt < retries - 1:
                time.sleep(1.5 * (2 ** attempt))
                continue
            return {"ok": False, "error": last_err}
    return {"ok": False, "error": last_err or "unknown_error"}


def check_trading_day(api_key: str, today_yyyymmdd: str) -> tuple[bool, list[str]]:
    res = api_get("/api/a-share/calendar/trading-days", None, api_key)
    if not res.get("ok"):
        return True, []
    items = (res.get("data") or {}).get("item") or []
    dates = [str(x.get("date")) for x in items if x.get("date")]
    return (today_yyyymmdd in dates), dates[-10:]


def trim_list(res: dict, max_items: int = 80, key: str = "item") -> dict:
    """保留结构并限制超大列表体积，确保云端文本读取完整不截断。"""
    if not res.get("ok") or not isinstance(res.get("data"), dict):
        return res
    d = dict(res["data"])
    if isinstance(d.get(key), list) and len(d[key]) > max_items:
        d["total_before_trim"] = len(d[key])
        d[key] = d[key][:max_items]
    return {"ok": True, "data": d}


def run_batch(tasks: list[tuple[str, str, dict | None, int | None, str]], api_key: str) -> dict:
    """4 线程并发执行同批次接口拉取，并按需裁剪超长数组。"""
    results: dict = {}

    def _worker(spec: tuple[str, str, dict | None, int | None, str]):
        name, path, params, max_items, list_key = spec
        res = api_get(path, params, api_key)
        if max_items is not None:
            res = trim_list(res, max_items=max_items, key=list_key)
        return name, res

    with concurrent.futures.ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        for name, res in executor.map(_worker, tasks):
            results[name] = res
    return results


def collect_mode(mode: str, api_key: str) -> dict:
    now = now_shanghai()
    today_dash = now.strftime("%Y-%m-%d")
    today_compact = now.strftime("%Y%m%d")

    is_trading, recent_days = check_trading_day(api_key, today_compact)
    result = {
        "source": "同花顺金融数据 API (fuyao.aicubes.cn)",
        "mode": mode,
        "trade_date": today_dash,
        "fetched_at_cst": now.strftime("%Y-%m-%d %H:%M:%S +08:00"),
        "is_trading_day": is_trading,
        "recent_trading_days": recent_days[-5:],
        "datasets": {},
    }

    if mode != "weekly" and not is_trading:
        return result

    ds = result["datasets"]

    if mode == "premarket":
        ds.update(run_batch([
            ("abnormal_monitor_list", "/api/a-share/special-data/abnormal-monitor-list", {"state": "current", "page": 1, "size": 30}, None, "item"),
            ("news_flash_a_share", "/api/news/flash/list", {"tag_id": 21103, "seq": "0"}, 25, "items"),
            ("news_flash_notice", "/api/news/flash/list", {"tag_id": 34843, "seq": "0"}, 25, "items"),
            ("topic_hot_list", "/api/news/topic/hot-list", {"limit": 10, "important_only": "true"}, None, "items"),
            ("ipo_sh_sz_subscribable", "/api/a-share/ipo/calendar-list", {"market": "sh_sz", "status": "subscribable"}, None, "item"),
            ("ipo_sh_sz_awaiting", "/api/a-share/ipo/calendar-list", {"market": "sh_sz", "status": "awaiting_listing"}, None, "item"),
            ("ipo_bj_awaiting", "/api/a-share/ipo/calendar-list", {"market": "bj", "status": "awaiting_listing"}, None, "item"),
        ], api_key))

    elif mode == "auction":
        ds.update(run_batch([
            ("index_snapshot", "/api/a-share-index/prices/snapshot", {"thscodes": CORE_INDICES}, None, "item"),
            ("short_term_benchmark", "/api/a-share/auction/short-term-benchmark", {"date": today_dash}, None, "item"),
            ("auction_opportunities", "/api/a-share/special-data/auction-stock-opportunities", {"date": today_dash, "exclude_st": "true", "page": 1, "size": 20}, None, "item"),
        ], api_key))
        bench_items = ((ds["short_term_benchmark"].get("data") or {}).get("item") or [])[:40]
        bench_codes = ",".join([x["thscode"] for x in bench_items if x.get("thscode")])
        if bench_codes:
            ds["auction_snapshot_benchmark"] = api_get(
                "/api/a-share/auction/snapshot",
                {"thscodes": bench_codes, "stage": "final"},
                api_key,
            )

    elif mode == "midday":
        ds.update(run_batch([
            ("index_snapshot", "/api/a-share-index/prices/snapshot", {"thscodes": CORE_INDICES}, None, "item"),
            ("limit_up_statistics", "/api/a-share/special-data/limit-up-statistics", {"date": today_dash}, None, "item"),
            ("limit_up_pool", "/api/a-share/special-data/limit-up-pool", {"page": 1, "size": 100, "sort_field": "continue_day_cnt", "sort_dir": "desc"}, 80, "item"),
            ("limit_down_pool", "/api/a-share/special-data/limit-down-pool", {"page": 1, "size": 50, "sort_field": "last_limit_time", "sort_dir": "desc"}, 50, "item"),
            ("limit_break_pool", "/api/a-share/special-data/limit-break-pool", {"page": 1, "size": 50, "sort_field": "turnover", "sort_dir": "desc"}, 40, "item"),
            ("anomaly_analysis", "/api/a-share/special-data/anomaly-analysis-list", {"tag_codes": "LIMIT_UP,LIMIT_DOWN,RAPID_RALLY,RAPID_DECLINE"}, 50, "item"),
            ("hot_stock_list", "/api/a-share/special-data/hot-stock-list", {"period": "hour", "limit": 30}, None, "item"),
            ("skyrocket_list", "/api/a-share/special-data/skyrocket-list", {"period": "hour", "limit": 30}, None, "item"),
            ("news_flash_a_share", "/api/news/flash/list", {"tag_id": 21103, "seq": "0"}, 25, "items"),
        ], api_key))

    elif mode == "tail":
        ds.update(run_batch([
            ("abnormal_monitor_list", "/api/a-share/special-data/abnormal-monitor-list", {"state": "current", "page": 1, "size": 30}, None, "item"),
            ("limit_up_statistics", "/api/a-share/special-data/limit-up-statistics", {"date": today_dash}, None, "item"),
            ("limit_break_pool", "/api/a-share/special-data/limit-break-pool", {"page": 1, "size": 50, "sort_field": "turnover", "sort_dir": "desc"}, 40, "item"),
            ("skyrocket_list", "/api/a-share/special-data/skyrocket-list", {"period": "hour", "limit": 30}, None, "item"),
            ("news_flash_a_share", "/api/news/flash/list", {"tag_id": 21103, "seq": "0"}, 20, "items"),
        ], api_key))

    elif mode == "post_quick":
        ds.update(run_batch([
            ("index_snapshot", "/api/a-share-index/prices/snapshot", {"thscodes": CORE_INDICES}, None, "item"),
            ("limit_up_statistics", "/api/a-share/special-data/limit-up-statistics", {"date": today_dash}, None, "item"),
            ("limit_up_pool", "/api/a-share/special-data/limit-up-pool", {"page": 1, "size": 150, "sort_field": "continue_day_cnt", "sort_dir": "desc"}, 120, "item"),
            ("limit_down_pool", "/api/a-share/special-data/limit-down-pool", {"page": 1, "size": 80, "sort_field": "last_limit_time", "sort_dir": "desc"}, 60, "item"),
            ("limit_break_pool", "/api/a-share/special-data/limit-break-pool", {"page": 1, "size": 80, "sort_field": "turnover", "sort_dir": "desc"}, 50, "item"),
            ("hot_stock_list", "/api/a-share/special-data/hot-stock-list", {"period": "day", "limit": 30}, None, "item"),
        ], api_key))

    elif mode == "post_deep":
        ds.update(run_batch([
            ("index_snapshot", "/api/a-share-index/prices/snapshot", {"thscodes": CORE_INDICES}, None, "item"),
            ("limit_up_statistics", "/api/a-share/special-data/limit-up-statistics", {"date": today_dash}, None, "item"),
            ("limit_up_pool", "/api/a-share/special-data/limit-up-pool", {"page": 1, "size": 150, "sort_field": "continue_day_cnt", "sort_dir": "desc"}, 120, "item"),
            ("limit_down_pool", "/api/a-share/special-data/limit-down-pool", {"page": 1, "size": 80, "sort_field": "last_limit_time", "sort_dir": "desc"}, 60, "item"),
            ("limit_break_pool", "/api/a-share/special-data/limit-break-pool", {"page": 1, "size": 80, "sort_field": "turnover", "sort_dir": "desc"}, 50, "item"),
            ("limit_up_ladder", "/api/a-share/special-data/limit-up-ladder", None, None, "item"),
            ("dragon_tiger_list", "/api/a-share/special-data/dragon-tiger-list", {"date": today_dash, "limit": 50}, None, "stock_items"),
            ("abnormal_monitor_list", "/api/a-share/special-data/abnormal-monitor-list", {"state": "current", "page": 1, "size": 30}, None, "item"),
            ("hot_stock_list", "/api/a-share/special-data/hot-stock-list", {"period": "day", "limit": 30}, None, "item"),
        ], api_key))
        if ds["limit_up_ladder"].get("ok") and isinstance(ds["limit_up_ladder"].get("data"), dict):
            ladder_items = ds["limit_up_ladder"]["data"].get("item") or []
            ds["limit_up_ladder"]["data"]["item"] = ladder_items[:3]

    elif mode == "weekly":
        end_date = recent_days[-1] if recent_days else today_compact
        end_dt = datetime.datetime.strptime(end_date, "%Y%m%d").replace(
            hour=23, minute=59, second=59, tzinfo=SHANGHAI_TZ
        )
        start_dt = (end_dt - datetime.timedelta(days=10)).replace(hour=0, minute=0, second=0)
        start_ms = int(start_dt.timestamp() * 1000)
        end_ms = int(end_dt.timestamp() * 1000)

        etf_batch_1 = ",".join(CORE_ETF_LIST[:10])
        etf_batch_2 = ",".join(CORE_ETF_LIST[10:])

        batch_tasks: list[tuple[str, str, dict | None, int | None, str]] = [
            ("index_historical_batch", "/api/a-share-index/prices/historical-batch", {"thscodes": CORE_INDICES, "interval": "1d", "start": start_ms, "end": end_ms}, None, "item"),
            ("etf_market_snapshot", "/api/fund/market/snapshot", {"thscode": CORE_ETFS}, None, "item"),
            ("etf_historical_batch_1", "/api/fund/market/historical-batch", {"thscodes": etf_batch_1, "interval": "1d", "start": start_ms, "end": end_ms}, None, "item"),
            ("topic_hot_list", "/api/news/topic/hot-list", {"limit": 10}, None, "items"),
        ]
        if etf_batch_2:
            batch_tasks.append(
                ("etf_historical_batch_2", "/api/fund/market/historical-batch", {"thscodes": etf_batch_2, "interval": "1d", "start": start_ms, "end": end_ms}, None, "item")
            )

        raw_weekly = run_batch(batch_tasks, api_key)
        ds["index_historical_batch"] = raw_weekly["index_historical_batch"]
        ds["etf_market_snapshot"] = raw_weekly["etf_market_snapshot"]
        ds["topic_hot_list"] = raw_weekly["topic_hot_list"]

        b1 = raw_weekly.get("etf_historical_batch_1") or {}
        b2 = raw_weekly.get("etf_historical_batch_2") or {}
        if b1.get("ok"):
            merged_items = list((b1.get("data") or {}).get("item") or [])
            if b2.get("ok"):
                merged_items.extend((b2.get("data") or {}).get("item") or [])
            ds["etf_historical_batch"] = {
                "ok": True,
                "data": {"interval": "1d", "adjust": None, "item": merged_items},
            }
        else:
            ds["etf_historical_batch"] = b1

    return result


def push_to_gdrive(webhook_url: str, secret: str, filename: str, payload: dict) -> dict:
    body = json.dumps(
        {
            "secret": secret,
            "filename": filename,
            "content": json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
        },
        ensure_ascii=False,
    ).encode("utf-8")

    req = urllib.request.Request(
        webhook_url,
        data=body,
        headers={
            "Content-Type": "application/json; charset=utf-8",
            "User-Agent": USER_AGENT,
        },
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.loads(resp.read().decode("utf-8", errors="replace"))


def main() -> int:
    t0 = time.monotonic()
    parser = argparse.ArgumentParser(description="Fetch HiThink Finance data and sync to Google Drive.")
    parser.add_argument(
        "--mode",
        required=True,
        choices=["premarket", "auction", "midday", "tail", "post_quick", "post_deep", "weekly"],
    )
    parser.add_argument("--dry-run", action="store_true", help="仅采集并打印摘要，不上传 Google Drive")
    args = parser.parse_args()

    api_key = os.environ.get("HITHINK_FINANCE_API_KEY", "").strip()
    if not api_key:
        print("ERROR: 缺少环境变量 HITHINK_FINANCE_API_KEY", file=sys.stderr)
        return 1

    payload = collect_mode(args.mode, api_key)
    filename = f"hithink_latest_{args.mode}.json"
    serialized = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    fetch_sec = time.monotonic() - t0
    print(
        f"[{args.mode}] date={payload['trade_date']} trading_day={payload['is_trading_day']} "
        f"datasets={list(payload['datasets'].keys())} bytes={len(serialized.encode('utf-8'))} "
        f"fetch_time={fetch_sec:.2f}s"
    )

    if args.dry_run:
        return 0

    webhook_url = os.environ.get("GDRIVE_WEBHOOK_URL", "").strip()
    webhook_secret = os.environ.get("GDRIVE_WEBHOOK_SECRET", "").strip()
    if not webhook_url or not webhook_secret:
        print("ERROR: 缺少环境变量 GDRIVE_WEBHOOK_URL 或 GDRIVE_WEBHOOK_SECRET", file=sys.stderr)
        return 1

    t1 = time.monotonic()
    resp = push_to_gdrive(webhook_url, webhook_secret, filename, payload)
    print(f"Drive sync ({time.monotonic() - t1:.2f}s):", json.dumps(resp, ensure_ascii=False))
    if not resp.get("ok"):
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
