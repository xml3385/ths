#!/usr/bin/env python3
"""
同花顺金融数据（hithink-finance）定时采集脚本
仅使用 Python 3 标准库，零外部依赖，适合在 GitHub Actions 中运行并同步至 Google Drive。
"""

import argparse
import datetime
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

BASE_URL = "https://fuyao.aicubes.cn"
USER_AGENT = "hithink-github-actions-bridge/1.0"
SHANGHAI_TZ = datetime.timezone(datetime.timedelta(hours=8))

# 核心宽基与行业指数（用于大盘与板块快照）
CORE_INDICES = "000001.SH,399001.SZ,399006.SZ,000688.SH,899050.BJ,000300.SH,000852.SH"
# 核心宽基与行业 ETF（用于周度量价与折溢价追踪）
CORE_ETFS = ",".join([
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
])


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
        return True, []  # 日历接口异常时不阻断，继续尝试采集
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

    # 非交易日（除周报模式外）跳过其余调用，节省额度
    if mode != "weekly" and not is_trading:
        return result

    ds = result["datasets"]

    if mode == "premarket":
        ds["abnormal_monitor_list"] = api_get(
            "/api/a-share/special-data/abnormal-monitor-list",
            {"state": "current", "page": 1, "size": 30},
            api_key,
        )
        ds["news_flash_a_share"] = trim_list(
            api_get("/api/news/flash/list", {"tag_id": 21103, "seq": "0"}, api_key),
            max_items=25,
            key="items",
        )
        ds["news_flash_notice"] = trim_list(
            api_get("/api/news/flash/list", {"tag_id": 34843, "seq": "0"}, api_key),
            max_items=25,
            key="items",
        )
        ds["topic_hot_list"] = api_get(
            "/api/news/topic/hot-list",
            {"limit": 10, "important_only": "true"},
            api_key,
        )
        ds["ipo_sh_sz_subscribable"] = api_get(
            "/api/a-share/ipo/calendar-list",
            {"market": "sh_sz", "status": "subscribable"},
            api_key,
        )
        ds["ipo_sh_sz_awaiting"] = api_get(
            "/api/a-share/ipo/calendar-list",
            {"market": "sh_sz", "status": "awaiting_listing"},
            api_key,
        )
        ds["ipo_bj_awaiting"] = api_get(
            "/api/a-share/ipo/calendar-list",
            {"market": "bj", "status": "awaiting_listing"},
            api_key,
        )

    elif mode == "auction":
        ds["index_snapshot"] = api_get(
            "/api/a-share-index/prices/snapshot",
            {"thscodes": CORE_INDICES},
            api_key,
        )
        ds["short_term_benchmark"] = api_get(
            "/api/a-share/auction/short-term-benchmark",
            {"date": today_dash},
            api_key,
        )
        ds["auction_opportunities"] = api_get(
            "/api/a-share/special-data/auction-stock-opportunities",
            {"date": today_dash, "exclude_st": "true", "page": 1, "size": 20},
            api_key,
        )
        # 若短线风向标返回标的，顺带拉取其完整集合竞价快照（封单/量比/未匹配量）
        bench_items = ((ds["short_term_benchmark"].get("data") or {}).get("item") or [])[:40]
        bench_codes = ",".join([x["thscode"] for x in bench_items if x.get("thscode")])
        if bench_codes:
            ds["auction_snapshot_benchmark"] = api_get(
                "/api/a-share/auction/snapshot",
                {"thscodes": bench_codes, "stage": "final"},
                api_key,
            )

    elif mode == "midday":
        ds["index_snapshot"] = api_get(
            "/api/a-share-index/prices/snapshot",
            {"thscodes": CORE_INDICES},
            api_key,
        )
        ds["limit_up_statistics"] = api_get(
            "/api/a-share/special-data/limit-up-statistics",
            {"date": today_dash},
            api_key,
        )
        ds["limit_up_pool"] = trim_list(
            api_get(
                "/api/a-share/special-data/limit-up-pool",
                {"page": 1, "size": 100, "sort_field": "continue_day_cnt", "sort_dir": "desc"},
                api_key,
            ),
            max_items=80,
        )
        ds["limit_down_pool"] = trim_list(
            api_get(
                "/api/a-share/special-data/limit-down-pool",
                {"page": 1, "size": 50, "sort_field": "last_limit_time", "sort_dir": "desc"},
                api_key,
            ),
            max_items=50,
        )
        ds["limit_break_pool"] = trim_list(
            api_get(
                "/api/a-share/special-data/limit-break-pool",
                {"page": 1, "size": 50, "sort_field": "turnover", "sort_dir": "desc"},
                api_key,
            ),
            max_items=40,
        )
        ds["anomaly_analysis"] = trim_list(
            api_get(
                "/api/a-share/special-data/anomaly-analysis-list",
                {"tag_codes": "LIMIT_UP,LIMIT_DOWN,RAPID_RALLY,RAPID_DECLINE"},
                api_key,
            ),
            max_items=50,
        )
        ds["hot_stock_list"] = api_get(
            "/api/a-share/special-data/hot-stock-list",
            {"period": "hour", "limit": 30},
            api_key,
        )
        ds["skyrocket_list"] = api_get(
            "/api/a-share/special-data/skyrocket-list",
            {"period": "hour", "limit": 30},
            api_key,
        )
        ds["news_flash_a_share"] = trim_list(
            api_get("/api/news/flash/list", {"tag_id": 21103, "seq": "0"}, api_key),
            max_items=25,
            key="items",
        )

    elif mode == "tail":
        ds["abnormal_monitor_list"] = api_get(
            "/api/a-share/special-data/abnormal-monitor-list",
            {"state": "current", "page": 1, "size": 30},
            api_key,
        )
        ds["limit_up_statistics"] = api_get(
            "/api/a-share/special-data/limit-up-statistics",
            {"date": today_dash},
            api_key,
        )
        ds["limit_break_pool"] = trim_list(
            api_get(
                "/api/a-share/special-data/limit-break-pool",
                {"page": 1, "size": 50, "sort_field": "turnover", "sort_dir": "desc"},
                api_key,
            ),
            max_items=40,
        )
        ds["skyrocket_list"] = api_get(
            "/api/a-share/special-data/skyrocket-list",
            {"period": "hour", "limit": 30},
            api_key,
        )
        ds["news_flash_a_share"] = trim_list(
            api_get("/api/news/flash/list", {"tag_id": 21103, "seq": "0"}, api_key),
            max_items=20,
            key="items",
        )

    elif mode == "post_quick":
        ds["index_snapshot"] = api_get(
            "/api/a-share-index/prices/snapshot",
            {"thscodes": CORE_INDICES},
            api_key,
        )
        ds["limit_up_statistics"] = api_get(
            "/api/a-share/special-data/limit-up-statistics",
            {"date": today_dash},
            api_key,
        )
        ds["limit_up_pool"] = trim_list(
            api_get(
                "/api/a-share/special-data/limit-up-pool",
                {"page": 1, "size": 150, "sort_field": "continue_day_cnt", "sort_dir": "desc"},
                api_key,
            ),
            max_items=120,
        )
        ds["limit_down_pool"] = trim_list(
            api_get(
                "/api/a-share/special-data/limit-down-pool",
                {"page": 1, "size": 80, "sort_field": "last_limit_time", "sort_dir": "desc"},
                api_key,
            ),
            max_items=60,
        )
        ds["limit_break_pool"] = trim_list(
            api_get(
                "/api/a-share/special-data/limit-break-pool",
                {"page": 1, "size": 80, "sort_field": "turnover", "sort_dir": "desc"},
                api_key,
            ),
            max_items=50,
        )
        ds["hot_stock_list"] = api_get(
            "/api/a-share/special-data/hot-stock-list",
            {"period": "day", "limit": 30},
            api_key,
        )

    elif mode == "post_deep":
        ds["index_snapshot"] = api_get(
            "/api/a-share-index/prices/snapshot",
            {"thscodes": CORE_INDICES},
            api_key,
        )
        ds["limit_up_statistics"] = api_get(
            "/api/a-share/special-data/limit-up-statistics",
            {"date": today_dash},
            api_key,
        )
        ds["limit_up_pool"] = trim_list(
            api_get(
                "/api/a-share/special-data/limit-up-pool",
                {"page": 1, "size": 150, "sort_field": "continue_day_cnt", "sort_dir": "desc"},
                api_key,
            ),
            max_items=120,
        )
        ds["limit_down_pool"] = trim_list(
            api_get(
                "/api/a-share/special-data/limit-down-pool",
                {"page": 1, "size": 80, "sort_field": "last_limit_time", "sort_dir": "desc"},
                api_key,
            ),
            max_items=60,
        )
        ds["limit_break_pool"] = trim_list(
            api_get(
                "/api/a-share/special-data/limit-break-pool",
                {"page": 1, "size": 80, "sort_field": "turnover", "sort_dir": "desc"},
                api_key,
            ),
            max_items=50,
        )
        ds["limit_up_ladder"] = api_get("/api/a-share/special-data/limit-up-ladder", None, api_key)
        # 仅保留近 3 个交易日的连板天梯矩阵，控制文件体积
        if ds["limit_up_ladder"].get("ok") and isinstance(ds["limit_up_ladder"].get("data"), dict):
            ladder_items = ds["limit_up_ladder"]["data"].get("item") or []
            ds["limit_up_ladder"]["data"]["item"] = ladder_items[:3]
        ds["dragon_tiger_list"] = api_get(
            "/api/a-share/special-data/dragon-tiger-list",
            {"date": today_dash, "limit": 50},
            api_key,
        )
        ds["abnormal_monitor_list"] = api_get(
            "/api/a-share/special-data/abnormal-monitor-list",
            {"state": "current", "page": 1, "size": 30},
            api_key,
        )
        ds["hot_stock_list"] = api_get(
            "/api/a-share/special-data/hot-stock-list",
            {"period": "day", "limit": 30},
            api_key,
        )

    elif mode == "weekly":
        end_date = recent_days[-1] if recent_days else today_compact
        end_dash = f"{end_date[:4]}-{end_date[4:6]}-{end_date[6:8]}"
        start_dt = datetime.datetime.strptime(end_dash, "%Y-%m-%d") - datetime.timedelta(days=10)
        start_dash = start_dt.strftime("%Y-%m-%d")

        ds["index_historical_batch"] = api_get(
            "/api/a-share-index/prices/historical-batch",
            {"thscodes": CORE_INDICES, "start_date": start_dash, "end_date": end_dash},
            api_key,
        )
        ds["etf_market_snapshot"] = api_get(
            "/api/fund/market/snapshot",
            {"thscodes": CORE_ETFS},
            api_key,
        )
        ds["etf_historical_batch"] = api_get(
            "/api/fund/market/historical-batch",
            {"thscodes": CORE_ETFS, "start_date": start_dash, "end_date": end_dash},
            api_key,
        )
        ds["topic_hot_list"] = api_get(
            "/api/news/topic/hot-list",
            {"limit": 10},
            api_key,
        )

    return result


def push_to_gdrive(webhook_url: str, secret: str, filename: str, payload: dict) -> dict:
    body = json.dumps(
        {
            "secret": secret,
            "filename": filename,
            "content": json.dumps(payload, ensure_ascii=False, indent=2),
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
    serialized = json.dumps(payload, ensure_ascii=False)
    print(
        f"[{args.mode}] date={payload['trade_date']} trading_day={payload['is_trading_day']} "
        f"datasets={list(payload['datasets'].keys())} bytes={len(serialized.encode('utf-8'))}"
    )

    if args.dry_run:
        return 0

    webhook_url = os.environ.get("GDRIVE_WEBHOOK_URL", "").strip()
    webhook_secret = os.environ.get("GDRIVE_WEBHOOK_SECRET", "").strip()
    if not webhook_url or not webhook_secret:
        print("ERROR: 缺少环境变量 GDRIVE_WEBHOOK_URL 或 GDRIVE_WEBHOOK_SECRET", file=sys.stderr)
        return 1

    resp = push_to_gdrive(webhook_url, webhook_secret, filename, payload)
    print("Drive sync response:", json.dumps(resp, ensure_ascii=False))
    if not resp.get("ok"):
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
