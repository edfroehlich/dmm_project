import random
import time

import dagster as dg
import pandas as pd
from pytrends.request import TrendReq
from pathlib import Path

ANCHORS = ['Amon-Ra St Brown', 'Trey McBride']
TRENDS_CACHE_DIR = Path(__file__).resolve().parents[3] / "data" / "trends"
TREND_POSITIONS = dg.StaticPartitionsDefinition(["QB", "WR", "RB", "TE", "K", "DL", "LB", "DB"])


def get_trends(names, anchors = ANCHORS):
    pytrends = TrendReq(hl = 'en-US', tz = 360)
    others = [n for n in names if n not in anchors]

    frames = []
    for i in range(0, len(others), 3):
        batch = anchors + others[i:i+3]
        pytrends.build_payload(kw_list = batch, cat = 0,
                            timeframe = '2024-09-05 2026-01-04', geo = 'US')
        df = pytrends.interest_over_time().drop(columns = 'isPartial')
        scale = df[anchors].mean().mean()
        df = df / scale * 100
        frames.append(df if i == 0 else df.drop(columns = anchors))
        time.sleep(10 + random.randint(20, 40) if (i+1)%75 != 0 else 120)

    trends = pd.concat(frames, axis = 1)
    return trends


@dg.asset(
    partitions_def=TREND_POSITIONS,
    pool="google_trends",
    retry_policy=dg.RetryPolicy(max_retries=2, delay=300),
)
def player_trends(context: dg.AssetExecutionContext, player_list: pd.DataFrame) -> pd.DataFrame:
    """Average Google Trends interest per player, one partition per position."""
    position = context.partition_key
    cache_file = TRENDS_CACHE_DIR / f"{position}.csv"

    if cache_file.exists():
        context.log.info(f"Using saved trends from {cache_file}; delete it to re-fetch from Google")
        return pd.read_csv(cache_file)

    players = player_list.loc[player_list["position"] == position, ["player_id", "name"]].copy()
    players["search_name"] = players["name"].str.replace(".", "", regex=False)

    trends = get_trends(players["search_name"].drop_duplicates().to_list())
    players["trend"] = players["search_name"].map(trends.mean())

    context.log.info(f"{position}: {players['trend'].notna().sum()} of {len(players)} players got a trend value")

    TRENDS_CACHE_DIR.mkdir(parents=True, exist_ok=True)
    players.to_csv(cache_file, index=False)
    return players