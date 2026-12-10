import re

import dagster as dg
import pandas as pd

SUFFIX_RE = re.compile(
    r",?\s+\b(?:jr\.?|sr\.?|ii|iii|iv|v)\s*$", re.IGNORECASE
)

WINDOW_START = pd.Timestamp("2024-09-05", tz="America/New_York")
WINDOW_END = pd.Timestamp("2026-01-05", tz="America/New_York")


def in_window(videos: pd.DataFrame) -> pd.DataFrame:
    published = pd.to_datetime(videos["published_at"], utc=True).dt.tz_convert("America/New_York")
    return videos.loc[(published >= WINDOW_START) & (published < WINDOW_END)]


def normalize_text(text) -> str:
    text = str(text).lower()
    text = re.sub(r"\.", "", text)
    text = re.sub(r"['’\-‐–—]", " ", text)
    return " ".join(text.split())


def build_name_pattern(full_name):
    base_name = normalize_text(SUFFIX_RE.sub("", full_name))

    # Allow optional comma + suffix (e.g., 'Jr.', 'III', 'II', 'IV', 'Sr.')
    pattern = (
        rf"(?<!\w){re.escape(base_name.lower())}"
        rf"(?:,?\s+(?:jr\.?|sr\.?|ii|iii|iv|v))?(?!\w)"
    )
    return re.compile(pattern, re.IGNORECASE)


@dg.asset
def player_upload_counts(
    context: dg.AssetExecutionContext,
    player_list: pd.DataFrame,
    nfl_youtube_videos: pd.DataFrame,
    nfl_youtube_shorts: pd.DataFrame,
) -> pd.DataFrame:
    """How many NFL channel video and Short titles mention each player."""
    players = player_list.copy()

    videos = in_window(nfl_youtube_videos)
    shorts = in_window(nfl_youtube_shorts)
    context.log.info(f"Videos in window: {len(videos)} of {len(nfl_youtube_videos)}")
    context.log.info(f"Shorts in window: {len(shorts)} of {len(nfl_youtube_shorts)}")
    context.log.info(
        f"Oldest downloaded: video {nfl_youtube_videos['published_at'].min()}, "
        f"short {nfl_youtube_shorts['published_at'].min()}"
    )

    video_text = videos["title"].fillna("").map(normalize_text)
    shorts_text = shorts["title"].fillna("").map(normalize_text)

    patterns = {
        pid: build_name_pattern(name)
        for pid, name in zip(players["player_id"], players["name"])
    }

    players["video_count"] = [
        int(video_text.str.contains(patterns[pid], regex=True).sum())
        for pid in players["player_id"]
    ]
    players["shorts_count"] = [
        int(shorts_text.str.contains(patterns[pid], regex=True).sum())
        for pid in players["player_id"]
    ]
    players["total_count"] = players["video_count"] + players["shorts_count"]

    return players.sort_values("total_count", ascending=False).reset_index(drop=True)