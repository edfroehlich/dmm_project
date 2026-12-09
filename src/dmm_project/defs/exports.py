from pathlib import Path

import dagster as dg
import pandas as pd

# The project's data/ folder (defs -> dmm_project -> src -> project root)
DATA_DIR = Path(__file__).resolve().parents[3] / "data"


@dg.asset
def csv_exports(
    qb_final: pd.DataFrame,
    of_final: pd.DataFrame,
    def_final: pd.DataFrame,
    st_final: pd.DataFrame,
    player_list: pd.DataFrame,
    player_upload_counts: pd.DataFrame,
    nfl_youtube_videos: pd.DataFrame,
    nfl_youtube_shorts: pd.DataFrame,
    player_trends: dict[str, pd.DataFrame],
) -> dg.MaterializeResult:
    """Write the pipeline's results to data/ as CSVs."""
    tables = {
        "qb_stats": qb_final,
        "of_stats": of_final,
        "def_stats": def_final,
        "st_stats": st_final,
        "player_list": player_list,
        "player_upload_counts": player_upload_counts,
        "nfl_videos": nfl_youtube_videos,
        "nfl_shorts": nfl_youtube_shorts,
    }

    DATA_DIR.mkdir(exist_ok=True)
    for name, df in tables.items():
        df.to_csv(DATA_DIR / f"{name}.csv", index=False)
        trends_dir = DATA_DIR / "trends"
    trends_dir.mkdir(parents=True, exist_ok=True)
    for position, df in player_trends.items():
        df.to_csv(trends_dir / f"{position}.csv", index=False)

    return dg.MaterializeResult(
        metadata={f"{name}_rows": len(df) for name, df in tables.items()}
    )