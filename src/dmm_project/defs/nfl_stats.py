import dagster as dg
import pandas as pd
import nflreadpy as nfl

START_YEAR = 2024
END_YEAR = 2025


@dg.asset
def raw_player_stats() -> pd.DataFrame:
    """Regular-season player stats from nflreadpy."""
    seasons = list(range(START_YEAR, END_YEAR + 1))
    raw = nfl.load_player_stats(seasons=seasons, summary_level="reg").to_pandas()

    is_spec = raw["position_group"] == "SPEC"
    raw.loc[is_spec, "position_group"] = raw.loc[is_spec, "position"]

    return raw