import dagster as dg
import pandas as pd
import nflreadpy as nfl

START_YEAR = 2024
END_YEAR = 2025
MIN_GAMES = 20
DEF_POSITIONS = {"DB", "LB", "DL"}
OF_POSITIONS = {"OL", "WR", "RB", "TE"}
BIO_COLS = ["player_id", "name", "position", "total_teams", "current_team", "games", "seasons"]
QB_COLS = ["attempts", "passing_epa", "carries", "rushing_epa"]
OF_COLS = ["carries", "rushing_epa", "targets", "receiving_epa"]


@dg.asset
def raw_player_stats() -> pd.DataFrame:
    """Regular-season player stats from nflreadpy."""
    seasons = list(range(START_YEAR, END_YEAR + 1))
    raw = nfl.load_player_stats(seasons=seasons, summary_level="reg").to_pandas()

    is_spec = raw["position_group"] == "SPEC"
    raw.loc[is_spec, "position_group"] = raw.loc[is_spec, "position"]

    return raw


@dg.asset
def defense_snap_pct() -> pd.DataFrame:
    """Average regular-season defensive snap % per player per season."""
    seasons = list(range(START_YEAR, END_YEAR + 1))
    snaps = nfl.load_snap_counts(seasons).to_pandas()
    snaps = snaps.loc[snaps["game_type"] == "REG"]
    snap_pct = snaps.groupby(["pfr_player_id", "season"], as_index=False)["defense_pct"].mean()

    ids = nfl.load_ff_playerids().to_pandas()[["gsis_id", "pfr_id"]]
    snap_pct = snap_pct.merge(ids, left_on="pfr_player_id", right_on="pfr_id")
    return snap_pct[["gsis_id", "season", "defense_pct"]]


@dg.asset
def player_stats(raw_player_stats: pd.DataFrame, defense_snap_pct: pd.DataFrame) -> pd.DataFrame:
    """Raw player stats with each player's defensive snap % added."""
    merged = raw_player_stats.merge(
        defense_snap_pct,
        how="left",
        left_on=["player_id", "season"],
        right_on=["gsis_id", "season"],
    )
    return merged.drop(columns="gsis_id")

def get_player_stats(data, position, cols):
    data = data.copy()

    positions = {position} if isinstance(position, str) else position

    def agg_func(col):
        if col in ['fg_long', 'pt_long']:
            return 'max'
        return 'sum'

    stat_aggs = {col: (col, agg_func(col)) for col in cols}

    data['def_pct_x_games'] = data['defense_pct'] * data['games']

    player_stats = (
        data
        .sort_values(by = 'season', ascending = True)
        .loc[data['position_group'].isin(positions)]
        .groupby('player_id', as_index = False)
        .agg(
            name = ('player_display_name', 'last'),
            position = ('position_group', 'last'),
            total_teams = ('recent_team', 'nunique'),
            current_team = ('recent_team', 'last'),
            games = ('games', 'sum'),
            seasons = ('games', 'count'),
            **stat_aggs
        )
    )

    if position == 'K':
        player_stats['fg_pct'] = player_stats['fg_made'] / player_stats['fg_att']
        player_stats = player_stats.loc[player_stats.fg_att/player_stats.games >= 1.75]
    elif position == OF_POSITIONS:
        player_stats = player_stats.loc[
            ((player_stats.carries/player_stats.games >= 6) & (player_stats.position == 'RB')) |
            ((player_stats.targets/player_stats.games >= 4) & (player_stats.position == 'WR')) |
            ((player_stats.targets/player_stats.games >= 2.5) & (player_stats.position == 'TE'))]
    elif position == 'QB':
        player_stats = player_stats.loc[player_stats.attempts/player_stats.games >= 20]
    elif position == DEF_POSITIONS:
        player_stats['defense_pct'] = player_stats['def_pct_x_games'] / player_stats['games']
        player_stats = player_stats.loc[player_stats.defense_pct >= 0.5]
        cols = [c for c in cols if c != 'def_pct_x_games'] + ['defense_pct']

    return player_stats[BIO_COLS + cols].loc[player_stats.games >= MIN_GAMES].reset_index(drop = True)


@dg.asset
def qb_stats(player_stats: pd.DataFrame) -> pd.DataFrame:
    return get_player_stats(player_stats, "QB", QB_COLS)


@dg.asset
def of_stats(player_stats: pd.DataFrame) -> pd.DataFrame:
    return get_player_stats(player_stats, OF_POSITIONS, OF_COLS)


@dg.asset
def def_stats(player_stats: pd.DataFrame) -> pd.DataFrame:
    cols = player_stats.columns
    def_cols = cols[cols.str.startswith("def_")].to_list() + ["def_pct_x_games"]
    return get_player_stats(player_stats, DEF_POSITIONS, def_cols)


@dg.asset
def st_stats(player_stats: pd.DataFrame) -> pd.DataFrame:
    cols = player_stats.columns
    st_cols = cols[cols.str.startswith("fg_") & ~cols.str.endswith("_list")].to_list()
    return get_player_stats(player_stats, "K", st_cols)


@dg.asset
def player_list(
    qb_stats: pd.DataFrame,
    of_stats: pd.DataFrame,
    def_stats: pd.DataFrame,
    st_stats: pd.DataFrame,
) -> pd.DataFrame:
    return (
        pd.concat([qb_stats, of_stats, def_stats, st_stats], ignore_index=True)[BIO_COLS]
        .drop_duplicates(subset="player_id")
        .reset_index(drop=True)
    )