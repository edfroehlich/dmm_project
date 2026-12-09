import dagster as dg
import pandas as pd


def add_trends(ratings: pd.DataFrame, player_trends: dict[str, pd.DataFrame]) -> pd.DataFrame:
    trends = pd.concat(player_trends.values(), ignore_index=True)[["player_id", "trend"]]
    return ratings.merge(trends, on="player_id", how="left")


@dg.asset
def qb_final(qb_ratings: pd.DataFrame, player_trends: dict[str, pd.DataFrame]) -> pd.DataFrame:
    return add_trends(qb_ratings, player_trends)


@dg.asset
def of_final(of_ratings: pd.DataFrame, player_trends: dict[str, pd.DataFrame]) -> pd.DataFrame:
    return add_trends(of_ratings, player_trends)


@dg.asset
def def_final(def_ratings: pd.DataFrame, player_trends: dict[str, pd.DataFrame]) -> pd.DataFrame:
    return add_trends(def_ratings, player_trends)


@dg.asset
def st_final(st_ratings: pd.DataFrame, player_trends: dict[str, pd.DataFrame]) -> pd.DataFrame:
    return add_trends(st_ratings, player_trends)