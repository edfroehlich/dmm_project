import dagster as dg
import pandas as pd
from sklearn.preprocessing import StandardScaler
from sklearn.decomposition import PCA

OF_EVAL_COLS = {
    'RB': ['rushing_epa', 'receiving_epa'],
    'WR': ['receiving_epa'],
    'TE': ['receiving_epa']
}
DEF_EVAL_COLS = {
    'DL': ['def_sacks', 'def_qb_hits', 'def_tackles_for_loss', 'def_tackles_solo', 'def_fumbles_forced'],
    'LB': ['def_tackles_solo', 'def_tackle_assists', 'def_pass_defended'],
    'DB': ['def_tackles_solo', 'def_interceptions', 'def_pass_defended', 'def_fumbles_forced'],
}
ST_EVAL_COLS = {
    'K': ['fg_pct', 'fg_made_50_59', 'fg_made_60_']
}


def evaluate_pca(stats, cols):
    stats = stats.copy()

    weights = {}
    for pos in stats.position.value_counts().index.to_list():
        eval_cols = cols[pos]
        scaler = StandardScaler()
        scaled = scaler.fit_transform(stats.loc[stats.position == pos, eval_cols])

        pca = PCA(n_components = 1)
        stats.loc[stats.position == pos, 'rating'] = pca.fit_transform(scaled)
        weights[f'{pos}_weights'] = pd.DataFrame({
            'stat': eval_cols,
            'weight': pca.components_.T.reshape(-1)
        })

    return weights, stats


def log_weights(context, weights):
    for name, df in weights.items():
        context.log.info(f"{name}:\n{df.to_string(index=False)}")


@dg.asset
def qb_ratings(qb_stats: pd.DataFrame) -> pd.DataFrame:
    df = qb_stats.copy()
    qb_weights = {'passing_epa': 1.0, 'rushing_epa': 0.5}
    df['rating'] = qb_weights['passing_epa'] * df['passing_epa'] + qb_weights['rushing_epa'] * df['rushing_epa']
    df['rating'] = StandardScaler().fit_transform(df[['rating']]).reshape(-1)
    return df


@dg.asset
def of_ratings(of_stats: pd.DataFrame) -> pd.DataFrame:
    df = of_stats.copy()
    df['rating'] = df.apply(lambda r: r[OF_EVAL_COLS[r.position]].sum(), axis=1)
    df['rating'] = (
        df.groupby('position')['rating']
        .transform(lambda x: StandardScaler().fit_transform(x.to_frame()).ravel())
    )
    return df


@dg.asset
def def_ratings(context: dg.AssetExecutionContext, def_stats: pd.DataFrame) -> pd.DataFrame:
    weights, df = evaluate_pca(def_stats, DEF_EVAL_COLS)
    log_weights(context, weights)
    return df


@dg.asset
def st_ratings(context: dg.AssetExecutionContext, st_stats: pd.DataFrame) -> pd.DataFrame:
    weights, df = evaluate_pca(st_stats, ST_EVAL_COLS)
    log_weights(context, weights)
    return df