import dagster as dg

everything_but_trends_and_youtube = dg.define_asset_job(
    name="everything_but_trends_and_youtube",
    selection=(
    dg.AssetSelection.all()
    - dg.AssetSelection.assets("player_trends", "nfl_youtube_videos", "nfl_youtube_shorts")
    ),
)