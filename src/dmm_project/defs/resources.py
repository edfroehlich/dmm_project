import dagster as dg
from dmm_project.defs.youtube import YouTubeResource


@dg.definitions
def resources():
    return dg.Definitions(
        resources={"youtube": YouTubeResource(api_key=dg.EnvVar("YOUTUBE_API_KEY"))}
    )