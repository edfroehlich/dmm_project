import dagster as dg
import pandas as pd
import googleapiclient.discovery


class YouTubeResource(dg.ConfigurableResource):
    api_key: str

    def get_client(self):
        return googleapiclient.discovery.build(
            serviceName="youtube",
            version="v3",
            developerKey=self.api_key,
        )


def get_channel_playlist_id(youtube, handle, kind: str = "uploads") -> str:
    prefix_map = {
        "uploads": "UU",
        "shorts": "UUSH",
        "videos": "UULF",
    } # https://stackoverflow.com/a/76602819
    if kind not in prefix_map:
        raise ValueError(f"Unsupported kind '{kind}'. Choose from {list(prefix_map)}.")

    resp = youtube.channels().list(part="id", forHandle=handle).execute()
    items = resp.get("items", [])
    if not items:
        raise ValueError(f"No channel found for handle: {handle}")

    channel_id = items[0]["id"]
    if not channel_id.startswith("UC"):
        raise ValueError(f"Expected channel ID starting with 'UC', got: {channel_id}")

    return prefix_map[kind] + channel_id[2:]


def get_playlist_video_ids(youtube, playlist_id, max_videos) -> list[str]:
    video_ids: list[str] = []
    page_token = None

    while len(video_ids) < max_videos:
        remaining = max_videos - len(video_ids)
        resp = (
            youtube.playlistItems().list(
                part="contentDetails",
                playlistId=playlist_id,
                maxResults=min(50, remaining),
                pageToken=page_token,
            ).execute()
        )
        for item in resp.get("items", []):
            vid = item.get("contentDetails", {}).get("videoId")
            if vid:
                video_ids.append(vid)
                if len(video_ids) >= max_videos:
                    break

        page_token = resp.get("nextPageToken")
        if not page_token:
            break

    return video_ids


def get_videos_df(youtube, video_ids, batch_size: int = 50) -> pd.DataFrame:
    rows = []

    for i in range(0, len(video_ids), batch_size):
        batch = video_ids[i:i+batch_size]
        resp = (
            youtube.videos().list(
                part="snippet,statistics",
                id=",".join(batch),
                maxResults=batch_size,
            )
            .execute()
        )

        for item in resp.get("items", []):
            snippet = item.get("snippet", {})
            stats = item.get("statistics", {})
            raw_views = stats.get("viewCount")
            video_id = item["id"]
            rows.append(
                {
                    "video_id": video_id,
                    "title": snippet.get("title"),
                    "published_at": snippet.get("publishedAt"),
                    "view_count": int(raw_views) if raw_views is not None else None,
                    "url": f"https://www.youtube.com/watch?v={video_id}"
                }
            )
    df = pd.DataFrame(rows)
    df['published_at'] = pd.to_datetime(df['published_at'])
    return df


def fetch_channel_videos(youtube: YouTubeResource, kind: str) -> pd.DataFrame:
    client = youtube.get_client()
    playlist_id = get_channel_playlist_id(client, handle="@NFL", kind=kind)
    video_ids = get_playlist_video_ids(client, playlist_id, max_videos=20000)
    return get_videos_df(client, video_ids)


@dg.asset
def nfl_youtube_videos(youtube: YouTubeResource) -> pd.DataFrame:
    """All long-form videos from the @NFL channel."""
    return fetch_channel_videos(youtube, "videos")


@dg.asset
def nfl_youtube_shorts(youtube: YouTubeResource) -> pd.DataFrame:
    """All Shorts from the @NFL channel."""
    return fetch_channel_videos(youtube, "shorts")