from db import add_task

RESOLUTIONS = {
    '4K': ['4K', '1080p', '720p', '480p'],
    '1080p': ['1080p', '720p', '480p'],
    '720p': ['720p', '480p'],
    '480p': ['480p'],
}

SUPPORTED_CODECS = {'h264', 'h265', 'vp9', 'av1'}


def _rejected(title: str, codec: str, reason: str) -> dict:
    return {
        'movie_id': None,
        'title': title,
        'status': 'REJECTED',
        'error_reason': reason,
        'codec': codec,
        'output_resolutions': [],
    }


def process_video_task(data: dict) -> dict:
    title = data.get('title', 'Unknown')
    duration = data.get('duration', 0)
    resolution = data.get('resolution', '')
    codec = str(data.get('codec', '')).lower()

    if not isinstance(duration, int) or duration <= 0:
        return _rejected(
            title,
            codec,
            f'Invalid duration {duration}: must be greater than 0',
        )

    if resolution not in RESOLUTIONS:
        return _rejected(
            title,
            codec,
            f"Unsupported resolution '{resolution}': minimum supported is 480p",
        )

    if codec not in SUPPORTED_CODECS:
        supported = ', '.join(sorted(SUPPORTED_CODECS))
        return _rejected(
            title,
            codec,
            f"Unsupported codec '{codec}'. Supported codecs: {supported}",
        )

    movie_id = add_task(title, duration, resolution, codec)

    return {
        'movie_id': movie_id,
        'title': title,
        'status': 'COMPLETED',
        'error_reason': None,
        'codec': codec,
        'output_resolutions': RESOLUTIONS[resolution],
    }
