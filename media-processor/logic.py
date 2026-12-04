from db import add_task

RESOLUTIONS = {
    '4K': ['4K', '1080p', '720p', '480p'],
    '1080p': ['1080p', '720p', '480p'],
    '720p': ['720p', '480p'],
    '480p': ['480p'],
}

SUPPORTED_CODECS = {'h264', 'h265', 'vp9', 'av1'}


def _rejected(title: str, duration: int, resolution: str, codec: str, reason: str) -> dict:
    return {
        'movie_id': None,
        'title': title,
        'duration': duration,
        'resolution': resolution,
        'status': 'REJECTED',
        'error_reason': reason,
        'codec': codec,
        'output_resolutions': [],
    }


def process_video_task(data: dict) -> dict:
    raw_title = data.get('title')
    title = raw_title if isinstance(raw_title, str) and raw_title else 'Unknown'

    raw_duration = data.get('duration', 0)
    duration_is_valid = isinstance(raw_duration, int) and not isinstance(raw_duration, bool)
    duration = raw_duration if duration_is_valid else 0

    raw_resolution = data.get('resolution')
    resolution = raw_resolution if isinstance(raw_resolution, str) else ''

    raw_codec = data.get('codec')
    codec = raw_codec.lower() if isinstance(raw_codec, str) else ''

    if not duration_is_valid or duration <= 0:
        return _rejected(
            title,
            duration,
            resolution,
            codec,
            f'Invalid duration {raw_duration}: must be greater than 0',
        )

    if resolution not in RESOLUTIONS:
        return _rejected(
            title,
            duration,
            resolution,
            codec,
            f"Unsupported resolution '{resolution}': minimum supported is 480p",
        )

    if codec not in SUPPORTED_CODECS:
        supported = ', '.join(sorted(SUPPORTED_CODECS))
        return _rejected(
            title,
            duration,
            resolution,
            codec,
            f"Unsupported codec '{codec}'. Supported codecs: {supported}",
        )

    movie_id = add_task(title, duration, resolution, codec)

    return {
        'movie_id': movie_id,
        'title': title,
        'duration': duration,
        'resolution': resolution,
        'status': 'COMPLETED',
        'error_reason': None,
        'codec': codec,
        'output_resolutions': RESOLUTIONS[resolution],
    }
