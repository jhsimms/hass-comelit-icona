"""Shared constants and runtime switches for the local protocol."""

VIDEO_WIDTH = 800
VIDEO_HEIGHT = 480
VIDEO_FPS = 16

_REQUEST_BASE = 8000
_REQUEST_SPAN = 1000
_TICKS_PER_SECOND = 10

_verbose_logging = False
_audio_enabled = True


def initial_request_id(seconds: float) -> int:
    """Vary the first channel ID so nearby connections rarely reuse it."""
    return _REQUEST_BASE + int(seconds * _TICKS_PER_SECOND) % _REQUEST_SPAN


def is_verbose_logging() -> bool:
    """Return True when verbose logging is enabled via the integration options."""
    return _verbose_logging


def set_verbose_logging(enabled: bool) -> None:
    """Set the verbose logging flag (called on setup and options reload)."""
    global _verbose_logging
    _verbose_logging = enabled


def is_audio_enabled() -> bool:
    """Return True when the RTSP stream should advertise/carry the audio track."""
    return _audio_enabled


def set_audio_enabled(enabled: bool) -> None:
    """Set the audio-stream flag (called on setup and options reload)."""
    global _audio_enabled
    _audio_enabled = enabled
