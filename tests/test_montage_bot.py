import os
from types import SimpleNamespace

os.environ.setdefault("BOT_TOKEN", "123456:test-token")
os.environ.setdefault("MAX_UPLOAD_MB", "190")

import montage_bot


def test_upload_limit_never_exceeds_cloud_bot_api_limit():
    assert 1 <= montage_bot.MAX_UPLOAD_MB <= 20


def test_probe_duration_reads_ffprobe_result(monkeypatch, tmp_path):
    video = tmp_path / "sample.mp4"
    video.write_bytes(b"placeholder")
    monkeypatch.setattr(
        montage_bot.subprocess, "run",
        lambda *args, **kwargs: SimpleNamespace(stdout="125.5\n", returncode=0)
    )
    assert montage_bot.probe_duration(video) == 125.5


def test_render_rejects_main_video_shorter_than_one_minute(monkeypatch, tmp_path):
    monkeypatch.setattr(montage_bot, "probe_duration", lambda path: 45.0)
    try:
        montage_bot.render(
            tmp_path / "main.mp4",
            tmp_path / "background.mp4",
            tmp_path / "banner.mp4",
            tmp_path / "out.mp4",
        )
    except ValueError as exc:
        assert "не менее 1 минуты" in str(exc)
    else:
        raise AssertionError("Short main video should be rejected")


def test_render_rejects_main_video_longer_than_three_minutes(monkeypatch, tmp_path):
    monkeypatch.setattr(montage_bot, "probe_duration", lambda path: 181.0)
    try:
        montage_bot.render(
            tmp_path / "main.mp4",
            tmp_path / "background.mp4",
            tmp_path / "banner.mp4",
            tmp_path / "out.mp4",
        )
    except ValueError as exc:
        assert "3 минуты" in str(exc)
    else:
        raise AssertionError("Long main video should be rejected")
