import os
import tempfile
from pathlib import Path
from types import SimpleNamespace

os.environ.setdefault("BOT_TOKEN", "123456:test-token")
os.environ.setdefault("GROQ_API_KEY", "test-key")
os.environ.setdefault("DATA_DIR", tempfile.mkdtemp(prefix="svm-tests-"))

import bot


def test_safe_url_rejects_private_ip_before_network_lookup():
    try:
        bot.safe_url("http://127.0.0.1/video.mp4")
    except ValueError as exc:
        assert "не поддерживаются" in str(exc)
    else:
        raise AssertionError("Private IP should be rejected")


def test_safe_url_rejects_embedded_credentials():
    try:
        bot.safe_url("https://user:password@example.com/video")
    except ValueError as exc:
        assert "логином или паролем" in str(exc)
    else:
        raise AssertionError("Credentials in URL should be rejected")


def test_fallback_clip_selection_respects_duration_bounds():
    transcript = [
        {"start": 80, "end": 90, "text": "Это было неожиданно и смешно"},
        {"start": 100, "end": 110, "text": "Все смеются"},
    ]
    clips = bot.fallback_choose_clips(600, transcript, [], 3)
    assert clips
    assert all(60 <= clip["end"] - clip["start"] <= 180 for clip in clips)
    assert all(0 <= clip["start"] < clip["end"] <= 600 for clip in clips)


def test_make_srt_writes_only_segments_inside_selected_clip(tmp_path):
    target = tmp_path / "captions.srt"
    transcript = [
        {"start": 5, "end": 7, "text": "outside"},
        {"start": 12, "end": 14, "text": "inside caption"},
        {"start": 25, "end": 27, "text": "outside again"},
    ]
    bot.make_srt(transcript, 10, 20, target)
    data = target.read_text(encoding="utf-8")
    assert "inside caption" in data
    assert "outside" not in data


def test_settings_are_saved_in_database(tmp_path, monkeypatch):
    monkeypatch.setattr(bot, "STATS_DB_PATH", tmp_path / "users.sqlite3")
    bot.init_stats_db()
    user = SimpleNamespace(id=987654321, username="tester", first_name="Test")
    bot.track_user(user)
    settings = {"subtitles": False, "count": 5}
    bot.save_user_settings(user.id, settings)
    bot.user_settings.pop(user.id, None)
    assert bot.settings_for(user.id) == settings
