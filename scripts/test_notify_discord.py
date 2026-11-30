"""Tests for scripts/notify_discord.py (no network).

Run with the project virtualenv: ``.venv/bin/pytest scripts/test_notify_discord.py``.
"""

import io

import notify_discord as nd
import pytest

WEBHOOK = "https://discord.com/api/webhooks/123/secret"


@pytest.fixture
def env_file(tmp_path):
    path = tmp_path / "discord.env"
    path.write_text(f"webhook_url={WEBHOOK}\n", encoding="utf-8")
    return path


@pytest.fixture
def sent(monkeypatch):
    calls = []
    monkeypatch.setattr(nd, "send_discord_messages", lambda url, chunks: calls.append((url, list(chunks))))
    return calls


def test_split_message_keeps_short_text_whole():
    assert nd.split_message("a\nb\n") == ["a\nb"]


def test_split_message_breaks_on_lines_under_limit():
    chunks = nd.split_message("aaaa\nbbbb\ncccc", limit=9)
    assert chunks == ["aaaa\nbbbb", "cccc"]
    assert all(len(c) <= 9 for c in chunks)


def test_split_message_truncates_overlong_line():
    assert nd.split_message("x" * 20, limit=10) == ["xxxxxxx..."]


def test_split_message_empty():
    assert nd.split_message("  \n ") == []


def test_main_sends_args_joined(env_file, sent):
    assert nd.main(["--discord-env-file", str(env_file), "job", "started"]) == 0
    assert sent == [(WEBHOOK, ["job started"])]


def test_main_reads_stdin(env_file, sent, monkeypatch):
    monkeypatch.setattr("sys.stdin", io.StringIO("line one\nline two\n"))
    assert nd.main(["--discord-env-file", str(env_file)]) == 0
    assert sent == [(WEBHOOK, ["line one\nline two"])]


@pytest.mark.parametrize("contents", ["", "webhook_url=\n"])
def test_main_without_webhook_is_noop(tmp_path, sent, contents):
    env = tmp_path / "discord.env"
    env.write_text(contents, encoding="utf-8")
    assert nd.main(["--discord-env-file", str(env), "hi"]) == 0
    assert sent == []


def test_main_missing_env_file_is_noop(tmp_path, sent):
    assert nd.main(["--discord-env-file", str(tmp_path / "nope.env"), "hi"]) == 0
    assert sent == []


def test_main_send_failure_returns_1_without_leaking_url(env_file, monkeypatch, caplog):
    def boom(url, chunks):
        raise RuntimeError("Could not connect to Discord")

    monkeypatch.setattr(nd, "send_discord_messages", boom)
    assert nd.main(["--discord-env-file", str(env_file), "hi"]) == 1
    assert "Could not connect to Discord" in caplog.text
    assert "secret" not in caplog.text
