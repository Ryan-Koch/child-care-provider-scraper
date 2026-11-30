"""Post a plain-text message to the Discord webhook in ``discord.env``.

Used by ``run_spiders.sh`` to announce that a scrape job has started. The
message is taken from the command-line arguments (joined with spaces) or, if
none are given, from stdin. Long messages are split on line boundaries to stay
under Discord's per-message limit.

Exit status: 0 when the message was sent or no webhook is configured (a
missing webhook just means notifications are off), 1 when the send failed.
Callers should treat this as best-effort.

Usage::

    python scripts/notify_discord.py "Scrape job started"
    printf 'line one\\nline two\\n' | python scripts/notify_discord.py
"""

import argparse
import logging
import os
import sys

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from provider_scrape.discord_notify import (
    DEFAULT_DISCORD_ENV_FILE,
    DISCORD_CONTENT_LIMIT,
    load_webhook_url,
    send_discord_messages,
)

logger = logging.getLogger("notify_discord")


def split_message(text, limit=DISCORD_CONTENT_LIMIT):
    """Split ``text`` into chunks of at most ``limit`` chars, on line breaks.

    A single line longer than ``limit`` is truncated with an ellipsis rather
    than split mid-word.
    """
    chunks = []
    current = ""
    for line in text.strip().splitlines():
        if len(line) > limit:
            line = line[: limit - 3] + "..."
        candidate = f"{current}\n{line}" if current else line
        if len(candidate) > limit:
            chunks.append(current)
            current = line
        else:
            current = candidate
    if current:
        chunks.append(current)
    return chunks


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("message", nargs="*", help="message text (default: read stdin)")
    parser.add_argument(
        "--discord-env-file",
        default=DEFAULT_DISCORD_ENV_FILE,
        help="env file holding webhook_url (default: repo-root discord.env)",
    )
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(message)s")

    text = " ".join(args.message) if args.message else sys.stdin.read()
    chunks = split_message(text)
    if not chunks:
        logger.warning("Empty message; nothing sent to Discord.")
        return 0

    webhook_url = load_webhook_url(args.discord_env_file)
    if not webhook_url:
        logger.info("No Discord webhook URL configured in %s; skipping Discord notification.", args.discord_env_file)
        return 0

    try:
        send_discord_messages(webhook_url, chunks)
    except (RuntimeError, ValueError) as error:
        logger.warning("Discord notification not sent: %s", error)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
