"""Formatting helpers the admin templates use."""

from admin.templating import fmt_duration, fmt_money, fmt_when, parse_ts


def test_parse_ts_reads_iso_and_systemd():
    a = parse_ts("2026-12-07T16:20:31+00:00")
    b = parse_ts("Mon 2026-12-07 16:20:31 UTC")
    assert a == b
    assert parse_ts("") is None
    assert parse_ts("not a time") is None


def test_fmt_when_is_eastern():
    assert fmt_when("2026-12-07T16:20:31+00:00", "time") == "11:20 AM"
    assert fmt_when("2026-07-04T16:00:00", "date") == "Jul 4, 2026"
    assert fmt_when(None) == ""


def test_fmt_money_and_duration():
    assert fmt_money(123456) == "$1,234.56"
    assert fmt_money(None) == ""
    assert fmt_duration(42) == "42s"
    assert fmt_duration(458.2) == "7m 38s"
