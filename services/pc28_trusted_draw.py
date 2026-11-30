"""Validation shared by PC28's live draw writers and execution exports."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from utils.timezone import BEIJING_FIXED_TZ, parse_beijing_time

INTERVAL = 210
TIME_TOLERANCE = 5
MIN_SEND_REMAINING = 40


@dataclass(frozen=True)
class Draw:
    issue: int
    opened: datetime
    result: int

    @classmethod
    def parse(cls, row):
        if not row:
            return None
        issue = str(row.get('issue_no') or '')
        opened = parse_beijing_time(row.get('open_time'))
        result = row.get('result_number')
        if not issue.isascii() or not issue.isdecimal() or len(issue) > 15 or int(issue) <= 0:
            return None
        if opened is None or type(result) is not int or not 0 <= result <= 27:
            return None
        return cls(int(issue), opened.replace(tzinfo=BEIJING_FIXED_TZ), result)


def sequence_gap(earlier: Draw, later: Draw | None) -> float | None:
    if not later or later.issue <= earlier.issue:
        return None
    elapsed = (later.opened - earlier.opened).total_seconds()
    return elapsed - (later.issue - earlier.issue) * INTERVAL


def _indexed(rows, now):
    stamps = {}
    conflicts = set()
    for row in rows:
        stamp = Draw.parse(row)
        if stamp is None or stamp.opened > now:
            continue
        if stamp.issue in stamps and stamps[stamp.issue][0] != stamp:
            conflicts.add(stamp.issue)
        else:
            stamps[stamp.issue] = stamp, row
    return {k: v for k, v in stamps.items() if k not in conflicts}


def accepted_draws(anchor_row, rows, corroborating_rows, *, now=None):
    """Validate bootstrap evidence, then accept only an unbroken issue/time chain."""
    now = now or datetime.now(timezone.utc)
    primary = _indexed(rows, now)
    other = _indexed(corroborating_rows, now)
    anchor = Draw.parse(anchor_row)
    accepted = {}

    if anchor is None:
        corroborated_pairs = []
        for issue in sorted(primary):
            older = primary[issue][0]
            newer = primary.get(issue + 1, (None, None))[0]
            if (newer is not None
                    and other.get(issue, (None,))[0] == older
                    and other.get(issue + 1, (None,))[0] == newer
                    and abs(sequence_gap(older, newer)) <= TIME_TOLERANCE):
                corroborated_pairs.append((newer, older, primary[issue + 1][1], primary[issue][1]))
        if not corroborated_pairs:
            return [], None
        anchor, previous, anchor_row, previous_row = max(corroborated_pairs, key=lambda pair: pair[0].opened)
        accepted[anchor.issue] = anchor_row
        accepted[previous.issue] = previous_row
    else:
        # Preserve the anchor as a queryable reference; its database row is immutable.
        accepted[anchor.issue] = anchor_row

    head = anchor
    while True:
        candidate = primary.get(head.issue + 1)
        if candidate:
            stamp, row = candidate
            gap = sequence_gap(head, stamp)
            if gap is None or gap < -TIME_TOLERANCE:
                break
            accepted[stamp.issue] = row
            head = stamp
            continue

        # An outage may hide intermediate draws. Bridge only when both providers
        # agree on a consecutive, internally timed pair and elapsed time makes
        # the issue gap physically possible.
        bridge = None
        for issue in sorted(key for key in primary if key > head.issue + 1):
            first = primary.get(issue, (None, None))[0]
            second = primary.get(issue + 1, (None, None))[0]
            if (first is None or second is None
                    or other.get(issue, (None,))[0] != first
                    or other.get(issue + 1, (None,))[0] != second
                    or abs(sequence_gap(first, second)) > TIME_TOLERANCE):
                continue
            elapsed = (first.opened - head.opened).total_seconds()
            minimum = (first.issue - head.issue) * INTERVAL
            if elapsed >= minimum - TIME_TOLERANCE:
                bridge = first, primary[issue][1], second, primary[issue + 1][1]
                break
        if bridge is None:
            break
        first, first_row, second, second_row = bridge
        accepted[first.issue] = first_row
        accepted[second.issue] = second_row
        head = second

    tail = anchor
    while True:
        candidate = primary.get(tail.issue - 1)
        if not candidate:
            break
        stamp, row = candidate
        gap = sequence_gap(stamp, tail)
        if gap is None or gap < -TIME_TOLERANCE:
            break
        accepted[stamp.issue] = row
        tail = stamp

    return [accepted[key] for key in sorted(accepted, reverse=True)], head


def target_issue(anchor_row, *, now=None, min_remaining=MIN_SEND_REMAINING) -> str:
    """A trusted draw only authorizes the immediate next issue, until its conservative close."""
    head = Draw.parse(anchor_row)
    now = now or datetime.now(timezone.utc)
    if not head or now < head.opened:
        return ''
    remaining = (head.opened + timedelta(seconds=INTERVAL) - now).total_seconds()
    if remaining <= 0 or remaining < min_remaining:
        return ''
    return str(head.issue + 1)
