"""Service-level tests: revision booking, waiting, atomic grant, restart."""

from datetime import timedelta
from decimal import Decimal

import pytest

from app.db import Database
from app.domain import iso_minute, last_complete_minutes
from app.service import ClearanceService


def _seed(service, clock, *, requests=100, errors=0, revision=1, skip=()):
    minutes = last_complete_minutes(clock.now(), service.settings.window_minutes)
    for gateway in service.settings.gateway_ids:
        for minute in minutes:
            if (gateway, minute) in skip:
                continue
            service.ingest(
                gateway_id=gateway,
                minute=datetime_from_epoch(minute),
                revision=revision,
                requests=requests,
                errors=errors,
            )
    return minutes


def datetime_from_epoch(epoch: int):
    from datetime import datetime, timezone

    return datetime.fromtimestamp(epoch, tz=timezone.utc)


def test_retry_with_equal_or_lower_revision_is_ignored(service, clock):
    minute = datetime_from_epoch(last_complete_minutes(clock.now(), 5)[-1])
    accepted, rev = service.ingest(
        gateway_id="gateway-a", minute=minute, revision=5, requests=10, errors=1
    )
    assert (accepted, rev) == (True, 5)
    accepted, rev = service.ingest(
        gateway_id="gateway-a", minute=minute, revision=5, requests=999, errors=999
    )
    assert (accepted, rev) == (False, 5)
    accepted, rev = service.ingest(
        gateway_id="gateway-a", minute=minute, revision=4, requests=999, errors=999
    )
    assert (accepted, rev) == (False, 5)
    # A newer revision replaces the stored payload.
    accepted, rev = service.ingest(
        gateway_id="gateway-a", minute=minute, revision=6, requests=20, errors=2
    )
    assert (accepted, rev) == (True, 6)
    rows = service.db.fetch_reports([int(minute.timestamp())], ["gateway-a"])
    assert rows[0].request_count == 20 and rows[0].revision == 6


def test_unknown_gateway_and_bad_reports_rejected(service, clock):
    minute = datetime_from_epoch(last_complete_minutes(clock.now(), 5)[-1])
    with pytest.raises(Exception):
        service.ingest(
            gateway_id="gateway-c", minute=minute, revision=1, requests=1, errors=0
        )
    with pytest.raises(Exception):
        service.ingest(
            gateway_id="gateway-a", minute=minute, revision=1, requests=1, errors=2
        )
    # Non-boundary and future minutes are rejected.
    with pytest.raises(Exception):
        service.ingest(
            gateway_id="gateway-a",
            minute=minute.replace(second=30),
            revision=1,
            requests=1,
            errors=0,
        )


def test_clearance_granted_and_credential_signature(service, clock):
    _seed(service, clock, errors=3)
    outcome = service.request_clearance(release_id="rel-1")
    assert outcome.granted and outcome.http_status == 201
    assert outcome.clearance["credential"].startswith("rc1_")
    assert service.verify_credential("rel-1", outcome.clearance["credential"])
    assert not service.verify_credential("rel-1", "rc1_deadbeef")
    assert not service.verify_credential("rel-2", outcome.clearance["credential"])


def test_grant_records_highest_revision_per_gateway_minute(service, clock):
    minutes = _seed(service, clock, errors=0)
    # Late correction arrives with a higher revision before applying.
    service.ingest(
        gateway_id="gateway-a",
        minute=datetime_from_epoch(minutes[2]),
        revision=9,
        requests=10,
        errors=0,
    )
    outcome = service.request_clearance(release_id="rel-rev")
    revisions = outcome.clearance["revisions"]
    assert revisions["gateway-a"][iso_minute(minutes[2])] == 9
    assert revisions["gateway-b"][iso_minute(minutes[2])] == 1


def test_first_clearance_wins_on_reapply(service, clock):
    _seed(service, clock)
    first = service.request_clearance(release_id="rel-dup")
    second = service.request_clearance(release_id="rel-dup")
    assert first.outcome == "granted" and second.outcome == "existing"
    assert second.http_status == 200
    assert second.clearance["credential"] == first.clearance["credential"]


def test_zero_wait_defers_missing_reports(service, clock):
    _seed(service, clock, skip={("gateway-b", last_complete_minutes(clock.now(), 5)[-1])})
    outcome = service.request_clearance(release_id="rel-missing", wait_seconds=0)
    assert not outcome.granted
    assert outcome.outcome == "deferred"
    assert outcome.http_status == 409
    assert outcome.evaluation.reason == "missing_reports"


def test_wait_allows_late_report_to_complete_window(service, clock):
    minutes = last_complete_minutes(clock.now(), 5)
    missing_slot = ("gateway-b", minutes[-1])
    _seed(service, clock, skip={missing_slot})

    def late_report(_seconds):
        service.ingest(
            gateway_id="gateway-b",
            minute=datetime_from_epoch(missing_slot[1]),
            revision=1,
            requests=100,
            errors=0,
        )

    service.sleep = late_report
    outcome = service.request_clearance(release_id="rel-late", wait_seconds=10)
    assert outcome.granted
    # The window did not slide: it is still the same five minutes.
    assert outcome.clearance["window_start"] == minutes[0]
    assert outcome.clearance["window_end"] == minutes[-1]


def test_wait_is_capped_and_timed_out(service, clock):
    _seed(service, clock, skip={("gateway-b", last_complete_minutes(clock.now(), 5)[-1])})
    outcome = service.request_clearance(release_id="rel-timeout", wait_seconds=1000)
    assert not outcome.granted
    assert outcome.outcome == "timeout"
    # Wait budget was capped at the configured maximum.
    assert clock.monotonic() <= service.settings.max_wait_seconds + 1e-6


def test_window_is_fixed_at_arrival_even_if_time_moves(service, clock):
    minutes = _seed(service, clock, errors=0)
    clock.advance(120)  # two more minutes elapse; a re-request would slide it
    outcome = service.request_clearance(release_id="rel-fixed")
    # The seeded window is now in the past relative to the new clock, so the
    # latest window lacks data -> denied for missing reports, not granted.
    assert not outcome.granted
    assert outcome.evaluation.reason == "missing_reports"


def test_lookup_and_persistence_across_restart(settings, database, clock):
    service = ClearanceService(
        settings, database, clock=clock.now, monotonic=clock.monotonic, sleep=clock.advance
    )
    _seed(service, clock, errors=1)
    granted = service.request_clearance(release_id="rel-restart")
    assert granted.granted

    # Simulate a process restart: brand-new Database + service on the same file,
    # same clock so the stored window is still "current".
    fresh_db = Database(settings.database_path, settings.sqlite_busy_timeout_ms)
    fresh_db.initialize()
    restarted = ClearanceService(
        settings, fresh_db, clock=clock.now, monotonic=clock.monotonic, sleep=clock.advance
    )
    lookup = restarted.lookup("rel-restart")
    assert lookup is not None
    assert lookup.clearance["credential"] == granted.clearance["credential"]
    # Signing key persisted: the old credential still verifies after restart.
    assert restarted.verify_credential("rel-restart", granted.clearance["credential"])
    replay = restarted.request_clearance(release_id="rel-restart")
    assert replay.outcome == "existing"
    assert replay.clearance["credential"] == granted.clearance["credential"]


def test_prune_drops_reports_older_than_retention(service, clock):
    old_minute = last_complete_minutes(clock.now(), 5)[0] - 60 * 60 * 30
    service.ingest(
        gateway_id="gateway-a",
        minute=datetime_from_epoch(old_minute),
        revision=1,
        requests=5,
        errors=0,
    )
    assert service.db.fetch_reports([old_minute], ["gateway-a"]) == []


def test_backfill_before_deadline_grants(service, clock):
    """A report that arrives while the application is still waiting counts."""

    minutes = last_complete_minutes(clock.now(), 5)
    missing_slot = ("gateway-b", minutes[0])
    _seed(service, clock, skip={missing_slot})

    first_poll = True

    def backfill_on_first_poll(seconds):
        nonlocal first_poll
        # Sleep first so the report lands one poll interval after arrival,
        # which is unambiguously inside the wait budget.
        clock.advance(seconds)
        if first_poll:
            first_poll = False
            service.ingest(
                gateway_id="gateway-b",
                minute=datetime_from_epoch(minutes[0]),
                revision=1,
                requests=100,
                errors=0,
            )

    service.sleep = backfill_on_first_poll
    outcome = service.request_clearance(release_id="rel-within", wait_seconds=10)
    assert outcome.granted, outcome.detail
    assert outcome.outcome == "granted"
    # The fixed window is unchanged by the wait.
    assert outcome.clearance["window_start"] == minutes[0]
    assert outcome.clearance["window_end"] == minutes[-1]


def test_backfill_after_deadline_cannot_upgrade_the_expired_application(service, clock):
    """An application that timed out keeps its timeout result.

    The backfill arrives after the deadline, so it must not retroactively issue
    a credential for that application; CI has to apply again.
    """

    minutes = last_complete_minutes(clock.now(), 5)
    missing_slot = ("gateway-b", minutes[-1])
    _seed(service, clock, skip={missing_slot})

    def backfill_after_deadline(seconds):
        # Overshoot the 1s budget: the report is booked after the deadline,
        # like a gateway that answers only after CI stopped waiting.
        clock.advance(2.0)
        service.ingest(
            gateway_id="gateway-b",
            minute=datetime_from_epoch(missing_slot[1]),
            revision=1,
            requests=100,
            errors=0,
        )

    service.sleep = backfill_after_deadline
    expired = service.request_clearance(release_id="rel-late-ci", wait_seconds=1)
    assert not expired.granted
    assert expired.outcome == "timeout"
    assert expired.evaluation.reason == "missing_reports"
    # The report was stored (it is usable by later applications), but the
    # expired application is settled against deadline-time data only and no
    # credential was written for it.
    assert service.db.fetch_reports([minutes[-1]], ["gateway-b"])
    assert service.get_clearance("rel-late-ci") is None

    # CI re-checks with a fresh application. The data is complete now, so the
    # new application issues the first (and only) credential for this release.
    fresh = service.request_clearance(release_id="rel-late-ci", wait_seconds=0)
    assert fresh.granted and fresh.outcome == "granted"
    credential = fresh.clearance["credential"]
    assert fresh.clearance["window_start"] == minutes[0]
    assert fresh.clearance["window_end"] == minutes[-1]

    # The same release number only ever recognises the first credential.
    replay = service.request_clearance(release_id="rel-late-ci", wait_seconds=1)
    assert replay.outcome == "existing"
    assert replay.clearance["credential"] == credential


def test_timeout_then_same_release_id_reapply_after_backfill(service, clock):
    """A second application for the same release id re-runs with a new deadline."""
    minutes = last_complete_minutes(clock.now(), 5)
    missing_slot = ("gateway-b", minutes[-1])
    _seed(service, clock, skip={missing_slot})
    first = service.request_clearance(release_id="rel-retry", wait_seconds=0.5)
    assert first.outcome == "timeout"

    service.ingest(
        gateway_id="gateway-b",
        minute=datetime_from_epoch(missing_slot[1]),
        revision=1,
        requests=100,
        errors=0,
    )
    second = service.request_clearance(release_id="rel-retry", wait_seconds=0.5)
    assert second.granted and second.outcome == "granted"
    credential = second.clearance["credential"]

    # First credential for a release id wins; replays return it, never a new one.
    third = service.request_clearance(release_id="rel-retry")
    assert third.outcome == "existing"
    assert third.clearance["credential"] == credential


def test_wait_signs_highest_revision_booked_by_deadline(service, clock):
    """A correction received during the wait, before the deadline, is signed."""

    minutes = last_complete_minutes(clock.now(), 5)
    missing_slot = ("gateway-b", minutes[0])
    _seed(service, clock, skip={missing_slot})

    first_poll = True

    def fill_and_correct(seconds):
        nonlocal first_poll
        clock.advance(seconds)
        if first_poll:
            first_poll = False
            service.ingest(
                gateway_id="gateway-b",
                minute=datetime_from_epoch(minutes[0]),
                revision=1,
                requests=100,
                errors=0,
            )
            service.ingest(
                gateway_id="gateway-a",
                minute=datetime_from_epoch(minutes[2]),
                revision=9,
                requests=100,
                errors=0,
            )

    service.sleep = fill_and_correct
    outcome = service.request_clearance(release_id="rel-wait-rev", wait_seconds=10)
    assert outcome.granted, outcome.detail
    assert outcome.clearance["revisions"]["gateway-a"][iso_minute(minutes[2])] == 9
    assert outcome.clearance["revisions"]["gateway-b"][iso_minute(minutes[0])] == 1


def test_grant_signs_only_revisions_booked_by_deadline(service, clock):
    """A higher revision booked after the deadline is not written into the credential."""

    minutes = _seed(service, clock, errors=0)
    deadline_at = clock.now()
    # This correction is booked after the cutoff and must not be signed.
    service.ingest(
        gateway_id="gateway-a",
        minute=datetime_from_epoch(minutes[2]),
        revision=9,
        requests=10,
        errors=0,
        received_at=deadline_at + timedelta(seconds=5),
    )
    granted = service._grant(
        "rel-cutoff-sign", minutes, received_before=deadline_at
    )
    assert granted is not None
    # The revision booked by the deadline (1) is signed, not the late one.
    assert granted.clearance["revisions"]["gateway-a"][iso_minute(minutes[2])] == 1


# -- async (event-loop) waiting ------------------------------------------
def _async_service(settings, database, clock, *, on_sleep=None):
    import asyncio

    async def async_sleep(seconds):
        if on_sleep is not None:
            on_sleep(seconds)
        clock.advance(seconds)
        # Yield so other coroutines progress between polls.
        await asyncio.sleep(0)

    return ClearanceService(
        settings,
        database,
        clock=clock.now,
        monotonic=clock.monotonic,
        sleep=clock.advance,
        async_sleep=async_sleep,
    )


def test_async_wait_grants_when_backfill_arrives_within_deadline(settings, database, clock):
    import asyncio

    minutes = last_complete_minutes(clock.now(), 5)
    missing_slot = ("gateway-b", minutes[-1])
    service = _async_service(settings, database, clock)
    _seed(service, clock, skip={missing_slot})

    filled = {"done": False}

    def fill(seconds):
        if not filled["done"]:
            filled["done"] = True
            service.ingest(
                gateway_id="gateway-b",
                minute=datetime_from_epoch(missing_slot[1]),
                revision=1,
                requests=100,
                errors=0,
            )

    service = _async_service(settings, database, clock, on_sleep=fill)
    outcome = asyncio.run(
        service.request_clearance_async(release_id="rel-async", wait_seconds=10)
    )
    assert outcome.granted and outcome.outcome == "granted"


def test_async_wait_times_out_and_ignores_post_deadline_backfill(settings, database, clock):
    import asyncio

    minutes = last_complete_minutes(clock.now(), 5)
    missing_slot = ("gateway-b", minutes[-1])
    service = _async_service(settings, database, clock)
    _seed(service, clock, skip={missing_slot})
    deadline_at = clock.now() + timedelta(seconds=1)

    # The backfill is booked with an explicit post-deadline timestamp, so this
    # is unambiguous regardless of when the poll loop gets around to it.
    calls = {"n": 0}

    def fill_after_deadline(seconds):
        calls["n"] += 1
        if calls["n"] > 1:
            return
        service.ingest(
            gateway_id="gateway-b",
            minute=datetime_from_epoch(missing_slot[1]),
            revision=1,
            requests=100,
            errors=0,
            received_at=deadline_at + timedelta(seconds=1),
        )

    service = _async_service(settings, database, clock, on_sleep=fill_after_deadline)
    outcome = asyncio.run(
        service.request_clearance_async(release_id="rel-async-timeout", wait_seconds=1)
    )
    assert not outcome.granted
    assert outcome.outcome == "timeout"
    assert service.get_clearance("rel-async-timeout") is None
