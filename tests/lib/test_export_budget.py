"""
The daily export budget is the one thing standing between a busy day and an
unbounded bill, and it is shared by every web task. These pin the arithmetic at
its edges (exactly the limit passes, one byte over does not), that a refusal
never costs anything, and the exact DynamoDB request that makes the check and
the spend a single atomic step.
"""
import calendar
import datetime
import threading
from types import SimpleNamespace

import boto3
import botocore.exceptions
import pytest
from botocore.stub import Stubber

from bioindex.lib import export_budget
from bioindex.lib.export_budget import DynamoBudget, LocalBudget, make_budget

TABLE = 'the-budget-table'
LIMIT = 1000
UTC = datetime.timezone.utc


class Clock:
    """A settable clock, so tests can cross midnight on demand."""

    def __init__(self, *args):
        self.now = datetime.datetime(*args, tzinfo=UTC)

    def __call__(self):
        return self.now


@pytest.fixture
def clock():
    return Clock(2026, 12, 7, 10, 30)


@pytest.fixture
def dynamo(clock):
    client = boto3.client(
        'dynamodb',
        region_name='us-east-1',
        aws_access_key_id='testing',
        aws_secret_access_key='testing',
    )
    with Stubber(client) as stubber:
        yield DynamoBudget(TABLE, LIMIT, client=client, clock=clock), stubber


def _reserve_params(n, day='2026-12-07', expires=calendar.timegm((2026, 12, 10, 0, 0, 0)), limit=LIMIT):
    return {
        'TableName': TABLE,
        'Key': {'day': {'S': day}},
        'UpdateExpression': 'ADD used :n SET expires_at = if_not_exists(expires_at, :exp)',
        'ConditionExpression': 'attribute_not_exists(used) OR used <= :room',
        'ExpressionAttributeValues': {
            ':n': {'N': str(n)},
            ':room': {'N': str(limit - n)},
            ':exp': {'N': str(expires)},
        },
    }


# --- local budget ----------------------------------------------------------

def test_local_budget_refuses_over_limit(clock):
    budget = LocalBudget(LIMIT, clock=clock)

    assert budget.reserve(600) is True
    assert budget.reserve(401) is False
    assert budget.reserve(400) is True
    assert budget.reserve(1) is False


def test_local_budget_a_refusal_costs_nothing(clock):
    budget = LocalBudget(LIMIT, clock=clock)
    budget.reserve(600)

    assert budget.reserve(500) is False

    assert budget.used_today() == 600


def test_local_budget_allows_exactly_the_limit(clock):
    budget = LocalBudget(LIMIT, clock=clock)

    assert budget.reserve(LIMIT) is True
    assert budget.used_today() == LIMIT


def test_local_budget_resets_next_utc_day(clock):
    budget = LocalBudget(LIMIT, clock=clock)
    assert budget.reserve(LIMIT) is True
    assert budget.reserve(1) is False

    clock.now = datetime.datetime(2026, 12, 8, 0, 0, 0, tzinfo=UTC)

    assert budget.used_today() == 0
    assert budget.reserve(LIMIT) is True


def test_local_budget_does_not_reset_before_utc_midnight(clock):
    budget = LocalBudget(LIMIT, clock=clock)
    budget.reserve(LIMIT)

    clock.now = datetime.datetime(2026, 12, 7, 23, 59, 59, 999999, tzinfo=UTC)

    assert budget.reserve(1) is False


def test_local_budget_days_are_utc_whatever_the_clock_zone(clock):
    # 18:30 on the 7th at UTC-5 is 23:30 UTC; an hour later it is the 8th in
    # UTC while the wall clock there still says the 7th
    minus_five = datetime.timezone(datetime.timedelta(hours=-5))
    clock.now = datetime.datetime(2026, 12, 7, 18, 30, tzinfo=minus_five)
    budget = LocalBudget(LIMIT, clock=clock)
    budget.reserve(LIMIT)
    assert budget.reserve(1) is False

    clock.now = datetime.datetime(2026, 12, 7, 19, 30, tzinfo=minus_five)

    assert budget.reserve(LIMIT) is True


def test_release_subtracts(clock):
    budget = LocalBudget(LIMIT, clock=clock)
    budget.reserve(700)

    budget.release(200)

    assert budget.used_today() == 500
    assert budget.reserve(500) is True


def test_local_release_never_drives_used_below_zero(clock):
    budget = LocalBudget(LIMIT, clock=clock)
    budget.reserve(100)

    budget.release(500)

    assert budget.used_today() == 0
    # and the over-release has not made room beyond the limit
    assert budget.reserve(LIMIT + 1) is False
    assert budget.reserve(LIMIT) is True


def test_local_release_after_midnight_does_not_go_negative(clock):
    budget = LocalBudget(LIMIT, clock=clock)
    budget.reserve(100)
    clock.now = datetime.datetime(2026, 12, 8, 0, 0, 1, tzinfo=UTC)

    budget.release(100)

    assert budget.used_today() == 0


def test_local_budget_refuses_more_than_the_limit_even_on_a_fresh_day(clock):
    budget = LocalBudget(LIMIT, clock=clock)

    assert budget.reserve(LIMIT + 1) is False
    assert budget.used_today() == 0


def test_local_budget_zero_bytes_is_free_and_always_allowed(clock):
    budget = LocalBudget(LIMIT, clock=clock)
    budget.reserve(LIMIT)

    assert budget.reserve(0) is True
    assert budget.used_today() == LIMIT


@pytest.mark.parametrize('call', ['reserve', 'release'])
def test_local_budget_refuses_negative_byte_counts(clock, call):
    budget = LocalBudget(LIMIT, clock=clock)
    budget.reserve(100)

    with pytest.raises(ValueError):
        getattr(budget, call)(-1)

    assert budget.used_today() == 100


def test_local_budget_concurrent_reserves_never_exceed_the_limit(clock):
    # a contract check: every grant is accounted for and none overshoots. On
    # CPython the unlocked check-then-add is close to atomic, so this documents
    # the guarantee for the web tasks' threads rather than proving the lock.
    budget = LocalBudget(LIMIT, clock=clock)
    threads = 32
    start = threading.Barrier(threads)
    granted = []

    def worker():
        start.wait()
        for _ in range(5):
            if budget.reserve(20):
                granted.append(20)

    pool = [threading.Thread(target=worker) for _ in range(threads)]
    for t in pool:
        t.start()
    for t in pool:
        t.join()

    # 3200 bytes were asked of a 1000 limit
    assert sum(granted) == LIMIT
    assert budget.used_today() == LIMIT


# --- dynamo budget ---------------------------------------------------------

def test_dynamo_reserve_sends_conditional_add(dynamo):
    budget, stubber = dynamo
    stubber.add_response('update_item', {}, _reserve_params(250))

    assert budget.reserve(250) is True
    stubber.assert_no_pending_responses()


def test_dynamo_reserve_up_to_exactly_the_limit_is_sent(dynamo):
    budget, stubber = dynamo
    stubber.add_response('update_item', {}, _reserve_params(LIMIT))

    assert budget.reserve(LIMIT) is True
    stubber.assert_no_pending_responses()


def test_dynamo_reserve_refused(dynamo):
    budget, stubber = dynamo
    stubber.add_client_error(
        'update_item',
        service_error_code='ConditionalCheckFailedException',
        service_message='The conditional request failed',
        http_status_code=400,
        expected_params=_reserve_params(250),
    )

    assert budget.reserve(250) is False
    stubber.assert_no_pending_responses()


def test_dynamo_reserve_over_the_limit_never_reaches_dynamo(dynamo):
    # on a fresh day the condition's attribute_not_exists(used) is true, so
    # DynamoDB alone would let a reservation larger than the whole limit through
    budget, stubber = dynamo

    assert budget.reserve(LIMIT + 1) is False
    # a Stubber with nothing queued raises on any call; reaching here proves none
    stubber.assert_no_pending_responses()


def test_dynamo_reserve_zero_bytes_needs_no_call(dynamo):
    budget, stubber = dynamo

    assert budget.reserve(0) is True
    stubber.assert_no_pending_responses()


@pytest.mark.parametrize('call', ['reserve', 'release'])
def test_dynamo_budget_refuses_negative_byte_counts_without_a_call(dynamo, call):
    budget, stubber = dynamo

    with pytest.raises(ValueError):
        getattr(budget, call)(-1)

    stubber.assert_no_pending_responses()


def test_dynamo_other_errors_propagate(dynamo):
    budget, stubber = dynamo
    stubber.add_client_error(
        'update_item',
        service_error_code='ProvisionedThroughputExceededException',
        service_message='slow down',
        http_status_code=400,
    )

    with pytest.raises(botocore.exceptions.ClientError) as raised:
        budget.reserve(250)

    assert raised.value.response['Error']['Code'] == 'ProvisionedThroughputExceededException'


def test_dynamo_release_subtracts(dynamo):
    budget, stubber = dynamo
    stubber.add_response('update_item', {}, {
        'TableName': TABLE,
        'Key': {'day': {'S': '2026-12-07'}},
        'UpdateExpression': 'ADD used :neg',
        'ExpressionAttributeValues': {':neg': {'N': '-250'}},
    })

    budget.release(250)

    stubber.assert_no_pending_responses()


def test_dynamo_release_zero_bytes_needs_no_call(dynamo):
    budget, stubber = dynamo

    budget.release(0)

    stubber.assert_no_pending_responses()


def test_dynamo_release_error_propagates(dynamo):
    budget, stubber = dynamo
    stubber.add_client_error(
        'update_item',
        service_error_code='InternalServerError',
        service_message='boom',
        http_status_code=500,
    )

    with pytest.raises(botocore.exceptions.ClientError):
        budget.release(250)


def test_dynamo_used_today_reads_the_days_counter(dynamo):
    budget, stubber = dynamo
    stubber.add_response(
        'get_item',
        {'Item': {'day': {'S': '2026-12-07'}, 'used': {'N': '4242'}, 'expires_at': {'N': '1'}}},
        {'TableName': TABLE, 'Key': {'day': {'S': '2026-12-07'}}, 'ConsistentRead': True},
    )

    assert budget.used_today() == 4242
    stubber.assert_no_pending_responses()


def test_dynamo_used_today_is_zero_with_no_item(dynamo):
    budget, stubber = dynamo
    stubber.add_response(
        'get_item', {}, {'TableName': TABLE, 'Key': {'day': {'S': '2026-12-07'}}, 'ConsistentRead': True})

    assert budget.used_today() == 0


def test_dynamo_used_today_is_zero_when_the_item_has_no_counter(dynamo):
    budget, stubber = dynamo
    stubber.add_response(
        'get_item',
        {'Item': {'day': {'S': '2026-12-07'}}},
        {'TableName': TABLE, 'Key': {'day': {'S': '2026-12-07'}}, 'ConsistentRead': True})

    assert budget.used_today() == 0


def test_dynamo_item_expires_three_utc_days_after_midnight_of_the_reservation_day(dynamo, clock):
    # expiry is anchored to the day's midnight, not to the moment of the
    # reservation, so the item's lifetime does not depend on when it is created
    budget, stubber = dynamo
    clock.now = datetime.datetime(2026, 12, 31, 23, 59, 59, 999999, tzinfo=UTC)
    stubber.add_response('update_item', {}, _reserve_params(
        10, day='2026-12-31', expires=calendar.timegm((2027, 1, 3, 0, 0, 0))))

    assert budget.reserve(10) is True
    stubber.assert_no_pending_responses()


def test_dynamo_the_day_rolls_at_utc_midnight(dynamo, clock):
    budget, stubber = dynamo
    clock.now = datetime.datetime(2027, 1, 1, 0, 0, 0, tzinfo=UTC)
    stubber.add_response('update_item', {}, _reserve_params(
        10, day='2027-01-01', expires=calendar.timegm((2027, 1, 4, 0, 0, 0))))

    assert budget.reserve(10) is True
    stubber.assert_no_pending_responses()


def test_dynamo_the_day_is_utc_whatever_the_clock_zone(dynamo, clock):
    budget, stubber = dynamo
    # 21:30 on the 7th at UTC-5 is 02:30 on the 8th in UTC
    clock.now = datetime.datetime(
        2026, 12, 7, 21, 30, tzinfo=datetime.timezone(datetime.timedelta(hours=-5)))
    stubber.add_response('update_item', {}, _reserve_params(
        10, day='2026-12-08', expires=calendar.timegm((2026, 12, 11, 0, 0, 0))))

    assert budget.reserve(10) is True
    stubber.assert_no_pending_responses()


def test_dynamo_budget_builds_its_own_client_and_clock_by_default(monkeypatch):
    services = []
    updates = []

    class FakeClient:
        def update_item(self, **kwargs):
            updates.append(kwargs)

    def fake_client(service, **kwargs):
        services.append(service)
        return FakeClient()

    monkeypatch.setattr(export_budget.boto3, 'client', fake_client)

    budget = DynamoBudget(TABLE, LIMIT)
    before = datetime.datetime.now(UTC).date()
    assert budget.reserve(5) is True
    after = datetime.datetime.now(UTC).date()

    assert services == ['dynamodb']
    assert updates[0]['Key']['day']['S'] in {before.isoformat(), after.isoformat()}


# --- make_budget -----------------------------------------------------------

def _settings(**values):
    values.setdefault('export_daily_bytes', LIMIT)
    values.setdefault('export_budget_table', None)
    return SimpleNamespace(**values)


def test_make_budget_without_a_table_is_local():
    budget = make_budget(_settings())

    assert isinstance(budget, LocalBudget)
    assert budget.reserve(LIMIT) is True
    assert budget.reserve(1) is False


def test_make_budget_treats_an_empty_table_as_unset():
    assert isinstance(make_budget(_settings(export_budget_table='')), LocalBudget)


def test_make_budget_with_a_table_is_dynamo_with_the_settings_table_and_limit(monkeypatch):
    sent = []

    class FakeClient:
        def update_item(self, **kwargs):
            sent.append(kwargs)

    monkeypatch.setattr(export_budget.boto3, 'client', lambda *a, **k: FakeClient())

    budget = make_budget(_settings(export_budget_table=TABLE, export_daily_bytes=777))

    assert isinstance(budget, DynamoBudget)
    assert budget.reserve(7) is True
    assert sent[0]['TableName'] == TABLE
    assert sent[0]['ExpressionAttributeValues'][':room'] == {'N': '770'}
