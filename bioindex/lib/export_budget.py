"""
A cap on how many bytes of exports may be started per UTC day, across every web
task. The export service reserves an export's estimated size before submitting
its job, and gives it back if the submit fails, so the cap holds even when many
tasks accept exports at once.

In production the day's total is one DynamoDB item, so the check and the spend
are a single atomic write. DynamoDB reserves `day` as a word, which is why it
only ever appears as a key here and never inside an expression.
"""
import datetime
import threading
from typing import Callable

import boto3
import botocore.exceptions

# Each day's item carries `expires_at` for the table's TTL, so the table cleans
# itself up; the margin keeps an item around past the day it counts.
_RETENTION_DAYS = 3

Clock = Callable[[], datetime.datetime]


def _utc_now() -> datetime.datetime:
    return datetime.datetime.now(datetime.timezone.utc)


def _utc_day(clock: Clock) -> datetime.date:
    return clock().astimezone(datetime.timezone.utc).date()


class ExportBudget:
    """
    What the export service needs of a budget; the subclasses differ only in
    where the day's total lives.

    Sizes that need no counter are settled here, before the counter is asked: a
    reservation larger than the whole limit can never fit, and on a fresh day
    the DynamoDB condition (no counter yet) would otherwise wave it through.
    """

    def __init__(self, limit_bytes: int, clock: Clock):
        self._limit = limit_bytes
        self._clock = clock

    def reserve(self, n: int) -> bool:
        """
        Take `n` bytes of today's budget. False, taking nothing, if they do not
        fit.
        """
        _check_size(n)
        if n == 0:
            return True
        if n > self._limit:
            return False
        return self._reserve(n)

    def release(self, n: int) -> None:
        """
        Give back `n` bytes taken by `reserve`.
        """
        _check_size(n)
        if n:
            self._release(n)

    def used_today(self) -> int:
        raise NotImplementedError

    def _reserve(self, n: int) -> bool:
        raise NotImplementedError

    def _release(self, n: int) -> None:
        raise NotImplementedError


def _check_size(n: int) -> None:
    # a negative reserve or release would quietly widen the cap
    if n < 0:
        raise ValueError(f'a budget amount cannot be negative: {n}')


class LocalBudget(ExportBudget):
    """
    A budget kept in this process, for development. It does not see what other
    processes spend.
    """

    def __init__(self, limit_bytes: int, clock: Clock = _utc_now):
        super().__init__(limit_bytes, clock)
        self._lock = threading.Lock()
        self._day = None
        self._used = 0

    def _reserve(self, n):
        with self._lock:
            self._roll_day()
            if self._used + n > self._limit:
                return False
            self._used += n
            return True

    def _release(self, n):
        with self._lock:
            self._roll_day()
            self._used = max(0, self._used - n)

    def used_today(self):
        with self._lock:
            self._roll_day()
            return self._used

    def _roll_day(self):
        # callers hold the lock
        today = _utc_day(self._clock)
        if today != self._day:
            self._day = today
            self._used = 0


class DynamoBudget(ExportBudget):
    """
    A budget shared by every task through a DynamoDB table keyed by UTC day.
    """

    def __init__(self, table: str, limit_bytes: int, client=None, clock: Clock = _utc_now):
        super().__init__(limit_bytes, clock)
        self._table = table
        self._client = client if client is not None else boto3.client('dynamodb')

    def _reserve(self, n):
        day = _utc_day(self._clock)
        # anchored to the day's midnight rather than to now, so every task that
        # touches the item agrees on when it expires
        midnight = datetime.datetime.combine(day, datetime.time(), datetime.timezone.utc)
        expires = midnight + datetime.timedelta(days=_RETENTION_DAYS)
        try:
            self._client.update_item(
                TableName=self._table,
                Key={'day': {'S': day.isoformat()}},
                UpdateExpression='ADD used :n SET expires_at = if_not_exists(expires_at, :exp)',
                ConditionExpression='attribute_not_exists(used) OR used <= :room',
                ExpressionAttributeValues={
                    ':n': {'N': str(n)},
                    ':room': {'N': str(self._limit - n)},
                    ':exp': {'N': str(int(expires.timestamp()))},
                },
            )
        except botocore.exceptions.ClientError as e:
            if e.response['Error']['Code'] == 'ConditionalCheckFailedException':
                return False
            raise
        return True

    def _release(self, n):
        # Release only follows a submit that failed a moment after its
        # reservation, so it is taken from the current day. A failure that
        # straddles midnight hands the new day bytes it never spent, a one-off
        # error of at most one export's size.
        self._client.update_item(
            TableName=self._table,
            Key={'day': {'S': _utc_day(self._clock).isoformat()}},
            UpdateExpression='ADD used :neg',
            ExpressionAttributeValues={':neg': {'N': str(-n)}},
        )

    def used_today(self):
        response = self._client.get_item(
            TableName=self._table,
            Key={'day': {'S': _utc_day(self._clock).isoformat()}},
            ConsistentRead=True,
        )
        used = response.get('Item', {}).get('used')
        return int(used['N']) if used else 0


def make_budget(settings) -> ExportBudget:
    """
    The budget the settings ask for: shared through DynamoDB when a table is
    named, otherwise a local one.
    """
    if settings.export_budget_table:
        return DynamoBudget(settings.export_budget_table, settings.export_daily_bytes)

    # per process: fine for development, but the spread across tasks needs the table
    return LocalBudget(settings.export_daily_bytes)
