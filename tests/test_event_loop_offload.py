"""Model coroutines must not run the synchronous boto3 call on the event loop.

Each fake client method blocks on a ``threading.Event`` that only a second
coroutine can set. When the boto3 call runs on the loop thread that coroutine
never gets scheduled, the wait times out, and the test fails; when the call is
offloaded to a worker thread the loop is free and the event is set at once.
"""

import asyncio
import threading
import time

import pytest
from boto3.dynamodb.conditions import Key

from dynamojo.base import DynamojoBase
from dynamojo.config import DynamojoConfig
from dynamojo.index import IndexList, IndexMap, TableIndex

# Long enough to be unmistakable, short enough that a regression fails fast.
_BLOCK_TIMEOUT_SECONDS = 3.0

_index = TableIndex(name="table", partitionkey="PK", sortkey="SK")


class _BlockingClient:
    """Stand-in for a boto3 client whose every call blocks until released."""

    def __init__(self):
        self.release = threading.Event()
        self.entered = threading.Event()
        self.call_thread_ids: list[int] = []
        self.timed_out = False

    def _call(self, response):
        self.call_thread_ids.append(threading.get_ident())
        self.entered.set()
        if not self.release.wait(_BLOCK_TIMEOUT_SECONDS):
            self.timed_out = True
        return response

    def get_item(self, **_):
        return self._call({})

    def query(self, **_):
        return self._call({"Items": [], "Count": 0, "ScannedCount": 0})

    def put_item(self, **_):
        return self._call({})

    def update_item(self, **_):
        return self._call({})

    def delete_item(self, **_):
        return self._call({})

    def batch_get_item(self, **_):
        return self._call({"Responses": {"test-table": []}})

    def transact_write_items(self, **_):
        return self._call({})


def _make_model(client):
    index_map = IndexMap(index=_index, partitionkey="entity_id", sortkey="sort_key")
    config = DynamojoConfig(
        indexes=IndexList(_index),
        index_maps=[index_map],
        joined_attributes=[],
        table="test-table",
        dynamo_client=client,
    )

    class Item(DynamojoBase):
        entity_id: str
        sort_key: str = "sk-1"
        name: str = "n"
        count: int = 0
        tags: list = []

        @classmethod
        def _config(cls):
            return config

    return Item


_OPERATIONS = {
    "fetch": lambda m, i: m.fetch(pk="eid-1", sk="sk-1"),
    "query": lambda m, i: m.query(KeyConditionExpression=Key("entity_id").eq("eid-1")),
    "save": lambda m, i: i.save(),
    "update": lambda m, i: i.update(number_add={"count": 1}),
    "delete": lambda m, i: i.delete(),
    "update_by_key": lambda m, i: m.update_by_key(
        pk="eid-1", sk="sk-1", set={"name": "x"}
    ),
    "delete_by_key": lambda m, i: m.delete_by_key(pk="eid-1", sk="sk-1"),
    "atomic_list_append": lambda m, i: i.list_append("tags", ["a"]),
    "batch_get_item": lambda m, i: m.batch_get_item(
        [{"pk": "eid-1", "sk": "sk-1"}]
    ),
    "execute_write_transaction": lambda m, i: m.execute_write_transaction([]),
}


@pytest.mark.parametrize("operation", sorted(_OPERATIONS))
def test_boto_call_runs_off_the_event_loop(operation):
    client = _BlockingClient()
    model = _make_model(client)
    item = model(entity_id="eid-1")
    loop_thread_id = threading.get_ident()

    async def scenario():
        async def release_when_entered():
            # Polls with asyncio.sleep so it needs the loop to be running.
            while not client.entered.is_set():
                await asyncio.sleep(0.01)
            client.release.set()

        started = time.monotonic()
        releaser = asyncio.create_task(release_when_entered())
        try:
            await _OPERATIONS[operation](model, item)
        except Exception:
            # The fake responses are minimal; only the threading matters here.
            pass
        await releaser
        return time.monotonic() - started

    elapsed = asyncio.run(scenario())

    assert client.call_thread_ids, f"{operation} never reached the client"
    assert not client.timed_out, (
        f"{operation} blocked the event loop: the releasing coroutine could not run"
    )
    assert all(t != loop_thread_id for t in client.call_thread_ids), (
        f"{operation} called boto3 on the event-loop thread"
    )
    assert elapsed < _BLOCK_TIMEOUT_SECONDS


def test_exceptions_from_the_client_propagate_unchanged():
    """Callers catch ``client.exceptions.ConditionalCheckFailedException`` by class."""

    class Boom(Exception):
        pass

    client = _BlockingClient()
    client.release.set()

    def raise_boom(**_):
        raise Boom("conditional check failed")

    client.put_item = raise_boom
    model = _make_model(client)

    with pytest.raises(Boom):
        asyncio.run(model(entity_id="eid-1").save())
