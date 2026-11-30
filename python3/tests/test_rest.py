"""mbse-rest's service serving a store kept in DynamoDB (mbse-basis CAP-290), DynamoDB mocked by moto: the service's
store is the store kept in DynamoDB itself, the lowest layer, whose transaction a client's transaction holds open
across its requests (`POST /transactions`, `/exec`, `/commit`, `DELETE`), persisting by its journal alone, no snapshot
taken or read; and mbse-rest's client, a cache layer over the service (`Store.Store`), in either follow mode.

The client's cases are expected to fail, strictly, until mbse-rest's client gives its transaction by its interpreter:
on mbse-schemas 0.41.1 a cache layer opens its layer below's transaction by `below.interpreter().transaction()`, and
mbse-rest 0.6.0's `Remote` gives its own by overriding `store.transaction`, so that the cache layer over it opens a
transaction in memory of a store holding the schemas alone, which reads nothing of the service's. Once they pass, the
mark goes. What the service answers over HTTP, which no client reads, is held here meanwhile."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient
from mbse.Schemas.Framework import Plain

from mbse.Persistence.DynamoDB import Store as DynamoDB
from mbse.Services.Rest import Service, Store

from conftest import REGION
from test_store import overtaking, appended, assigned, crm, first_note, frames, journal_of, lasts, people, person


def transport(api):
    """mbse-rest's client's transport to the service `api` serves, in this process: no network."""
    client = TestClient(api)

    def send(method, path, body):
        response = client.request(method, path, content=body, headers={"content-type": "application/json"})
        return response.status_code, response.content

    return send


def tasks(t):
    """A map of each task in the work tracker's directory, giving its title."""
    W = t.work
    return t.uid("tasks/1").mutations([lambda mu: mu.map(lambda m: m.symbols([lambda p: p.symbols(
        {"d": W.TaskDirectory, "x": W.Task}).spec([lambda _: _.d.tasks([_.x])])]))])


def retitled(title):
    """A transaction: the task TSK-001 retitled."""
    return lambda t: t.uid(f"retitled/{title}").mutations([lambda mu: mu.map(lambda m: m.symbols([lambda p: p.symbols(
        {"d": t.work.TaskDirectory, "x": t.work.Task}).spec([
            lambda _: _.d.tasks({"TSK-001": lambda e: e.task(_.x)})])])).then([lambda w: w.update(lambda u: u.apply([
                lambda p: p.symbols({"x": t.work.Task}).spec([lambda _: _.x.title(title)])]))])])


def titles(client):
    """Each task's id, read through the client, by its reference's path."""
    found = client.transaction(tasks)
    return sorted(Plain.ToPlain(client)(frame["x"].as_schema(), frame["x"])["path"]["next"]["entry"]["properties"]["id"]
                  for frame in found)


CLIENT = pytest.mark.xfail(strict=True, reason="mbse-rest 0.6.0's Remote overrides store.transaction, not "
                           "store.interpreter(): on mbse-schemas 0.41.1 a cache layer over it reads nothing")


@CLIENT
def test_the_service_serves_the_store_kept_in_dynamodb_by_name(aws, monkeypatch):
    """The service as the environment configures it, its store the store kept in DynamoDB, made by name with no
    arguments, reading its own settings from the process's environment: a first start, the table new, installs the
    WorkTracker's schemas, which the table does not hold, and seeds it, the seed journaled; an edit through a client
    is journaled; a start again, over the same table, is not seeded again, and its client reads the edit from the
    index."""
    monkeypatch.setenv("MBSE_DYNAMODB_TABLE", "demo")
    monkeypatch.setenv("MBSE_DYNAMODB_REGION", REGION)
    environ = {"MBSE_REST_STORE": "mbse.Persistence.DynamoDB.Store:Store"}
    first = Service.from_environment(environ)
    kept = first.state.service.store
    assert isinstance(kept, DynamoDB.Store) and [t["id"] for t in kept.journal()] == ["work.seed/1"]
    client = Store.Store(transport(first))
    assert titles(client) == ["TSK-001", "TSK-002"]
    client.transaction(retitled("Kept in DynamoDB"))
    assert [t["id"] for t in kept.journal()] == ["work.seed/1", "retitled/Kept in DynamoDB"]
    again = Service.from_environment(environ)
    assert [t["id"] for t in again.state.service.store.journal()] == ["work.seed/1", "retitled/Kept in DynamoDB"]
    later = Store.Store(transport(again))
    with later.transaction() as txn:
        (task,) = frames(txn.exec(lambda f: f, lambda t: t.uid("one/1").mutations([lambda mu: mu.map(lambda m: m.symbols([
            lambda p: p.symbols({"d": t.work.TaskDirectory, "x": t.work.Task}).spec([
                lambda _: _.d.tasks({"TSK-001": lambda e: e.task(_.x)}),
                lambda _: _.x.title("Kept in DynamoDB")])]))]), True))
    assert assigned(later, task) == {"x": {"title": "Kept in DynamoDB"}}  # its journal, through the client
    assert journal_of(later, task)["changes"][0] == {"entry": {
        "insert": {"holder": {"symbol": "d"}, "adjacency": "tasks", "links": {"task": {"symbol": "x"}},
                   "properties": {"id": "TSK-001"}}}}  # the entry its clause names, with its properties
    keys = {item["key"]["S"][0] for item in first.state.service.store.client.scan(TableName="demo")["Items"]}
    assert keys == {"H", "L", "T", "X", "R", "E", "P"}  # the head, the journal and its positions, the index, and the
    # seed's index items, more than one DynamoDB transaction writes, kept beside its journal transaction: no snapshot


@CLIENT
def test_a_client_transaction_spans_requests_in_one_transaction_of_the_table(aws):
    """A client's transaction, held open across its requests, is one transaction of the table's: each `exec` reads what
    those before it wrote, and none of it is in the table until the client commits; one aborted writes nothing."""
    kept = DynamoDB.Store("t", store="one", region=REGION)
    api = Service.app([crm], kept)
    client = Store.Store(transport(api))
    with client.transaction() as txn:
        frames(txn.exec(lambda f: f, person("ada", "Ada"), True))
        frames(txn.exec(lambda f: f, person("bob", "Bob", knows=["ada"]), True))
        assert kept.journal() == []
    assert [t["id"] for t in kept.journal()] == ["person/ada"]  # one transaction, under its first expression's uid
    assert people(kept) == [("Ada", None, [], []), ("Bob", None, ["Ada"], [])]
    with pytest.raises(ValueError, match="stop"):
        with client.transaction() as txn:
            frames(txn.exec(lambda f: f, person("cy", "Cy"), True))
            raise ValueError("stop")
    assert len(kept.journal()) == 1


@CLIENT
def test_two_services_over_one_store_kept_in_dynamodb(aws):
    """Two services, each a process of its own, over one store kept in DynamoDB, and a client of each, a cache layer
    over it, in either follow mode: what one writes reaches the other through the table's journal, the other service
    catching up as its store's transaction begins, and through its change feed; a client's transaction overtaken at
    its commit is refused, to be run again (503); an append after a last another overtook breaks a unique clause."""
    services = [Service.app([crm], DynamoDB.Store("t", store="shared", region=REGION)) for _ in range(2)]
    here = Store.Store(transport(services[0]))
    there = Store.Store(transport(services[1]), follow=Store.POLLED)
    here.transaction(first_note("n1", "first"))
    there._below.poll()  # polled: what the other service committed, read from its change feed
    there.transaction(appended("n2", "there's"))
    here.transaction(appended("n3", "here's"))  # caught up: after there's
    kept = services[0].state.service.store
    assert lasts(kept) == ["here's"] and [t["id"] for t in kept.journal()] == ["note/n1", "append/n2", "append/n3"]
    with pytest.raises(Store.Unavailable, match="another store committed first"):
        with there.transaction() as txn:
            frames(txn.exec(lambda f: f, appended("n4", "there's again"), True))
            here.transaction(appended("n5", "here's again"))
    assert lasts(kept) == ["here's again"]


def test_a_transaction_another_store_committed_before_is_unavailable_over_http(aws):
    """A client's transaction, held open across its requests, which another store commits before, is refused at its
    commit as the service reports a store's failure, to be run again (503), saying that another store committed first;
    nothing it wrote is kept, and the same transaction run again commits."""
    services = [Service.app([crm], DynamoDB.Store("t", store="shared", region=REGION)) for _ in range(2)]
    here, there = (service.state.service.store for service in services)
    here.transaction(first_note("n1", "first"))
    http = TestClient(services[0])

    def run(spec):
        opened = http.post("/transactions").json()["transaction"]
        plain = Plain.ToPlain(here).Transaction(here.expressed(spec))
        assert http.post(f"/transactions/{opened}/exec", json={"expression": plain, "frames": [{}]}).status_code == 200
        return http.post(f"/transactions/{opened}/commit")

    overtaking(here, lambda: there.transaction(appended("n2", "there's")))
    refused = run(appended("n3", "here's"))
    assert refused.status_code == 503 and "another store committed first" in refused.text
    assert lasts(here) == ["there's"] and [t["id"] for t in here.journal()] == ["note/n1", "append/n2"]
    assert run(appended("n3", "here's")).status_code == 200 and lasts(here) == ["here's"]
