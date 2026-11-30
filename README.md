# mbse-dynamodb

Persistence in DynamoDB for any mbse-schemas store, so that an app's data outlives its process, and is shared by
every process that opens it, with no app-specific storage code.

## Why

An app holds a stack of stores, each a layer over the one below, a transaction going down the stack and its frames
coming back up (mbse-basis [the stacked stores proposal](https://github.com/pitaman71/mbse-basis/blob/main/proposals/STACKED-STORES.md#a-cache-layer-and-the-layer-below)). This package is the lowest of
those layers: a store kept in DynamoDB, whose journal, each committed transaction's changes in commit order, a
`Changes.Journal` as mbse-schemas' follow gives it, is the record, and which answers a read of one object from an index
kept with it, never from a snapshot
([CAP-289: journals kept in DynamoDB](https://github.com/pitaman71/mbse-basis/blob/main/docs/capabilities/README.md#CAP-289), refining [CAP-013: an in-memory store journaled to DynamoDB](https://github.com/pitaman71/mbse-basis/blob/main/docs/capabilities/CAP-013.md)). It interprets
each transaction with an interpreter of its own, a class of mbse-schemas' `Transactions.Interpreter`, whose reads come
from the index and whose writes are held, within one transaction of the table's, until one DynamoDB transaction commits
all of it: DynamoDB orders the transactions of every process that writes it, and each process's followers are given
them in that order. It stores only mbse-schemas' plain form, so it knows nothing of any app: the same table holds any
store.

It depends on [mbse-schemas](https://github.com/pitaman71/mbse-schemas) and
[mbse-journals](https://github.com/pitaman71/mbse-journals), whose positions slice its journal, and for tests on
[mbse-rest](https://github.com/pitaman71/mbse-rest) and
[mbse-demo-apps](https://github.com/pitaman71/mbse-demo-apps)' WorkTracker, each a checkout beside this repository
pinned in `siblings.json`.

mbse-rest's service serves the store kept in DynamoDB itself, selected by
`MBSE_REST_STORE=mbse.Persistence.DynamoDB.Store:Store`, the store made with no arguments, its settings from
`MBSE_DYNAMODB_*`; a client's transaction is one transaction of the table's, held open across its requests
([CAP-290: a service's store stacked, with no snapshot](https://github.com/pitaman71/mbse-basis/blob/main/docs/capabilities/README.md#CAP-290)).

## Using it

```python
from mbse.Persistence.DynamoDB import Store
from mbse.Schemas.Framework import Builders

kept = Store.Store("mbse-store", store="crm", region="us-east-1")   # on AWS, with boto3's credentials
kept = Store.Store("mbse-store", store="crm", endpoint_url="http://localhost:8000", region="us-east-1")  # DynamoDB Local
kept = Store.Store()                                                 # every setting from MBSE_DYNAMODB_*
kept.transaction(install)          # its schemas: run in the store's schemas alone, not written to the table
transducer = kept.transduce(spec)  # a transaction as a transducer: each call one transaction of the table's
*frames, end = transducer()        # its stream; the last item its outcome, nothing raised
if not end.committed.get():        # refused: end.refusal says why, another store having committed first among them
    *frames, end = transducer()    # run again, where the caller likes: it begins where the other left the journal
app = Builders.Store(kept)         # a cache layer over it, as an app holds one
kept.follow(print)                 # each committed transaction, in commit order, a one-transaction journal
kept.poll()                        # what other processes committed since, given to the followers
```

The store kept in DynamoDB is a `Builders.Store` holding the schemas alone, which each process gives it by its
installs, whose transaction is the table's, given by its own interpreter (`kept.interpreter()`, a `Layer.Layer`), as
every layer's interpreter gives its own (`Interpreter.transaction()`): `kept.transduce(spec)`, mbse-schemas' own,
opens it for each stream, and so do the deprecated `kept.transaction(spec)` and `with kept.transaction() as txn:`, in
which `txn.exec(frame, remainder, allow_write)` is as mbse-schemas' transaction gives it (`Transactions.Transaction`),
its frames by their references, each input frame's first frame carrying the journal of what it changed. At its end,
where it is refused (`txn.refusal`), nothing is written; else an owned object made with no owner is refused, the
objects a removal left with no owner deleted in cascade, the transaction recorded (`Provenance`, where installed),
unique clauses checked; then the journal transaction, its position, its index items and the head go out in one
conditional `TransactWriteItems`, on condition that the head is where the transaction began. Where another store
committed first, the transaction is refused, nothing written, its refusal saying so: the outcome's `refusal` through
`kept.transduce`, a `RuntimeError` raised by the deprecated forms. It is not interpreted again: its caller decides
whether to run it again. A transaction begins once the store has caught up, so that a cache layer over it is given
what others committed before each transaction of its own. `kept.journal(after)` gives the journal after any position,
a transaction's `id`, and `kept.head()` the last position. The table is made if absent (`create=False`, or
`MBSE_DYNAMODB_CREATE=0`, not to); several stores share one table, each under its own `store` name. How the table
holds the journal, the index and the head is `Store`'s module docstring; the layout of its keys is a parameter
(`Store.Layout`). mbse-dynamodb 0.4.0 keeps its index otherwise than 0.2 and 0.3 did: a table they wrote is refused
where the store is made.

mbse-dynamodb 0.8.0, on mbse-schemas 0.41.1, changes what a caller sees: a transaction another store committed before
is no longer interpreted again within the store (`attempts` is gone), but refused, for its caller to run again; and
`Store.Conflict` is gone, the refusal a `RuntimeError` saying that another store committed first.

## Decided by an agent, for review

Where the user's decisions were silent, the simplest choice consistent with them, each proposed until reviewed:

- **The index** is each object's row by its schema and an id given in the order objects are made (`X#<schema>#<oid>`),
  each owned object's path (`R#`), and each entry under every object it links (`E#<oid>#<eid>`), so that a symbol's
  candidates, an object by its reference and the entries linking an object are each one query for each schema. A
  symbol's candidates are the objects of its schema and of each schema refining it, as a store in memory's extent has
  them (one query for each), in the order they were made; an owned object is among them once it has an owner. An object's entries are read whole the first time one is read.
- **A transaction is refused where the head moved**: a commit is conditioned on the head being where the transaction
  began, so that any commit another store made meanwhile refuses it, as mbse-dynamodb 0.3 did; the store catches up
  as each transaction begins, the follow mode of a cache layer over it in a process being to catch up always
  (mbse-rest's client keeps its own modes). DynamoDB's cancellation for a condition failed on the head, for a
  transaction in progress on one of its items (`TransactionConflict`), or with no reason given (as DynamoDB Local gives
  one) is each so refused.
- **The refusal is a `RuntimeError`**, saying "another store committed first", no class of its own: mbse-rest's
  service reports it as a store's failure, to be run again (503), not as a request it refuses (400), as it reports
  any `ValueError`, `TypeError` or `LookupError`. A caller telling it apart from other failures reads its message.
- **An install runs in the store's schemas alone, committed at once**, by their interpreter in memory
  (`Layer.schemas`, a `Transactions.InMemory`, its own `transaction()`), within a transaction of the table's, which may
  then be dropped: the table holds no schemas. Data an install writes besides is not kept in the table. The deprecated
  `kept.transaction(install)` gives back no frames: they are the transaction in memory's, not the table's.
- **Outside a transaction, the interpreter reads nothing of the table**: where mbse-schemas asks the store's
  interpreter what a reference designates as a spec is built before its transaction opens (`store.transduce`,
  `References` and `Validators` through `store.interpreter()`), it is answered as the store's schemas alone answer,
  none for an object of the table's, so that the spec is written by the schema its path implies, as before 0.8.0.
- **What the store does not do**: give an owned object made with no owner one (mbse-schemas' store in memory generates
  its key: refused here); keep a parameter reference in an object's place, or an entry linking a schema object; keep a
  counted object that nothing links (no data the journal names); find a counted object an upsert made in an earlier
  transaction of the same uid (within one transaction, it does).
- **A transaction is recorded in the lowest layer** from what its first expression gives, its `uid`, `when`, `session`
  and `where`, else a uid of the store's, the time and `unknown`, as mbse-schemas' store in memory records one.
- **One transaction at a time** is open on a store; another, in the same process, is refused.

`Layer` and `Store` use mbse-schemas' public interface alone (CAP-306), which, since mbse-schemas 0.36.0, gives a
layer what every layer shares, one copy, each through its interpreter's hooks: `Transactions.Refused`, what `given`
gives for an object that has no reference; `Interpreter.check_uniques`, the unique clauses checked at commit;
`Transactions.single`, a relation holding one entry at most; `References.implied`, the schema a path implies;
`Changes.gather`, a transaction's journal from what it changed, net; since mbse-schemas 0.38.0, each frame given back
its journal, the state its path's clauses referenced or changed, which the base interpreter writes through the same
hooks (`Changes.state`), `given` giving an object's reference alone; since 0.39.0, `txn.exec` over visitors,
`References.OfFrame` values and the term where the rest starts (`Transactions.expression`, `Transactions.subterm`);
`Provenance.record`, its record; `store.expressed`, an expression built from a callback given the store's schemas by
name, so that `Changes.apply` works within a callback given this store; since 0.41.0, `Interpreter.transaction()`, by
which a layer gives its transaction, and `Transaction.refusal`, what refuses it, which its commit reads; and since
0.41.1, `store.interpreter()`, by which a store gives its layer's interpreter. `Layer` reads what a transaction
changed, net, from its log, and gives it `Changes.gather`; a counted object's values it leaves out, so that a counted
object nothing links commits nothing. What a transaction wrote stays until it ends, one transaction holding every
write: there is no savepoint. No private name of mbse-schemas is used.

## Blocked

Gaps of siblings, on mbse-schemas 0.41.1, each kept by a test expected to fail, strictly, until it is fixed there:

- **mbse-schemas reads what a layer's interpreter designates as a store in memory's object.** Building an expression
  that names an object by its reference, within a transaction of a store whose interpreter is not one in memory,
  mbse-schemas writes its spec by the schema of the object `store.interpreter().designated` gives, read as a store in
  memory's (`_reader(store, target).as_schema()` in `Transactions._recorded_schema`), not through the interpreter's
  `schema_of`: a row of this store's is refused (`AttributeError`). It is met where a callback given to `txn.exec`
  names one, and where a cache layer copies its expression into this store, within its transaction: seven cases of
  BLW (`tests/test_below.py`, `COPIED_BY_REFERENCE`), and `tests/test_store.py`'s
  `test_a_callback_naming_an_object_by_reference_built_within_its_transaction`.
- **mbse-rest 0.6.0's client gives its transaction by overriding `store.transaction`**, not by its interpreter: a
  cache layer opens its layer below's by `below.interpreter().transaction()` since mbse-schemas 0.41.0, so that over
  mbse-rest's `Remote` it opens one in memory, of a store holding the schemas alone, and reads nothing of the
  service's. `tests/test_rest.py`'s cases through the client are so expected to fail; what the service answers over
  HTTP is held meanwhile.

## Testing it

```sh
cd python3 && uv sync && uv run coverage run -m pytest && uv run coverage report
```

The tests need no AWS account: DynamoDB is mocked by moto. Besides the store's own cases, they run mbse-schemas' suite
BLW with a store kept in DynamoDB as the layer below a cache layer, from the sibling checkout, and mbse-rest's service
serving a store kept in DynamoDB; what a sibling's gap keeps from passing is expected to fail, strictly (Blocked).
With DynamoDB Local running, also run the tests against it:

```sh
docker run -d --rm --name dynamodb-local -p 8000:8000 amazon/dynamodb-local    # DynamoDB on localhost:8000
MBSE_DYNAMODB_LOCAL=http://localhost:8000 uv run pytest tests/test_local.py
```
