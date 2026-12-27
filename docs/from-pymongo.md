# Coming from pymongo

If you know pymongo, you know most of Senorita. There are databases, collections, records, filters, updates, indexes and pipelines, and `insert_one()`, `find()`, `update_many()` and `aggregate()` do what you expect. This page shows both side by side, says what is different and why, and how to bring your data and your program over.

- [There is no server](#there-is-no-server)
- [Side by side](#side-by-side)
- [What is different](#what-is-different)
- [Bringing your data](#bringing-your-data)
- [Bringing your program](#bringing-your-program)
- [What has another name](#what-has-another-name)
- [When MongoDB is the better choice](#when-mongodb-is-the-better-choice)

## There is no server

MongoDB is a program of its own, and your program talks to it through a connection. Senorita is a library. The database runs inside your program, and its files are in a folder.

So there is nothing to install, to start or to update but the library. There is no connection string, no connection pool, no port that needs a firewall, and no `ServerSelectionTimeoutError`. A question to the database is a function call. It does not travel anywhere, and that is why it is fast.

The other side of it: the folder belongs to one program at a time. All threads and tasks of this program share the database, but a second program gets `ClusterLockedError`. If others need the data, they ask your program, for example [through HTTP](fastapi.md).

## Side by side

Senorita has two sets of methods. One is named as in pymongo, so that your code and your knowledge keep their value. The other one is made of short words, with conditions that are written in Python. You can mix them as you like.

**Connect.** In short, the folder is not in the program, but in the [setup file](api.md#the-setup-file):

```python
# pymongo
client = pymongo.MongoClient("mongodb://localhost:27017")
shop = client["shop"]

# Senorita, the same way
cluster = senorita.open_cluster("D:/data", create=True)
shop = cluster["shop"]

# Senorita, in short
from senorita import db
```

**Insert:**

```python
# pymongo
shop.products.insert_one({"name": "Cup", "price": 6, "stock": 20, "tags": ["kitchen"]})

# Senorita, the same way
shop.products.insert_one({"name": "Cup", "price": 6, "stock": 20, "tags": ["kitchen"]})

# Senorita, in short
db.products.add(name="Cup", price=6, stock=20, tags=["kitchen"])
```

**Find.** Here is the first difference: an operator such as `$lt` is not written into a plain dict, but with `F`, or in a t-string. [Why?](#a-dict-holds-values)

```python
# pymongo
shop.products.find({"price": {"$lt": 40}, "tags": "office"}).sort("price", -1).limit(10)

# Senorita, the same way
shop.products.find((F.price < 40) & (F.tags == "office")).sort("price", -1).limit(10)

# Senorita, in short
db.products.where(t"price < 40 and 'office' in tags").sort("-price").limit(10)
```

**Only some fields:**

```python
# pymongo
shop.products.find({"stock": 0}, {"_id": 0, "name": 1, "price": 1})

# Senorita, the same way
shop.products.find({"stock": 0}, {"_id": 0, "name": 1, "price": 1})

# Senorita, in short
db.products.where(stock=0).only("name", "price")
```

**Count:**

```python
# pymongo
shop.products.count_documents({"tags": "office"})

# Senorita, the same way
shop.products.count({"tags": "office"})

# Senorita, in short
db.products.where(t"'office' in tags").count()
```

**Update:**

```python
# pymongo
shop.products.update_many({"tags": "office"}, {"$inc": {"stock": 5}, "$set": {"checked": True}})

# Senorita, the same way
shop.products.update_many({"tags": "office"}, {"$inc": {"stock": 5}, "$set": {"checked": True}})

# Senorita, in short
db.products.where(t"'office' in tags").update(t"stock += 5", checked=True)
```

**Delete:**

```python
# pymongo
shop.products.delete_many({"stock": {"$lte": 0}})

# Senorita, the same way
shop.products.delete_many(F.stock <= 0)

# Senorita, in short
db.products.where(t"stock <= 0").delete()
```

**Add up,** the pieces of each product that were paid:

```python
# pymongo
shop.orders.aggregate([
    {"$match": {"paid": True}},
    {"$group": {"_id": "$product", "pieces": {"$sum": "$pieces"}}},
])

# Senorita, the same way
shop.orders.aggregate([
    {"$match": {"paid": True}},
    {"$group": {"_id": "$product", "pieces": {"$sum": "$pieces"}}},
])

# Senorita, in short: {"Desk lamp": 3, "Mug": 12}
db.orders.where(paid=True).group("product").sum("pieces")
```

**A transaction.** Sell something, but only if there is enough of it:

```python
# pymongo
def sell(session, name, pieces):
    enough = {"name": name, "stock": {"$gte": pieces}}
    done = shop.products.update_one(enough, {"$inc": {"stock": -pieces}}, session=session)
    if done.modified_count == 0:
        raise ValueError(f"there are not enough of {name}")
    shop.orders.insert_one({"product": name, "pieces": pieces}, session=session)


with client.start_session() as session:
    session.with_transaction(lambda session: sell(session, "Mug", 2))


# Senorita, the same way
def sell(transaction, name, pieces):
    shop = transaction["shop"]
    enough = (F.name == name) & (F.stock >= pieces)
    done = shop.products.update_one(enough, {"$inc": {"stock": -pieces}})
    if done.modified_count == 0:
        raise ValueError(f"there are not enough of {name}")
    shop.orders.insert_one({"product": name, "pieces": pieces})


cluster.run_transaction(sell, "Mug", 2)


# Senorita, in short
@db.products.update
def sell(product, pieces):
    if product.stock < pieces:
        raise ValueError(f"there are not enough of {product.name}")
    product.stock -= pieces
    db.orders.add(product=product.name, pieces=pieces)


sell("Mug", 2)
```

In the last one, the line `@db.products.update` turns a function that changes a product into one that is called with the *key* of a product. It is a transaction, too: the stock and the order are saved together, or not at all, and if another thread changes the mug at the same moment, it runs again.

**With asyncio,** `senorita.open_async()` and `from senorita.asyncio import db` are what `AsyncMongoClient` is in pymongo: the same methods, with `await`.

## What is different

The examples from here on are one session, which the tests run:

```python
>>> import senorita
>>> from senorita import F, trusted
>>> cluster = senorita.open_cluster()       # without a folder, it is all in memory
>>> shop = cluster["shop"]
>>> lamp = shop.products.insert_one({"name": "Desk lamp", "price": 35, "stock": 12})

```

### A dict holds values

In MongoDB, a dict in a filter can be a value or a question. That is handy, until one of them comes from outside. If a login asks for `{"name": name, "password": password}`, and somebody sends `{"$ne": ""}` as the password, then "is not empty" matches, and they are in. This is the best-known hole in programs on MongoDB.

In Senorita, a dict in a filter is a value. An operator in it is refused, unless your own code says that it means it:

```python
>>> shop.products.find_one({"price": {"$lt": 40}})
Traceback (most recent call last):
senorita.errors.ValidationError: field 'price': the operator '$lt' is refused in a plain dict, ...
>>> shop.products.find_one(t"price < 40")["name"]
'Desk lamp'
>>> shop.products.find_one(F.price < 40)["name"]
'Desk lamp'
>>> shop.products.find_one({"price": trusted({"$lt": 40})})["name"]
'Desk lamp'

```

It is the same in `$match`. Everything else in updates and pipelines looks as you know it, because `$set` and `$group` stand where no value can be. If you bring a big program over, the setting `strict_values = false` [accepts all operators](#bringing-your-program) for the time of the move.

### A write is on the disk when the call returns

A single MongoDB server confirms a write as soon as it has it in memory, unless you ask for `j=True`. It goes to the disk within the next 100 milliseconds, and a power cut in between takes it away. Senorita answers when the write is on the disk. Many threads that write at the same time share the wait, so it costs less than it sounds.

If you prefer MongoDB's way for data that you could lose, such as page views, there is `mode = "relaxed"` under `[durability]`.

### A cursor shows one moment

While you go through `find()`, others go on writing. In MongoDB, your cursor may show some of their changes and miss others, and a record that moves can even come twice. In Senorita, a cursor shows the collection as it was when you began, however long you take. Every reading does, also `count()` and `aggregate()`.

### Transactions need no replica set and no session

A transaction in MongoDB needs a replica set, and every call in it needs `session=session`. The one that you forget is done outside of it, silently. Here, transactions always work, and what belongs to one is clear from where it stands: everything below `@db.transaction`, or everything that is reached through `transaction["shop"]`.

Reads in a transaction see its own changes. If somebody else changed the same records first, `run_transaction()` and the decorators run your function again, as `with_transaction()` does.

### Keys are not ObjectIds

`insert_one()` gives a record a UUID as its `_id`. Like an ObjectId, it begins with the time, so newer ones come later. `add()` in a new collection gives it an `id` instead, a short text that fits into a URL, such as `CotS5hxPSXeng4EH`.

```python
>>> lamp.inserted_id
UUID('01...')
>>> note = cluster["home"].notes.add(text="Buy milk")
>>> cluster["home"].notes.get(note.id).text
'Buy milk'

```

Often a record has a name of its own: a product number, an e-mail address. Then let the collection use it. With `key = "name"` in the setup file, or `create_collection("products", key="name")`, records have no `_id` at all. `get("Desk lamp")` goes straight to the lamp, and there cannot be a second one with this name.

### Values are Python's

| | In MongoDB | In Senorita |
|---|---|---|
| Money | `bson.Decimal128`, to be converted both ways | `decimal.Decimal`, as it is |
| Whole numbers | 64 bits, larger ones are an error | As large as you like |
| `datetime` | Milliseconds. Read back without a time zone, unless the client is told otherwise | Microseconds. Read back in UTC, with the time zone. One without a time zone is refused, because nobody knows which one is meant: write `datetime.now(UTC)`, or set `naive_datetime = "utc"` |
| `date` | Refused | Stored |
| UUIDs | Need a setting | Stored |
| Regular expressions | Can be stored | Only for searching |

As in MongoDB, a record has at most 16 MiB, a missing field is found by `{"field": None}`, and a condition on an array asks its elements.

### A unique index compares only what is there

In MongoDB, a unique index on `email` accepts one document without an `email`, because the missing field counts as `null`, and a second `null` is a duplicate. The way out there is `sparse` or a `partialFilterExpression`, if you know about it before your second user without an address comes. In Senorita, you need neither. Any number of records can be without a value: the field is missing, `None` or an empty list. Those that have one have to differ.

```python
>>> shop.users.create_index("email", unique=True)
'email_1'
>>> made = shop.users.insert_many([{"name": "Asha", "email": "asha@example.com"}, {"name": "Ravi"}, {"name": "Meera"}])
>>> shop.users.insert_one({"name": "Another Asha", "email": "asha@example.com"})
Traceback (most recent call last):
senorita.errors.DuplicateKeyError: duplicate 'email' in shop.users: ...
>>> shop.users.count({"email": None})
2

```

The index knows those without a value as well, so this last question does not read all users. In an index on several fields, records are compared if they have a value in each of them. That every user must have an address is a matter of its own: a [rule](first-steps.md#7-your-own-logic-three-magic-lines) says it.

### What there is none of

- **Several servers:** replica sets, sharding, change streams. [Backups](operations.md#3-backups) and a copy of the log on another disk protect from losing data. They don't take over by themselves.
- **Users and roles.** Whoever can open the folder can read everything, unless it is [encrypted](security.md#encryption-at-rest). Who may do what is up to your program.
- **`bulk_write()`.** A list for `insert_many()` or `add()`, and a transaction around the rest, do the same.
- **Indexes** on texts and places, and with `sparse` or `partialFilterExpression` ([unique ones](#a-unique-index-compares-only-what-is-there) do without). Records can expire: `create_index("last_seen", expire_after="30m")`. They are gone at that moment, not up to a minute later.
- **GridFS.** Leave big files in a folder, and their names in the database.
- **Views and capped collections.**
- Some operators and stages: the queries guide has [the list](queries.md#what-is-not-there). None of them is passed over silently: you get an error that names it.

## Bringing your data

`mongoexport`, which comes with MongoDB's tools, writes a collection into a file, with one record per line:

```
mongoexport --uri="mongodb://localhost:27017/shop" --collection=products --out=products.json
```

```json
{"_id":{"$oid":"65a1f0c2e4b0a1b2c3d4e5f6"},"name":"Desk lamp","price":{"$numberDecimal":"35.50"},"added":{"$date":"2024-01-13T08:00:00Z"}}
{"_id":{"$oid":"65a1f0c2e4b0a1b2c3d4e5f7"},"name":"Mug","price":8,"added":{"$date":"2024-01-14T08:00:00Z"}}
```

Senorita reads such a file. In a program, `db` is what `new` is here:

```python
>>> new = cluster["new"]
>>> new.products.import_ndjson("products.json")
ImportResult(inserted=2, replaced=0, lines=2)
>>> new.products.get("65a1f0c2e4b0a1b2c3d4e5f6")
{'_id': '65a1f0c2e4b0a1b2c3d4e5f6', 'name': 'Desk lamp', 'price': Decimal('35.50'), 'added': datetime.datetime(2024, 1, 13, 8, 0, tzinfo=datetime.timezone.utc)}

```

- **An ObjectId becomes a text,** the one that you see in `ObjectId("65a1f0c2e4b0a1b2c3d4e5f6")`. It does so everywhere, so an order that has the `_id` of its product still finds it.
- **To give the collection another key,** such as the name, write `key = "name"` into the setup file *before* the import. The old `_id` stays as an ordinary field.
- **Indexes are not in the file.** Write them into the setup file, or call `create_index()` as before.
- **Use `--out`,** and not `> products.json`: Windows PowerShell changes letters such as é and ₹ on the way.
- **If a line cannot be read,** the import stops and says which one it was, and how to go on after it. That happens with values that only MongoDB has, such as a `Timestamp`.
- **Is everything there?** Compare `count_documents({})` with `count()`.

Without `mongoexport`, a few lines with pymongo write the same file:

```python
from bson.json_util import dumps

with open("products.json", "w", encoding="utf-8") as file:
    for product in shop.products.find():
        file.write(dumps(product) + "\n")
```

## Bringing your program

You need not rewrite it. Go step by step, and run your tests after each one:

1. **Replace the connection,** as [above](#side-by-side). If you hand a database or a collection to the rest of your program, that is the only place to change.
2. **Accept your filters as they are,** for now. In `senorita.toml`:

   ```toml
   [security]
   strict_values = false          # until the filters are changed
   ```

3. **Change what [has another name](#what-has-another-name).** `ObjectId(text)` is just `text` now.
4. **Change the filters with operators,** one after the other, to t-strings or `F`. They are easier to read, too. When the last one is done, delete `strict_values = false`. From then on, nobody can smuggle an operator into your program.
5. **Use the short words** where they make your code shorter. Nothing forces you to: both ways stay.

## What has another name

What is not in this table is called the same: `insert_one`, `insert_many`, `find`, `find_one`, `update_one`, `update_many`, `replace_one`, `delete_one`, `delete_many`, `find_one_and_update`, `find_one_and_replace`, `find_one_and_delete`, `distinct`, `aggregate`, `create_index`, `drop_index` and `drop_indexes`, with the same results, such as `modified_count`. A `DuplicateKeyError` is one here, too.

| pymongo | Senorita |
|---|---|
| `MongoClient(uri)`, `AsyncMongoClient(uri)` | `senorita.open_cluster(folder)`, `senorita.open_async(folder)` |
| `client.shop` | `cluster["shop"]`. For collections, both work: `shop.products` and `shop["products"]` |
| `count_documents(filter)`, `estimated_document_count()` | `count(filter)`, `count()` |
| `list_database_names()`, `list_collection_names()` | `list_databases()`, `list_collections()` |
| `index_information()` | `list_indexes()` |
| `create_index(..., expireAfterSeconds=60)` | `create_index(..., expire_after=60)`, or `"30m"` |
| `find(...).max_time_ms(500)` | `find(..., timeout="500ms")` |
| `with client.start_session() as s: s.with_transaction(work)` | `cluster.run_transaction(work)` |
| `pymongo.ASCENDING`, `pymongo.DESCENDING` | `senorita.ASC`, `senorita.DESC` |
| `errors.PyMongoError` | `SenoritaError` |
| `errors.OperationFailure`, `WriteError`, for a mistake in a query | `ValidationError` |
| `errors.ExecutionTimeout` | `ResourceLimitExceeded` |
| `errors.OperationFailure` with the label `TransientTransactionError` | `WriteConflict` |
| `mongodump`, `mongorestore` | [`Cluster.backup()`](api.md#clusterbackup), [`senorita.restore()`](api.md#senoritarestore), or [by themselves](operations.md#by-themselves) |
| `mongoexport`, `mongoimport` | `export_ndjson()`, `import_ndjson()` |

## When MongoDB is the better choice

Stay with it if

- several programs, or programs on several computers, need the same data at the same time, and none of them can answer for the others,
- the data has to stay available when a computer fails, without anybody doing anything,
- there is more data than fits on one computer,
- programs in other languages than Python use it,
- or you need what [is not here](#what-there-is-none-of): change streams, or searching in long texts or by distance.

If your data belongs to one application on one computer, it does not need a server.
