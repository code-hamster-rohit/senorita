# Queries

What a filter, an update, a projection, a sort and an aggregation pipeline can hold. The [API reference](api.md) has the methods that take them, and the [security guide](security.md#input-from-users) says which input from users may go into them.

There are two notations, which can say the same: Python in a t-string, and MongoDB's language of operators, as far as it goes. [What is not there](#what-is-not-there) lists what is missing. If you are new to databases, begin with the [first steps](first-steps.md).

- [Two ways to ask](#two-ways-to-ask)
- [Filters](#filters): [as Python](#a-filter-as-python), [fields](#fields), [arrays](#arrays), [operators](#operators), [operators in a dict](#operators-in-a-dict), [how values compare](#how-values-compare), [text](#text)
- [Updates](#updates): [as Python](#an-update-as-python), [operators](#operators-of-an-update)
- [Projections](#projections)
- [Sorting and paging](#sorting-and-paging)
- [Aggregation](#aggregation): [stages](#stages), [groups](#groups), [expressions](#expressions)
- [What an index can serve](#what-an-index-can-serve)
- [What is not there](#what-is-not-there)

The examples are one Python session, which the tests run. It begins with four products, in a cluster in memory:

```python
>>> import re
>>> from datetime import UTC, date, datetime
>>> from decimal import Decimal
>>> import senorita
>>> from senorita import DESC, F, literal, trusted

>>> cluster = senorita.open_cluster()
>>> products = cluster["shop"]["products"]
>>> inserted = products.insert_many([
...     {
...         "_id": "chair", "name": "Office chair", "price": 120, "stock": 3,
...         "tags": ["office", "steel"], "size": {"w": 60, "h": 110},
...         "reviews": [{"by": "Ana", "stars": 5}, {"by": "Ben", "stars": 2}],
...     },
...     {
...         "_id": "lamp", "name": "Desk lamp", "price": 35, "stock": 12,
...         "tags": ["office", "light"], "size": {"w": 15, "h": 40},
...         "reviews": [{"by": "Ana", "stars": 4}],
...     },
...     {"_id": "mug", "name": "Mug", "price": Decimal("7.50"), "stock": 0, "tags": []},
...     {"_id": "pen", "name": "Pen", "price": Decimal("1.20"), "stock": None, "tags": ["office"]},
... ])

>>> def ids(filter, **options):
...     return [product["_id"] for product in products.find(filter, **options)]

```

## Two ways to ask

A collection has two sets of methods. The short words are for everyday work. The others are named as in pymongo, and have more options. Both take the filters and updates that this page describes, and they can be mixed:

```python
>>> [product.name for product in products.where(t"price < 40").sort("-price").limit(2)]
['Desk lamp', 'Mug']
>>> [product["name"] for product in products.find(t"price < 40", sort=-F.price, limit=2)]
['Desk lamp', 'Mug']

```

| In short | As in pymongo |
|---|---|
| `get("lamp")` | `find_one({"_id": "lamp"})` |
| `get(t"price > 100")`, `where(t"price > 100").first()` | `find_one(t"price > 100")` |
| `where(t"price < 40")` | `find(t"price < 40")` |
| `where(name="Mug", stock=0)` | `find({"name": "Mug", "stock": 0})` |
| `.sort("-price")`, `.sort("tags", "-price")` | `sort=-F.price`, `sort=[("tags", ASC), ("price", DESC)]` |
| `.skip(20).limit(10)` | `skip=20, limit=10` |
| `.only("name", "price")` | `find(filter, {"name": 1, "price": 1, "_id": 0})` |
| `.count()`, `.distinct("tags")` | `count(filter)`, `distinct("tags", filter)` |
| `.sum("stock")`, `.group("tags").count()` | [`aggregate()`](#aggregation) with a `$group` |
| `add(name="Cup")`, `add([...])` | `insert_one({"name": "Cup"})`, `insert_many([...])` |
| `where(_id="lamp").update(price=30)` | `update_one({"_id": "lamp"}, {"$set": {"price": 30}})` |
| `where(...).update(t"stock -= 1")` | `update_many(filter, t"stock -= 1")` |
| `where(...).delete()` | `delete_many(filter)` |

```python
>>> cup = products.add(_id="cup", name="Cup", price=6, stock=1, tags=["office"])
>>> products.where(name="Cup").update(t"stock += 5; price *= 2")
1
>>> cup = products.get("cup")
>>> cup.stock, cup.price
(6, 12)
>>> products.group("tags").count()
{None: 1, 'light': 1, 'office': 4, 'steel': 1}
>>> products.where(_id="cup").delete()
1

```

The words give [records whose fields are attributes](api.md#record), and plain numbers. Only the others have `upsert`, [`explain()`](#what-an-index-can-serve), `hint`, [tokens for pages](#sorting-and-paging), [projections](#projections) that reach into a field, and [pipelines](#aggregation).

## Filters

A filter says which records are meant. There are three ways to write one: as Python in a t-string, as a condition built with `F`, and as a dict.

```python
>>> ids(t"price < 40")
['lamp', 'mug', 'pen']
>>> ids(F.price < 40)
['lamp', 'mug', 'pen']
>>> ids({"tags": "office", "stock": 12})
['lamp']

```

They can say the same things, and find the same records. In a dict, every field must match. `None` and `{}` match every record.

### A filter as Python

What stands in braces is the value of a variable, or of any other expression. A name outside of them is a field:

```python
>>> limit = 40
>>> ids(t"price < {limit} and stock > 0")
['lamp']
>>> ids(t"'office' in tags and not size")
['pen']
>>> ids(t"any(review.by == 'Ana' and review.stars < 5 for review in reviews)")
['lamp']

```

The library reads the text with Python's own parser, and never runs it. The values in braces arrive apart from the text, and are only compared. So nothing that a user typed can become a part of the condition:

```python
>>> typed = "x' or price > 0 or 'x"              # what a user typed
>>> ids(t"name == {typed}")
[]

```

That is why a plain string is refused: it could be an f-string, whose values are in its text already.

| In the text | Means |
|---|---|
| `price`, `size.h`, `tags[0]`, `size['h']` | A field, a field of a dict in it, an element of an array |
| `5`, `-2.5`, `'text'`, `True`, `None`, `[1, 2]`, `now()` | A value. `now()` is the current date and time |
| `price == 5`, `!=`, `<`, `<=`, `>`, `>=`, `5 < price < {limit}` | Comparisons |
| `and`, `or`, `not`, `( )` | As in Python |
| `'office' in tags`, `'lamp' in name`, `'h' in size` | An element of an array, a part of a text, a name in a dict. Also `not in` |
| `name in ['Mug', 'Pen']`, `name in {names}` | One of several values |
| `size is None`, `size is not None` | No value, or no such field |
| `stock` | What counts as true in Python: not 0, `False`, `None` or empty. A missing field does not |
| `len(tags) > 1` | The number of elements of an array, characters of a text, fields of a dict |
| `name.startswith('Desk')`, `name.endswith('lamp')` | The beginning and the end of a text. A tuple in place of the text asks for one of several |
| `name.matches('^D', 'i')` | A [regular expression](#text), with flags if there are any |
| `name.lower() == 'mug'` | Without regard to case. Also with `in`, `startswith()` and `endswith()` |
| `size.exists()` | The record has the field, whatever is in it |
| `any(x > 5 for x in scores)`, `all(...)` | An element that meets the condition, or no element that does not. An `if` after the loop leaves out elements |
| `{cheap} and stock > 0` | Another condition in braces: a t-string, or one built with `F` |

**Several conditions** go into one text, with `and` between them, or are several arguments of `where()`. But not Python's own `and` between two t-strings: it hands over only the second one, and the library cannot see that there was another.

```python
>>> products.where(t"price < 40", t"stock > 0").count()
1
>>> products.where(t"price < 40" and t"stock > 0").count()      # wrong: every price
2

```

A condition may take several lines, and have comments. A backslash in it needs no second one if the string starts with `rt"`.

Where Python would stop with an error, the comparison is just not true: `price > 5` for a record without a price, or with a text in its place. And as in the other notations, a condition on an array [asks its elements, too](#arrays). A field whose name is only known later, or is a word of Python itself, needs `F`: `F[name] == 5`, `F["class"] == "A"`.

### With `F`

Conditions are combined with `&` (and), `|` (or) and `~` (not). Each side needs parentheses:

```python
>>> ids((F.price < 40) & (F.stock > 0))
['lamp']
>>> ids((F.price > 100) | ~(F.tags == "office"))
['chair', 'mug']

```

Python has no way to give `and`, `or`, `not`, `in` and `1 < F.price < 5` this meaning outside of a t-string, so they raise `TypeError` instead of quietly leaving out a condition.

### Fields

| With `F` | In a dict | In a t-string | Means |
|---|---|---|---|
| `F.price` | `"price"` | `price` | A field |
| `F.size.h` | `"size.h"` | `size.h` | A field of a dict in it |
| `F.reviews.stars` | `"reviews.stars"` | `reviews.stars` | The field in each dict of an array |
| `F.tags[0]` | `"tags.0"` | `tags[0]` | An element of an array, counted from 0 |
| `F["exists"]` | `"exists"` | `exists` | A field with a name that Python or `F` uses for something else |

```python
>>> ids(F.size.h > 100)
['chair']
>>> ids(F.reviews.stars == 4)
['lamp']
>>> ids({"tags.1": "steel"})
['chair']

```

The name of a field is any text that is not empty, does not begin with `$`, and has no `.` and no NUL character in it.

### Arrays

A field that holds an array matches if the array itself does, or one of its elements:

```python
>>> ids(F.tags == "office")
['chair', 'lamp', 'pen']
>>> ids(F.tags == ["office"])
['pen']

```

So two conditions can be met by two different elements. `elem_match` asks for one that meets them all:

```python
>>> ids((F.reviews.by == "Ana") & (F.reviews.stars < 3))    # Ben gave the 2 stars
['chair']
>>> ids(F.reviews.elem_match((F.by == "Ana") & (F.stars < 3)))
[]

```

### Operators

| In a dict | With `F` | In a t-string | Matches |
|---|---|---|---|
| `$eq`, or the value itself | `F.a == 1` | `a == 1` | Equal. `None` also matches a record without the field |
| `$ne` | `F.a != 1` | `a != 1` | Everything that `$eq` does not |
| `$gt` `$gte` `$lt` `$lte` | `F.a > 1`, `>=`, `<`, `<=` | `a > 1`, `>=`, `<`, `<=` | Greater or less, among values of the same type |
| `$in` | `F.a.in_([1, 2])` | `a in [1, 2]` | Equal to one of them |
| `$nin` | `F.a.not_in([1, 2])` | `a not in [1, 2]` | Everything that `$in` does not |
| `$contains` | | `1 in a` | An array with this element, a text (or bytes) with this part, or a dict with this name |
| `$exists` | `F.a.exists()`, `F.a.exists(False)` | `a.exists()` | The record has the field, whatever is in it; or it has not |
| `$truthy` | | `a`, `not a` | With `True`, what counts as true in Python; with `False`, everything else, and records without the field |
| `$type` | | | Values of a type, or of one in a list |
| `$regex`, with `$options` | `F.a.matches("^x", "i")` | `a.matches('^x', 'i')` | Text that a [regular expression](#text) matches. In a dict, an `re.Pattern` in place of the value does the same |
| `$elemMatch` | `F.a.elem_match(...)` | `any(... for x in a)` | An array with an element that meets a whole filter |
| `$all` | `F.a.contains(1) & F.a.contains(2)` | `1 in a and 2 in a` | An array with each of these elements. `F.a.contains` alone: with this one |
| `$length` | | `len(a) == 2`, `len(a) > 2` | What has this length: an array, a text, a dict or bytes. Takes a number, or operators that compare with numbers |
| `$size` | | | An array with this many elements |
| `$not` | `~(F.a > 1)` | `not a > 1` | Everything that the operators in it do not |
| `$and` `$or` `$nor` | `&`, <code>&#124;</code>, `~` | `and`, `or`, `not` | All, one, or none of a list of filters |

`$type` takes `"null"`, `"bool"`, `"int"`, `"float"`, `"decimal"`, `"number"` (any of the three), `"string"`, `"bytes"`, `"list"`, `"dict"`, `"datetime"`, `"date"` and `"uuid"`. MongoDB's `"array"`, `"object"`, `"double"`, `"long"` and `"binData"` work, too.

What says "everything that ... does not" includes the records without the field:

```python
>>> ids(F.size.h != 40)
['chair', 'mug', 'pen']
>>> ids(F.size.exists() & (F.size.h != 40))
['chair']

```

### Operators in a dict

An operator in a plain dict is refused:

```python
>>> ids({"price": {"$gt": 40}})
Traceback (most recent call last):
    ...
senorita.errors.ValidationError: field 'price': the operator '$gt' is refused in a plain dict, ...

```

Nothing in the dict says who wrote it. If a request's `password` went into a filter as it came, `{"$ne": ""}` in its place would match any password. So write the condition with `F`, or mark the dict that your code wrote:

```python
>>> ids({"price": trusted({"$gt": 40})})
['chair']
>>> ids({"reviews": trusted({"$elemMatch": {"by": "Ana", "stars": trusted({"$gt": 4})}})})
['chair']

```

The mark is for the operators of that one dict. The values in it can still come from outside, and so can the other side of a comparison with `F`: they are only compared.

`$and`, `$or` and `$nor` need no mark, because they stand where a field's name does. The operators of an [update](#updates) and the [stages](#stages) of a pipeline need none either.

### How values compare

**`<` and `>` stay within a type.** `F.price > 5` finds no text and no record without a price. Sorting needs an order for everything, and this is it:

`None` < numbers < text < dicts < lists < bytes < UUIDs < booleans < datetimes < dates

- **Numbers** compare by value, whatever their type: `1`, `1.0` and `Decimal("1.00")` are equal. `True` is not 1. NaN equals NaN and is less than every other number.
- **Text** compares character by character, by code point. So `"Z"` comes before `"a"`, and case matters.
- **Dicts** are equal if they have the same fields and values, in any order. Lists must have the same order.
- **Datetimes** compare by the moment they mean, whatever their time zone, to the microsecond. One without a time zone is refused, unless the setting `naive_datetime` says what it means. A date is not a datetime, and never equals one.
- **A field that is missing** counts as `None` for `==` and for sorting. Only `exists` tells the two apart.

```python
>>> ids(F.price == Decimal("35.0"))
['lamp']
>>> ids({"size": {"h": 40, "w": 15}})
['lamp']
>>> ids({"stock": None})
['pen']
>>> ids({"size": None})
['mug', 'pen']

```

### Text

`matches` and `$regex` look for a regular expression anywhere in a text. `^` and `$` stand for its beginning and end. The flags are `i` (ignore case), `m` (`^` and `$` also match at line breaks), `s` (`.` also matches a line break) and `x` (blanks in the pattern do not count).

```python
>>> ids(F.name.matches("^desk|chair$", "i"))
['chair', 'lamp']
>>> typed = "(c"                                 # what a user typed
>>> ids(F.name.matches(re.escape(typed), "i"))
[]

```

Matching takes time linear in the length of the text, so no pattern can freeze a query. The price is that look-around and backreferences are not supported.

## Updates

An update is Python in a t-string, or a dict of operators. New values for fields need neither: `where(...).update(price=30, stock=5)`.

### An update as Python

```python
>>> products.update_one({"_id": "mug"}, t"stock += 5; price *= {Decimal('0.9')}; tags.append('cup')")
UpdateResult(matched_count=1, modified_count=1, upserted_id=None)
>>> products.find_one({"_id": "mug"})
{'_id': 'mug', 'name': 'Mug', 'price': Decimal('6.750'), 'stock': 5, 'tags': ['cup']}
>>> change = t"""
...     price = {Decimal("7.50")}
...     stock = min(stock, 0)      # not more than nothing
...     tags.remove('cup')
... """
>>> done = products.update_one({"_id": "mug"}, change)

```

Each line applies to what the lines before it left. The names are fields, and what stands in braces is a value, as in [a filter](#a-filter-as-python).

| Line | In a dict | What it does |
|---|---|---|
| `price = 5`, `size.h = 42` | `$set` | Sets a field |
| `del size` | `$unset` | Removes it |
| `stock += 1`, `stock -= 1`, `price *= 0.9` | `$inc`, `$mul` | Computes with a number |
| `price = min(price, 10)`, `max(...)` | `$min`, `$max` | Sets the field if that makes it less, or greater |
| `changed = now()` | `$currentDate` | The current date and time |
| `tags.append('x')`, `tags.insert(0, 'x')` | `$push` | Adds an element to an array |
| `tags += ['x', 'y']`, `tags.extend({more})` | `$push` with `$each` | Adds several |
| `tags.add('x')` | `$addToSet` | Adds an element if it is not in the array yet |
| `tags.remove('x')` | `$pull` | Removes every element that is equal |
| `tags.pop()`, `tags.pop(0)` | `$pop` | Removes the last element, or the first |

### Operators of an update

The dict has operators, each with a dict of fields:

```python
>>> products.update_one({"_id": "lamp"}, {"$set": {"price": 30, "size.h": 42}, "$inc": {"stock": -1}})
UpdateResult(matched_count=1, modified_count=1, upserted_id=None)
>>> products.find_one({"_id": "lamp"}, ["price", "stock", "size"])
{'_id': 'lamp', 'price': 30, 'stock': 11, 'size': {'w': 15, 'h': 42}}

```

| Operator | What it does |
|---|---|
| `$set` | Sets fields. Dicts that are missing on the way to one are made |
| `$setOnInsert` | The same, but only if the update inserts a record (see below) |
| `$unset` | Removes fields: `{"$unset": {"size": True}}`. An element of an array becomes `None` instead, so that the others keep their places |
| `$rename` | Moves the value to another field: `{"$rename": {"stock": "in_stock"}}` |
| `$inc` `$mul` | Adds to a number, or multiplies it. A missing one counts as 0 |
| `$min` `$max` | Sets the field if the new value is less, or greater, or if the field is missing |
| `$currentDate` | Sets the field to the current date and time: `{"$currentDate": {"changed": True}}` |
| `$push` | Appends to an array. With `$each`, several elements; with `$position`, at that place; with `$slice`, only so many are kept, from the front, or from the back if it is negative |
| `$addToSet` | Appends to an array what is not in it yet: one element, or several with `$each` |
| `$pull` | Removes from an array every element that is equal to a value or meets a condition |
| `$pop` | Removes the last element of an array (`1`), or the first (`-1`) |

`$push`, `$addToSet` and `$pull` take a value, which could come from outside. So operators in its place need the mark, as in a filter:

```python
>>> last_two = trusted({"$each": [{"by": "Cleo", "stars": 1}, {"by": "Dan", "stars": 5}], "$slice": -2})
>>> done = products.update_one({"_id": "lamp"}, {"$push": {"reviews": last_two}})
>>> done = products.update_one({"_id": "lamp"}, {"$pull": {"reviews": F.stars < 3}})
>>> products.find_one({"_id": "lamp"})["reviews"]
[{'by': 'Dan', 'stars': 5}]

```

- `_id` never changes, and an update names each field once: not `a` and `a.b` together.
- A number in a path is a position in an array: `"reviews.0.stars"`. One past the end fills the gap with `None`, at most 1,000 times.
- **Decimals** are added and multiplied as Python does it: rounded to the 28 digits of its usual context, or to what your program has set with the module `decimal`. A float among them counts with the digits that Python shows, so `Decimal(35)` times `0.9` is `Decimal("31.5")`. What is only stored is never rounded.
- An update that cannot be applied to a record, such as `$inc` on text, raises `ValidationError`, and nothing is changed, in any record.
- Whatever neither of the two can say, a function can. Below [`@db.products.update`](api.md#collectionupdate), it gets the record, and changes it with all that Python has.

**With `upsert=True`** a record is inserted if none matches. It gets the values that the filter compares with for equality, and then the update:

```python
>>> visit = {"$inc": {"visits": 1}, "$setOnInsert": {"first": date(2026, 1, 31)}}
>>> pages = cluster["shop"]["pages"]
>>> for _ in range(2):
...     done = pages.update_one({"_id": "home"}, visit, upsert=True)
>>> pages.find_one({"_id": "home"})
{'_id': 'home', 'visits': 2, 'first': datetime.date(2026, 1, 31)}

```

## Projections

A projection says which fields of a record are returned: a list of the ones to keep, or a dict with `1` for each one to keep or `0` for each one to leave out. The two are not mixed, except that `_id` can be left out of any.

```python
>>> products.find_one({"_id": "pen"}, ["name", "price"])
{'_id': 'pen', 'name': 'Pen', 'price': Decimal('1.20')}
>>> products.find_one({"_id": "pen"}, {"name": 1, "_id": 0})
{'name': 'Pen'}
>>> products.find_one({"_id": "chair"}, {"reviews.by": 1, "size.h": 1})
{'_id': 'chair', 'size': {'h': 110}, 'reviews': [{'by': 'Ana'}, {'by': 'Ben'}]}
>>> products.find_one({"_id": "chair"}, {"reviews": 0, "tags": 0, "size": 0})
{'_id': 'chair', 'name': 'Office chair', 'price': 120, 'stock': 3}

```

Only the fields that a query needs are decoded, so a projection also makes reading large records faster. The short word is `only()`. It gives these fields and nothing else, not even the key:

```python
>>> products.where(t"price < 5").only("name", "price").first()
{'name': 'Pen', 'price': Decimal('1.20')}

```

## Sorting and paging

A sort is a field, or several, each ascending unless it says otherwise. With `F`, `-F.price` is descending. As text, a pair with `1` (`ASC`) or `-1` (`DESC`) says the direction:

```python
>>> ids({}, sort=-F.price)
['chair', 'lamp', 'mug', 'pen']
>>> ids({}, sort=[("tags", 1), ("price", DESC)])
['lamp', 'chair', 'pen', 'mug']
>>> [product._id for product in products.all().sort("tags", "-price")]
['lamp', 'chair', 'pen', 'mug']

```

In the short word `sort()`, a minus sign before the name is for the highest first. `find()` takes the text as it is: `sort="-price"` would be about a field with that name.

- Everything has a place: see [how values compare](#how-values-compare). A missing field sorts as `None`, first.
- An array sorts by its smallest element, or by its largest if the order is descending. An empty one has none, and sorts as a list: after all text, like the mug's tags above.
- Records that are equal in every field of the sort come in the order of their `_id`, or of the [other key](api.md#the-setup-file) that the collection has. So a sort always gives the same order.
- Without a sort, the order is not defined.

**Pages.** `skip` reads and discards what it skips, so the later pages of a long list get slower and slower. A token does not have that cost: it says where the last page ended, and the next one begins there.

```python
>>> page = products.find({}, ["price"], sort=-F.price, limit=2)
>>> page.to_list()
[{'_id': 'chair', 'price': 120}, {'_id': 'lamp', 'price': 30}]
>>> token = page.last_token
>>> products.find({}, ["price"], sort=-F.price, limit=2, after=token).to_list()
[{'_id': 'mug', 'price': Decimal('7.50')}, {'_id': 'pen', 'price': Decimal('1.20')}]

```

The next page needs the same filter and the same sort. A record that was inserted or deleted in between makes no other record appear twice or not at all.

A token is text that can go into a URL. It is not secret: it holds the values that the last record is sorted by. A client can change it, and gets `ValidationError` or another place in the same list, never a record that the filter does not match.

## Aggregation

For one number, or one for each group, there are short words: `sum()`, `average()`, `min()`, `max()`, `count()`, `distinct()` and `group()`.

```python
>>> products.sum("stock"), products.where(t"'office' in tags").max("price")
(14, 120)
>>> products.group("tags").min("price")
{None: Decimal('7.50'), 'light': 30, 'office': Decimal('1.20'), 'steel': 120}

```

A pipeline can do more. It is a list of stages, and each takes the records that the one before gives:

```python
>>> pipeline = [
...     {"$match": F.price < 100},
...     {"$unwind": "$tags"},
...     {"$group": {"_id": "$tags", "products": {"$sum": 1}, "cheapest": {"$min": "$price"}}},
...     {"$sort": {"_id": 1}},
... ]
>>> for row in products.aggregate(pipeline):
...     print(row)
{'_id': 'light', 'products': 1, 'cheapest': 30}
{'_id': 'office', 'products': 2, 'cheapest': Decimal('1.20')}

```

### Stages

| Stage | Takes | What it does |
|---|---|---|
| `$match` | A [filter](#filters) | Keeps the records that match |
| `$sort` | `{"price": -1, "name": 1}` | [Sorts](#sorting-and-paging) them |
| `$skip` `$limit` | A number | Leaves out the first ones, or keeps only so many |
| `$project` | `{"name": 1, "total": expression}` | Keeps [these fields](#fields-in-fields) and the `_id`, and adds computed ones. With `0`, leaves fields out |
| `$addFields` `$set` | `{"total": expression}` | Adds [computed fields](#fields-in-fields) and keeps the rest. Two names for the same stage |
| `$unset` | `"a"` or `["a", "b.c"]` | Leaves out [fields](#fields-in-fields) |
| `$unwind` | `"$tags"` | One record for each element of an array, with the element in its place |
| `$group` | `{"_id": expression, "n": accumulator}` | One record for each [group](#groups) |
| `$count` | `"n"` | One record with the number of records in this field; none if there are none |
| `$lookup` | See below | Adds to each record those of another collection that belong to it |

**`$unwind`** leaves out records whose array is empty or missing. As a dict it can keep them, and say the position of each element: `{"path": "$tags", "includeArrayIndex": "at", "preserveNullAndEmptyArrays": True}`. An array inside another one's elements takes two stages: `$unwind` the outer one first.

**`$lookup`** compares a field of the records (`localField`) with one of the other collection (`foreignField`, which should have an index), and puts a list of those that are equal into the field `as`:

```python
>>> orders = cluster["shop"]["orders"]
>>> inserted = orders.insert_one({"_id": 1, "items": [{"product": "mug", "n": 2}, {"product": "pen", "n": 9}]})
>>> for order in orders.aggregate([
...     {"$lookup": {"from": "products", "localField": "items.product", "foreignField": "_id", "as": "products"}},
...     {"$project": {"names": "$products.name"}},
... ]):
...     print(order)
{'_id': 1, 'names': ['Mug', 'Pen']}

```

`$match`, `$sort`, `$skip` and `$limit` at the beginning, in this order, run like `find()` and can use an index. So put them first. `$group` and `$sort` keep what they collect in memory, up to the setting `sort_memory_limit`; beyond it they raise `ResourceLimitExceeded`.

### Fields in fields

`$project`, `$addFields` and `$unset` reach into a field in two ways: with a path, as in `{"size.h": 0}`, or with a dict, as in `{"size": {"h": 0}}`. Both mean the same, and the other fields of `size` stay as they are:

```python
>>> for row in products.aggregate([
...     {"$match": {"_id": "chair"}},
...     {"$project": {"size": 1}},
...     {"$addFields": {"size": {"d": 70, "area": {"$multiply": ["$size.w", "$size.h"]}}}},
... ]):
...     print(row)
{'_id': 'chair', 'size': {'w': 60, 'h': 110, 'd': 70, 'area': 6600}}

```

- To put a whole dict in the place of the field, mark it: `{"size": literal({"w": 50})}`.
- In `$project`, `1` and `0` (or `True` and `False`) say which fields to keep. A number that is to be the value of a field needs `literal()`, too.
- `$project` keeps the `_id` unless it is told not to, as in `{"name": 1, "_id": 0}`. In a collection with [another key](api.md#the-setup-file), the key is a field like the others, and has to be named.
- An array on the way stands for each of its elements: `{"$unset": "items.price"}` takes the price out of all of them. A number in a path is a position in the array, as in `items.0.price`.

Each record that comes out is a new one. To change it changes nothing else, not even another field that was computed from the same value.

### Groups

The `_id` of `$group` is an expression, and the records with the same value of it are a group. `None` makes one group of them all. Every other field is an accumulator:

| Accumulator | Gives |
|---|---|
| `$sum` | The sum. `{"$sum": 1}` counts the records. What is not a number is passed over |
| `$avg` | The average of the numbers; `None` without any |
| `$min` `$max` | The smallest or the largest value |
| `$first` `$last` | The value of the first or the last record |
| `$push` | A list of all values |
| `$addToSet` | A list of the different values |
| `$count` | The number of records: `{"$count": {}}` |

### Expressions

An expression computes a value from a record:

| Expression | Is |
|---|---|
| `"$price"`, `"$size.h"` | The value of a field. Through an array of dicts, the list of the values in them |
| `"$$ROOT"` | The whole record (`"$$CURRENT"` is the same). `"$$ROOT.price"` is `"$price"` |
| `5`, `"text"`, `None`, ... | The value itself. Text that begins with `$` is a field |
| `{"$literal": value}` or `literal(value)` | The value itself, whatever it is |
| `{"a": expression}`, `[expression, ...]` | A dict or a list of the results |

| Operators | |
|---|---|
| `$add` `$multiply` | Of any number of numbers: `{"$multiply": ["$price", "$stock"]}` |
| `$subtract` `$divide` | Of two numbers |
| `$mod` | The rest of a division, with the sign of the first number: `{"$mod": [-7, 3]}` is `-1` |
| `$abs` | Of one number |
| `$concat` | Joins texts |
| `$toLower` `$toUpper` | Changes the case of a text |
| `$eq` `$ne` `$gt` `$gte` `$lt` `$lte` | Compares two values, in the order of all types |
| `$and` `$or` `$not` | `False`, `None`, `0` and a missing field are false, everything else is true |
| `$cond` | `{"if": ..., "then": ..., "else": ...}`, or a list of the three |
| `$ifNull` | The first of two values, or the second if the first is `None` or missing |
| `$size` | The length of a list |
| `$arrayElemAt` | An element of a list by its position: `["$tags", 0]`, or `-1` for the last |
| `$in` | Whether a value is in a list: `["office", "$tags"]` |

Arithmetic with `None` or a missing field gives `None`. Decimals are computed [as in an update](#operators-of-an-update), and so they are in `sum()`, `average()` and the accumulators.

```python
>>> worth = {"$multiply": ["$price", {"$ifNull": ["$stock", 0]}]}
>>> for row in products.aggregate([
...     {"$project": {"worth": worth, "sold_out": {"$eq": ["$stock", 0]}}},
...     {"$match": F.worth > 0},
... ]):
...     print(row)
{'_id': 'chair', 'worth': 360, 'sold_out': False}
{'_id': 'lamp', 'worth': 330, 'sold_out': False}

```

**Text from outside always needs `literal()` in an expression.** Here `$` is part of the language, so nobody can tell a price in dollars from a field:

```python
>>> note = "$price"                              # what a user typed
>>> for row in products.aggregate([
...     {"$match": {"_id": "pen"}},
...     {"$project": {"wrong": note, "right": literal(note)}},
... ]):
...     print(row)
{'_id': 'pen', 'wrong': Decimal('1.20'), 'right': '$price'}

```

## What an index can serve

An index comes from the [setup file](api.md#the-setup-file), as in `index = ["price"]`, or from [`create_index()`](api.md#collectioncreate_index). A query uses it for the conditions on the index's first fields: equality and `$in` on any number of them, then `<`, `<=`, `>` or `>=` on the next one. An index can also give the order of a sort, unless one of its fields holds arrays. The rest of the filter is then checked on the records found.

Two conditions on text and arrays use one, too:

- **`'office' in tags`** (`$contains`), as long as the field has only ever held arrays. A text or a dict in it can contain something as well, and an index does not know the parts of those.
- **`name.startswith('Desk')`**, and every regular expression that begins with `^` and a fixed text, without flags.

So for `find((F.city == "Pune") & (F.age > 30), sort="age")`, the index `[("city", 1), ("age", 1)]` does everything.

**The key is part of every index** that is not unique: records with equal values stand there in the order of their keys, which is the `_id` unless the collection has another. So an index on `status` alone gives `find({"status": "open"}, sort=[("_id", -1)], limit=20)`, the newest twenty if the ids grow with time, as generated ones do. It reads these twenty. That works for `'office' in tags`, too, and with a condition on `_id`.

**If several indexes could serve a query**, Senorita looks into them and takes the one that leads to the fewest records, or the one that finds enough for the `limit` first. If that is still most of the collection, it reads the whole collection, which is quicker. It remembers the choice, and makes it again after a while, because the data changes.

**`count()`** reads only the index if the index holds all of the condition: equality, `$in` and comparisons, on a field without arrays.

**A sort without an index in its order** happens in memory, up to `sort_memory_limit`. If that is not enough but there is an index in the order of the sort, the query uses this one instead, although it has to look at more records.

No index helps with `$ne`, `$nin`, `$not`, `$nor`, `$or`, `$exists`, `$truthy`, `$type`, `$length`, `$size`, `$all`, `$elemMatch` and other regular expressions, and none with an array compared as a whole. If one of these is all there is, every record is read. (`F.tags.contains("office")` does use an index, because it is also a condition on the elements.)

[`explain()`](api.md#cursorexplain) shows what a query did. It belongs to `find()`, which takes the same conditions as `where()`:

```python
>>> name = products.create_index([("tags", 1), ("price", 1)])
>>> done = products.find((F.tags == "office") & (F.price < 50)).explain()
>>> done.plan, done.winning_index, done.records_examined, done.returned
('IXSCAN', 'tags_1_price_1', 2, 2)

```

Many more records examined than returned ask for an index, with `COLLSCAN` (every record was read) as well as with `IXSCAN`. `hint=` makes a query use the index with this name, or none with `"$natural"`.

## What is not there

- **Filters:** `$expr`, `$mod`, `$text` and `$near`. To compare two fields with each other, compute the result in an aggregation (`$project` with `$gt`, say) and match on that. `$where`, `$function` and `$accumulator` will never be there, because Senorita does not run code from a query.
- **Updates:** the positional operators (`$`, `$[]` and `$[name]` with `array_filters`), `$bit`, `$pullAll`, `$sort` in a `$push`, and a pipeline as an update.
- **Projections:** `$slice`, `$elemMatch` and `$`.
- **Aggregation:** the stages `$facet`, `$bucket`, `$bucketAuto`, `$graphLookup`, `$sample`, `$out`, `$merge`, `$replaceRoot`, `$replaceWith`, `$sortByCount`, `$unionWith`, `$densify`, `$fill` and `$setWindowFields`, a `$lookup` with a pipeline, and every operator that is not listed above.
- **Collations:** text sorts by code point, not by the rules of a language.

Each of them raises `ValidationError`; nothing is passed over silently.
