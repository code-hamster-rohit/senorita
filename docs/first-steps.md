# First steps

A class about databases, for people who know a little Python and have never used one. By the end, you will have built a small shop that never loses track, not even when two customers grab the last lamp at the same moment, and not even when somebody trips over the power cable.

A warning before we start: I am a fan. Other people have a favourite superhero, and can tell you for hours what happened in issue 37. I have databases. There will be trees, a diary that survives power cuts, and a crime scene. It starts in chapter 1.

**What you need:** Windows, Python 3.15 or later, and Senorita ([how to install it](../readme.md#installing)). Of Python, you should have met variables, lists, dicts, `for` loops and functions. If you have never heard of an "index" or a "transaction": perfect. That is what we are here for.

**How this class works:** each chapter is a lesson. You type the code, you see what it prints, and then we look inside, to find out what really happened. In most lessons we also make a mistake on purpose. You will make it one day anyway, and it is nicer to have met it in class. At the end there is homework, with the solution hidden below it. Try it yourself first!

And please do run the code. You can read books about cycling for years, and still fall off the bicycle.

1. [Why not just save everything in a file?](#1-why-not-just-save-everything-in-a-file)
2. [Your first record](#2-your-first-record)
3. [The five words](#3-the-five-words)
4. [Keys and ids, or: one in a million](#4-keys-and-ids-or-one-in-a-million)
5. [Conditions, and the little t](#5-conditions-and-the-little-t)
6. [Asking questions](#6-asking-questions)
7. [Your own logic: three magic lines](#7-your-own-logic-three-magic-lines)
8. [Two customers, one last lamp](#8-two-customers-one-last-lamp)
9. [When the power goes out](#9-when-the-power-goes-out)
10. [The race, or: what an index does](#10-the-race-or-what-an-index-does)
11. [The setup file, backups, and a lock on the door](#11-the-setup-file-backups-and-a-lock-on-the-door)
12. [Every hero has a weakness](#12-every-hero-has-a-weakness)
13. [A small shop, from start to finish](#13-a-small-shop-from-start-to-finish)

And at the end, [a page for your wall](#the-page-for-your-wall).

## Before the bell rings

Open a terminal: press the Windows key, type `terminal`, and press Enter. Make a folder for our shop, and go into it:

```
mkdir shop
cd shop
```

Everything in this class happens in this folder. (Don't make it inside OneDrive or Dropbox, or on a network drive. [Chapter 12](#12-every-hero-has-a-weakness) says why.) You will also need an editor for Python files. Any will do, even Notepad.

## 1. Why not just save everything in a file?

Every superhero needs a villain, so let's meet ours. It looks harmless. It is a small program that keeps the products of a shop in a file. Make a file `villain.py` with this in it, and run it with `python villain.py`:

```python
# villain.py
import json
from datetime import datetime

products = {"Desk lamp": {"price": 35, "stock": 12}, "Mug": {"price": 8, "stock": 30}}

with open("products.json", "w") as file:
    json.dump(products, file)
print("Before:", open("products.json").read())

products["Mug"]["changed"] = datetime.now()  # we note when the mug was changed

try:
    with open("products.json", "w") as file:
        json.dump(products, file)
except TypeError as error:
    print("Oops:  ", error)
print("After: ", open("products.json").read())
```

```text
Before: {"Desk lamp": {"price": 35, "stock": 12}, "Mug": {"price": 8, "stock": 30}}
Oops:   Object of type datetime is not JSON serializable
After:  {"Desk lamp": {"price": 35, "stock": 12}, "Mug": {"price": 8, "stock": 30, "changed":
```

Look at the last line. Slowly. That is our crime scene.

We made one small mistake, and only with the mug: JSON does not know what a date is, so Python stopped in the middle of writing. But `open("products.json", "w")` had already emptied the file, before the first letter was written. The old text is gone, the new text breaks off in the middle, and no program can read this file any more. The lamp is lost, and *we never touched the lamp*.

This time it was a mistake in the program. A crash does the same, or a power cut, or somebody who closes the window at the wrong moment. And it is only the first of the villain's four tricks:

| Trick | What happens |
|---|---|
| **The torn file** | Something goes wrong in the middle of writing, and everything is lost, also what you did not change |
| **The lost sale** | Two customers buy a lamp at the same time. Both programs read "12 lamps", both take one away, both write "11". Two lamps are sold, and one is counted |
| **The slow file** | To change one price, the whole file is written again. With ten products nobody notices. With a million, you wait for seconds, every time |
| **The silent file** | "Which products cost less than 50 and are in stock, the cheapest first?" The file does not answer questions. You write a loop. And then another one, and another one |

People have been fighting these four for more than fifty years. What they came up with is called a *database*, and some of the most beautiful ideas in computing are in there. The nice thing is that you don't have to build any of it. You only have to know how to ask.

Senorita is a database that lives inside your own Python program. There is no server to install and nothing to switch on. You import it, and it is there.

## 2. Your first record

Let Senorita write a setup file into your folder first. Type this in the terminal, without the `>`:

```console
> python -m senorita init
wrote C:\Users\you\shop\senorita.toml

A program can use the database now:

    from senorita import db

    db.products.add(name="Desk lamp", price=35)
    db.products.show()
```

That made a small text file, `senorita.toml`, which says where the records are kept. We'll write our own in the next chapter. For now, it is fine as it is.

Now the great moment. Make a file `first.py`:

```python
# first.py
from senorita import db

db.visits.add(name="Asha")
print("Visits so far:", db.visits.count())
```

Run it with `python first.py`:

```text
Visits so far: 1
```

One visit. Well, yes. Now run it again. Change nothing, just run it again:

```text
Visits so far: 2
```

And once more:

```text
Visits so far: 3
```

Did you see it? Most people don't notice what just happened, so let me say it slowly. **Between those runs, your program was dead.** Python had thrown away every variable. The memory went back to Windows, which gave it to somebody else. And still, the third run knew about the first two.

That is the whole superpower. A program forgets, and a database remembers. Everything else in this class is about doing it safely, quickly, and with style.

### What happened inside

Four lines, and quite a lot going on:

1. **`from senorita import db`** gets you the database. Nothing is open yet: `db` is polite, and waits until you want something.
2. **`db.visits`** is a *collection*, a box with a name, in which records are kept. We never made this box. It appeared when the first record went in.
3. **`.add(name="Asha")`** puts a *record* into it. This was the first time we wanted something, so now `db` read the setup file, made the folder `data`, and opened the database in it. When `add()` returns, the record is on the disk. Not "soon". Not "when Windows has time". It is *there*. [Chapter 9](#9-when-the-power-goes-out) is about how it can be so sure.
4. **`db.visits.count()`** asks how many there are.

And we never closed anything. When the program ends, `db` closes itself.

Have a look into the folder `data`, if you're curious. One of the things in there is called `wal`. Remember that name. It looks like nothing, and it is the hero of chapter 9.

### Four words to remember

| Word | In our shop | In Python, it's a bit like |
|---|---|---|
| **Database** | The whole shop | A folder |
| **Collection** | A shelf with a name: `visits`, `products`, `orders` | A list of dicts |
| **Record** | One thing on the shelf: this visit, that lamp | A dict |
| **Field** | One fact about it: `name`, `price` | A key of the dict, and its value |

### A mistake on purpose

What if we only give `add()` the name, without saying what it is? Open Python's prompt: type `python` in the terminal, in our folder. (To leave it again, type `exit()`.) Then type:

```python
from senorita import db
db.visits.add("Asha")
```

```text
senorita.errors.ValidationError: add() takes a record, as names with values: add(name="Desk lamp", price=35), or as a dict, or a list of dicts. Got str
```

Python shows a longer text, and I only print its end here. That is on purpose, and it is a habit worth learning: **read an error from the bottom.** The last line says what is wrong, and the lines above it say where. A fact needs a name, says this one. `"Asha"` could be a customer, a cat or a town. `name="Asha"` is a fact.

One thing to remember for the whole class: **leave the prompt before you run a program.** Only one of the two can have the database open at a time. (If you forget it, nothing breaks. You get an error, and we'll look at it in chapter 12.)

### Homework

Let `first.py` also print the name of everybody who was here, one below the other. A hint: you can go through a collection with `for`, just like through a list.

<details>
<summary>Solution</summary>

```python
# first.py
from senorita import db

db.visits.add(name="Asha")
print("Visits so far:", db.visits.count())

for visit in db.visits:
    print(visit.name)
```

```text
Visits so far: 4
Asha
Asha
Asha
Asha
```

Asha comes here a lot. By the way: if you add `name="Ben"` now, all the old visits are still there. You are not starting over. You never have to start over again.

</details>

## 3. The five words

Here is the secret that makes this library easy. You can do nearly everything with five words, and you know all of them already:

> **add, get, where, update, delete**

Say them once, aloud. If somebody looks at you strangely, tell them it's for school.

First we open the shop for real. Open `senorita.toml` in your editor, delete everything in it, and write this:

```toml
[database]
folder = "data"

[collections.products]
key = "name"

[collections.orders]

[security]
encryption = "none"
```

You can nearly read it aloud. The records are kept in the folder `data`. There is a collection `products`, and what tells one product from another is its `name`. There is a collection `orders`, about which we have nothing special to say. And encryption is off while we practise ([chapter 11](#11-the-setup-file-backups-and-a-lock-on-the-door) turns it on).

Now open the prompt again, with `python`. From here on, this class is one long conversation with the database, so leave the prompt open. If you close it, nothing is lost: come back, type `from senorita import db`, and everything is still there. (It's a database, remember?)

One thing is different at the prompt: Python shows the value of what you type by itself. In a program, you write `print()` around it.

### add

One product:

```python
from senorita import db

lamp = db.products.add(name="Desk lamp", price=35, stock=12, tags=["office", "light"])
```

Several products at once, as a list of dicts:

```python
others = db.products.add([
    {"name": "Office chair", "price": 120, "stock": 3, "tags": ["office"]},
    {"name": "Mug", "price": 8, "stock": 30, "tags": ["kitchen"]},
    {"name": "Teapot", "price": 22, "stock": 0, "tags": ["kitchen"]},
    {"name": "Poster", "price": 12.5, "stock": 40},
])
db.products.show()
```

```text
name          price  stock  tags
------------  -----  -----  -------------------
Desk lamp        35     12  ['office', 'light']
Mug               8     30  ['kitchen']
Office chair    120      3  ['office']
Poster         12.5     40
Teapot           22      0  ['kitchen']

5 records
```

`show()` is made for your eyes: it prints the first 20 records as a table.

Now look at the poster. It has no tags, and nobody complained. In many other databases, you first fill in a form that says which columns there are and what goes into each, and then everything has to fit the form. Here, every record brings its own fields. This is a good part of what people mean when they say *NoSQL*.

What can a value be? Text, whole numbers of any size, numbers with a point, `True` and `False`, `None`, dates and times, `Decimal` for money, bytes, and lists and dicts of all these, also inside each other. Remember the villain, who fell over a date? Not here.

**A mistake on purpose.** We add a second desk lamp:

```python
db.products.add(name="Desk lamp", price=99)
```

```text
senorita.errors.DuplicateKeyError: duplicate name in main.products: there is a record with this one already (the attribute 'key' of this error says which)
```

We said that the name is what tells one product from another, so there cannot be two with the same one. Now something more interesting. This list has two products. The pen is fine, but there is a mug already:

```python
db.products.add([{"name": "Pen", "price": 2, "stock": 100}, {"name": "Mug", "price": 9}])
```

```text
senorita.errors.DuplicateKeyError: duplicate name in main.products: there is a record with this one already (the attribute 'key' of this error says which)
This is about record 1 of 2, counted from 0
```

Counted from 0, as Python counts, record 1 is the mug. What do you think: did the pen get in?

```python
print(db.products.get("Pen"))
```

```text
None
```

It did not, and that is a promise: a list goes in **as a whole or not at all**. You never have to find out how far it got. Think of the torn file in chapter 1. This is the first time that we see our hero punch the villain, without even looking up from the newspaper.

### get

You know which record you want? Then `get()` it, by its key:

```python
lamp = db.products.get("Desk lamp")
lamp.price
```

```text
35
```

You can also write `lamp["price"]`. A record is a normal dict that has learned a trick.

If there is no such record, you get `None`, as we saw with the pen. So `if lamp:` or `if lamp is None:` tells you whether it was there.

**A mistake on purpose.** A typing mistake:

```python
lamp.prise
```

```text
AttributeError: this record has no field 'prise'. Did you mean '.price' instead of '.prise'?
```

And now the most important mistake in this chapter. The lamp gets cheaper:

```python
lamp.price = 30
```

```text
AttributeError: this is a copy of what is stored, so the change would be lost. Use where(...).update(price=...), or a function with @db.<collection>.update above it. (copy() makes a dict of your own.)
```

Why is that forbidden? Because what you hold in your hand is a *photo* of the lamp. You can look at it for as long as you like. But if you draw a moustache on somebody's photo, nobody grows a moustache. Many libraries let you draw on the photo, say nothing, and leave you wondering for an hour why the price in the shop is still 35. This one tells you, and it tells you what to write instead. We'll come to that in a minute.

### where

You don't know which records you want, but you know what they are like? Then say *where*:

```python
for product in db.products.where(t"price < 100 and stock > 0").sort("price"):
    print(product.name, "for", product.price)
```

```text
Mug for 8
Poster for 12.5
Desk lamp for 35
```

Read it aloud: "products where price is less than 100 and stock is more than 0, sorted by price". That is an English sentence, more or less, and it is the code, more or less. (There is a small `t` before the quotes. It's not a typing mistake. It has a chapter of its own, [number 5](#5-conditions-and-the-little-t).)

If you only want to say that something *is* equal, there's a shorter way:

```python
db.products.where(stock=0).count()
```

```text
1
```

Now watch closely. We keep what `where()` gives us in a variable, and count twice:

```python
cheap = db.products.where(t"price < 20")
cheap.count()
```

```text
2
```

```python
pencil = db.products.add(name="Pencil", price=1, stock=200)
cheap.count()
```

```text
3
```

We never touched `cheap`, and still the answer changed! That is because `where()` gives you a *question*, not an answer. Nothing is read when you write it down. It is asked when you want something from it: when you count, or loop, or `show()`. And if you ask again, you get the answer of now. A list would have gone stale. A question stays fresh.

### update

Now we make the lamp cheaper, the right way. You say *where*, and then you say what changes:

```python
db.products.where(name="Desk lamp").update(price=30)
```

```text
1
```

That `1` is how many records it found. And here is where it gets good, because it works with any question, and the change can be a small calculation. Everything for the office is 10% off, and gets a tag that says so:

```python
db.products.where(t"'office' in tags").update(t"price *= 0.9; tags.append('sale')")
```

```text
2
```

```python
db.products.show()
```

```text
name          price  stock  tags
------------  -----  -----  ---------------------------
Desk lamp      27.0     12  ['office', 'light', 'sale']
Mug               8     30  ['kitchen']
Office chair  108.0      3  ['office', 'sale']
Pencil            1    200
Poster         12.5     40
Teapot           22      0  ['kitchen']

6 records
```

No loop, no loading, no saving. One line, and it would be the same line for five products or five million. Inside the quotes, you write the change as you would write it in Python:

| You write | What it does |
|---|---|
| `price = 30` | Sets a field, or adds it if there is none |
| `stock += 10`, `stock -= 1`, `price *= 0.9` | Calculates with what is there |
| `tags.append('sale')`, `tags.remove('sale')` | Changes a list |
| `price = max(price, 5)` | Not less than 5 |
| `changed = now()` | The date and time of this moment |
| `del color` | Takes the field away |

**A mistake on purpose.** Everybody who works with databases has a scar from this one. You want to change one price, and forget to say where:

```python
db.products.update(price=1)
```

```text
senorita.errors.ValidationError: this would change every record of products. Say which ones with db.products.where(...).update(...), or db.products.all().update(...) if you mean every one
```

In many other databases, this line works. Then everything in the shop costs 1, on a Friday evening, and somebody has to look for last night's backup. Here, "every one" is something you have to say: `db.products.all().update(...)`.

### delete

It works in the same way. Say where, and then delete:

```python
db.products.where(t"stock == 0").delete()
```

```text
1
```

One record. Goodbye, teapot.

### All five

| Word | What you give it | What you get |
|---|---|---|
| `add` | The fields, or a list of dicts | The record as it was stored, or a list of them |
| `get` | A key | The record, or `None` |
| `where` | A condition | A question that you can loop over, count, show, change or delete |
| `update` | What changes | How many records it found |
| `delete` | Nothing | How many it deleted |

The first two know which record they mean. The last two always come after a *where*. That is all there is to remember.

### Homework

1. How many products cost more than 10?
2. Every product with less than 50 pieces in stock gets 5 more.
3. The poster has no tags. Give it a list with the tag `"art"`.

<details>
<summary>Solutions</summary>

```python
db.products.where(t"price > 10").count()
```

```text
3
```

```python
db.products.where(t"stock < 50").update(t"stock += 5")
```

```text
4
```

```python
db.products.where(name="Poster").update(tags=["art"])
```

```text
1
```

If you wrote `update(t"tags = ['art']")` for the last one: that is just as good. And if you found a third way, you are getting the hang of it.

</details>

### The reset button

By now, your shop looks different from mine, because you have tried things of your own. (You have, haven't you?) So here is a small helper that clears the shelves and fills them again. Leave the prompt with `exit()`, and make a file `fill.py`. We don't run this one:

```python
# fill.py
from senorita import db


def fill():
    """Clear the shelves, and put our five products on them."""
    db.products.all().delete()
    db.orders.all().delete()
    db.products.add([
        {"name": "Desk lamp", "price": 35, "stock": 12, "tags": ["office", "light"]},
        {"name": "Office chair", "price": 120, "stock": 3, "tags": ["office"]},
        {"name": "Mug", "price": 8, "stock": 30, "tags": ["kitchen"]},
        {"name": "Teapot", "price": 22, "stock": 0, "tags": ["kitchen"]},
        {"name": "Poster", "price": 12.5, "stock": 40},
    ])
```

From now on, whenever you want to start over, two lines at the prompt are enough: `from fill import fill`, and `fill()`. There's our `all()`, too. This time, we mean every one.

## 4. Keys and ids, or: one in a million

This is the chapter where I have to hold on to my chair.

A question: when you write `db.products.get("Desk lamp")`, how does the database find the lamp? With five products, it could look at each of them. With a million products it can't, because that would take forever. But `get()` takes about as long with a million records as with five. On a normal computer, that's roughly a hundredth of a millisecond.

How on earth?

### The dictionary trick

You have done it yourself. You want to look up *moustache* in a printed dictionary. Do you begin on page 1, with *aardvark*? Of course not. You open it somewhere in the middle and see *kitchen*. Moustache comes later, so you forget the whole left half, and open the right half in *its* middle. And so on.

Each look throws away half of what is left. How often can you halve a million, until one word is left? Open the prompt again, and ask Python:

```python
import math
math.log2(1_000_000)
```

```text
19.931568569324174
```

Twenty times. Twenty looks instead of a million! This only works for one reason: **the words are sorted**. In a shuffled dictionary, you would have to read every page.

That is what a *key* is: the field by which the records are sorted. We said `key = "name"`, so the products lie on the disk in the order of their names, whatever the order in which we added them.

### And then somebody had an even better idea

Twenty looks are good. But each look may mean a trip to the disk, and trips to the disk are slow. So in 1970, two researchers at Boeing, Rudolf Bayer and Edward McCreight, thought: why only cut in *half*? A page of signposts has room for hundreds of names. With one look at it, we don't throw away half of the records. We throw away nearly all of them.

```
                    [ ... | Desk fan | Mug | Sofa | ... ]           1. a page of signposts
                              /          \
        [ ... | Desk lamp | Dice | ... ]   [ ... | Notebook | ... ]  2. another one
                    |
   [ Desk lamp: 35, 12 | Desk mat: 18, 7 | Desk tidy: 9, 31 | ... ]  3. the records themselves
```

First page: "Desk lamp comes after Desk fan and before Mug, so go down here." Second page: "Down here." Third page: and there it is. **Three looks for a million records.** If the shop grows to a hundred million, it needs four.

This is called a *B-tree*, and if you wonder what the B stands for: they never said. Balanced? Bayer? Boeing? It is more than fifty years old, and most databases in the world are built on one, from the one in your phone to the one in the folder next to your program. Most trees grow upwards and get taller. This one gets *wider*, and stays flat. I think that is one of the most beautiful things people have ever built, and I'm not even sorry.

### What if there is no good name?

A product has a name. But an order? "The order of Asha, for two mugs" is not a name, because tomorrow she may order two mugs again. For `orders`, we said nothing in the setup file. So let's see what the database does. (And let's press the reset button.)

```python
from senorita import db
from fill import fill
fill()

order = db.orders.add(product="Mug", pieces=2, customer="Asha")
order.id
```

```text
'Cotg2fXQiv4biNUQ'
```

It made up a name by itself: the *id*. Yours is a different one, because no two are the same. And `get()` takes it like any other key:

```python
db.orders.get(order.id).customer
```

```text
'Asha'
```

It looks like a cat walked over the keyboard, but there's a plan in it:

```
C o t d 2 Q B    E F H 7 3 T q 8 s
\___________/    \_______________/
  the time         pure chance
```

- **The first 7 characters are the time** at which the record was made. So the ids are sorted by time by themselves, and new orders always go to the right end of the tree. It never has to squeeze one in somewhere in the middle, and that keeps it fast.
- **The other 9 are pure chance.** There are more than a million times a billion possibilities.

Why not just count: 1, 2, 3? Because numbers talk too much. Imagine that a customer sees the address `shop.example/orders/17` in the browser. Now they know that you have sold 17 things in your whole life. And they'll wonder what's at `/orders/16`. With an id like ours, there is nothing to guess.

Here is a detail that I love: `0`, `O`, `I` and `l` never appear in an id, because people mix them up. So you can read one out on the phone.

### Two more mistakes

The key is the record's place in the tree. So what happens if we change it?

```python
db.products.where(name="Mug").update(name="Cup")
```

```text
senorita.errors.ValidationError: 'name' is the key of a record and cannot change: add a new record and delete the old one
```

You can't move into another house by painting a new number on your door. (In [chapter 7](#7-your-own-logic-three-magic-lines) we'll write a small function that does the moving.)

And what if we mistype the name of a whole collection?

```python
db.prodcuts.count()
```

```text
senorita.errors.CollectionNotFound: there is no collection 'prodcuts'. Did you mean 'products'? (If it is a new one, name it in the setup file: [collections.prodcuts])
```

This is what you get for naming your collections in the setup file: it knows what should be there, and notices what should not. In chapter 2 there was nothing in the file, so there a new box would have appeared, with the wrong label on it.

### Homework

No typing this time. For each of these, which field would you take as the key?

1. The countries of the world
2. The books in a library that has only one copy of each
3. The customers of our shop
4. The games of a chess club

<details>
<summary>Solutions</summary>

A good key has three properties: every record *has* it, no two records *share* it, and it never *changes*.

1. The country code, such as `IN` or `BR`. The name would work until a country renames itself, and that happens more often than you would think.
2. The ISBN, the number near the barcode. The title is no good: there are many books called *Poems*.
3. This one is a trap. The name? Two people can be called the same. The e-mail address? People get new ones. Let the database make an `id`, and keep the address in a normal field. (In [chapter 10](#10-the-race-or-what-an-index-does), you'll see how to make sure that no two customers have the same one.)
4. Nothing about a game is a name for it, so again: an `id`. And as ids are sorted by time, the games are in the right order for free.

When in doubt, take the `id`.

</details>

## 5. Conditions, and the little t

I promised you a chapter about one letter. Here it is. Press the reset button first:

```python
fill()
```

You may know f-strings: `f"price < {limit}"` puts the value into the text, and what comes out is one plain text, `price < 20`. Python has a younger sibling of it, with a `t` for *template*. Let's take one apart:

```python
limit = 20
question = t"price < {limit}"
question.strings
question.values
```

```text
('price < ', '')
(20,)
```

See the difference? Here is the text, with a hole in it. And there is the value that belongs into the hole. They were never mixed. An f-string is a smoothie. A t-string is a fruit salad, and you can still tell what is what.

So the rule for conditions is short: **a name in the text is a field, and a value from your program goes into braces.**

Fine, you say, but why such a fuss about it? Good question. Follow me to crime scene number two.

### The oldest trick in the book

Our shop has a website now, with a search box. A visitor types the name of a product, and we look for it. This visitor is not a nice one:

```python
typed = "x' or name != '"
```

Suppose that we had built the question the old way, as one plain text:

```python
f"name == '{typed}'"
```

```text
"name == 'x' or name != ''"
```

Read it aloud: "the name is x, *or the name is not empty*". Every product has a name that isn't empty. So this asks for everything we have. With mugs, who cares? But now imagine the same trick in a login form. The visitor types a few quotes in the right places, and is let in, as anybody they like.

This is called *injection*. It has been one of the most common ways to break into websites for decades, and it has worked on companies with thousands of programmers. And the reason is always the same: somebody made a smoothie.

Now with our little `t`:

```python
db.products.where(t"name == {typed}").count()
```

```text
0
```

None. The database looked for a product that is really *called* `x' or name != '`, and we don't sell one. What a visitor types stays a value. It can't become a part of the question, because it never gets into the text.

And if you forget the `t`?

```python
db.products.where(f"price < {limit}")
```

```text
senorita.errors.ValidationError: a condition is a t-string: put a t before the quotes, and values in braces, as in t"price < {limit}"
```

So the `t` is not decoration. It's the shield.

### What you can ask

We make a small helper, which gives us the names of all products that match:

```python
def names(question):
    return [product.name for product in db.products.where(question)]
```

And now a few questions, with the answers in the same order below:

```python
names(t"10 <= price < 40")
names(t"price < 10 or price > 100")
names(t"'kitchen' in tags and stock > 0")
names(t"'lamp' in name")
names(t"name.startswith('P')")
names(t"name in ['Mug', 'Teapot', 'Spaceship']")
names(t"len(tags) == 2")
```

```text
['Desk lamp', 'Poster', 'Teapot']
['Mug', 'Office chair']
['Mug']
['Desk lamp']
['Poster']
['Mug', 'Teapot']
['Desk lamp']
```

You didn't have to learn anything for that. It's Python. `10 <= price < 40` is even nicer than in most other languages. All that can be asked is listed in the [guide to queries](queries.md#a-filter-as-python).

### What about the poster?

The poster has no tags. In Python, asking for something that isn't there ends in an error. Here, it just doesn't match:

```python
names(t"'art' in tags")
names(t"tags is None")
```

```text
[]
['Poster']
```

That is practical, but there is another side to it. A typing mistake in the name of a field is also a field that isn't there:

```python
names(t"prise < 10")
```

```text
[]
```

No error, only an empty answer, because it *could* be that no product has a `prise` yet. So if an answer is emptier than you expected, look at the spelling first.

### Mistakes on purpose, three in a row

You forget the braces:

```python
names(t"price < limit")
```

```text
senorita.errors.ValidationError: in t"price < limit": limit is a field here, too. For the value of a variable write braces: {limit}. For a text write quotes: 'limit'. (Two fields cannot be compared.)
```

You write one `=` in place of two:

```python
names(t"name = 'Mug'")
```

```text
senorita.errors.ValidationError: in t"name = 'Mug'": to compare, write == (one = changes a field, in an update)
```

These two are easy, because you are told. The third one is nasty, because nobody can tell you. We want what costs more than 100 and is in stock:

```python
names(t"price > 100" and t"stock > 0")
```

```text
['Desk lamp', 'Mug', 'Office chair', 'Poster']
```

A mug for more than 100? No. The `and` stands *between* the two texts, so it isn't ours. It's Python's own `and`, which looks at the two, finds nothing wrong with the first, and hands over only the second. The database never hears of the 100. So **the `and` goes inside the quotes**, or you give `where()` both conditions, with a comma:

```python
db.products.where(t"price > 100", t"stock > 0").count()
```

```text
1
```

You can also begin with one question, and make it narrower later. Handy if a visitor clicks one filter after another:

```python
kitchen = db.products.where(t"'kitchen' in tags")
kitchen.count()
kitchen.where(t"stock > 0").count()
```

```text
2
1
```

### Homework

1. Which products cost between 10 and 50, and are sold out?
2. Write a function `search(typed)` for our search box. It gives back the names of all products that have in their name what the visitor typed, no matter if in small or in capital letters. (Text in Python has a method `lower()`. It also works in a condition.)
3. What does your `search()` say to our visitor from the crime scene?

<details>
<summary>Solutions</summary>

```python
names(t"10 <= price <= 50 and stock == 0")
```

```text
['Teapot']
```

```python
def search(typed):
    return names(t"{typed.lower()} in name.lower()")


search("LAMP")
search("er")
search(typed)
```

```text
['Desk lamp']
['Poster']
[]
```

The visitor gets an empty list, and goes home.

</details>

## 6. Asking questions

A shop without orders is a museum. So here are some:

```python
orders = db.orders.add([
    {"product": "Mug", "pieces": 6, "customer": "Asha"},
    {"product": "Desk lamp", "pieces": 1, "customer": "Ben"},
    {"product": "Mug", "pieces": 2, "customer": "Chloe"},
    {"product": "Poster", "pieces": 4, "customer": "Asha"},
    {"product": "Desk lamp", "pieces": 2, "customer": "Asha"},
    {"product": "Mug", "pieces": 1, "customer": "Ben"},
])
```

### One number

How many orders, how many pieces, how many in an average order, and what does our dearest product cost?

```python
db.orders.count()
db.orders.sum("pieces")
db.orders.average("pieces")
db.products.max("price")
```

```text
6
16
2.6666666666666665
120
```

They all work after a `where`, too. How many pieces did Asha take?

```python
db.orders.where(customer="Asha").sum("pieces")
```

```text
12
```

You could also load all orders into a list, and add them up in Python. With six orders, that's just as good. With a million, you'd fill the memory with a million records to get *one* number. The database walks along the shelf and keeps only the sum in its head.

### One number for each

"How many pieces of *each* product?" Watch for the word *each* in a question. It always means `group`:

```python
db.orders.group("product").sum("pieces")
db.orders.group("customer").count()
```

```text
{'Desk lamp': 3, 'Mug': 9, 'Poster': 4}
{'Asha': 3, 'Ben': 2, 'Chloe': 1}
```

What comes back is a normal dict, so you can go on with everything you know from Python. Who is our best customer?

```python
pieces = db.orders.group("customer").sum("pieces")
max(pieces, key=pieces.get)
```

```text
'Asha'
```

### The top three

`sort` puts them in order, and a minus in front of the field means: the highest first. `limit` says how many you want, and `only` which fields:

```python
db.products.sort("-price").limit(3).only("name", "price").show()
```

```text
name          price
------------  -----
Office chair    120
Desk lamp        35
Teapot           22

3 records
```

If you want just one, there is `first()`. And `skip` leaves some out, which is how a website turns pages:

```python
db.products.sort("price").first().name
[product.name for product in db.products.sort("name").limit(2)]
[product.name for product in db.products.sort("name").skip(2).limit(2)]
```

```text
'Mug'
['Desk lamp', 'Mug']
['Office chair', 'Poster']
```

### Is there any?

Often you don't want to know how many, but only *whether*. A question is also an answer to that:

```python
if db.orders.where(customer="Dev"):
    print("Welcome back!")
else:
    print("Nice to meet you!")
```

```text
Nice to meet you!
```

This is quicker than counting, because the database stops at the first one it finds. If somebody asks you whether there is milk in the fridge, you don't count the bottles.

### Homework

1. Who are our customers? Each name once. (Look for a word that means "different" in the [list of words](api.md#collection).)
2. Which product was ordered the most *times*, no matter how many pieces?
3. Which products has nobody ordered yet? (A hint: `name not in {...}` works in a condition.)
4. What is everything on our shelves worth together? (A hint: you know Python.)

<details>
<summary>Solutions</summary>

```python
db.orders.distinct("customer")
```

```text
['Asha', 'Ben', 'Chloe']
```

```python
times = db.orders.group("product").count()
max(times, key=times.get)
```

```text
'Mug'
```

```python
ordered = db.orders.distinct("product")
names(t"name not in {ordered}")
```

```text
['Office chair', 'Teapot']
```

```python
sum(product.price * product.stock for product in db.products)
```

```text
1520.0
```

The last one is there to remind you that not everything has to be a word of the database. You ask it for what it knows best, and then you're back in Python.

</details>

## 7. Your own logic: three magic lines

So far, we asked and changed. Now our shop is going to *sell*, and to sell something, three things have to happen:

1. Look whether there is enough on the shelf.
2. Take the pieces off the shelf.
3. Write an order.

This is your logic, not the database's. So you write a function, just as you would in Python. And then you put one line above it:

```python
@db.products.update
def sell(product, pieces, customer):
    if product.stock < pieces:
        raise ValueError(f"only {product.stock} left of {product.name}")
    product.stock -= pieces
    db.orders.add(product=product.name, pieces=pieces, customer=customer)
    return product.stock
```

Before we talk about it, let's sell two lamps:

```python
sell("Desk lamp", 2, "Dev")
```

```text
10
```

```python
db.products.get("Desk lamp").stock
db.orders.where(customer="Dev").count()
```

```text
10
1
```

Ten left, and one order. And now the detective's question: we *called* it with a text, `"Desk lamp"`. But inside, `product` is a whole product, with a `stock` and a `name`. Who did that?

The line with the `@` did. It's called a *decorator*, and it wraps your function like a present. When you call `sell()`, you really call the wrapping paper. It does this:

1. It fetches the record with this key.
2. It calls your function, with the record in place of the key. And this time it is **not a photo**. It is the real thing, and you can change it.
3. When your function ends, it stores everything you did: the lamp *and* the order, in one piece.

Have you noticed what is missing? There is no `save()`. You can't forget it, because there is none. The end of the function is the save.

### When something goes wrong

Somebody wants 50 office chairs. We have 3:

```python
sell("Office chair", 50, "Dev")
```

```text
ValueError: only 3 left of Office chair
```

An error in your function means: don't. Nothing is stored. "Well," you say, "of course not. The error came before anything had happened." Sharp eyes! So let's be mean, and fail at the very last moment:

```python
@db.products.update
def clumsy(product):
    product.stock = 0
    db.orders.add(product=product.name, pieces=99, customer="Nobody")
    raise RuntimeError("tripped over the cable")


clumsy("Mug")
```

```text
RuntimeError: tripped over the cable
```

The shelf was empty, and the order was written. And then, the cable. What's left of all that?

```python
db.products.get("Mug").stock
db.orders.where(customer="Nobody").count()
```

```text
30
0
```

Thirty mugs, no order. As if it had never happened. **All of it, or nothing of it.** This is called a *transaction*. If you take one single thing home from this class, take this one.

### One function, many records

You can also give the function a condition in place of a key. Then it runs for each record that matches:

```python
@db.products.update
def discount(product, percent):
    product.price = round(product.price * (100 - percent) / 100, 2)


discount(t"'kitchen' in tags", 10)
```

```text
2
```

Two products are cheaper now. When do you take a function, and when a plain `update()`? If the change fits in one line, like `t"stock += 5"`, take `update()`: it's shorter, and faster too. If you have to *think* about it, with an `if`, or with a second collection, write a function.

### The second line: a rule

What would you say to somebody who puts a product with a price of 0 on the shelf?

```python
@db.products.rule
def price_must_be_positive(product):
    return product.price > 0


db.products.add(name="Gift", price=0, stock=5)
```

```text
senorita.errors.ValidationError: products: price must be positive
```

Look at the message. Then look at the name of the function. *That's* where it comes from, so give your rules names that are sentences.

A rule is a guard at the only door. It doesn't matter how a record comes in, with `add`, with `update`, or from a function like `discount()`: the guard has a look at it. You write it once, and you can't forget it anywhere. (The guard works for your program, not for the database. So keep your rules in the file where your functions are, and they're there whenever the program runs.)

### The third line: a transaction

`sell()` is about one product. But customers have shopping carts. If the third thing in the cart is sold out, they may not want the other two either. So the whole cart should be one piece:

```python
@db.transaction
def checkout(cart, customer):
    for name, pieces in cart.items():
        sell(name, pieces, customer)


checkout({"Mug": 2, "Poster": 1, "Office chair": 50}, "Eve")
```

```text
ValueError: only 3 left of Office chair
```

The chairs failed. But the mugs and the poster had been sold already, hadn't they?

```python
db.products.get("Mug").stock
db.orders.where(customer="Eve").count()
```

```text
30
0
```

They are back on the shelf. When a decorated function calls another one, they become one single piece of work. You can put small functions together into bigger ones, and "all or nothing" still holds.

### Which one, when?

| You want to | Write above your function |
|---|---|
| change records of one collection, with some thinking | `@db.products.update` |
| make sure that something is always true | `@db.products.rule` |
| do several things that belong together | `@db.transaction` |

### Homework

1. Write `restock(product, pieces)`, which puts more on the shelf.
2. Add a rule that the stock is never less than 0. Which lines of `sell()` could now go, and what do you lose if you delete them?
3. In chapter 4, the mug could not become a cup, because the key can't change. Write `rename(old, new)`. (A hint: `dict(product)` makes a dict that you may draw on.)

<details>
<summary>Solutions</summary>

```python
@db.products.update
def restock(product, pieces):
    product.stock += pieces


restock("Teapot", 6)
db.products.get("Teapot").stock
```

```text
6
```

```python
@db.products.rule
def stock_must_not_be_negative(product):
    return product.stock >= 0
```

The `if` and the `raise` could go now: the rule would refuse the sale. But it would only say that the stock must not be negative. With the `if`, you can tell the customer how many are left. Many programs have both, a friendly message and a guard behind it.

```python
@db.transaction
def rename(old, new):
    product = dict(db.products.get(old))
    product["name"] = new
    db.products.add(product)
    db.products.where(name=old).delete()


rename("Mug", "Cup")
print(db.products.get("Cup").stock, db.products.get("Mug"))
```

```text
30 None
```

Add the new one, delete the old one, both or none. If there were a cup already, `add()` would refuse it, and the mug would stay a mug.

</details>

## 8. Two customers, one last lamp

This is issue 37.

Remember the villain's second trick, the lost sale? Now we'll catch the villain in the act. We need a crowd for this, so we write a program in which ten customers buy a lamp at the same moment. Python can do that with *threads*, which let several functions run side by side. Leave the prompt, and make a file `rush.py`:

```python
# rush.py
from concurrent.futures import ThreadPoolExecutor
from time import sleep

from fill import fill
from senorita import db

runs = []


def careless(customer):
    lamp = db.products.get("Desk lamp")  # how many are there?
    sleep(0.1)  # the customer thinks about it
    db.products.where(name="Desk lamp").update(stock=lamp.stock - 1)


@db.products.update
def careful(lamp, customer):
    runs.append(customer)
    sleep(0.1)
    lamp.stock -= 1


with ThreadPoolExecutor(10) as crowd:
    fill()
    list(crowd.map(careless, range(10)))
    print("Careless: 10 of 12 lamps sold, left:", db.products.get("Desk lamp").stock)

    fill()
    list(crowd.map(careful, ["Desk lamp"] * 10, range(10)))
    print("Careful:  10 of 12 lamps sold, left:", db.products.get("Desk lamp").stock)
    print("The careful function ran", len(runs), "times")
```

```text
Careless: 10 of 12 lamps sold, left: 11
Careful:  10 of 12 lamps sold, left: 2
The careful function ran 40 times
```

Eleven left! Ten customers went home with a lamp, and the shop thinks that it has sold *one*. And here is the scary part: there was no error. Everything looks fine. You find out at the end of the year, when you count what is on the shelf.

What happened? All ten looked at the shelf at the same moment, and saw 12. All ten calculated 12 − 1. And all ten wrote 11.

And then the careful function, with the same crowd, the same nap in the middle, and one line more above it: 2 left. Correct.

### How does it do that?

You might think: it lets them in one after the other, like a shop with a turnstile. That would work, but it would be slow, and everybody would stand in line even if they want different things. What really happens is much more elegant. The last line of the output gives it away. Ten customers, but the function ran more often than ten times! (It's a different number each time.)

1. When `careful()` begins, it gets a **photo of the whole database**, of exactly this moment. In there it can work in peace. Whatever the others do, its photo doesn't change.
2. It makes its changes, but nobody else sees them yet.
3. At the end, the database asks: *has somebody else changed this lamp since your photo was taken?*
4. **No?** Then everything is stored, in one stroke.
5. **Yes?** Then the photo is old, and so is everything that was calculated from it. All of it is thrown away, and your function **runs again**, with a new photo.

So nobody ever calculates with an old number. And as long as people want different things, nobody waits for anybody. Not even those who only want to look: they get their photo at once, even while ten others are writing.

If you ever want to impress somebody at a party, the name for this is *multi-version concurrency control*. It has to be a rather special party.

### What this means for you

Your function may run more than once. In the database, you don't notice, because the failed attempts leave nothing behind. But outside of it, you would. An e-mail that has been sent can't be sent back. So the rule is:

> **Nothing leaves the building from inside a decorated function.** No e-mail, no payment, no printer. Sell first. When `sell()` has returned, the sale is certain, and *then* you send the e-mail. Once.

(Our `careful()` broke this rule: it wrote into the list `runs`, which isn't in the database. That was on purpose. It's how we could catch it running again.)

### The very last lamp

Now the duel. One lamp is left, and ten customers want it:

```python
# duel.py
from concurrent.futures import ThreadPoolExecutor

from fill import fill
from senorita import db


@db.products.update
def sell(product, pieces, customer):
    if product.stock < pieces:
        raise ValueError(f"only {product.stock} left of {product.name}")
    product.stock -= pieces
    db.orders.add(product=product.name, pieces=pieces, customer=customer)


def buys(customer):
    try:
        sell("Desk lamp", 1, customer)
        return "got it"
    except ValueError:
        return "too late"


fill()
db.products.where(name="Desk lamp").update(stock=1)

with ThreadPoolExecutor(10) as crowd:
    answers = list(crowd.map(buys, range(10)))

print("Got it:  ", answers.count("got it"))
print("Too late:", answers.count("too late"))
print("Orders:  ", db.orders.count())
print("Left:    ", db.products.get("Desk lamp").stock)
```

```text
Got it:   1
Too late: 9
Orders:   1
Left:     0
```

One lamp, one buyer, one order. Run it again. Run it a hundred times. You will never see a two.

### Homework

Our `careless()` was wrong. But what about this one? It has no decorated function, and no photo that we could see:

```
def quick(customer):
    db.products.where(name="Desk lamp").update(t"stock -= 1")
```

Think first: does it lose a sale, or not? Then try it with the crowd.

<details>
<summary>Solution</summary>

```python
# quick.py
from concurrent.futures import ThreadPoolExecutor

from fill import fill
from senorita import db


def quick(customer):
    db.products.where(name="Desk lamp").update(t"stock -= 1")


fill()
with ThreadPoolExecutor(10) as crowd:
    list(crowd.map(quick, range(10)))
print("Left:", db.products.get("Desk lamp").stock)
```

```text
Left: 2
```

It is correct. `careless()` took a number *out* of the database, calculated outside, and brought it back when it was old. `quick()` doesn't bring a number. It brings an instruction, "one less than there is", and the calculation happens inside, where nobody can get in between.

So the real lesson is: **don't carry numbers out, change them, and carry them back in.** Either say what should happen, with `update()`, or do your thinking in a decorated function.

</details>

## 9. When the power goes out

Every superhero has one scene that everybody knows by heart. This is ours.

We are going to pull the plug in the middle of a sale. Not the real one, please. Python has a function that comes close to it: `os._exit()` ends the program on the spot. No goodbye, no tidying up, no closing of the database. One moment it's there, and the next moment it isn't. Leave the prompt, and make a file `crash.py`:

```python
# crash.py
import os

from fill import fill
from senorita import db


@db.products.update
def sell(product, pieces, customer):
    product.stock -= pieces
    db.orders.add(product=product.name, pieces=pieces, customer=customer)
    if customer == "Unlucky":
        os._exit(1)  # pull the plug, right here


fill()
sell("Desk lamp", 2, "Lucky")
print("One sale is done. Now the next one ...", flush=True)

sell("Desk lamp", 5, "Unlucky")
print("Nobody will ever see this line.")
```

```text
One sale is done. Now the next one ...
```

The program died in the middle of `sell()`. Five more lamps were off the shelf already, and the order was written. Now we go back to the prompt, with our heart beating a little faster:

```python
from senorita import db

db.products.get("Desk lamp").stock
[order.customer for order in db.orders]
```

```text
10
['Lucky']
```

Twelve lamps, minus the two for Lucky. Of the other sale, there is no trace. And notice what you *didn't* do. You didn't repair anything. You didn't even type a command. You opened the shop, and everything was in order.

### The diary

Do you remember the folder `wal`, which looked like nothing? The letters stand for *write-ahead log*. That's a diary, and there's one strict rule for it: **first the diary, then the data.** Before anything changes in the big data file, a line goes into the diary:

> *Desk lamp: 10 left. New order: 2 desk lamps for Lucky. End of entry.*

And `sell()` doesn't return before this entry is on the disk. Really on it: the database asks Windows, "is it written?", and does not accept "I've put it on my list". The big data file is changed later, whenever there's time.

So let's pull the plug at every possible moment, and see what the diary makes of it:

| The plug is pulled | At the next start |
|---|---|
| **while your function is still working** | The diary knows nothing about it, so nothing has happened |
| **in the middle of writing the entry** | The entry is torn. Every entry has a *checksum*, a number that is calculated from its content. It doesn't fit, so the entry is thrown away. `sell()` had not returned yet, so nobody was told that the sale is certain |
| **after the entry, before the data file is changed** | The diary says "10 left", the data file still says 12. The database believes the diary, and does the work again |
| **in the middle of changing the data file** | The same. The diary has it all, so it is done again, properly |

Look at the table for as long as you like. There is no bad moment. That is the trick: you can't make writing safe, so you make sure that at each moment *one* of the two, the diary or the data, is whole.

In our villain's file, there was one copy of the truth, and it was erased before it was rewritten. All the difference is in that one idea. (Senorita's own tests do this all the time: they pull the plug of a simulated computer, at random moments, again and again, and then look whether something is missing.)

### What it costs

Waiting for the disk takes time, even if it's only a fraction of a millisecond. You can see it if you add a thousand records one by one, and then a thousand in one list:

```python
# letters.py
from time import perf_counter

from senorita import db


def stopwatch(what, work):
    start = perf_counter()
    work()
    print(f"{what} {(perf_counter() - start) * 1000:.0f} ms")


def one_by_one():
    for letter in letters:
        db.letters.add(letter)


letters = [{"number": number} for number in range(1000)]
stopwatch("One by one: ", one_by_one)
stopwatch("In one list:", lambda: db.letters.add(letters))
```

```text
One by one:  343 ms
In one list: 13 ms
```

They are the same records, and just as safe. But the first way waits for the disk a thousand times, and the second way waits once. If you have a thousand letters, you don't walk to the post office a thousand times. You take a bag. So **if you have many, give them to `add()` as a list.**

### Homework

In `crash.py`, take the `if` and the `os._exit(1)` out of `sell()`, and put `os._exit(1)` *after* the last `sell()`, before the last `print()`. How many lamps will be left? Decide before you run it.

<details>
<summary>Solution</summary>

```python
# crash2.py
import os

from fill import fill
from senorita import db


@db.products.update
def sell(product, pieces, customer):
    product.stock -= pieces
    db.orders.add(product=product.name, pieces=pieces, customer=customer)


fill()
sell("Desk lamp", 2, "Lucky")
sell("Desk lamp", 5, "Not so unlucky")
os._exit(1)
```

```python
from senorita import db

db.products.get("Desk lamp").stock
[order.customer for order in db.orders]
```

```text
5
['Lucky', 'Not so unlucky']
```

Five left, and both orders are there, although the program died one line later. That is the promise, and it goes both ways. Before `sell()` returns: nothing. After it has returned: everything, for ever.

</details>

## 10. The race, or: what an index does

In chapter 4, we found one record among a million in three looks. But that only works with the key, because the records are sorted by it. What if you look for something else?

Here is a warehouse with 100,000 parts. We look for the ones that weigh 4,321 grams, and stop the time. Leave the prompt, and make a file `race.py`:

```python
# race.py
from time import perf_counter

from senorita import db

if not db.parts:
    colors = ["red", "green", "blue", "white", "black"]
    db.parts.add([
        {"name": f"part {n}", "color": colors[n % 5], "weight": n * 7 % 10_007}
        for n in range(100_000)
    ])

heavy = db.parts.where(weight=4321)
for _ in range(10):
    start = perf_counter()
    found = heavy.count()
    print(f"{found} found in {(perf_counter() - start) * 1000:.2f} ms")
```

```text
10 found in 42.65 ms
10 found in 43.89 ms
10 found in 43.12 ms
10 found in 43.63 ms
10 found in 43.31 ms
10 found in 42.96 ms
10 found in 44.22 ms
10 found in 46.52 ms
10 found in 43.43 ms
10 found in 54.63 ms
```

Not bad, for 100,000 records. But it is *work*: to find ten parts, the database had to look at every single one. With a million, it would take ten times as long, and with a hundred customers at the same time, you would hear the fan of your computer. (If one search takes longer than a tenth of a second on yours, you also see lines like `slow count on main.parts`. The database notices such things by itself.)

### Ask the doctor

Now comes something that I'm really fond of. Senorita has a doctor, who keeps an eye on how the database is doing. The doctor only knows what has happened since the program was started. So at the prompt, we ask our question ten times, and then we go and see the doctor:

```python
from senorita import db

for _ in range(10):
    found = db.parts.where(weight=4321).count()

for finding in db.cluster.doctor():
    if finding.topic == "indexes":
        print(finding.message)
```

```text
10 queries of parts by 'weight' read 100,000 records each to find 10. To make them fast, write index = ["weight"] under [collections.parts] in C:\Users\you\shop\senorita.toml
```

And there is our prescription. The doctor has noticed that we read a lot and find little. So let's take the medicine. This is our whole `senorita.toml` now:

```toml
[database]
folder = "data"

[collections.products]
key = "name"

[collections.orders]

[collections.parts]
index = ["weight"]

[security]
encryption = "none"
```

Leave the prompt, and run `race.py` again. (The first start takes a moment longer. You'll see why in a minute.)

```text
10 found in 0.28 ms
10 found in 0.11 ms
10 found in 0.08 ms
10 found in 0.08 ms
10 found in 0.07 ms
10 found in 0.07 ms
10 found in 0.07 ms
10 found in 0.07 ms
10 found in 0.07 ms
10 found in 0.07 ms
```

I'll wait until you have picked up your jaw. We changed *one line*, and not even in the program.

### How does it do that?

Take a cookbook. You have carrots, and want to know what to do with them. You could leaf through the whole book, page by page. Or you turn to the last pages, where it says: *carrots: 12, 57, 90*. That's an **index**, and a database can have one, too.

Do you remember the tree from chapter 4, in which the records are sorted by their key? The line `index = ["weight"]` makes a second, smaller tree next to it. It is sorted by weight, and beside each weight, it says which record that is. So the search is again two or three looks, and then one trip to each of the ten parts. At the first start after you've written the line, the tree has to be built once. After that, the database keeps it up to date by itself, with every change.

And because this tree is sorted, it also helps with everything that has to do with *order*: `t"weight < 100"`, `t"50 <= weight < 60"`, or `sort("weight").limit(10)`.

### Then why not an index on everything?

Because nothing is free, not even here. Each index is one more tree to look after. If a collection has five indexes, every new record goes into six trees, and that makes writing slower. So give an index to the fields by which you search or sort *often*, and leave the others alone. If you forget one, the doctor will tell you.

It also has to be worth it. An index on `color` would not help much: with five colors, each search still finds a fifth of all parts. In a cookbook, nobody looks up *salt* in the index.

### Two fields in one index

`index = [["color", "weight"]]`, with a list in the list, is one index over two fields. It works like a phone book, which is sorted by last name, and then by first name. It's perfect for "all blue parts, by weight". And for "all blue parts", too. But looking up only a weight in it is like looking up everybody whose first name is Maria: the phone book is no help.

### No two the same

In the homework of chapter 4, we let the database make an id for each customer. But we also want to be sure that no e-mail address is there twice. For that, there is a stricter kind of index. Add this to your `senorita.toml`:

```toml
[database]
folder = "data"

[collections.products]
key = "name"

[collections.orders]

[collections.customers]
unique = ["email"]

[collections.parts]
index = ["weight"]

[security]
encryption = "none"
```

```python
from senorita import db

asha = db.customers.add(name="Asha", email="asha@example.com")
db.customers.add(name="Somebody else", email="asha@example.com")
```

```text
senorita.errors.DuplicateKeyError: duplicate 'email' in main.customers: there is a record with this one already, and the index 'email_1' is unique (the attribute 'key' of this error says which)
```

You could check this yourself: first look whether the address is there, then add the customer. But think of chapter 8. What if two people do that at the same moment? The index can't be fooled.

And what about customers who don't have an address? Are they not all "the same", too?

```python
ravi, meera = db.customers.add([{"name": "Ravi"}, {"name": "Meera"}])
db.customers.where(email=None).count()
```

```text
2
```

No problem at all. An address that isn't there can't be there twice! `unique` compares only what there is. (This is a famous trap in other databases. In MongoDB, a missing address counts as a value called "nothing", and only *one* customer can have it. Imagine finding that out on the day on which your second customer without an address wants to buy a lamp.)

If you want that *everybody* has an address, that's another wish. You know from chapter 7 how to make sure of something: with a rule.

### Homework

Which of these questions does `index = ["weight"]` make fast? Decide first, and then time them with a stopwatch like the one in `race.py`.

1. `db.parts.where(t"weight < 10")`
2. `db.parts.where(t"weight == 4321 and color == 'red'")`
3. `db.parts.where(color="red")`
4. `db.parts.sort("-weight").limit(3)`

<details>
<summary>Solutions</summary>

1. Yes. The small weights are all next to each other, at the left end of the tree.
2. Yes. The index finds the ten parts with this weight, and then the database looks at the color of those ten.
3. No. For this index, red parts are anywhere.
4. Yes. The heaviest are at the right end. It takes the last three and is done, without sorting anything.

</details>

## 11. The setup file, backups, and a lock on the door

The diary protects us from crashes and power cuts. But there is something that it can't do. If the disk itself breaks, the diary breaks with it. And if somebody deletes the folder, it's gone. Against that, there's only one cure in the whole world: **a copy, somewhere else.**

You know what happens with copies. You make one, and then another one a week later, and then you forget about it, until the day on which you need it. So let the database do it. Our `senorita.toml` gets three more lines:

```toml
[database]
folder = "data"

[backup]
folder = "backups"
every = "1d"
keep = "30d"

[collections.products]
key = "name"

[collections.orders]

[collections.customers]
unique = ["email"]

[collections.parts]
index = ["weight"]

[security]
encryption = "none"
```

That's all. While your program is running, it makes a backup every day, and deletes those that are older than 30 days. You don't have to stop anything for it. Customers can buy lamps while it is being made. And if your program only runs for a second now and then, it still gets its backup, because the first look at the clock comes right at the start.

(For this class, the backups are next to the data. In real life, put them on *another disk*, such as `folder = "E:/backups"`. If they are on the same disk, they break together. The doctor will remind you.)

Open the shop once, so that the first backup is made:

```python
from senorita import db

db.products.count()
exit()
```

```text
5
```

### Now it's going to hurt

A backup that you have never tried is only a hope. So we'll have a little disaster now, on purpose. We are brave, but not stupid, so we don't delete the data. We only move it out of the way:

```python
# disaster.py
import os

os.rename("data", "stolen-by-a-dragon")
print("There is no shop any more.")
```

```text
There is no shop any more.
```

Take a deep breath. And now the rescue:

```python
# rescue.py
import senorita

newest = senorita.list_backups("backups")[-1]
print("There is a backup:", newest.path.name)

senorita.restore(newest.path, "data")
print("And there is the shop.")
```

```text
There is a backup: 2026-12-24-222928
And there is the shop.
```

Is it, though? Let's look:

```python
from senorita import db

db.products.sort("name").only("name", "price", "stock").show()
```

```text
name          price  stock
------------  -----  -----
Desk lamp        35      5
Mug               8     30
Office chair    120      3
Poster         12.5     40
Teapot           22      0

5 records
```

Every lamp in its place. What was written after the last backup would be missing, of course. If a day is too much for you, write `every = "1h"`. And if even an hour is too much, there is a way to copy the diary as well, all the time. The [guide for operating](operations.md) has it.

Do this once for each program that matters to you. Then you *know* that it works, and you'll sleep better than most people who have a database.

### A lock on the door

One more kind of villain is left: the one who takes the laptop. Let's see what a thief can read in our folder. (Leave the prompt first.)

```python
# thief.py
from pathlib import Path


def finds(text, folder):
    files = [file for file in Path(folder).rglob("*") if file.is_file()]
    return any(text.encode() in file.read_bytes() for file in files)


print("In the shop:   ", finds("asha@example.com", "data"))
print("In the backups:", finds("asha@example.com", "backups"))
```

```text
In the shop:    True
In the backups: True
```

Everything. And a thief doesn't even need Senorita for it. The records are in the file as they are, and we told the database that this is fine, with `encryption = "none"`.

So let's lock up. Two lines at the prompt are enough:

```python
import senorita
from senorita import db

db.cluster.encryption.enable(senorita.Encryption("keyring"))
key = db.cluster.encryption.create_recovery_key()
print(key)
exit()
```

```text
XXXX-XXXX-XXXX-XXXX-XXXX-XXXX-XXXX
```

The first line encrypts everything that is there. *Keyring* means that Windows keeps the key for you. The database opens for your Windows account on this computer, without a password, and for nobody else.

And what if the computer breaks? Then the keyring is gone, too. That's what the other line is for. It gives you a *recovery key*, one time and never again. (Yours has letters and digits in place of the X.) Write it on paper and put it into a drawer, not into a file next to the data. You wouldn't leave your house key under the doormat either. (You wouldn't, would you?)

From now on, the setup file has to say where the key is. The last line changes:

```toml
[database]
folder = "data"

[backup]
folder = "backups"
every = "1d"
keep = "30d"

[collections.products]
key = "name"

[collections.orders]

[collections.customers]
unique = ["email"]

[collections.parts]
index = ["weight"]

[security]
key_provider = "keyring"
```

And now our thief comes back. Run `thief.py` once more:

```text
In the shop:    False
In the backups: True
```

The shop is locked. But look at the second line! The backup from before is still readable, because nobody can lock a copy that has already been made. It's like changing the lock on the front door while the old spare key is still in the flower pot. So we throw the old backups away, and make a new one by hand:

```python
import shutil
from senorita import db

shutil.rmtree("backups")
made = db.cluster.backup("backups/after-the-lock")
made.encrypted
```

```text
True
```

Remember this one. It's a mistake that grown-up companies make.

If you begin a *new* database, you don't need any of this. You write `key_provider = "keyring"` into the setup file from the start, and never have an unlocked copy. There are more kinds of locks, for servers and for passwords, in the [security guide](security.md).

### Homework

None. You have just survived a dragon and a burglar. Go and have some tea.

## 12. Every hero has a weakness

True fans know them, and don't hide them. Here are the weaknesses of ours, so that you never find them out at the wrong moment.

**1. One program at a time.** Let's make this mistake on purpose. Leave the prompt open, with the shop in it:

```python
db.products.count()
```

```text
5
```

And now open a second terminal window, go into the folder `shop`, and run `first.py`:

```console second
> python first.py
senorita.errors.ClusterLockedError: another program has C:\Users\you\shop\data open (pid 15416 on MY-PC), and only one at a time can. (A server with several worker processes is several programs, and so is one that reloads itself.)
```

There can only be one program that has the folder open. In exchange, it never has to ask others what they are doing, and that's a part of why it is so quick. Inside of one program, many customers at the same time are no problem, as we saw in chapter 8. If several programs or computers need the data, one of them has it, and the others ask that one, for example through a website. The [guide to FastAPI](fastapi.md) shows how.

**2. No shared folders.** Keep the data away from OneDrive, Dropbox and network drives. They copy files behind your back, one after another, while the database is writing in them. It's as if somebody took photos of single pages of the diary while you're writing, and later put them back in the wrong order. For copies, there are backups.

**3. Not for everybody.** It needs Windows, and Python 3.15 or later.

**4. Not for giants.** It is made for many small questions and changes, thousands of them each second. If you want to calculate the average of a billion numbers all day long, there are other heroes for that.

**5. No films.** A record can hold up to 16 MiB. That's a very long text, but a short video. Keep big files in a folder, and write their path into the record.

**6. Prices with a point.** This one is a weakness of all computers. Ask Python for `0.1 + 0.2`, and be surprised:

```python
0.1 + 0.2
```

```text
0.30000000000000004
```

Numbers with a point are not exact. For a poster, that's fine. For a bank, it isn't. Python has `Decimal` for money, and the database keeps it exactly as it is:

```python
from decimal import Decimal

poster = db.products.where(name="Poster").update(price=Decimal("12.50"))
db.products.get("Poster").price * 3
```

```text
Decimal('37.50')
```

## 13. A small shop, from start to finish

The last lesson. We put it all together, into a real program that you can use from the terminal. First the setup, in `senorita.toml`. (A new folder, so that we start with empty shelves.)

```toml
[database]
folder = "my-shop"

[collections.products]
key = "name"

[collections.orders]
index = ["customer"]

[backup]
folder = "my-backups"       # better on another disk
every = "1d"
keep = "30d"

[security]
encryption = "none"         # you know now what to write here
```

And the program, `shop.py`. Read it slowly. There is nothing in it that you don't know, except for `match`, which looks at the words that come after `python shop.py`:

```python
# shop.py
import sys
from datetime import UTC, datetime

from senorita import SenoritaError, db

HELP = """What this shop can do:

  python shop.py list
  python shop.py new "Desk lamp" 35 12
  python shop.py find lamp
  python shop.py sell "Desk lamp" 2 Asha
  python shop.py restock "Desk lamp" 10
  python shop.py report"""


@db.products.rule
def price_must_be_positive(product):
    return product.price > 0


@db.products.update
def sell(product, pieces, customer):
    if pieces < 1:
        raise ValueError("at least one, please")
    if pieces > product.stock:
        raise ValueError(f"only {product.stock} left")
    product.stock -= pieces
    return db.orders.add(
        product=product.name,
        pieces=pieces,
        customer=customer,
        total=product.price * pieces,
        sold=datetime.now(UTC),
    )


@db.products.update
def restock(product, pieces):
    product.stock += pieces
    return product.stock


def report():
    print(db.orders.count(), "orders,", db.orders.sum("total"), "in the till")
    for name, pieces in db.orders.group("product").sum("pieces").items():
        print("  sold:", pieces, "x", name)
    for product in db.products.where(t"stock < 5").sort("stock"):
        print("  only", product.stock, "left:", product.name)


def main(words):
    match words:
        case ["list"]:
            db.products.sort("name").show()
        case ["new", name, price, stock]:
            db.products.add(name=name, price=float(price), stock=int(stock))
            print("New on the shelf:", name)
        case ["find", typed]:
            db.products.where(t"{typed.lower()} in name.lower()").show()
        case ["sell", name, pieces, customer]:
            order = sell(name, int(pieces), customer)
            print(f"Thank you, {customer}! That makes {order.total}. Your order: {order.id}")
        case ["restock", name, pieces]:
            print("Now there are", restock(name, int(pieces)))
        case ["report"]:
            report()
        case _:
            print(HELP)


try:
    main(sys.argv[1:])
except (SenoritaError, ValueError) as error:
    print("Sorry:", error)
```

```text
What this shop can do:

  python shop.py list
  python shop.py new "Desk lamp" 35 12
  python shop.py find lamp
  python shop.py sell "Desk lamp" 2 Asha
  python shop.py restock "Desk lamp" 10
  python shop.py report
```

Open the doors:

```console
> python shop.py new "Desk lamp" 35 12
New on the shelf: Desk lamp
> python shop.py new Mug 8 30
New on the shelf: Mug
> python shop.py new Teapot 22 1
New on the shelf: Teapot
> python shop.py new Gift 0 5
Sorry: products: price must be positive
> python shop.py list
name       price  stock
---------  -----  -----
Desk lamp   35.0     12
Mug          8.0     30
Teapot      22.0      1

3 records
> python shop.py find LAMP
name       price  stock
---------  -----  -----
Desk lamp   35.0     12

1 record
> python shop.py sell "Desk lamp" 2 Asha
Thank you, Asha! That makes 70.0. Your order: CotgftmE1VcBwavj
> python shop.py sell Teapot 3 Ben
Sorry: only 1 left
> python shop.py sell Teapot 1 Ben
Thank you, Ben! That makes 22.0. Your order: CotgfxdSvPH99tsi
> python shop.py sell Spaceship 1 Chloe
Sorry: products has no record with this key
> python shop.py report
2 orders, 92.0 in the till
  sold: 2 x Desk lamp
  sold: 1 x Teapot
  only 0 left: Teapot
```

Now look at the program once more, and look for what is *not* there. There is no line that opens a file, or closes it. Nothing about saving. Nothing about two customers at the same time, or half a sale, or the power cable, or a visitor who types quotes into the search box. You haven't forgotten any of it. It's all taken care of, and you know how, because you have looked inside.

### Homework, for the rest of your life

Build something of your own. The best first project is one that you would really use:

- **A list of your books or films,** with stars from 1 to 5, and "what haven't I seen yet?"
- **A trainer for words** of a language that you learn. A word that you got wrong comes back sooner. (A decorated function `answer(word, was_right)` can take care of that.)
- **A diary.** You know somebody who's very good at it.
- **A high-score list** for a game. `sort("-points").limit(10)`, and you're done.

## The page for your wall

| What you want | What you write |
|---|---|
| Begin | `from senorita import db` |
| Put something in | `db.products.add(name="Mug", price=8)`, or a list of dicts |
| Fetch one by its key | `db.products.get("Mug")`, or `None` if there is none |
| Find those that match | `db.products.where(t"price < {limit} and stock > 0")` |
| Go through them | `for product in db.products.where(...):` |
| In order, the first ten | `.sort("-price").limit(10)` |
| Count, add up | `.count()`, `.sum("price")`, `.average(...)`, `.min(...)`, `.max(...)` |
| For each kind | `.group("product").sum("pieces")` |
| Have a look | `.show()` |
| Change | `.where(name="Mug").update(price=9)`, `.update(t"stock -= 1")` |
| Delete | `.where(t"stock == 0").delete()` |
| Every single one | `.all().update(...)`, `.all().delete()` |
| Change with logic of your own | `@db.products.update` above a function |
| Make sure of something | `@db.products.rule` above a function |
| Several things as one | `@db.transaction` above a function |
| Set it up | `senorita.toml`: `key`, `index`, `unique`, `[backup]`, `[security]` |
| Ask what could be better | `db.cluster.doctor()` |

And four sentences to keep:

1. A name in a condition is a field. A value goes in braces.
2. What you get is a photo. To change something, use `update()`, or a decorated function.
3. All of it, or nothing of it.
4. Nothing leaves the building from inside a decorated function.

## Where to go from here

- [Queries](queries.md): everything that a condition and a change can say.
- [Senorita with FastAPI](fastapi.md): your shop, as a website.
- [The setup file](api.md#the-setup-file): every line that can be in it, such as records that delete themselves after half an hour.
- [Security](security.md) and [operation](operations.md): before other people rely on your program.
- [The reference](api.md): every method, every argument.

Class dismissed. Thank you for listening to me talk about my favourite superhero. I could go on for hours, and you've probably noticed.
