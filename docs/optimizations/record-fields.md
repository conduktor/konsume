# Fields of the record

**Programs:** `select(partition == 3 and offset > 1000)`, `.items[] | select(. > value.min)`,
`select(schema_id == 12) | .user`.

## What

Builtins without argument give the fields of the record (README, "Supported jq"): `value`,
`topic`, `partition`, `offset`, `timestamp`, `size`, `schema_id`. The interpreter gets them in a
`RecordEnv`, built by the pipeline from the record and its bytes.

## How, in the planned engine

Every fast path of `Program` starts from a path and its `PVal`. So each field gets a path of its
own: `partition` is the path `[Of(partition)]` (a `Step` outside the payload), `value` is the
root `[]`. Nothing changes in `Program`:

- `Demand.of` leaves these paths out (the readers never see them), `Demand.ofRecord` gives them;
- `RecordFields.plan` gives each field used a slot after the reader's: `partition`, `offset`,
  `timestamp`, `size` a `PLong`, `topic` a `PAny` (its `Json` built again only when the topic
  changes), `schema_id` a `PStatic` (an Avro program is built for one writer schema; `null` for
  JSON); below them (`partition.x`), `PField` on their JSON view, as the interpreter does;
- the runner fills these slots after the reader (which may reset the slots: JSON does).

`select(partition == 3)` is then a comparison of a long in a slot, as `select(.age == 3)`.

## The call that cost 10 to 50 %

A first version always called the fill, even with no field used (an empty array): `filter` JSON
went from 1 531 to 1 697 µs (± 89), beyond the noise, all else equal
(`20261201-1211-40dad61-dirty-undone`). A second one wrapped `read` and the fill in a closure
only when fields are used: the others were back, but `recordFields` Avro went from 148 to 220 µs
(`20261201-1220-40dad61-dirty-undone`). Two runners now, one without fill, one calling `read` then
the fill directly: both are back (`20261201-1229-40dad61-dirty`). A call or a closure more on the
path of every record changes what the JIT inlines.

## Tests

`RecordFieldsSuite`: 37 programs, the planned engine against the interpreter, on JSON and on Avro
(two writer schemas in a batch), records of two topics and three partitions. `ParserSuite`: the
builtins, paths below them. Checked to fail with `offset` filled with the partition, and with the
topic's `Json` wrong.

## Measured

`bench/compare.sh`, `20261201-1130-8145aaf-dirty` → `20261201-1229-40dad61-dirty`: every program
within -5 to +10 % (no regression). `recordFields`, `select(partition == 0 and offset >= 5000)`:
131 µs on Avro (nothing of the payload read), 795 µs on JSON (the payload is still looked through
for where it ends), 0 B per record.

## Headers

`Record` has headers (`Vector[(String, Array[Byte])]`, empty by default); `headers` is their JSON
view (`Headers.json`: an object, the last value of a name seen several times, UTF-8 values as
strings, others in base64, null values null). `headers.name` is looked up alone
(`Headers.get`, from the last header), the JSON view of all of them built only when the program
uses it whole (`headers`, `headers | length`, `headers[0]`).

- The value of a header was first decoded by a `CharsetDecoder` (to tell UTF-8 from not): 243 B
  per record for `select(headers.trace == "t-1")`. Checked with `Utf8.length` (the table of the
  regex on bytes), then `new String`: 67 B (the `String`, its array, the `JString`).
- The bench records got two headers each: allocated for each record, between them, they spread
  the records in memory, and the fastest Avro programs were 10 to 25 % slower, the code unchanged
  (`20261201-1250-94c9429-dirty-undone`; the same code without headers in the data:
  `20261201-1258-94c9429-dirty-undone`, no regression). The records now share 4 header vectors.
- Tests: headers with a name twice, a value not UTF-8, a null value, none; 16 programs. Checked to
  fail with the first header of a name winning.

Measured (`20261201-1308-94c9429-dirty`, against `20261201-1229-40dad61-dirty`: no regression):
`select(headers.trace == "t-1")` 346 µs on Avro, 970 µs on JSON, 67 B per record.

The fastest Avro programs (`filter`, `iterate`, `recordFields`) often have their two forks 25 to
40 % apart, and once 4 times (`filter`: 1 071 and 276 µs): the JIT compiles them differently from
one run to the next. Read their changes with their error.

## Key

`ConsumeConfig.keyFormat` (`Keys.decoder`): `String` (UTF-8, base64 otherwise, as header values;
a `String` key as it is), `Json`, `Avro` (Confluent-framed, the keys' own schema ids). `key_size`:
the bytes of the key, `null` for a null key (a `String` key: its UTF-8 length, counted without
encoding it).

- In the planned engine, `key` is a `PAny`, decoded by the fill; `key_size` a choice between
  `null` and a `PLong` (`PChoice` on a slot), nothing allocated.
- A key that cannot be decoded: the planned engine decodes the key before the program runs, so a
  record whose key does not decode is skipped. The interpreter must do the same, or
  `select(.min > 1 or key.n == 1)` would differ (it does not read the key when `.min > 1`): it
  decodes the key first too when `Demand.ofRecord` says the program reads it.
- Paths below the key (`key.tenant`) are taken on its JSON view: no reader runs on the key's bytes
  yet.
- Tests: JSON keys in bytes (a null one, one not JSON), Avro keys with their own schema id (a null
  one, one with an unknown id), string keys; 14 programs, among them a short-circuit before the
  key. Checked to fail with an undecodable key read as null, and with `key_size`'s choice swapped.

Measured (`bench/compare.sh`, `20261201-1308-94c9429-dirty` → `20261201-1320-053cd6d-dirty`: no
regression): `select(key | startswith("key-1"))`, a string key, 190 µs on Avro, 829 µs on JSON,
18 to 34 B per record (the `JString` of the key; `startswith` on its JSON view).

## Filters on every header

With `headers_all`, `[...]`, `keys`, `has`, `contains`, `any`, `all`, the filters of console-plus
on every header are jq programs: `select(headers | keys | any(startswith("x-")))`,
`select(headers_all | any(.key == "trace" and .value == "t-1"))`.

First measured (`20261201-1502-5ac146d-dirty`): `headersAny`, the second one, 1 923 µs on Avro,
2 740 µs on JSON, 987 B per record: the JSON view of every header was built for each record (an
object per header, with its hash map, its strings), then `any` ran on it.

`headers_all[]` (and `headers_all | any(...)`, whose generator is `.[]` on it) is now walked as an
array of the payload is: `RecordFields` gives the program a `Walk` over the record's headers, each
one's `.key` and `.value` in slots, filled only when used; the object `{"key", "value"}` is built
only when the element is used whole, the JSON view of all the headers only when `headers_all` is.
Header names, the same from record to record, are turned into JSON strings once, in a cache of
the frame (bounded to 1 024 names). `Syntax.iteratedOnce` lets `headers_all` be walked (the other
fields of the record stay iterated on their JSON view).

Tests: 10 programs more (the element whole, another field, a length, the array walked twice).
Checked to fail with the value's slot filled with the name.

Measured (`bench/compare.sh`, `20261201-1502-5ac146d-dirty` → `20261201-1517-f6b9bc9-dirty`: no
regression): `headersAny` 716 µs on Avro (-63 %), 1 456 µs on JSON (-47 %), 115 B per record
instead of 987. What is left is decoding each header's value (a `String`, its `JString`):
comparing it as bytes, as strings of the payload are, would remove it.

`key` (`select(key | startswith("key-1"))`) allocates 17.7 or 49.7 B per record depending on the
fork (183 or 326 µs on Avro): the JIT removes two small objects or not, from one run to the next
(4 forks run alone: two of each). Seen before on JSON (`20261201-1320-053cd6d-dirty`). Matching
the key's bytes in place, as for strings of the payload, would make it 0 every time.
