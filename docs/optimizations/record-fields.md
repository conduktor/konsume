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
