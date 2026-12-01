# Tried: other JSON parsers

**Question:** would a JSON library read payloads faster than `JsonCursor`, the cursor
`JsonPlanned` reads them with?

## The bench

`JsonParsersBench` (`bench/parsers.sh`, results in `bench/results/parsers/`, apart from those of
`bench/run.sh`): the work `JsonPlanned` does for `select(.user.age > 30)`, with each parser: walk
the whole payload, find `user.age`, read the number. The number of records found is checked to be
the same for all. Two sets of 10k payloads:

- `small`: those of `ShapesBench`, about 115 bytes, short strings;
- `large`: about 2 KB, long strings, nested objects, an array of objects, `user.age` in the
  middle, where parsers that scan bytes in bulk should gain.

`jsonCursorLenient` is `JsonCursor` with a skip that only looks for where a value ends (a string
to its closing quote, a container to its matching bracket): not a candidate, it measures what
validation costs.

## Measured

`20261201-0951-0d6e4f6-dirty`, µs per batch of 10k, bytes allocated per record:

| Parser | small | large |
|---|---|---|
| `JsonCursor` | 1 361, 0 B | 18 035, **328 B** |
| `JsonCursor`, skip without validating | 1 060 (-22 %), 0 B | 13 731 (-24 %), 0 B |
| jsoniter-scala 2.38.5, `JsonReader` by hand | **883** (-35 %), 24 B | **10 902** (-40 %), 24 B |
| simdjson-java 0.4.0, `JsonValue` | 1 996, 144 B | 14 284 (-21 %), 144 B |
| simdjson-java 0.4.0, parsed into a class | 27 127, 4.4 KB | 32 897, 4.3 KB |
| Jackson 2.21.2, streaming | 2 318, 696 B | 19 674, 792 B |

(A first run, `20261201-0943`, small payloads only, without the last two variants, gave the same
order.)

## What was learnt

- **jsoniter-scala does not validate what it skips.** Given documents malformed in a part it
  skips, `[1,,2]`, `[01]`, `[1.]`, `[tru]`, `[1 2]`, `{"a" 1}`, `{"a":1,}`, a raw control
  character or `\q` in a string: it accepts all of them; `JsonCursor` and circe reject all of
  them.
- **Validation costs `JsonCursor` about 23 %**, on both sizes.
- **Even without validating, jsoniter-scala is faster**: 17 % (small) to 20 % (large) ahead of the
  lenient `JsonCursor`. Its scanning loops are better, more so on long strings.
- **`JsonCursor` allocates on the large payloads** (328 B per record): skipping a number computes
  its value, and a number of more than 15 digits (the random `score`) goes through a `String` and
  `Double.parseDouble`.
- simdjson-java gains only on large payloads, and allocates; its schema-based parser is twenty
  times slower here. Jackson must create a parser per payload: the slowest, and the most
  allocations.

## Decision

`JsonCursor` stays: `JsonPlanned` needs the position of values in the payload (to copy `.user`,
to run a regex on the bytes, to compare a string in place), and no parser gives it without copying
(jsoniter-scala's `readRawValAsBytes()` returns a new array).

But validating what is skipped like circe does is **given up**, for speed: `JsonCursor` will skip
values by looking only for where they end. A document malformed in a part the program does not
read is then no longer rejected; a filter may emit it, with its original bytes. The values read
(keys, numbers compared, strings used) are still checked, and a truncated document is still
rejected. Next: scan strings 8 bytes at a time, where jsoniter-scala's lead is.

## Done: values skipped without being validated

`JsonCursor.skipValue` now looks only for where a value ends: a string to its closing quote, a
container to the bracket that closes it (`}` and `]` not told apart), anything else to the next
delimiter, without computing it. A missing value (`{"a":}`), a closing bracket with nothing open,
and the end of the payload reached are still errors.

A literal the program uses went through `skipValue` too, its kind taken from its first letter:
`{"a":tru}` would have passed `select(.a == true)`. It is now checked letter by letter
(`readLiteral`): skipping lets malformed JSON through, it must not change what a program reads.

Tests (`JsonPlannedSuite`): the same outputs as the reference on every document circe accepts
(invalid and mutated documents included), nothing thrown on the others; one test lists what now
passes (malformed where skipped) and what is still rejected (malformed where read, missing values,
truncated, trailing characters, `tru` / `nul` / `fals` read). Checked to fail without the literal
check.

Measured on a machine still busy (a browser at about 1.3 cores), with the Avro programs as a
control, their code untouched:

- `bench/compare.sh`, `20261201-0907-8dc01ea-dirty` → `20261201-1043-c303a85-dirty`: JSON -6 to
  -19 % (`regex` -15 %, `prefix` -19 %, `iterate` -13 %); the Avro control +8 to +24 % (about
  +14 %), the 5 "regressions" reported are all of it. Allocations unchanged.
- `bench/parsers.sh`, `20261201-1050-c303a85-dirty`, against jsoniter-scala measured in the same
  run (which cancels the machine's speed): `JsonCursor` took 1.54 times its time on small payloads
  and 1.65 times on large ones, now 1.28 and 1.26; it is now level with the lenient variant of the
  bench, and allocates 103 B instead of 328 B per large payload (the lenient variant too: those
  come from the bench).
