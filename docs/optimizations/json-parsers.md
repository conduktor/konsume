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

## Done: strings skipped 8 bytes at a time

A profile of both on the large payloads (`bench/profile.sh parsers jsonCursor large`, and
`jsoniterScala`): skipping is most of the time for both, `JsonCursor.skipValue` 82 %, jsoniter-scala's
`skip` 77 %, of which 65 % in `skipString` alone; reading keys and the strings used is 3 to 5 %.
Most bytes of a payload are in strings the program does not read. jsoniter-scala reads the strings
it uses 4 bytes at a time (SWAR), but skips strings byte by byte (`JsonReader.skipString`, two
comparisons per byte, in a small function of its own).

`JsonCursor.skipString`: 8 bytes at a time. The bytes are read as a long (`VarHandle` on the
byte array, little endian: the first byte in the lowest bits); xored with `0x2222...`, a `"`
becomes a zero byte, and with `0x5c5c...` a `\`; `(x - 0x0101...) & ~x & 0x8080...` sets the
high bit of the first zero byte (bytes after it may be set too, so only the lowest set bit is
used: `numberOfTrailingZeros`). No quote nor backslash: 8 bytes further; a quote: the end; a
backslash: 2 bytes further, then on 8 at a time. The last bytes of the payload, fewer than 8, one
by one.

The `VarHandle` call must be typed: `Longs.get(bs, i).asInstanceOf[Long]` compiles to a call
returning `Object` (a boxed `Long` per read); `val w: Long = Longs.get(bs, i)` to one returning
`long` (`([BI)J`, checked with `javap`).

Tests: a `\"` or a `\\` at every offset of strings of 0 to 40 characters, skipped before the
value read, after it (so at the very end of the payload), and in an array. Checked to fail when a
backslash skips one byte instead of two.

Measured, on a calm machine this time (the Avro control within -6 to +8 %, about +2 %):

- `bench/parsers.sh`, `20261201-1137-8145aaf-dirty`: `JsonCursor` from 1 186 to 1 006 µs on small
  payloads, from 15 017 to 9 135 µs on large ones (-39 %). Against jsoniter-scala in the same run:
  1.04 times its time on small payloads (their strings are mostly shorter than 8 bytes), 0.86 on
  large ones: now 14 % faster. The lenient variant of the bench, byte by byte, stays at 12 613 µs.
- `bench/compare.sh`, `20261201-0907-8dc01ea-dirty` (before values were skipped without
  validation) → `20261201-1130-8145aaf-dirty`: every JSON program 17 to 25 % faster for the two
  changes together (`.items[0]` 1 627 → 1 221 µs, `select(.name | startswith("jo"))` 1 687 →
  1 261 µs), `projectDouble` 11 % (most of its time is formatting the double). Allocations
  unchanged.

Simplifying the loop outside strings, as jsoniter-scala's `skipObject` does (looking only for
`"`, `{`, `}`), was planned next; not done, `JsonCursor` being ahead already where the bytes are.
