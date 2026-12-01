# Records of any class, nothing allocated per record

**API:** `Pipeline.forRecords[R: KafkaRecord](config, schemas)`, a `RecordPipeline[R]` whose
outputs go to an `Emit[R]`: `kept(r)` for a record passing unchanged, `transformed(r, json)`
for an output computed from it.

## Why

konsume's own `Record` made a consumer allocate one per Kafka record, and convert its headers
(a `Vector`, a tuple per header) even when the program reads none; each output was a new
`Record` again. konsume spends about 25 ns per record on Avro: these allocations would cost as
much as the filter.

## How

- `KafkaRecord[R]` reads a record in place: topic, partition, offset, timestamp, key, value, and
  the headers through a type of the instance's choice (`Headers`), taken once per record and only
  when the program reads them (a client's `headers().toArray()`, the `Vector` of konsume's
  `Record`), then read by index. konsume's `Record` has its instance; `forBytes` is `forRecords`
  on it, with an `Emit` building records as before.
- The frame keeps the record as `AnyRef` and its instance; the fields of the record and the walk
  of `headers_all` read through it.
- Outputs: an undecodable record must emit nothing, but `Emit` cannot take an output back. The
  outputs of a record are kept in the frame and given to `Emit` when the record is done: the
  first in two fields, the others in an array reused from record to record (most records have
  one output, or none).

## The regression on the way

A first version (`20261201-1556-b046799-dirty-undone`) had `recordFields` on Avro at 295 µs
instead of 150 in both forks, `projectObj` and `projectDouble` 12 to 17 % slower. A profile:
`Frame.flush` 33 % (a loop, a write, a call for every record), the value read twice through the
instance (for the schema id, then by the frame). The first output in fields and the value read
once, passed to the runner: `recordFields` 155 ± 4 µs over 3 forks, `projectObj` 450 µs (431
before). The full bench is still to run.

## Tests

`KafkaRecordSuite`: a record of another class (headers in an array, the key in bytes), 18
programs on JSON and Avro, both engines: the same outputs as on konsume's records. A filter on
2 000 records, after warming up, allocates under 1 B per record on JSON and Avro (the thread's
allocation counter); checked to fail with one array allocated per record (32 B).
