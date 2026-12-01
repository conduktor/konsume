# The comma and objects, first measured

**Programs:** `select(.user.country == ("FR", "DE"))`, `{name, age: .user.age}`.

Both run on the generic path of the planned engine: each output of a branch of `,`, each value of
an entry of `{...}`, is taken on its JSON view (`json(x, f)`), and the object built is a circe
`JsonObject`, written with `noSpaces`.

Measured (`20261201-1532-3450e91-dirty`):

| Program | Avro | JSON |
|---|---|---|
| `select(.user.country == ("FR", "DE"))` | 606 µs, 135 B | 2 068 µs, 135 B |
| `{name, age: .user.age}` | 1 933 µs, 816 B | 4 788 µs, 1 076 B |

For scale, `.user` (an object emitted from the payload's bytes) is 431 µs and 108 B on Avro.

Not done yet, the obvious next steps:

- `x == (a, b)` with literals: a disjunction of comparisons on the slot, as `select(.a == 1 or
  .a == 2)` already is, with no `Json` built;
- `{...}` emitted as the output: written with `JsonOut` from the slots of its values (as a path
  emitted is), its keys written in advance, with no `JsonObject` built.

`bench/compare.sh` (`20261201-1517-f6b9bc9-dirty` → `20261201-1532-3450e91-dirty`) reports one
regression, `key` Avro 17.7 → 33.7 B: the JIT removing small objects or not depending on the fork
(see [fields of the record](record-fields.md)), not the code.
