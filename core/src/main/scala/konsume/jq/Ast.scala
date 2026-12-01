package konsume.jq

import io.circe.Json

enum CmpOp(val symbol: String):
  case Eq  extends CmpOp("==")
  case Neq extends CmpOp("!=")
  case Lt  extends CmpOp("<")
  case Lte extends CmpOp("<=")
  case Gt  extends CmpOp(">")
  case Gte extends CmpOp(">=")

  /** Interprets the result of a three-way comparison. */
  def test(cmp: Int): Boolean = this match
    case Eq  => cmp == 0
    case Neq => cmp != 0
    case Lt  => cmp < 0
    case Lte => cmp <= 0
    case Gt  => cmp > 0
    case Gte => cmp >= 0

  /** `a op b` <=> `b op.flip a` */
  def flip: CmpOp = this match
    case Lt  => Gt
    case Lte => Gte
    case Gt  => Lt
    case Gte => Lte
    case op  => op

/** A field of the record a program runs on, given by a builtin without argument (`partition`):
  * the same wherever it is used in the program. `value` is the record's value, `.` only at the
  * start of the program.
  */
enum RecordField(val builtin: String):
  case Value     extends RecordField("value")
  case Topic     extends RecordField("topic")
  case Partition extends RecordField("partition")
  case Offset    extends RecordField("offset")
  case Timestamp extends RecordField("timestamp")
  /** the number of bytes of the value, as consumed (a Confluent header included) */
  case Size      extends RecordField("size")
  /** the id of the writer schema of an Avro value, null for a JSON value */
  case SchemaId  extends RecordField("schema_id")
  /** an object: the last value of a name seen several times; UTF-8 values as strings, others in
    * base64
    */
  case Headers   extends RecordField("headers")
  /** every header, in order: an array of `{"key": name, "value": value}` */
  case HeadersAll extends RecordField("headers_all")
  /** in the key format of the pipeline (a string by default) */
  case Key       extends RecordField("key")
  /** the number of bytes of the key, null when it is null */
  case KeySize   extends RecordField("key_size")

object RecordField:
  val byBuiltin: Map[String, RecordField] = values.map(f => f.builtin -> f).toMap

/** The supported subset of jq. Every node is a filter: input => 0..n outputs. */
enum Jq:
  case Identity
  case Literal(value: Json)
  case Field(target: Jq, name: String)
  case Index(target: Jq, index: Int)
  case Iterate(target: Jq)
  case Pipe(left: Jq, right: Jq)
  /** `a, b`: the outputs of `a`, then those of `b`, on the same input */
  case Comma(left: Jq, right: Jq)
  case Compare(op: CmpOp, left: Jq, right: Jq)
  case And(left: Jq, right: Jq)
  case Or(left: Jq, right: Jq)
  case Not
  case Select(cond: Jq)
  case Empty
  case Length
  case Keys
  case Has(key: Jq)
  case Contains(b: Jq)
  /** `any(gen; cond)`: whether `cond` is true for an output of `gen`, stopping at the first one */
  case Any(gen: Jq, cond: Jq)
  /** `all(gen; cond)`: whether `cond` is true for every output of `gen`, stopping at the first false */
  case All(gen: Jq, cond: Jq)
  case Test(regex: Jq)
  case StartsWith(prefix: Jq)
  case EndsWith(suffix: Jq)
  case RecordValue(field: RecordField)
  /** `[e]`: the outputs of `e` in an array */
  case Collect(e: Jq)
  /** `{k: v, ...}`: an object for each combination of the outputs of its keys and values, the
    * first entry varying slowest; a key seen twice keeps its first place and its last value
    */
  case Construct(entries: List[(Jq, Jq)])
