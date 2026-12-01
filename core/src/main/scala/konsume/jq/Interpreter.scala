package konsume.jq

import io.circe.Json

/** Reference implementation: a tree-walking interpreter in continuation-passing style.
  *
  * This is what the planned engine must agree with, and the baseline it must beat: every
  * record pays for the dispatch on the AST nodes and for the megamorphic continuations.
  */
object Interpreter:

  /** On a value alone, outside a record: `value` is the input, the other fields of a record
    * raise an error.
    */
  def eval(program: Jq, input: Json)(k: Json => Unit): Unit = eval(program, input, RecordEnv.detached(input))(k)

  def eval(program: Jq, input: Json, env: RecordEnv)(k: Json => Unit): Unit = program match
    case Jq.Identity          => k(input)
    case Jq.Literal(v)        => k(v)
    case Jq.Field(target, n)  => eval(target, input, env)(j => k(Runtime.field(j, n)))
    case Jq.Index(target, i)  => eval(target, input, env)(j => k(Runtime.index(j, i)))
    case Jq.Iterate(target)   => eval(target, input, env)(j => Runtime.iterate(j).foreach(k))
    case Jq.Pipe(left, right) => eval(left, input, env)(j => eval(right, j, env)(k))
    case Jq.Comma(left, right) =>
      eval(left, input, env)(k)
      eval(right, input, env)(k)
    case Jq.Compare(op, l, r) =>
      // jq iterates over the right operand in the outer loop
      eval(r, input, env)(b => eval(l, input, env)(a => k(Runtime.bool(Runtime.compareOp(op, a, b)))))
    case Jq.And(l, r) =>
      eval(l, input, env) { a =>
        if !Runtime.truthy(a) then k(Json.False)
        else eval(r, input, env)(b => k(Runtime.bool(Runtime.truthy(b))))
      }
    case Jq.Or(l, r) =>
      eval(l, input, env) { a =>
        if Runtime.truthy(a) then k(Json.True)
        else eval(r, input, env)(b => k(Runtime.bool(Runtime.truthy(b))))
      }
    case Jq.Not          => k(Runtime.bool(!Runtime.truthy(input)))
    case Jq.Select(cond) => eval(cond, input, env)(c => if Runtime.truthy(c) then k(input))
    case Jq.Empty        => ()
    case Jq.Length       => k(Runtime.length(input))
    case Jq.Keys         => k(Runtime.keys(input))
    case Jq.Has(key)     => eval(key, input, env)(x => k(Runtime.bool(Runtime.has(input, x))))
    case Jq.Contains(b)  => eval(b, input, env)(x => k(Runtime.bool(Runtime.contains(input, x))))
    case Jq.Any(g, c)    => k(Runtime.bool(stopsOn(g, c, input, env, true)))
    case Jq.All(g, c)    => k(Runtime.bool(!stopsOn(g, c, input, env, false)))
    case Jq.Test(re)     => eval(re, input, env)(r => k(Runtime.bool(Runtime.test(input, Runtime.compileRegex(r)))))
    case Jq.StartsWith(p) => eval(p, input, env)(s => k(Runtime.bool(Runtime.startsWith(input, s))))
    case Jq.EndsWith(s)   => eval(s, input, env)(x => k(Runtime.bool(Runtime.endsWith(input, x))))
    case Jq.RecordValue(f) => k(env(f))
    case Jq.Construct(entries) =>
      def build(es: List[(Jq, Jq)], fields: List[(String, Json)]): Unit = es match
        case Nil => k(Json.fromFields(fields.reverse)) // a key seen twice: its first place, its last value
        case (kq, vq) :: rest =>
          eval(kq, input, env)(kj => { val key = Runtime.objectKey(kj); eval(vq, input, env)(v => build(rest, (key, v) :: fields)) })
      build(entries, Nil)
    case Jq.Collect(e) =>
      val out = Vector.newBuilder[Json]
      eval(e, input, env)(out += _)
      k(Json.fromValues(out.result()))

  /** Whether `c`, on an output of `g`, gives a value of truthiness `on`: stops at the first one, as
    * jq's `first` (an error after it is not raised).
    */
  private def stopsOn(g: Jq, c: Jq, input: Json, env: RecordEnv, on: Boolean): Boolean =
    val stop = Stop()
    try
      eval(g, input, env)(x => eval(c, x, env)(y => if Runtime.truthy(y) == on then throw stop))
      false
    catch case s: Stop if s eq stop => true

  def all(program: Jq, input: Json): Vector[Json] = all(program, input, RecordEnv.detached(input))

  def all(program: Jq, input: Json, env: RecordEnv): Vector[Json] =
    val out = Vector.newBuilder[Json]
    eval(program, input, env)(out += _)
    out.result()

/** The record a program runs on, for the builtins that give its fields (`partition`...).
  *
  * @param size
  *   the number of bytes of the value as consumed, null when unknown
  * @param schemaId
  *   the id of the writer schema of an Avro value, null otherwise
  */
final case class RecordEnv(
    value: Json,
    topic: String,
    partition: Int,
    offset: Long,
    timestamp: Long,
    size: Json,
    schemaId: Json,
    /** the headers, taken from the record when the program reads them */
    headers: () => Vector[(String, Array[Byte])] = () => Vector.empty,
    /** the key decoded, when the program uses it: see `Pipeline` */
    key: () => Json = () => Json.Null,
    keySize: Json = Json.Null
):
  def apply(field: RecordField): Json = field match
    case RecordField.Value     => value
    case _ if topic == null    => throw JqError(s"${field.builtin}: not running on a record")
    case RecordField.Topic     => Json.fromString(topic)
    case RecordField.Partition => Json.fromInt(partition)
    case RecordField.Offset    => Json.fromLong(offset)
    case RecordField.Timestamp => Json.fromLong(timestamp)
    case RecordField.Size      => size
    case RecordField.SchemaId  => schemaId
    case RecordField.Headers   => konsume.Headers.json(headers())
    case RecordField.HeadersAll => konsume.Headers.all(headers())
    case RecordField.Key       => key()
    case RecordField.KeySize   => keySize

object RecordEnv:
  /** A value outside a record: only `value` is defined. */
  def detached(value: Json): RecordEnv = RecordEnv(value, null, 0, 0L, 0L, Json.Null, Json.Null)

/** Stops a generator from inside its continuation (`any`, `all`): no stack trace. */
final class Stop extends scala.util.control.ControlThrowable
