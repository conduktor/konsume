package konsume.bench

import com.fasterxml.jackson.core.{JsonFactory, JsonToken}
import com.github.plokhotnyuk.jsoniter_scala.core.{JsonReader, JsonValueCodec, JsonWriter, readFromArray}
import konsume.json.JsonCursor
import org.openjdk.jmh.annotations.*
import io.circe.Json
import org.simdjson.SimdJsonParser
import org.simdjson.annotations.JsonFieldName

import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.TimeUnit

/** The floor of each JSON parser on the work `JsonPlanned` does for `select(.user.age > 30)`:
  * walk and validate the whole payload, find `user.age`, read the number. The result is the
  * number of records with an age over 30, checked the same for all.
  *
  * Two sets of 10k payloads: `small`, those of [[ShapesBench]] (about 115 bytes, short strings),
  * and `large` (about 2 KB: long strings, nested objects, an array of objects, `user.age` in the
  * middle), where parsers that scan bytes in bulk should gain.
  *
  * `jsonCursorLenient` skips values without validating them, as jsoniter-scala's `skip()` does:
  * not a candidate, it measures what validation costs `JsonCursor`.
  *
  * A trial, to know whether replacing `JsonCursor` is worth it: see
  * docs/optimizations/json-parsers.md. Run by bench/parsers.sh.
  */
@State(Scope.Benchmark)
@BenchmarkMode(Array(Mode.AverageTime))
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(value = 1, jvmArgsAppend = Array("--add-modules", "jdk.incubator.vector"))
class JsonParsersBench:
  import JsonParsersBench.*

  @Param(Array("small", "large"))
  var size: String = scala.compiletime.uninitialized

  private var payloads: Array[Array[Byte]] = scala.compiletime.uninitialized
  private val cursor   = JsonCursor(null, 0)
  private val jackson  = JsonFactory()
  private val simd     = SimdJsonParser()

  @Setup
  def setup(): Unit =
    payloads = if size == "small" then BenchData.jsonBytes.map(_.value).toArray else large
    val counts = List(jsonCursor(), jsonCursorLenient(), jacksonStreaming(), jsoniterScala(), simdjsonJava(), simdjsonJavaClass())
    require(counts.distinct.size == 1, s"the parsers disagree: $counts")

  private inline def count(inline age: Array[Byte] => Double): Int =
    var n = 0
    var i = 0
    while i < payloads.length do
      if age(payloads(i)) > 30 then n += 1
      i += 1
    n

  @Benchmark def jsonCursor(): Int        = count(cursorAge(cursor, _))
  @Benchmark def jsonCursorLenient(): Int = count(cursorAgeLenient(cursor, _))
  @Benchmark def jacksonStreaming(): Int = count(jacksonAge(jackson, _))
  @Benchmark def jsoniterScala(): Int    = count(readFromArray(_)(using AgeCodec))
  @Benchmark def simdjsonJava(): Int     = count(b => simd.parse(b, b.length).get("user").get("age").asLong().toDouble)
  @Benchmark def simdjsonJavaClass(): Int = count(b => simd.parse(b, b.length, classOf[SEvent]).user.age.toDouble)

/** The classes simdjson-java's schema-based parser fills: only the fields read. */
final class SUser(@JsonFieldName("age") val age: Long)
final class SEvent(@JsonFieldName("user") val user: SUser)

object JsonParsersBench:
  private val User = "user".getBytes(UTF_8)
  private val Age  = "age".getBytes(UTF_8)

  /** As `JsonPlanned` does: keys compared as bytes, the other values skipped. */
  def cursorAge(cur: JsonCursor, bytes: Array[Byte]): Double = walk(cur, bytes, cur.skipValue())

  def cursorAgeLenient(cur: JsonCursor, bytes: Array[Byte]): Double = walk(cur, bytes, lenientSkip(cur))

  /** Skips the value at the cursor by looking only for where it ends: strings to their closing
    * quote, containers to their matching bracket, anything else to the next `,` `}` `]`.
    */
  private def lenientSkip(cur: JsonCursor): Unit =
    val bs = cur.bytes
    var i  = cur.pos
    while bs(i) == ' ' || bs(i) == '\n' || bs(i) == '\r' || bs(i) == '\t' do i += 1
    var depth = 0
    var done  = false
    while !done do
      bs(i) match
        case '"' =>
          i += 1
          while bs(i) != '"' do i += (if bs(i) == '\\' then 2 else 1)
          i += 1
          done = depth == 0
        case '{' | '[' => depth += 1; i += 1
        case '}' | ']' => depth -= 1; i += 1; done = depth == 0
        case ',' | ':' | ' ' | '\n' | '\r' | '\t' => i += 1
        case _ =>
          while { val c = bs(i); c != ',' && c != '}' && c != ']' && c != ' ' } do i += 1
          done = depth == 0
    cur.pos = i

  private inline def walk(cur: JsonCursor, bytes: Array[Byte], inline skip: Unit): Double =
    cur.bytes = bytes
    cur.pos = 0
    var age = Double.NaN
    if cur.kind() == JsonCursor.Object && cur.beginObject() then
      var more = true
      while more do
        cur.readKey()
        if cur.keyIs(User, "user") && cur.kind() == JsonCursor.Object then
          if cur.beginObject() then
            var inner = true
            while inner do
              cur.readKey()
              if cur.keyIs(Age, "age") && cur.kind() == JsonCursor.Number then age = cur.readNumber()
              else skip
              inner = cur.nextMember()
        else skip
        more = cur.nextMember()
    else skip
    cur.end()
    age

  /** Token by token; a parser per payload (Jackson cannot reset one on new bytes). */
  def jacksonAge(factory: JsonFactory, bytes: Array[Byte]): Double =
    val p   = factory.createParser(bytes)
    var age = Double.NaN
    try
      if p.nextToken() == JsonToken.START_OBJECT then
        while p.nextToken() == JsonToken.FIELD_NAME do
          val name = p.currentName() // canonicalised: no String per key
          if name == "user" && p.nextToken() == JsonToken.START_OBJECT then
            while p.nextToken() == JsonToken.FIELD_NAME do
              val inner = p.currentName()
              val t     = p.nextToken()
              if inner == "age" && t.isNumeric then age = p.getDoubleValue
              else p.skipChildren()
          else
            if name != "user" then p.nextToken()
            p.skipChildren()
      else p.skipChildren()
      if p.nextToken() != null then throw IllegalStateException("trailing characters")
    finally p.close()
    age

  /** jsoniter-scala's reader driven by hand: keys compared in its char buffer, the rest skipped. */
  object AgeCodec extends JsonValueCodec[Double]:
    def nullValue: Double = Double.NaN

    def decodeValue(in: JsonReader, default: Double): Double =
      var age = Double.NaN
      if in.isNextToken('{') then
        if !in.isNextToken('}') then
          in.rollbackToken()
          var more = true
          while more do
            val l = in.readKeyAsCharBuf()
            if in.isCharBufEqualsTo(l, "user") then age = user(in)
            else in.skip()
            more = in.isNextToken(',')
          if !in.isCurrentToken('}') then in.objectEndOrCommaError()
      else
        in.rollbackToken()
        in.skip()
      age

    private def user(in: JsonReader): Double =
      var age = Double.NaN
      if in.isNextToken('{') then
        if !in.isNextToken('}') then
          in.rollbackToken()
          var more = true
          while more do
            val l = in.readKeyAsCharBuf()
            if in.isCharBufEqualsTo(l, "age") then age = in.readDouble()
            else in.skip()
            more = in.isNextToken(',')
          if !in.isCurrentToken('}') then in.objectEndOrCommaError()
      else
        in.rollbackToken()
        in.skip()
      age

    def encodeValue(x: Double, out: JsonWriter): Unit = out.writeVal(x)

  /** 10k documents of about 2 KB, `user.age` in the middle. */
  lazy val large: Array[Array[Byte]] =
    val rnd   = scala.util.Random(11)
    val words = Vector("kafka", "stream", "record", "consumer", "offset", "partition", "broker", "schema",
      "latency", "throughput", "batch", "commit", "replica", "leader", "topic", "payload")
    def text(n: Int) = Vector.fill(n)(words(rnd.nextInt(words.size))).mkString(" ")
    def hex(n: Int)  = Vector.fill(n)(rnd.nextInt(16).toHexString).mkString
    Array.fill(10_000) {
      Json.obj(
        "id"          -> Json.fromString(s"${hex(8)}-${hex(4)}-${hex(4)}-${hex(4)}-${hex(12)}"),
        "type"        -> Json.fromString("order.created"),
        "description" -> Json.fromString(text(80)),
        "tags"        -> Json.fromValues(Vector.fill(8)(Json.fromString(text(2)))),
        "meta" -> Json.obj(
          "source"  -> Json.fromString("https://shop.example.com/api/v2/orders/" + hex(24)),
          "headers" -> Json.fromFields(Vector.tabulate(6)(i => s"x-header-$i" -> Json.fromString(hex(32))))
        ),
        "user" -> Json.obj(
          "name"    -> Json.fromString(text(2)),
          "email"   -> Json.fromString(s"${hex(10)}@example.com"),
          "address" -> Json.obj("street" -> Json.fromString(text(4)), "city" -> Json.fromString(text(1)), "zip" -> Json.fromString(hex(5))),
          "age"     -> Json.fromInt(rnd.nextInt(80)),
          "country" -> Json.fromString("FR")
        ),
        "items" -> Json.fromValues(Vector.fill(8)(Json.obj(
          "sku"   -> Json.fromString(hex(12)),
          "label" -> Json.fromString(text(6)),
          "qty"   -> Json.fromInt(1 + rnd.nextInt(5)),
          "price" -> Json.fromDoubleOrNull(rnd.nextInt(100_000) / 100.0)
        ))),
        "score" -> Json.fromDoubleOrNull(rnd.nextDouble())
      ).noSpaces.getBytes(UTF_8)
    }
