package konsume

import io.circe.Json
import konsume.avro.{AvroFixtures, Confluent}
import org.apache.avro.generic.GenericData

import java.nio.charset.StandardCharsets.UTF_8
import scala.jdk.CollectionConverters.*

/** The builtins giving the fields of the record (`value`, `topic`, `partition`, `offset`,
  * `timestamp`, `size`, `schema_id`): the planned engine against the interpreter, on JSON and
  * Avro values, records of several topics, partitions and offsets in one batch.
  */
class RecordFieldsSuite extends munit.FunSuite:

  private val programs = List(
    "partition", "offset", "timestamp", "topic", "size", "schema_id", "value", "value.min", "value.items",
    "select(partition == 1)", "select(partition != 1 and offset >= 3)", "select(offset > 2) | .name",
    """select(topic == "orders")""", """select(topic | startswith("ord"))""", """select(topic | test("^pay"))""",
    "select(timestamp > 1700000000500)", "select(size > 40)", "select(size < 40) | size",
    "select(schema_id == 7)", "select(schema_id == null)", "select(schema_id != null) | .name",
    ".items[] | select(. > value.min)", ".items[] | select(. >= partition)", ".items[] | value.name",
    ".items[] | offset", "select(value.min == .min)", "select(value == null)", "value | length",
    "select(partition)", "select(topic == .name)", "select(offset == .min)", "partition.x", "topic[0]",
    "select(.name == \"b\") | value", "value.items[1]", "select(value.items[0] > 2) | partition",
    "headers", "headers.trace", "headers.bin", "headers.none", "headers.missing", "headers | length",
    """select(headers.trace == "t2")""", """select(headers.trace | startswith("t"))""", "select(headers.missing == null) | offset",
    """select(headers.trace != null and partition == 1)""", "headers.trace | length", "headers[0]", "headers.trace.x",
    "select(headers.trace == .name)", ".items[] | headers.trace", """select(headers.bin == "/w==")""",
    "key", "key_size", """select(key == "k1")""", """select(key | startswith("k"))""", "select(key_size > 2) | key",
    "headers_all", "headers_all[0]", "headers_all[1].value", "headers_all[] | .key", """headers_all[] | select(.key == "trace") | .value""",
    "headers_all | length", "headers_all.key",
    // filters on every header, as console-plus's HeaderKey / HeaderValue
    """select(headers | keys | any(startswith("tr")))""", """select(headers | has("trace"))""",
    """select(headers | keys | all(. != "bin"))""", """select(headers_all | any(.key == "trace" and .value == "t1"))""",
    """select(headers_all | any(.value != null and (.value | contains("t"))))""", """select(any(headers_all[]; .value == null))""",
    """select([headers_all[] | .key] | contains(["trace"]))""", """select([headers_all[] | .value] | contains([.name]))""",
    // headers walked in place: the element whole, another field, the length, walked twice
    """headers_all[] | select(.key == "trace")""", "headers_all[] | .other", "headers_all[] | .key | length",
    "[headers_all[] | .value]", "headers_all[] | select(.value == null) | .key", "headers_all[0].key",
    """headers_all[] | select(any(headers_all[]; .key == "bin")) | .key""", "select(headers_all | length > 1) | [headers_all[] | .key]",
    "headers_all[] | .value | length", "headers_all[] | keys"
  )

  private val docs = List(
    """{"name":"a","min":2,"items":[1,2,3]}""", """{"name":"b","min":0,"items":[]}""",
    """{"name":"orders","min":5,"items":[5,6,7,8,9,10]}""", """{"name":"c","min":3,"items":[3,1,4,1,5]}"""
  )

  private def b(s: String) = s.getBytes(UTF_8)
  // none; a name twice (the last wins); a value not UTF-8 (base64), a null one; a name seen again
  // with a different value
  private val headers = Vector(
    Vector.empty,
    Vector("trace" -> b("t1"), "trace" -> b("t2"), "bin" -> Array(0xff.toByte), "none" -> null),
    Vector("other" -> b("x"), "trace" -> b("b")),
    Vector("trace" -> b("é😀"), "bin" -> b("ok"))
  )

  private def records(values: Seq[Array[Byte]]) =
    val topics = Vector("orders", "payments", "orders")
    values.zipWithIndex
      .map((v, i) => Record(topics(i % 3), i % 3, i.toLong, 1700000000000L + 100L * i, s"k$i", v, headers(i % headers.size)))
      .toVector

  private def check[K](format: PayloadFormat, batch: Vector[Record[K, Array[Byte]]], schemas: Int => Option[org.apache.avro.Schema],
      keyFormat: KeyFormat = KeyFormat.String, programs: List[String] = programs): Unit =
    programs.foreach { program =>
      def run(engine: Engine) = Pipeline
        .forBytes[K](ConsumeConfig(Seq("t"), format, Some(program), engine, keyFormat), schemas)
        .fold(e => fail(s"$program: $e"), identity)(batch)
        .toVector
        .map(r => (r.offset, r.topic, if batch.exists(_.value eq r.value) then "(original)" else String(r.value, UTF_8)))
      assertEquals(run(Engine.Planned), run(Engine.Interpreted), s"$format: $program")
    }

  test("JSON values") {
    check(PayloadFormat.Json, records(docs.map(_.getBytes(UTF_8)) ++ docs.map(_.getBytes(UTF_8))), _ => None)
  }

  test("Avro values, two writer schemas in a batch") {
    val schema = AvroFixtures.schema("""
      {"type": "record", "name": "R", "fields": [
        {"name": "name", "type": "string"}, {"name": "min", "type": "long"},
        {"name": "items", "type": {"type": "array", "items": "long"}}]}""")
    def avro(id: Int, d: String) =
      val j = io.circe.parser.parse(d).toOption.get
      val r = GenericData.Record(schema)
      r.put("name", j.hcursor.get[String]("name").toOption.get)
      r.put("min", j.hcursor.get[Long]("min").toOption.get)
      r.put("items", java.util.ArrayList(j.hcursor.get[List[Long]]("items").toOption.get.map(Long.box).asJava))
      AvroFixtures.encode(id, r)
    val batch = records(docs.map(avro(7, _)) ++ docs.map(avro(9, _)))
    assertEquals(batch.map(r => Confluent.schemaId(r.value)).distinct, Vector(7, 9))
    check(PayloadFormat.Avro, batch, Map(7 -> schema, 9 -> schema).get)
  }

  private val keyPrograms = List(
    "key", "key_size", "key.tenant", "key.n", """select(key.tenant == "acme")""", "select(key.n > 2) | offset",
    "select(key == null)", "select(key_size == null) | .name", ".name", "select(.min > 1 or key.n == 1) | offset",
    "select(key.n == .min)", ".items[] | select(. > key.n)", "key | length", "select(key_size > 20)"
  )

  test("JSON keys, in bytes: a null one, one that is not JSON (skipped where the key is read)") {
    val keys = Vector(b("""{"tenant":"acme","n":1}"""), null, b("""{"tenant":"other","n":3}"""), b("not json"), b("""{"n":2}"""))
    val batch = records(docs.map(b) ++ docs.map(b)).zipWithIndex.map((r, i) => r.copy(key = keys(i % keys.size)))
    check(PayloadFormat.Json, batch, _ => None, KeyFormat.Json, keyPrograms)
  }

  test("Avro keys, their own schema id; Avro values") {
    val keySchema = AvroFixtures.schema("""
      {"type": "record", "name": "K", "fields": [{"name": "tenant", "type": "string"}, {"name": "n", "type": "int"}]}""")
    def key(tenant: String, n: Int) =
      val r = GenericData.Record(keySchema)
      r.put("tenant", tenant)
      r.put("n", n)
      AvroFixtures.encode(3, r)
    val keys  = Vector(key("acme", 1), key("other", 3), null, key("acme", 4), Array[Byte](0, 0, 0, 0, 99)) // last: unknown id
    val batch = records(docs.map(b)).zipWithIndex.map((r, i) => r.copy(key = keys(i % keys.size)))
    check(PayloadFormat.Json, batch, Map(3 -> keySchema).get, KeyFormat.Avro, keyPrograms)
  }

  test("key_size of a string key: its UTF-8 bytes") {
    for s <- List("", "a", "é", "€", "😀", "a😀b", "\ud800", "x\udc00y") do
      assertEquals(Keys.size(s), Json.fromInt(s.getBytes(UTF_8).length), s)
    assertEquals(Keys.size(null), Json.Null)
  }

  test("headers: JSON view") {
    assertEquals(Headers.json(headers(1)).noSpaces, """{"trace":"t2","bin":"/w==","none":null}""")
    assertEquals(Headers.get(headers(1), "trace"), Json.fromString("t2"))
    assertEquals(Headers.get(headers(1), "nope"), Json.Null)
    assertEquals(Headers.json(Vector.empty).noSpaces, "{}")
    assertEquals(Headers.all(headers(1)).noSpaces,
      """[{"key":"trace","value":"t1"},{"key":"trace","value":"t2"},{"key":"bin","value":"/w=="},{"key":"none","value":null}]""")
  }

  test("a value alone has no record fields") {
    val program = konsume.jq.Parser.parse("partition").toOption.get
    intercept[konsume.jq.JqError](konsume.jq.Interpreter.all(program, Json.Null))
    assertEquals(konsume.jq.Interpreter.all(konsume.jq.Parser.parse("value.a").toOption.get, Json.obj("a" -> Json.True)), Vector(Json.True))
  }
