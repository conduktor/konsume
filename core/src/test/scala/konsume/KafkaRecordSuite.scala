package konsume

import konsume.avro.AvroFixtures
import org.apache.avro.generic.GenericData

import java.lang.management.ManagementFactory
import java.nio.charset.StandardCharsets.UTF_8

/** The pipeline on records of a class konsume does not know (`Rec`, read through its own
  * [[KafkaRecord]] instance): the same outputs as on konsume's [[Record]], and nothing allocated
  * per record by a filter.
  */
class KafkaRecordSuite extends munit.FunSuite:

  /** A record shaped differently: headers in an array, the key as bytes. */
  final class Rec(val t: String, val p: Int, val o: Long, val ts: Long, val k: Array[Byte], val v: Array[Byte],
      val hs: Array[(String, Array[Byte])])

  given KafkaRecord[Rec] with
    type Headers = Array[(String, Array[Byte])]
    def topic(r: Rec): String                   = r.t
    def partition(r: Rec): Int                  = r.p
    def offset(r: Rec): Long                    = r.o
    def timestamp(r: Rec): Long                 = r.ts
    def key(r: Rec): Any                        = r.k
    def value(r: Rec): Array[Byte]              = r.v
    def headers(r: Rec): Headers                = r.hs
    def headerCount(h: Headers): Int            = h.length
    def headerName(h: Headers, i: Int): String  = h(i)._1
    def headerValue(h: Headers, i: Int): Array[Byte] = h(i)._2

  private def b(s: String) = s.getBytes(UTF_8)

  private val docs = Vector(
    """{"name":"john","age":42,"tags":["a","b"]}""", """{"name":"jane","age":17,"tags":[]}""",
    """{"name":"joe","age":30,"tags":["x"]}""", "not json"
  )

  private def recs(values: Vector[Array[Byte]]) = values.zipWithIndex.map { (v, i) =>
    Rec(if i % 2 == 0 then "orders" else "payments", i % 3, i.toLong, 1000L + i, b(s"k$i"), v,
      Array("trace" -> b(s"t$i"), "trace" -> b("last"), "n" -> null))
  }

  private def asRecord(r: Rec) = Record(r.t, r.p, r.o, r.ts, r.k, r.v, r.hs.toVector)

  /** The outputs as (offset, the record itself or the JSON output). */
  private def run(p: RecordPipeline[Rec], batch: Vector[Rec]): Vector[(Long, String)] =
    val out = Vector.newBuilder[(Long, String)]
    p(batch, new Emit[Rec]:
      def kept(r: Rec): Unit                            = out += r.o -> "(kept)"
      def transformed(r: Rec, value: Array[Byte]): Unit = out += r.o -> String(value, UTF_8))
    out.result()

  private def reference(config: ConsumeConfig, batch: Vector[Rec], schemas: Int => Option[org.apache.avro.Schema]) =
    val records = batch.map(asRecord)
    Pipeline.forBytes[Array[Byte]](config, schemas).fold(e => fail(e.toString), identity)(records).toVector
      .map(r => r.offset -> (if records.exists(_.value eq r.value) then "(kept)" else String(r.value, UTF_8)))

  private val programs = List(
    "select(.age > 30)", ".name", ".", "select(partition == 1) | offset", "topic", "timestamp", "key", "key_size",
    "headers", "headers.trace", "headers_all", "headers_all[] | .value", "select(headers_all | any(.value == \"last\"))",
    "{name, p: partition}", ".tags[]", "select(.name | startswith(\"j\")) | {n: .name, t: headers.trace}", "size", "value.age"
  )

  for engine <- List(Engine.Planned, Engine.Interpreted) do
    test(s"$engine, JSON: the same outputs as on konsume's records") {
      val batch = recs(docs.map(b))
      for program <- programs do
        val config = ConsumeConfig(Seq("t"), PayloadFormat.Json, Some(program), engine)
        val p      = Pipeline.forRecords[Rec](config).fold(e => fail(e.toString), identity)
        assertEquals(run(p, batch), reference(config, batch, _ => None), program)
    }

  private val schema = AvroFixtures.schema("""
    {"type": "record", "name": "P", "fields": [{"name": "name", "type": "string"}, {"name": "age", "type": "int"}]}""")

  private def avro(name: String, age: Int) =
    val r = GenericData.Record(schema)
    r.put("name", name)
    r.put("age", age)
    AvroFixtures.encode(5, r)

  for engine <- List(Engine.Planned, Engine.Interpreted) do
    test(s"$engine, Avro: the same outputs as on konsume's records") {
      val batch = recs(Vector(avro("john", 42), avro("jane", 17), avro("joe", 31)))
      for program <- programs.filterNot(_.contains("tags")) do
        val config = ConsumeConfig(Seq("t"), PayloadFormat.Avro, Some(program), engine)
        val p      = Pipeline.forRecords[Rec](config, Map(5 -> schema).get).fold(e => fail(e.toString), identity)
        assertEquals(run(p, batch), reference(config, batch, Map(5 -> schema).get), program)
    }

  /** Bytes allocated by this thread per record, for `program` on `batch`, once the JIT has
    * compiled the code (escape analysis included).
    */
  private def allocatedPerRecord(p: RecordPipeline[Rec], batch: Vector[Rec]): Double =
    val threads = ManagementFactory.getThreadMXBean.asInstanceOf[com.sun.management.ThreadMXBean]
    var count   = 0L
    val emit = new Emit[Rec]:
      def kept(r: Rec): Unit                            = count += 1
      def transformed(r: Rec, value: Array[Byte]): Unit = ()
    for _ <- 1 to 300 do p(batch, emit) // warm up
    val before = threads.getCurrentThreadAllocatedBytes
    for _ <- 1 to 20 do p(batch, emit)
    (threads.getCurrentThreadAllocatedBytes - before).toDouble / (20 * batch.size)

  test("a filter allocates nothing per record, on records of another class") {
    val json = recs(Vector.tabulate(2000)(i => b(s"""{"name":"n$i","age":${i % 80},"tags":["a"]}""")))
    val jsonFilter = Pipeline.forRecords[Rec](ConsumeConfig(Seq("t"), PayloadFormat.Json, Some("select(.age > 30)")))
      .fold(e => fail(e.toString), identity)
    val avroRecs = recs(Vector.tabulate(2000)(i => avro(s"n$i", i % 80)))
    val avroFilter = Pipeline
      .forRecords[Rec](ConsumeConfig(Seq("t"), PayloadFormat.Avro, Some("select(.age > 30 and partition != 1)")), Map(5 -> schema).get)
      .fold(e => fail(e.toString), identity)
    // the iterator of each batch and the JIT's own work leave a few bytes: under 1 per record
    assert(allocatedPerRecord(jsonFilter, json) < 1.0, s"JSON: ${allocatedPerRecord(jsonFilter, json)} B per record")
    assert(allocatedPerRecord(avroFilter, avroRecs) < 1.0, s"Avro: ${allocatedPerRecord(avroFilter, avroRecs)} B per record")
  }
