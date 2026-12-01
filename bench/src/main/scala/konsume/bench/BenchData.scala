package konsume.bench

import io.circe.Json
import konsume.Record
import konsume.avro.Confluent
import org.apache.avro.Schema
import org.apache.avro.generic.{GenericDatumWriter, GenericRecord, GenericRecordBuilder}
import org.apache.avro.io.EncoderFactory

import java.io.ByteArrayOutputStream
import java.nio.charset.StandardCharsets.UTF_8
import scala.jdk.CollectionConverters.*
import scala.util.Random

/** 10k events, as JSON values, JSON bytes and Confluent-framed Avro bytes. */
object BenchData:
  val SchemaId = 1

  val schema: Schema = Schema.Parser().parse("""
    {"type": "record", "name": "Event", "fields": [
      {"name": "name", "type": "string"},
      {"name": "user", "type": {"type": "record", "name": "User", "fields": [
        {"name": "age",     "type": "int"},
        {"name": "country", "type": "string"}
      ]}},
      {"name": "items", "type": {"type": "array", "items": "int"}},
      {"name": "score", "type": "double"},
      {"name": "id",    "type": "bytes"}
    ]}""")

  final case class Event(name: String, age: Int, country: String, items: Vector[Int], score: Double, id: Array[Byte])

  val events: Vector[Event] =
    val rnd       = Random(42)
    val scores    = Random(7) // its own generator: the other fields are those of before it
    val ids       = Random(8) // the same
    val countries = Vector("FR", "US", "DE", "ES")
    val names     = Vector("john", "jane", "joe", "alice", "bob", "josephine")
    Vector.fill(10_000)(
      Event(
        names(rnd.nextInt(names.size)),
        rnd.nextInt(80),
        countries(rnd.nextInt(countries.size)),
        Vector.fill(rnd.nextInt(5))(rnd.nextInt(100)),
        scores.nextInt(100_000) / 100.0, // 0.00 to 999.99, like a price
        Array.fill[Byte](16)(ids.nextInt().toByte) // like a binary UUID
      )
    )

  def json(e: Event): Json = Json.obj(
    "name"  -> Json.fromString(e.name),
    "user"  -> Json.obj("age" -> Json.fromInt(e.age), "country" -> Json.fromString(e.country)),
    "items" -> Json.fromValues(e.items.map(Json.fromInt)),
    "score" -> Json.fromDoubleOrNull(e.score),
    "id"    -> Json.fromString(java.util.Base64.getEncoder.encodeToString(e.id)) // the JSON view of bytes
  )

  def avro(e: Event): Array[Byte] =
    val user = GenericRecordBuilder(schema.getField("user").schema)
      .set("age", e.age)
      .set("country", e.country)
      .build()
    val record = GenericRecordBuilder(schema)
      .set("name", e.name)
      .set("user", user)
      .set("items", e.items.map(Integer.valueOf).asJava)
      .set("score", e.score)
      .set("id", java.nio.ByteBuffer.wrap(e.id))
      .build()
    val out     = ByteArrayOutputStream()
    val encoder = EncoderFactory.get.binaryEncoder(out, null)
    GenericDatumWriter[GenericRecord](schema).write(record, encoder)
    encoder.flush()
    Confluent.frame(SchemaId, out.toByteArray)

  def records[V](f: Event => V): Vector[Record[String, V]] =
    // Each record has headers of its own, as a Kafka client gives them: allocated between the
    // records, they spread them in memory, and the fastest Avro programs are 10 to 25 % slower than
    // with records side by side (results before 20261201-1443), the code unchanged. See
    // docs/benchmarks.md, "Changes of the data".
    events.zipWithIndex.map((e, i) =>
      Record("topic", 0, i.toLong, 0L, s"key-$i", f(e), Vector("trace" -> s"t-${i % 4}".getBytes(UTF_8), "source" -> "bench".getBytes(UTF_8))))

  lazy val jsonValues: Vector[Record[String, Json]]        = records(json)
  lazy val jsonBytes: Vector[Record[String, Array[Byte]]]  = records(e => json(e).noSpaces.getBytes(UTF_8))
  lazy val avroBytes: Vector[Record[String, Array[Byte]]]  = records(avro)
