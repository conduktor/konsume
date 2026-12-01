package konsume

import io.circe.Json
import konsume.avro.{AvroDecoder, AvroPlanned, Confluent}
import konsume.json.{JsonDecoder, JsonPlanned}
import konsume.jq.{Interpreter, Jq, JqError, ParseError, Parser, RecordEnv}
import org.apache.avro.Schema

import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.ConcurrentHashMap
import scala.collection.mutable.ArrayBuffer

/** How the jq program is executed. */
enum Engine:
  /** Only the values the program uses are read from the bytes, the program runs as closures
    * specialised on their types, see [[avro.AvroPlanned]] and [[json.JsonPlanned]].
    */
  case Planned
  /** Values decoded to JSON first, then a tree-walking interpreter: the reference semantics. */
  case Interpreted

/** How record values are encoded. */
enum PayloadFormat:
  case Json
  /** Confluent wire format, writer schemas from a schema registry. */
  case Avro

final case class ConsumeConfig(
    topics: Seq[String],
    valueFormat: PayloadFormat = PayloadFormat.Json,
    /** A jq program applied to each record value; one output record per jq output. */
    jq: Option[String] = None,
    engine: Engine = Engine.Planned,
    /** How keys are decoded for the `key` builtin. */
    keyFormat: KeyFormat = KeyFormat.String
)

/** The pure part of a consumer on records of any class `R`: a batch in, each record's outputs
  * given to `emit`, in order. See [[Pipeline.forRecords]].
  */
trait RecordPipeline[R]:
  def apply(batch: Iterable[R], emit: Emit[R]): Unit

/** The pure part of a consumer: a batch of polled records in, the records to emit out. */
trait Pipeline[-K, -V, +K2, +V2]:
  def apply(batch: Iterable[Record[K, V]]): Iterable[Record[K2, V2]]

object Pipeline:

  def identity[K, V]: Pipeline[K, V, K, V] = batch => batch

  /** The pipeline on Kafka records of any class `R` (see [[KafkaRecord]]): each record of a batch
    * read in place, its outputs given to an [[Emit]], with nothing allocated per record but the
    * outputs that are not the record itself.
    *
    * Values are seen through their JSON view by the jq program. A record the program keeps
    * unchanged (a filter) is given back as it is (`Emit.kept`); a transformed value as JSON
    * (`Emit.transformed`). Records that cannot be decoded are skipped.
    *
    * With the planned engine, the bytes are read directly, see [[avro.AvroPlanned]] and
    * [[json.JsonPlanned]]. With the interpreter, values are decoded to JSON first (circe, or
    * Apache Avro then converted).
    *
    * @param schemas
    *   Avro writer schemas by registry id, fetched beforehand by the consumer (see
    *   `avro.Confluent.schemaIds`).
    */
  def forRecords[R](config: ConsumeConfig, schemas: Int => Option[Schema] = _ => None)(using kr: KafkaRecord[R])
      : Either[ParseError, RecordPipeline[R]] =
    config.jq match
      case None => Right((batch, emit) => batch.foreach(emit.kept))
      case Some(source) =>
        Parser.parse(source).map { program =>
          val key = Keys.decoder(config.keyFormat, schemas)
          (config.valueFormat, config.engine) match
            case (PayloadFormat.Avro, Engine.Planned) => avroPlanned(program, schemas, key)
            case (PayloadFormat.Json, Engine.Planned) => jsonPlanned(program, key)
            case (PayloadFormat.Json, Engine.Interpreted) => decodeThenRun(JsonDecoder, program, _ => Json.Null, key)
            case (PayloadFormat.Avro, Engine.Interpreted) =>
              decodeThenRun(AvroDecoder(schemas), program, b => Json.fromInt(Confluent.schemaId(b)), key)
        }

  /** [[forRecords]] on konsume's own [[Record]]s, the outputs as records: the record itself when
    * kept, a copy with the JSON output as value otherwise.
    */
  def forBytes[K](
      config: ConsumeConfig,
      schemas: Int => Option[Schema] = _ => None
  ): Either[ParseError, Pipeline[K, Array[Byte], K, Array[Byte]]] =
    if config.jq.isEmpty then Right(identity)
    else
      forRecords[Record[K, Array[Byte]]](config, schemas).map { p => batch =>
        val out = ArrayBuffer.empty[Record[K, Array[Byte]]]
        p(batch, new Emit[Record[K, Array[Byte]]]:
          def kept(r: Record[K, Array[Byte]]): Unit                         = out += r
          def transformed(r: Record[K, Array[Byte]], value: Array[Byte]): Unit = out += r.copy(value = value))
        out
      }

  /** Decodes each value to JSON, then runs `jq` on it. */
  def decodeThen[K](decoder: Decoder, jq: Pipeline[K, Json, K, Json]): Pipeline[K, Array[Byte], K, Array[Byte]] =
    batch =>
      // Record by record: the decoded value is filtered while it is still in the CPU cache,
      // and is garbage as soon as the record is done (decoding the whole batch first and
      // then filtering it was twice as slow).
      val out = ArrayBuffer.empty[Record[K, Array[Byte]]]
      batch.foreach { r =>
        val decoded =
          try r.copy(value = decoder.decode(r.value))
          catch case _: DecodeError => null
        if decoded != null then
          jq(decoded :: Nil).foreach { o =>
            out += (if o eq decoded then r else o.copy(value = o.value.noSpaces.getBytes(UTF_8)))
          }
      }
      out

  /** Decodes each value to JSON, then runs `program` on it, the record's fields given to the
    * program from the record and its bytes (`size`, `schema_id`). The outputs of a record are
    * given to `emit` once it is done: an undecodable record emits nothing.
    *
    * The key, when the program reads it (`planned.Demand`), is decoded before the program runs,
    * as the planned engine does: a record whose key cannot be decoded is skipped, whatever the
    * program would have done before reading it.
    */
  private def decodeThenRun[R](decoder: Decoder, program: Jq, schemaId: Array[Byte] => Json, keyJson: Any => Json)(using
      kr: KafkaRecord[R]
  ): RecordPipeline[R] =
    val readsKey = planned.Demand.ofRecord(program).contains(jq.RecordField.Key)
    (batch, emit) =>
      val outs = ArrayBuffer.empty[Json]
      batch.foreach { r =>
        outs.clear()
        try
          val bytes   = kr.value(r)
          val decoded = decoder.decode(bytes)
          val k       = kr.key(r)
          val key: () => Json =
            if readsKey then { val j = keyJson(k); () => j }
            else { lazy val j = keyJson(k); () => j }
          val env = RecordEnv(decoded, kr.topic(r), kr.partition(r), kr.offset(r), kr.timestamp(r), Json.fromInt(bytes.length),
            schemaId(bytes), () => headers(r), key, Keys.size(k))
          try Interpreter.eval(program, decoded, env)(outs += _)
          catch case _: JqError => () // the record is skipped, outputs already emitted are kept
          outs.foreach(v => if v eq decoded then emit.kept(r) else emit.transformed(r, v.noSpaces.getBytes(UTF_8)))
        catch case _: DecodeError => () // undecodable value or key
      }

  /** The headers of a record, for the interpreter. */
  private def headers[R](r: R)(using kr: KafkaRecord[R]): Vector[(String, Array[Byte])] =
    val h = kr.headers(r)
    Vector.tabulate(kr.headerCount(h))(i => kr.headerName(h, i) -> kr.headerValue(h, i))

  private def jsonPlanned[R](program: Jq, key: Any => Json)(using kr: KafkaRecord[R]): RecordPipeline[R] =
    val f = JsonPlanned.compile(program, key, kr)
    (batch, emit) =>
      val run = f.local()
      val out = emit.asInstanceOf[Emit[AnyRef]]
      batch.foreach { r =>
        try run(r.asInstanceOf[AnyRef], kr.value(r), out)
        catch case _: DecodeError | _: IndexOutOfBoundsException => () // undecodable: skipped
      }

  /** One program per writer schema id, built on first sight of the id. */
  private def avroPlanned[R](program: Jq, schemas: Int => Option[Schema], key: Any => Json)(using kr: KafkaRecord[R]): RecordPipeline[R] =
    val bySchemaId = ConcurrentHashMap[Int, planned.Planned.Fn]()
    (batch, emit) =>
      val out = emit.asInstanceOf[Emit[AnyRef]]
      // the records of a batch nearly always have the same schema: the last one is kept
      var lastId  = 0
      var lastRun = null.asInstanceOf[planned.Planned.Run]
      batch.foreach { r =>
        try
          val value = kr.value(r)
          val id    = Confluent.schemaId(value)
          if lastRun == null || id != lastId then
            var f = bySchemaId.get(id)
            if f == null then
              val schema = schemas(id).getOrElse(throw DecodeError(s"unknown schema id $id"))
              f = AvroPlanned.compile(program, schema, id, key, kr)
              bySchemaId.put(id, f)
            lastRun = f.local()
            lastId = id
          lastRun(r.asInstanceOf[AnyRef], value, out)
        catch case _: DecodeError | _: IndexOutOfBoundsException => () // undecodable: skipped
      }

  /** Runs `program` on decoded values; their bytes are not known: `size` and `schema_id` are null. */
  def interpreted[K](program: Jq): Pipeline[K, Json, K, Json] = batch =>
    val out = ArrayBuffer.empty[Record[K, Json]]
    batch.foreach { record =>
      val env = RecordEnv(record.value, record.topic, record.partition, record.offset, record.timestamp, Json.Null, Json.Null,
        () => record.headers, () => Keys.decoder(KeyFormat.String, _ => None)(record.key), Keys.size(record.key))
      try Interpreter.eval(program, record.value, env)(v => out += (if v eq record.value then record else record.copy(value = v)))
      catch case _: JqError => ()
    }
    out
