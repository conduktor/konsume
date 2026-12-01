package konsume.planned

import io.circe.Json
import konsume.{DecodeError, Emit, KafkaRecord}
import konsume.jq.{Jq, JqError}


/** The planned engine: runs a jq program on the bytes of a record without decoding it.
  *
  *  1. the paths the program uses are found on its syntax tree ([[Demand]]);
  *  2. a reader, one per format, fills the slots of a [[Frame]] with what it finds at these paths,
  *     and describes each value ([[PVal]]): see `avro.AvroPlanned` and `json.JsonPlanned`;
  *  3. the program is turned into closures once ([[Program]]), specialised on these values.
  */
object Planned:

  /** Runs the program on one record (and the bytes of its value, read by the caller), its outputs
    * given to the `Emit` once the record is done.
    */
  type Run = (AnyRef, Array[Byte], Emit[AnyRef]) => Unit

  /** A program built (for one schema, in Avro). */
  trait Fn:
    /** The engine of the calling thread, with its frame: to be used by this thread only, for a
      * batch. Looked up once per batch, not per record: a `ThreadLocal` lookup can cost as much
      * as running a simple program.
      */
    def local(): Run

  /** The engine for one program: `read` fills the slots of a frame from the record's bytes,
    * then the program runs on them. One frame per thread, reused from record to record: running
    * allocates nothing of its own.
    *
    * @param slots
    *   the number of slots the reader uses; the fields of the record the program uses
    *   (`partition`...) get the next ones, see [[RecordFields]]
    * @param schemaId
    *   the value of `schema_id` for this program
    * @param key
    *   the JSON view of a record's key, for `key` (throws `DecodeError`)
    * @param kr
    *   how to read the records
    * @param newFrame
    *   a frame with this number of slots and of registers
    */
  def build[F <: Frame](program: Jq, penv: Map[Path, PVal], walks: Map[Path, Walk], slots: Int, schemaId: Json,
      key: Any => Json, kr: KafkaRecord[?], newFrame: (Int, Int) => F)(read: F => Unit): Fn =
    val fields = RecordFields.plan(Demand.ofRecord(program), slots, schemaId, key)
    val p      = Program(penv ++ fields.penv, walks ++ fields.walks)
    val run    = p.node(program, Some(Nil), p.emit)
    val regs   = p.registers
    val n      = slots + fields.slots
    // no field of the record used: nothing to fill, not even a call (measured: a call more, or a
    // closure around `read`, changes what the JIT inlines, up to +10 to 50 %)
    val fill   = if fields.slots == 0 then null else fields.fill
    val runs = ThreadLocal.withInitial[Run] { () =>
      val f = newFrame(n, regs)
      f.kr = kr.asInstanceOf[KafkaRecord[AnyRef]]
      runner(f, read, fill, run)
    }
    () => runs.get()

  private def runner[F <: Frame](f: F, read: F => Unit, fill: Frame => Unit, run: Sink): Run = // fill: null when no field is used
    if fill == null then runner(f, read, run) else runnerFilling(f, read, fill, run)

  private def runnerFilling[F <: Frame](f: F, read: F => Unit, fill: Frame => Unit, run: Sink): Run =
    (record, value, emit) =>
      f.begin(record, value)
      try
        read(f)
        fill(f) // after the reader, which may reset the slots
        run(f, Root)
        f.flush(emit)
      catch
        case _: JqError => f.flush(emit) // the record is skipped, the outputs before the error are kept
        case e @ (_: DecodeError | _: IndexOutOfBoundsException) =>
          f.discard() // an undecodable record emits nothing
          throw e
      finally f.clear() // the frame outlives the batch: keep no record nor output alive

  private def runner[F <: Frame](f: F, read: F => Unit, run: Sink): Run =
    (record, value, emit) =>
      f.begin(record, value)
      try
        read(f)
        run(f, Root)
        f.flush(emit)
      catch
        case _: JqError => f.flush(emit) // the record is skipped, the outputs before the error are kept
        case e @ (_: DecodeError | _: IndexOutOfBoundsException) =>
          // an array walked by the program can turn out undecodable after some of its elements
          // were emitted: an undecodable record emits nothing
          f.discard()
          throw e
      finally f.clear() // the frame outlives the batch: keep no record nor output alive
