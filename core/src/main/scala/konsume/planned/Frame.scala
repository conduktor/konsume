package konsume.planned

import konsume.{Emit, KafkaRecord}

/** What the program needs while it runs on one record: the slots filled by the reader (longs,
  * doubles as raw bits, ints, booleans in `nums`, JSON in `refs`), the registers of the program
  * (values a node needs again after its operands ran), the record and how to read it, its
  * outputs.
  *
  * Nothing here is allocated per record: the outputs of a record are kept in arrays reused from
  * record to record, and given to the `Emit` once the record is done (an undecodable record
  * emits nothing, even if some of its outputs were computed).
  */
class Frame(slots: Int, registers: Int):
  val nums                       = new Array[Long](slots)
  val refs                       = new Array[AnyRef](slots)
  val regs                       = new Array[AnyRef](registers)
  var bytes: Array[Byte]         = null
  var record: AnyRef             = null
  /** How to read `record`: set once, when the frame is made. */
  var kr: KafkaRecord[AnyRef]    = null
  /** Where an output is written as JSON, before being copied into its array. */
  val json                       = JsonOut()

  /** The outputs of the record so far: the first one in `first` (null for the record kept, else
    * its bytes), the others in `outs` (most records have one output, or none: a filter).
    */
  private var first: Array[Byte]       = null
  private var outs: Array[Array[Byte]] = new Array[Array[Byte]](4)
  private var nouts                    = 0
  private var headersRead: AnyRef      = null

  /** @param value the bytes of the record's value, read by the caller already */
  def begin(r: AnyRef, value: Array[Byte]): Unit =
    record = r
    bytes = value
    nouts = 0
    headersRead = null

  /** The headers of the record, taken from it once, when first used, then read by index. */
  def headerCount: Int = { val k = kr; k.headerCount(headersOf(k)) }
  def headerName(i: Int): String = { val k = kr; k.headerName(headersOf(k), i) }
  def headerValue(i: Int): Array[Byte] = { val k = kr; k.headerValue(headersOf(k), i) }

  private def headersOf(k: KafkaRecord[AnyRef]): k.Headers =
    if headersRead == null then headersRead = k.headers(record).asInstanceOf[AnyRef]
    headersRead.asInstanceOf[k.Headers]

  def keep(): Unit = add(null)

  def transform(value: Array[Byte]): Unit = add(value)

  private def add(o: Array[Byte]): Unit =
    if nouts == 0 then first = o
    else
      if nouts > outs.length then outs = java.util.Arrays.copyOf(outs, outs.length * 2)
      outs(nouts - 1) = o
    nouts += 1

  /** Gives the outputs of the record to `emit`, in order. */
  def flush(emit: Emit[AnyRef]): Unit =
    if nouts > 0 then
      if first == null then emit.kept(record) else emit.transformed(record, first)
      first = null // keep no output alive
      if nouts > 1 then flushMore(emit)
      nouts = 0

  private def flushMore(emit: Emit[AnyRef]): Unit =
    var i = 0
    while i < nouts - 1 do
      val o = outs(i)
      outs(i) = null
      if o == null then emit.kept(record) else emit.transformed(record, o)
      i += 1

  /** Forgets the outputs of the record: it turned out undecodable. */
  def discard(): Unit =
    first = null
    if nouts > 1 then java.util.Arrays.fill(outs.asInstanceOf[Array[AnyRef]], 0, nouts - 1, null)
    nouts = 0

  def clear(): Unit =
    record = null
    bytes = null
    headersRead = null

  inline def double(s: Int): Double = java.lang.Double.longBitsToDouble(nums(s))
  inline def int(s: Int): Int       = nums(s).toInt
