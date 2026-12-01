package konsume

/** How konsume reads a Kafka record of type `R`, whatever its class: a client's
  * `ConsumerRecord`, a record of a batch, konsume's own [[Record]]. Nothing is copied or converted:
  * the engine reads the fields a program uses, from the record itself, when it runs on it.
  *
  * The headers are taken once per record, and only when the program reads them, as a value of
  * type `Headers` the instance chooses (a client's `headers().toArray`, a `Vector` already
  * there...), then read by index.
  */
trait KafkaRecord[R]:
  type Headers

  def topic(r: R): String
  def partition(r: R): Int
  def offset(r: R): Long
  def timestamp(r: R): Long
  /** The bytes of the key, a `String` already decoded, or null. */
  def key(r: R): Any
  /** The bytes of the value, as consumed. */
  def value(r: R): Array[Byte]

  def headers(r: R): Headers
  def headerCount(h: Headers): Int
  def headerName(h: Headers, i: Int): String
  /** Null for a header without value. */
  def headerValue(h: Headers, i: Int): Array[Byte]

object KafkaRecord:

  /** konsume's own record: its headers are a `Vector` already, read as they are. */
  given forRecord[K]: KafkaRecord[Record[K, Array[Byte]]] with
    type Headers = Vector[(String, Array[Byte])]
    def topic(r: Record[K, Array[Byte]]): String                = r.topic
    def partition(r: Record[K, Array[Byte]]): Int               = r.partition
    def offset(r: Record[K, Array[Byte]]): Long                 = r.offset
    def timestamp(r: Record[K, Array[Byte]]): Long              = r.timestamp
    def key(r: Record[K, Array[Byte]]): Any                     = r.key
    def value(r: Record[K, Array[Byte]]): Array[Byte]           = r.value
    def headers(r: Record[K, Array[Byte]]): Headers             = r.headers
    def headerCount(h: Headers): Int                            = h.length
    def headerName(h: Headers, i: Int): String                  = h(i)._1
    def headerValue(h: Headers, i: Int): Array[Byte]            = h(i)._2

/** Where a pipeline gives its outputs, record by record, in order. */
trait Emit[-R]:
  /** The record passes unchanged (a filter): its own bytes are the output. */
  def kept(r: R): Unit
  /** An output computed from the record: `value` is JSON text. */
  def transformed(r: R, value: Array[Byte]): Unit
