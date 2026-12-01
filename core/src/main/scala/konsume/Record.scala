package konsume

import io.circe.Json

import java.nio.charset.StandardCharsets.UTF_8
import java.util.Base64

/** A Kafka record, decoupled from the Kafka client so the processing part stays pure.
  *
  * @param headers
  *   in the order of the record, a name possibly several times; a value may be null
  */
final case class Record[+K, +V](
    topic: String,
    partition: Int,
    offset: Long,
    timestamp: Long,
    key: K,
    value: V,
    headers: Vector[(String, Array[Byte])] = Vector.empty
)

/** The JSON view of the headers of a record, the one jq programs see (`headers`): an object, the
  * last value of a name seen several times; a value as a string when it is UTF-8, in base64
  * otherwise, null when null.
  */
object Headers:

  def json(headers: Vector[(String, Array[Byte])]): Json =
    Json.fromFields(headers.map((name, value) => name -> this.value(value)))

  /** All the headers, in order, a name seen several times as many times (`headers_all`): an array
    * of `{"key": name, "value": value}`.
    */
  def all(headers: Vector[(String, Array[Byte])]): Json =
    Json.fromValues(headers.map((name, value) => Json.obj("key" -> Json.fromString(name), "value" -> this.value(value))))

  /** The value of the last header named `name`, null if there is none. */
  def get(headers: Vector[(String, Array[Byte])], name: String): Json =
    var i = headers.length - 1
    while i >= 0 && headers(i)._1 != name do i -= 1
    if i < 0 then Json.Null else value(headers(i)._2)

  def value(bytes: Array[Byte]): Json =
    if bytes == null then Json.Null
    else Json.fromString(if utf8(bytes) then String(bytes, UTF_8) else Base64.getEncoder.encodeToString(bytes))

  /** Well-formed UTF-8, checked without a decoder (one allocated per value cost 180 B). */
  private def utf8(bytes: Array[Byte]): Boolean =
    var i = 0
    while i < bytes.length do
      val n = konsume.planned.Utf8.length(bytes, i, bytes.length)
      if n < 0 then return false
      i += n
    true
