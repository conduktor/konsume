package konsume

import io.circe.Json
import konsume.avro.AvroDecoder
import konsume.json.JsonDecoder
import org.apache.avro.Schema

import java.nio.charset.StandardCharsets.UTF_8

/** How record keys are encoded, for the `key` builtin. */
enum KeyFormat:
  /** UTF-8 text: a string, in base64 when the bytes are not UTF-8 (as header values) */
  case String
  case Json
  /** Confluent wire format, writer schemas from a schema registry (the keys' own ids) */
  case Avro

/** The JSON view of record keys (`key`) and their size (`key_size`). A key is the bytes of the
  * record (`Array[Byte]`), a `String` already decoded (its UTF-8 bytes), or null.
  */
object Keys:

  /** The JSON view of a key in `format`.
    * @throws DecodeError
    *   when it cannot be decoded
    */
  def decoder(format: KeyFormat, schemas: Int => Option[Schema]): Any => Json = format match
    case KeyFormat.String =>
      {
        case null            => Json.Null
        case s: String       => Json.fromString(s)
        case b: Array[Byte]  => Headers.value(b)
        case other           => notAKey(other)
      }
    case KeyFormat.Json => bytes(JsonDecoder.decode)
    case KeyFormat.Avro => bytes(AvroDecoder(schemas).decode)

  /** The number of bytes of a key, null when it is null. */
  def size(key: Any): Json = length(key) match
    case -1 => Json.Null
    case n  => Json.fromInt(n)

  /** The number of bytes of a key, -1 when it is null. */
  def length(key: Any): Int = key match
    case null           => -1
    case b: Array[Byte] => b.length
    case s: String      => utf8Length(s)
    case other          => notAKey(other)

  private def bytes(decode: Array[Byte] => Json): Any => Json =
    case null           => Json.Null
    case b: Array[Byte] => decode(b)
    case s: String      => decode(s.getBytes(UTF_8))
    case other          => notAKey(other)

  /** The UTF-8 length of `s`, without encoding it. */
  private def utf8Length(s: String): Int =
    var n = 0
    var i = 0
    while i < s.length do
      val c = s.charAt(i)
      if c < 0x80 then n += 1
      else if c < 0x800 then n += 2
      else if Character.isHighSurrogate(c) && i + 1 < s.length && Character.isLowSurrogate(s.charAt(i + 1)) then
        n += 4 // a pair: one code point, 4 bytes
        i += 1
      else if Character.isSurrogate(c) then n += 1 // alone: written '?' by getBytes
      else n += 3
      i += 1
    n

  private def notAKey(k: Any): Nothing = throw DecodeError(s"a key must be bytes or a string, not ${k.getClass.getName}")
