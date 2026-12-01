package konsume.json

import konsume.DecodeError
import io.circe.Json

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.{ISO_8859_1, UTF_8}

/** Reads and validates JSON (RFC 8259) in place, without allocating: values are located by
  * their offset and length in the payload, numbers are parsed to doubles.
  *
  * Malformed input throws a DecodeError, or an IndexOutOfBoundsException when it ends too early:
  * callers treat both as an undecodable record.
  */
final class JsonCursor(var bytes: Array[Byte], var pos: Int):
  import JsonCursor.*

  /** The last string or number read: where it is, and whether the string has escapes. */
  var valStart: Int       = 0
  var valLen: Int         = 0
  var escaped: Boolean    = false
  /** The last object key read. */
  var keyStart: Int       = 0
  var keyLen: Int         = 0
  var keyEscaped: Boolean = false

  private def fail(msg: String): Nothing = throw DecodeError(s"invalid JSON at $pos: $msg")

  def skipWs(): Unit =
    while pos < bytes.length && { val c = bytes(pos); c == ' ' || c == '\n' || c == '\r' || c == '\t' } do pos += 1

  /** The kind of the value at the cursor (after whitespace); strings are `String`, refined to
    * `EscapedString` by the caller once read.
    */
  def kind(): Int =
    skipWs()
    (bytes(pos): @annotation.switch) match
      case '{'                                                                    => Object
      case '['                                                                    => Array
      case '"'                                                                    => String
      case 't'                                                                    => True
      case 'f'                                                                    => False
      case 'n'                                                                    => Null
      case '-' | '0' | '1' | '2' | '3' | '4' | '5' | '6' | '7' | '8' | '9' => Number
      case c                                                                      => fail(s"unexpected '${c.toChar}'")

  /** Reads a string at the cursor: sets valStart, valLen (the content, without quotes), escaped. */
  def readString(): Unit =
    if bytes(pos) != '"' then fail("expected a string")
    pos += 1
    valStart = pos
    escaped = false
    var c = bytes(pos)
    while c != '"' do
      if c == '\\' then
        escaped = true
        pos += 1
        (bytes(pos): @annotation.switch) match
          case '"' | '\\' | '/' | 'b' | 'f' | 'n' | 'r' | 't' => pos += 1
          case 'u' =>
            var i = 1
            while i <= 4 do
              if hexValue(bytes(pos + i)) < 0 then fail("invalid \\u escape")
              i += 1
            pos += 5
          case _ => fail("invalid escape")
      else if (c & 0xff) < 0x20 then fail("control character in a string")
      else pos += 1
      c = bytes(pos)
    valLen = pos - valStart
    pos += 1

  /** Reads a number at the cursor: sets valStart, valLen, returns its value. */
  def readNumber(): Double =
    val start    = pos
    val negative = bytes(pos) == '-'
    if negative then pos += 1
    var mantissa = 0L
    var digits   = 0 // significant digits in the mantissa, a double is exact up to 15
    var exact    = true
    inline def digit(): Unit =
      if digits < 15 then
        mantissa = mantissa * 10 + (bytes(pos) - '0')
        if mantissa != 0 then digits += 1
      else exact = false
      pos += 1
    if bytes(pos) == '0' then pos += 1
    else if isDigit(bytes(pos)) then while pos < bytes.length && isDigit(bytes(pos)) do digit()
    else fail("invalid number")
    var fraction = 0
    if pos < bytes.length && bytes(pos) == '.' then
      pos += 1
      if pos >= bytes.length || !isDigit(bytes(pos)) then fail("invalid number")
      while pos < bytes.length && isDigit(bytes(pos)) do
        digit()
        fraction += 1
    if pos < bytes.length && (bytes(pos) == 'e' || bytes(pos) == 'E') then
      exact = false
      pos += 1
      if pos < bytes.length && (bytes(pos) == '+' || bytes(pos) == '-') then pos += 1
      if pos >= bytes.length || !isDigit(bytes(pos)) then fail("invalid number")
      while pos < bytes.length && isDigit(bytes(pos)) do pos += 1
    valStart = start
    valLen = pos - start
    if exact && fraction <= 22 then
      // both exact as doubles: the division is correctly rounded, like parseDouble
      val v = mantissa.toDouble / Pow10(fraction)
      if negative then -v else v
    else java.lang.Double.parseDouble(java.lang.String(bytes, start, valLen, ISO_8859_1))

  /** Reads `true`, `false` or `null` (`kind`), checked letter by letter: a literal the program
    * uses must be what it looks like (`tru` is not `true`).
    */
  def readLiteral(kind: Int): Unit =
    val expected = if kind == True then TrueBytes else if kind == False then FalseBytes else NullBytes
    if !java.util.Arrays.equals(bytes, pos, math.min(pos + expected.length, bytes.length), expected, 0, expected.length) then
      fail("invalid literal")
    pos += expected.length
    if pos < bytes.length && !isDelimiter(bytes(pos)) then fail("invalid literal")

  /** At '{': consumes it; false (and consumes the '}') for an empty object. */
  def beginObject(): Boolean =
    pos += 1
    skipWs()
    if bytes(pos) == '}' then
      pos += 1
      false
    else true

  /** Reads `"key" :`, leaves the cursor before the value. */
  def readKey(): Unit =
    skipWs()
    readString()
    keyStart = valStart
    keyLen = valLen
    keyEscaped = escaped
    skipWs()
    if bytes(pos) != ':' then fail("expected ':'")
    pos += 1

  def keyIs(utf8: Array[Byte], name: java.lang.String): Boolean =
    if keyEscaped then unescape(bytes, keyStart, keyLen) == name
    else keyLen == utf8.length && java.util.Arrays.equals(bytes, keyStart, keyStart + keyLen, utf8, 0, keyLen)

  /** After a member: true at ',' (consumed), false at '}' (consumed). */
  def nextMember(): Boolean =
    skipWs()
    bytes(pos) match
      case ',' => pos += 1; true
      case '}' => pos += 1; false
      case _   => fail("expected ',' or '}'")

  /** The end of the payload: only whitespace is left. */
  def end(): Unit =
    skipWs()
    if pos != bytes.length then fail("trailing characters")

  /** At '[': consumes it; false (and consumes the ']') for an empty array. */
  def beginArray(): Boolean =
    pos += 1
    skipWs()
    if bytes(pos) == ']' then
      pos += 1
      false
    else true

  /** After an element: true at ',' (consumed), false at ']' (consumed). */
  def nextElement(): Boolean =
    skipWs()
    bytes(pos) match
      case ',' => pos += 1; true
      case ']' => pos += 1; false
      case c   => fail(s"unexpected '${c.toChar}'")

  /** At '[': skips (and validates) the array, returns its number of elements. */
  def countArray(): Long =
    var n = 0L
    if beginArray() then
      var more = true
      while more do
        skipValue()
        n += 1
        more = nextElement()
    n

  /** Skips the value at the cursor, looking only for where it ends: a string to its closing
    * quote, an object or an array to the bracket that closes it, anything else to the next
    * `,` `:` `}` `]`, space or the end of the payload. What is skipped is not validated (`[1,,2]`,
    * `[tru]`, `{"a" 1}`, `{"a":[1}` pass): only a missing value, a closing bracket with nothing
    * open and the end of the payload reached are errors. A choice for speed, see
    * docs/optimizations/json-parsers.md. Iterative: no stack overflow on deep input.
    */
  def skipValue(): Unit =
    skipWs()
    val bs    = bytes
    var i     = pos
    var depth = 0
    var done  = false
    while !done do
      (bs(i): @annotation.switch) match
        case '"' =>
          i = skipString(bs, i + 1)
          done = depth == 0
        case '{' | '[' =>
          depth += 1
          i += 1
        case '}' | ']' =>
          if depth == 0 then { pos = i; fail("unexpected closing bracket") }
          depth -= 1
          i += 1
          done = depth == 0
        case ',' | ':' | ' ' | '\n' | '\r' | '\t' =>
          if depth == 0 then { pos = i; fail("expected a value") }
          i += 1
        case _ => // a number, true, false, null, or anything else up to the next delimiter
          while i < bs.length && !isDelimiter(bs(i)) do i += 1
          done = depth == 0
    pos = i

object JsonCursor:
  /** 8 bytes of an array as a long, the first one in the lowest bits. */
  private val Longs = java.lang.invoke.MethodHandles.byteArrayViewVarHandle(classOf[scala.Array[Long]], java.nio.ByteOrder.LITTLE_ENDIAN)

  private final val Ones  = 0x0101010101010101L
  private final val Highs = 0x8080808080808080L

  /** From just after the opening quote of a string, the position just after its closing quote,
    * escapes skipped, nothing validated. 8 bytes at a time (SWAR): in a long, a byte equal to `"`
    * or `\` becomes zero once xored with it, and `(x - 0x01...) & ~x & 0x80...` sets the high bit
    * of the first zero byte (bytes after it may be set too: only the lowest set bit is used).
    */
  private def skipString(bs: scala.Array[Byte], from: Int): Int =
    var i = from
    while i + 8 <= bs.length do
      val w: Long = Longs.get(bs, i)
      val q = w ^ 0x2222222222222222L // '"'
      val b = w ^ 0x5c5c5c5c5c5c5c5cL // '\\'
      val m = ((q - Ones) & ~q | (b - Ones) & ~b) & Highs
      if m == 0 then i += 8
      else
        i += java.lang.Long.numberOfTrailingZeros(m) >>> 3
        if bs(i) == '"' then return i + 1
        i += 2 // a backslash and the byte it escapes
    // the last bytes of the payload, one by one
    while bs(i) != '"' do i += (if bs(i) == '\\' then 2 else 1)
    i + 1

  // kinds of values: the order is the one of jq's type order (null < false < true < ...)
  final val Null          = 0
  final val False         = 1
  final val True          = 2
  final val Number        = 3
  final val String        = 4
  final val EscapedString = 5
  final val Array         = 6
  final val Object        = 7

  private val TrueBytes  = "true".getBytes(UTF_8)
  private val FalseBytes = "false".getBytes(UTF_8)
  private val NullBytes  = "null".getBytes(UTF_8)
  private val Pow10      = scala.Array.tabulate(23)(i => math.pow(10, i))

  private inline def isDigit(b: Byte): Boolean = b >= '0' && b <= '9'

  private inline def isDelimiter(b: Byte): Boolean =
    b == ',' || b == ':' || b == '}' || b == ']' || b == ' ' || b == '\n' || b == '\r' || b == '\t'

  private def hexValue(b: Byte): Int =
    if b >= '0' && b <= '9' then b - '0'
    else if b >= 'a' && b <= 'f' then b - 'a' + 10
    else if b >= 'A' && b <= 'F' then b - 'A' + 10
    else -1

  /** The value of a string with escapes, from its content (without quotes). */
  def unescape(bytes: scala.Array[Byte], start: Int, len: Int): java.lang.String =
    val sb  = java.lang.StringBuilder(len)
    val end = start + len
    var run = start // start of the current run without escapes
    var i   = start
    while i < end do
      if bytes(i) == '\\' then
        sb.append(java.lang.String(bytes, run, i - run, UTF_8))
        bytes(i + 1) match
          case 'b' => sb.append('\b'); i += 2
          case 'f' => sb.append('\f'); i += 2
          case 'n' => sb.append('\n'); i += 2
          case 'r' => sb.append('\r'); i += 2
          case 't' => sb.append('\t'); i += 2
          case 'u' =>
            var c = 0
            var k = 2
            while k < 6 do
              c = c * 16 + hexValue(bytes(i + k))
              k += 1
            sb.append(c.toChar)
            i += 6
          case c => sb.append(c.toChar); i += 2 // '"', '\\', '/'
        run = i
      else i += 1
    sb.append(java.lang.String(bytes, run, end - run, UTF_8))
    sb.toString

  /** The JSON view of a value already validated: with circe, as the reference decoder does. */
  def parse(bytes: scala.Array[Byte], start: Int, len: Int): Json =
    io.circe.jawn.parseByteBuffer(ByteBuffer.wrap(bytes, start, len)).fold(e => throw DecodeError(e.message, e), identity)
