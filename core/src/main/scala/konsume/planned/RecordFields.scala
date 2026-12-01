package konsume.planned

import io.circe.Json
import konsume.jq.RecordField

/** The fields of the record other than its value (`topic`, `partition`, `offset`, `timestamp`,
  * `size`, `schema_id`), for the planned engine of any format: each one used gets a path of its
  * own (`Step.Of(field)`), and its value a slot of the frame, filled from the record before the
  * program runs. The program sees them as any path read into slots: `partition == 3` is compared
  * as a long, with no `Json` built.
  */
private[planned] object RecordFields:

  /** The values of the fields used, how to fill their slots (slots from `first` on), and the
    * walk of `headers_all[]`.
    */
  final class Plan(val penv: Map[Path, PVal], val slots: Int, val fill: Frame => Unit, val walks: Map[Path, Walk])

  val HeadersAll: Path = List(Step.Of(RecordField.HeadersAll))

  /** @param schemaId
    *   the value of `schema_id` for every record of this program: an Avro program is built for
    *   one writer schema, a JSON value has none
    */
  def plan(used: Map[RecordField, Demand], first: Int, schemaId: Json, key: Any => Json): Plan =
    var next  = first
    def slot(): Int = { next += 1; next - 1 }
    var fills = List.empty[Frame => Unit]
    var walks = Map.empty[Path, Walk]
    def long(get: Frame => Long): PVal =
      val s = slot()
      fills ::= (f => f.nums(s) = get(f))
      PVal.PLong(s)
    val penv = used.toList.flatMap { (field, d) =>
      val v = field match
        case RecordField.Topic     => topic(slot(), slot(), fill => fills ::= fill)
        case RecordField.Partition => long(f => f.kr.partition(f.record).toLong)
        case RecordField.Offset    => long(f => f.kr.offset(f.record))
        case RecordField.Timestamp => long(f => f.kr.timestamp(f.record))
        case RecordField.Size      => long(_.bytes.length.toLong)
        case RecordField.SchemaId  => PVal.PStatic(schemaId)
        case RecordField.Headers   => null // below
        case RecordField.HeadersAll => null // below
        case RecordField.Key =>
          val s = slot()
          fills ::= (f => f.refs(s) = key(f.kr.key(f.record))) // throws DecodeError: the record is skipped
          PVal.PAny(s)
        case RecordField.KeySize =>
          // a long, or null for a null key: a choice on slot `isNull`, nothing allocated
          val (isNull, s) = (slot(), slot())
          fills ::= { f =>
            val n = konsume.Keys.length(f.kr.key(f.record))
            f.nums(isNull) = if n < 0 then 0L else 1L
            f.nums(s) = n.toLong
          }
          PVal.PChoice(isNull, Vector(PVal.PStatic(Json.Null), PVal.PLong(s)))
        case RecordField.Value     => throw IllegalArgumentException("value is the root of the payload")
      if field == RecordField.Headers then headers(d, () => slot(), fill => fills ::= fill)
      else if field == RecordField.HeadersAll then
        val (env, walk) = headersAll(d, () => slot(), fill => fills ::= fill)
        walks ++= walk.map(HeadersAll -> _)
        env
      else derived(v, List(Step.Of(field)), d)
    }.toMap
    val all = fills.toArray
    Plan(penv, next - first, f =>
      var i = 0
      while i < all.length do
        all(i)(f)
        i += 1, walks)

  /** The topic as a JSON string, in `refs(json)`, built again only when it changes (`refs(name)`:
    * the topic it was built from): a batch nearly always has one topic.
    */
  private def topic(json: Int, name: Int, addFill: (Frame => Unit) => Unit): PVal =
    addFill { f =>
      val t = f.kr.topic(f.record)
      if f.refs(name) ne t then
        f.refs(json) = Json.fromString(t)
        f.refs(name) = t
    }
    PVal.PAny(json)

  /** `headers.name`: the value of the last header of that name, looked up alone, without the
    * JSON view of all of them, built only when used (`headers`, `headers | length`, `headers[0]`).
    */
  private def headers(d: Demand, slot: () => Int, addFill: (Frame => Unit) => Unit): Map[Path, PVal] =
    val root = List(Step.Of(RecordField.Headers))
    val byName = d.children.toList.collect { case (Step.Key(name), cd) =>
      val s = slot()
      addFill(f => f.refs(s) = header(f, name))
      derived(PVal.PAny(s), root :+ Step.Key(name), cd)
    }.flatten.toMap
    val others = d.children.filter((step, _) => !step.isInstanceOf[Step.Key])
    if !d.asValue && !d.length && others.isEmpty then byName
    else
      val s = slot()
      addFill(f => f.refs(s) = headersJson(f))
      byName ++ derived(PVal.PAny(s), root, d.copy(children = others))

  /** `headers_all`: walked header by header when iterated (`headers_all[]`, `headers_all |
    * any(...)`), each one's `.key` and `.value` in slots, without the JSON view of all of them;
    * that view built only when used whole (`headers_all | length`, `headers_all[0]`).
    */
  private def headersAll(d: Demand, slot: () => Int, addFill: (Frame => Unit) => Unit): (Map[Path, PVal], Option[Walk]) =
    val whole = d.copy(children = d.children - Step.Each)
    val wholeEnv =
      if !whole.asValue && !whole.length && whole.children.isEmpty then Map.empty
      else
        val s = slot()
        addFill(f => f.refs(s) = headersAllJson(f))
        derived(PVal.PAny(s), HeadersAll, whole)
    d.children.get(Step.Each) match
      case None => (wholeEnv, None)
      case Some(e) =>
        val at = HeadersAll :+ Step.Each
        def slotFor(name: String): Int = if e.children.contains(Step.Key(name)) then slot() else -1
        val (key, value) = (slotFor("key"), slotFor("value"))
        val others  = e.children -- List(Step.Key("key"), Step.Key("value"))
        val element = if e.asValue || e.length || others.nonEmpty then slot() else -1
        val names   = slot() // the frame's cache of header names as JSON strings
        val env =
          (if key >= 0 then derived(PVal.PAny(key), at :+ Step.Key("key"), e.children(Step.Key("key"))) else Map.empty) ++
            (if value >= 0 then derived(PVal.PAny(value), at :+ Step.Key("value"), e.children(Step.Key("value"))) else Map.empty) ++
            (if element >= 0 then derived(PVal.PAny(element), at, e.copy(children = others)) else Map.empty)
        (wholeEnv ++ env, Some(HeadersWalk(key, value, element, names, Undecoded(at))))

  /** Walks the headers of the record, for the program: each one's key, value, or whole object in
    * its slot (-1: not used), then passed to `body`.
    */
  private final class HeadersWalk(key: Int, value: Int, element: Int, names: Int, at: Undecoded) extends Walk:
    def apply(f: Frame, body: Sink): Boolean =
      val n = f.headerCount
      var i = 0
      while i < n do
        if key >= 0 then f.refs(key) = name(f, f.headerName(i))
        if value >= 0 then f.refs(value) = konsume.Headers.value(f.headerValue(i))
        if element >= 0 then f.refs(element) = headerObject(f, i)
        body(f, at)
        i += 1
      true

    /** The name as a JSON string, from the frame's cache: names come back from record to record. */
    private def name(f: Frame, n: String): Json =
      var cache = f.refs(names).asInstanceOf[java.util.HashMap[String, Json]]
      if cache == null then
        cache = java.util.HashMap[String, Json]()
        f.refs(names) = cache
      var j = cache.get(n)
      if j == null then
        if cache.size >= 1024 then cache.clear() // names that do not come back: kept bounded
        j = Json.fromString(n)
        cache.put(n, j)
      j

    def hold(f: Frame, element: Json): Unit = throw IllegalStateException("internal error: the headers are always walked")

  // the JSON views of the headers, read through the frame (see Headers for their shape)

  /** The value of the last header named `name`, null if there is none. */
  private def header(f: Frame, name: String): Json =
    var i = f.headerCount - 1
    while i >= 0 && f.headerName(i) != name do i -= 1
    if i < 0 then Json.Null else konsume.Headers.value(f.headerValue(i))

  private def headersJson(f: Frame): Json =
    Json.fromFields(Vector.tabulate(f.headerCount)(i => f.headerName(i) -> konsume.Headers.value(f.headerValue(i))))

  private def headerObject(f: Frame, i: Int): Json =
    Json.obj("key" -> Json.fromString(f.headerName(i)), "value" -> konsume.Headers.value(f.headerValue(i)))

  private def headersAllJson(f: Frame): Json = Json.fromValues(Vector.tabulate(f.headerCount)(headerObject(f, _)))

  /** The paths used at and below `prefix`: below a field of the record, on its JSON view. */
  private def derived(v: PVal, prefix: Path, d: Demand): Map[Path, PVal] =
    (if d.asValue || d.length then Map(prefix -> v) else Map.empty) ++
      d.children.flatMap((n, cd) => derived(PVal.PField(v, n), prefix :+ n, cd))
