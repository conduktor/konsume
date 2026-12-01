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

  /** The values of the fields used, and how to fill their slots: slots from `first` on. */
  final class Plan(val penv: Map[Path, PVal], val slots: Int, val fill: Frame => Unit)

  /** @param schemaId
    *   the value of `schema_id` for every record of this program: an Avro program is built for
    *   one writer schema, a JSON value has none
    */
  def plan(used: Map[RecordField, Demand], first: Int, schemaId: Json, key: Any => Json): Plan =
    var next  = first
    def slot(): Int = { next += 1; next - 1 }
    var fills = List.empty[Frame => Unit]
    def long(get: Frame => Long): PVal =
      val s = slot()
      fills ::= (f => f.nums(s) = get(f))
      PVal.PLong(s)
    val penv = used.toList.flatMap { (field, d) =>
      val v = field match
        case RecordField.Topic     => topic(slot(), slot(), fill => fills ::= fill)
        case RecordField.Partition => long(_.record.partition.toLong)
        case RecordField.Offset    => long(_.record.offset)
        case RecordField.Timestamp => long(_.record.timestamp)
        case RecordField.Size      => long(_.bytes.length.toLong)
        case RecordField.SchemaId  => PVal.PStatic(schemaId)
        case RecordField.Headers   => null // below
        case RecordField.HeadersAll =>
          val s = slot()
          fills ::= (f => f.refs(s) = konsume.Headers.all(f.record.headers))
          PVal.PAny(s)
        case RecordField.Key =>
          val s = slot()
          fills ::= (f => f.refs(s) = key(f.record.key)) // throws DecodeError: the record is skipped
          PVal.PAny(s)
        case RecordField.KeySize =>
          // a long, or null for a null key: a choice on slot `isNull`, nothing allocated
          val (isNull, s) = (slot(), slot())
          fills ::= { f =>
            val n = konsume.Keys.length(f.record.key)
            f.nums(isNull) = if n < 0 then 0L else 1L
            f.nums(s) = n.toLong
          }
          PVal.PChoice(isNull, Vector(PVal.PStatic(Json.Null), PVal.PLong(s)))
        case RecordField.Value     => throw IllegalArgumentException("value is the root of the payload")
      if field == RecordField.Headers then headers(d, () => slot(), fill => fills ::= fill)
      else derived(v, List(Step.Of(field)), d)
    }.toMap
    val all = fills.toArray
    Plan(penv, next - first, f =>
      var i = 0
      while i < all.length do
        all(i)(f)
        i += 1)

  /** The topic as a JSON string, in `refs(json)`, built again only when it changes (`refs(name)`:
    * the topic it was built from): a batch nearly always has one topic.
    */
  private def topic(json: Int, name: Int, addFill: (Frame => Unit) => Unit): PVal =
    addFill { f =>
      val t = f.record.topic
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
      addFill(f => f.refs(s) = konsume.Headers.get(f.record.headers, name))
      derived(PVal.PAny(s), root :+ Step.Key(name), cd)
    }.flatten.toMap
    val others = d.children.filter((step, _) => !step.isInstanceOf[Step.Key])
    if !d.asValue && !d.length && others.isEmpty then byName
    else
      val s = slot()
      addFill(f => f.refs(s) = konsume.Headers.json(f.record.headers))
      byName ++ derived(PVal.PAny(s), root, d.copy(children = others))

  /** The paths used at and below `prefix`: below a field of the record, on its JSON view. */
  private def derived(v: PVal, prefix: Path, d: Demand): Map[Path, PVal] =
    (if d.asValue || d.length then Map(prefix -> v) else Map.empty) ++
      d.children.flatMap((n, cd) => derived(PVal.PField(v, n), prefix :+ n, cd))
