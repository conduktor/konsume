package konsume.jq

import io.circe.Json
import Jq.*

class ParserSuite extends munit.FunSuite:

  private def ok(src: String, expected: Jq)(using munit.Location): Unit =
    assertEquals(Parser.parse(src), Right(expected))

  test("paths") {
    ok(".", Identity)
    ok(".a", Field(Identity, "a"))
    ok(".a.b", Field(Field(Identity, "a"), "b"))
    ok(""".["a b"]""", Field(Identity, "a b"))
    ok(""".a."b"""", Field(Field(Identity, "a"), "b"))
    ok(".a[0]", Index(Field(Identity, "a"), 0))
    ok(".[-1]", Index(Identity, -1))
    ok(".a[]", Iterate(Field(Identity, "a")))
    ok(".a.[]", Iterate(Field(Identity, "a")))
  }

  test("fields of the record: builtins, paths below them") {
    RecordField.values.foreach(f => ok(f.builtin, RecordValue(f)))
    ok("value.user.age", Field(Field(RecordValue(RecordField.Value), "user"), "age"))
    ok("partition == 3", Compare(CmpOp.Eq, RecordValue(RecordField.Partition), Literal(Json.fromLong(3))))
    ok(".a[] | value[0]", Pipe(Iterate(Field(Identity, "a")), Index(RecordValue(RecordField.Value), 0)))
    assert(Parser.parse("schemaId").isLeft)
  }

  test("any, all: 0, 1 or 2 arguments") {
    ok("any", Any(Iterate(Identity), Identity))
    ok("all(. > 1)", All(Iterate(Identity), Compare(CmpOp.Gt, Identity, Literal(Json.fromLong(1)))))
    ok("any(.a[]; .b)", Any(Iterate(Field(Identity, "a")), Field(Identity, "b")))
    assert(Parser.parse("any(.a; .b; .c)").isLeft)
  }

  test("comma: between | and or") {
    ok(".a, .b", Comma(Field(Identity, "a"), Field(Identity, "b")))
    ok(".a, .b | .c", Pipe(Comma(Field(Identity, "a"), Field(Identity, "b")), Field(Identity, "c")))
    ok(".a or .b, .c", Comma(Or(Field(Identity, "a"), Field(Identity, "b")), Field(Identity, "c")))
    ok("1, 2, 3", Comma(Comma(Literal(Json.fromLong(1)), Literal(Json.fromLong(2))), Literal(Json.fromLong(3))))
  }

  test("objects") {
    def lit(s: String) = Literal(Json.fromString(s))
    ok("{}", Construct(Nil))
    ok("{a}", Construct(List(lit("a") -> Field(Identity, "a"))))
    ok("""{a: 1, "b c": .x | .y, (.k): .v,}""", Construct(List(
      lit("a") -> Literal(Json.fromLong(1)), lit("b c") -> Pipe(Field(Identity, "x"), Field(Identity, "y")),
      Field(Identity, "k") -> Field(Identity, "v"))))
    assert(Parser.parse("{a: .x == 1}").isLeft) // as in jq: parentheses needed
    assert(Parser.parse("{1: 2}").isLeft)
  }

  test("array construction") {
    ok("[]", Literal(Json.arr()))
    ok("[.a[]]", Collect(Iterate(Field(Identity, "a"))))
    ok("[.a][0]", Index(Collect(Field(Identity, "a")), 0))
  }

  test("literals") {
    ok("42", Literal(Json.fromLong(42)))
    ok("-1.5", Literal(Json.fromDoubleOrNull(-1.5)))
    ok(""""a\"é"""", Literal(Json.fromString("a\"é")))
    ok("null", Literal(Json.Null))
  }

  test("precedence: | < or < and < comparison") {
    ok(
      ".a | .b == 1 or .c and not",
      Pipe(
        Field(Identity, "a"),
        Or(Compare(CmpOp.Eq, Field(Identity, "b"), Literal(Json.fromLong(1))), And(Field(Identity, "c"), Not))
      )
    )
  }

  test("builtins") {
    ok("""select(.name | test("^a"))""", Select(Pipe(Field(Identity, "name"), Test(Literal(Json.fromString("^a"))))))
    ok("length", Length)
  }

  test("errors") {
    assert(Parser.parse(".a ==").isLeft)
    assert(Parser.parse("map(.a)").isLeft)
    assert(Parser.parse(""""abc""").isLeft)
    assert(Parser.parse(".a )").isLeft)
  }
