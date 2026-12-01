package konsume.jq

import io.circe.Json
import io.circe.parser.parse

object Corpus:

  val programs: List[String] = List(
    ".",
    ".name",
    ".a.b",
    """.["name"]""",
    ".items[0]",
    ".items[-1]",
    ".items[]",
    ".items[] | select(. > 1)",
    "select(.age > 30)",
    """select(.age >= 30 and .country == "FR")""",
    """select(.age < 18 or .country != "FR")""",
    """select(.name | test("^jo"))""",
    """select(.name | startswith("jo"))""",
    """select(.name | endswith("ne"))""",
    """select(.name | test(.country))""",
    ".name | length",
    ".items | length",
    "length",
    "select((.tags | length) > 1)",
    "select(.age == null)",
    "select(.age != null)",
    "select(.active)",
    "select(.active == false)",
    "select(.active | not)",
    "select(.active == true | not)",
    """.age > "a"""",
    ".age < null",
    ".age >= false",
    "select(.missing.deep == null)",
    ".items[] > 1",
    "true and (.items[] > 1)",
    ".active and (.items[] > 1)",
    ".active or (.items[] > 1)",
    "select(.items[] > 1)",
    "select(.items[] > 1) | .name",
    "1 == 1",
    """"a" < "b"""",
    "null < false",
    "select(false)",
    "select(true and .active)",
    "select(false or .active)",
    ".age == 42.0",
    ".score > 1.5",
    """select(.name > "jo")""",
    ".tags[0] | test(\"a\")",
    "(.age > 18) == .active",
    ".tags == .items",
    "empty",
    "select(.items[] == 5 and .country == \"FR\")",
    "(.items[] > 1) and (.items[] > 2)",
    // array construction
    "[]", "[.items[]]", "[.items[] | select(. > 1)]", "[.name]", "[.missing]", "[.items[]] | length", "[.tags[]][0]",
    "[.items[] | [.]]", "[empty]", "[.a.b]", "select([.items[] | select(. > 1)] | length > 1)", "select([.items[]] == [.items[]])", "[.[]]", "[.items[]] | .[1]",
    // keys
    "keys", ".items | keys", ".name | keys", ".missing | keys", "keys | length", "[.[] | keys]", "keys[0]",
    "select(keys[0] == \"active\")", ".user | keys",
    // has
    "has(\"name\")", "has(\"missing\")", "select(has(\"age\"))", ".items | has(0)", ".items | has(2)", ".items | has(3)",
    ".items | has(-1)", ".items | has(1.5)", ".items | has(-0.5)", ".items | has(-1.5)", ".items | has(1e10)", ".items | has(\"a\")", "has(0)", ".name | has(\"a\")", ".missing | has(\"a\")",
    "has(.name)", "select(has(\"user\") and (.user | has(\"age\")))", "has(.items[])", ".items | has(.[])", "has(null)",
    // contains
    ".name | contains(\"oh\")", ".name | contains(\"\")", "select(.name | contains(\"j\"))", ".items | contains([1])",
    ".items | contains([[1]])", ".tags | contains([\"a\"])", "[.] | contains([.user])", "[.user] | contains([.user])",
    "contains(.)", ".user | contains(.user)", ".age | contains(42)", ".age | contains(\"42\")", ".active | contains(true)",
    ".active | contains(false)", ".missing | contains(null)", "contains([])", ".items | contains([.items[0]])",
    ".name | contains(.country)", "[.name] | contains([.name])", "[.items] | contains([[3]])", ".items | contains([\"1\"])", "[.] | contains([.items])",
    // any, all
    ".items | any", ".items | all", ".tags | any", "[] | any", "[] | all", "any(empty; .)", "all(empty; .)", "any", "all",
    ".missing | any", "[.items[] | . > 1] | any", "any(.items[]; . > 2)", "all(.items[]; . > 0)", ".items | any(. > 2)",
    ".items | all(. > 2)", "select(.items | any(. == 3))", "select(all(.tags[]; startswith(\"a\")))",
    "any(.items[]; . == 1 or .x == 1)", "all(.items[]; . != 1 and .x == 1)", "any(.items[]; .x == 1)",
    "any(.items[]; any(.; . > 2))", "all(.[]; . != null)", "any(.tags[]; . == .)", "select(any(.items[]; . > 2) and .age > 18)",
    ".items[] | select(any(.; . > 1))", "any(.items[]; empty)", "all(.items[]; empty)",
    // comma
    ".name, .age", ".items[], .name", "[.name, .age]", ".tags | contains([\"a\", \"b\"])", "select(.country == (\"FR\", \"US\"))",
    "(.name, .age) | length", ".items[], .tags[]", ".name, .name", "1, empty, 2", "(1, 2), 3", "[.items[], .age]",
    "select(.missing, .age)", "[.items[] | (., .)]", ".items[] | (. , 10) | select(. > 2)", "any(.items[], .age; . > 40)",
    "[.age, .score] | any(. > 2)", ".name, (.items | length), .tags[0]", "select((.age, .score) > 20)",
    // objects
    "{}", "{name}", "{name, age}", "{n: .name, a: .age}", "{\"a b\": .name}", "{\"name\"}", "{(.name): 1}", "{(.age): 1}",
    "{a: 1, b: 2, a: 3}", "{a: .items[]}", "{a: .items[], b: .tags[]}", "{a: (1, 2), b: (3, 4)}", "{(\"x\", \"y\"): (1, 2)}",
    "{a: .items | length}", "{a: (.age > 18)}", "{a: {b: .name}}", "[{a: 1}, {b: .name}]", "{a: 1,}", "{true: 1, and: 2, select: 3}",
    "{a: .missing.x}", "{a: .name.x}", "{name} | .name", "select({a: .age} | .a > 18)", "{a: empty}", "{a: .items[] | select(. > 1)}",
    ".items[] | {v: ., n: 1}", "{user, items: [.items[] | select(. > 1)]}", "{(.country): .name}"
  )

  val inputs: List[Json] = List(
    """{"name":"john","age":42,"country":"FR","active":true,"items":[1,2,3],"tags":["a","b"],"score":2.5}""",
    """{"name":"jane","age":17,"country":"US","active":false,"items":[],"tags":[],"score":1}""",
    """{"name":"joe","age":30,"country":"FR","items":[5],"tags":["x"]}""",
    """{"name":"émile","age":null,"country":null,"active":null}""",
    // keys sorted by code point: U+FF5E before U+1F600, the other way round in UTF-16
    """{"b":1,"a":2,"Z":3,"é":4,"😀":5,"～":6,"aa":7,"":8}""",
    """{"name":"jo","age":"42","country":"j"}""",
    """{"a":{"b":1},"items":"notarray","name":3}""",
    """{}""",
    "null",
    "42",
    "\"str\"",
    "[1,2]"
  ).map(s => parse(s).fold(throw _, identity))

  /** All outputs, or None when the program fails on this input. */
  def interpret(program: Jq, input: Json): Option[Vector[Json]] =
    try Some(Interpreter.all(program, input))
    catch case _: JqError => None
