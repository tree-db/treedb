/-
  Zero-Dependency Minimal JSON AST, Parser & Serializer (Pure Lean 4 Core)
  ========================================================================
  Used by `OracleMain.lean` (`treedb-lean-oracle` NDJSON server) and domain
  `handleOracle` handlers. Zero external dependencies; compiles cleanly under
  `warningAsError = true`.
-/

namespace TreeDBProofs
namespace OracleJSON

inductive Json where
  | null
  | bool (b : Bool)
  | num (n : Int)
  | float (raw : String)
  | str (s : String)
  | arr (items : List Json)
  | obj (fields : List (String × Json))
  deriving Repr, BEq

def Json.getObjVal? : Json → String → Option Json
  | .obj fields, key => (fields.find? (fun p => p.1 == key)).map Prod.snd
  | _, _ => none

def Json.getStr? : Json → Option String
  | .str s => some s
  | _ => none

def Json.getInt? : Json → Option Int
  | .num n => some n
  | _ => none

def Json.getNat? : Json → Option Nat
  | .num n => if n ≥ 0 then some n.toNat else none
  | _ => none

def Json.getBool? : Json → Option Bool
  | .bool b => some b
  | _ => none

def Json.getArr? : Json → Option (List Json)
  | .arr xs => some xs
  | _ => none

def Json.getObj? : Json → Option (List (String × Json))
  | .obj fs => some fs
  | _ => none

private def hexDigit (n : Nat) : Char :=
  if n < 10 then Char.ofNat ('0'.toNat + n)
  else Char.ofNat ('a'.toNat + (n - 10))

private def escapeChar (c : Char) : String :=
  match c with
  | '"'  => "\\\""
  | '\\' => "\\\\"
  | '\n' => "\\n"
  | '\r' => "\\r"
  | '\t' => "\\t"
  | _ =>
    let code := c.toNat
    if code == 8 then "\\b"
    else if code == 12 then "\\f"
    else if code < 0x20 then
      let hi := hexDigit ((code / 16) % 16)
      let lo := hexDigit (code % 16)
      String.mk ['\\', 'u', '0', '0', hi, lo]
    else
      String.singleton c

def escapeString (s : String) : String :=
  s.foldl (fun acc c => acc ++ escapeChar c) ""

partial def Json.render : Json → String
  | .null => "null"
  | .bool true => "true"
  | .bool false => "false"
  | .num n => toString n
  | .float raw => raw
  | .str s => "\"" ++ escapeString s ++ "\""
  | .arr items => Id.run do
      let mut out := "["
      let mut first := true
      for x in items do
        if !first then
          out := out ++ ","
        first := false
        out := out ++ x.render
      return out ++ "]"
  | .obj fields => Id.run do
      let mut out := "{"
      let mut first := true
      for (k, v) in fields do
        if !first then
          out := out ++ ","
        first := false
        out := out ++ "\"" ++ escapeString k ++ "\":" ++ v.render
      return out ++ "}"

instance : ToString Json where
  toString := Json.render

private structure ParserState where
  src : String
  pos : String.Pos

private def isWs (c : Char) : Bool :=
  c == ' ' || c == '\t' || c == '\r' || c == '\n'

private partial def skipWs (st : ParserState) : ParserState :=
  if st.src.atEnd st.pos then st
  else if isWs (st.src.get st.pos) then
    skipWs { st with pos := st.src.next st.pos }
  else st

private def peek? (st : ParserState) : Option Char :=
  if st.src.atEnd st.pos then none
  else some (st.src.get st.pos)

private def advance (st : ParserState) : ParserState :=
  { st with pos := st.src.next st.pos }

private def hexVal? (c : Char) : Option Nat :=
  if '0' ≤ c && c ≤ '9' then some (c.toNat - '0'.toNat)
  else if 'a' ≤ c && c ≤ 'f' then some (10 + c.toNat - 'a'.toNat)
  else if 'A' ≤ c && c ≤ 'F' then some (10 + c.toNat - 'A'.toNat)
  else none

private def parseHex4 (st : ParserState) : Except String (Nat × ParserState) := do
  let mut acc : Nat := 0
  let mut cur := st
  for _ in [0:4] do
    match peek? cur with
    | none => throw "unexpected EOF in \\uXXXX escape"
    | some c =>
      match hexVal? c with
      | none => throw s!"invalid hex digit '{c}' in \\uXXXX escape"
      | some v =>
        acc := acc * 16 + v
        cur := advance cur
  return (acc, cur)

private partial def parseStringChars (st : ParserState) (acc : List Char) :
    Except String (String × ParserState) := do
  match peek? st with
  | none => throw "unterminated string literal"
  | some '"' => return (String.mk acc.reverse, advance st)
  | some '\\' =>
    let st1 := advance st
    match peek? st1 with
    | none => throw "unterminated escape sequence"
    | some '"'  => parseStringChars (advance st1) ('"' :: acc)
    | some '\\' => parseStringChars (advance st1) ('\\' :: acc)
    | some '/'  => parseStringChars (advance st1) ('/' :: acc)
    | some 'b'  => parseStringChars (advance st1) (Char.ofNat 8 :: acc)
    | some 'f'  => parseStringChars (advance st1) (Char.ofNat 12 :: acc)
    | some 'n'  => parseStringChars (advance st1) ('\n' :: acc)
    | some 'r'  => parseStringChars (advance st1) ('\r' :: acc)
    | some 't'  => parseStringChars (advance st1) ('\t' :: acc)
    | some 'u'  =>
      let (code, st2) ← parseHex4 (advance st1)
      if 0xD800 ≤ code && code ≤ 0xDBFF then
        match peek? st2 with
        | some '\\' =>
          let st3 := advance st2
          match peek? st3 with
          | some 'u' =>
            let (lo, st4) ← parseHex4 (advance st3)
            if 0xDC00 ≤ lo && lo ≤ 0xDFFF then
              let scalar := 0x10000 + ((code - 0xD800) * 0x400) + (lo - 0xDC00)
              parseStringChars st4 (Char.ofNat scalar :: acc)
            else
              throw "invalid low surrogate after high surrogate in string literal"
          | _ => throw "expected \\u low surrogate after high surrogate in string literal"
        | _ => throw "unpaired high surrogate in string literal"
      else if 0xDC00 ≤ code && code ≤ 0xDFFF then
        throw "unpaired low surrogate in string literal"
      else
        parseStringChars st2 (Char.ofNat code :: acc)
    | some c => throw s!"invalid escape sequence '\\{c}'"
  | some c =>
    if c.toNat < 0x20 then
      throw "unescaped control character in string literal"
    parseStringChars (advance st) (c :: acc)

private def parseString (st : ParserState) : Except String (String × ParserState) := do
  match peek? st with
  | some '"' => parseStringChars (advance st) []
  | _ => throw "expected '\"'"

private def expectLiteral (st : ParserState) (lit : String) : Except String ParserState := do
  let mut cur := st
  for c in lit.data do
    match peek? cur with
    | some got =>
      if got != c then
        throw s!"expected '{lit}'"
      cur := advance cur
    | none => throw s!"unexpected EOF while expecting '{lit}'"
  return cur

private partial def parseDigits (st : ParserState) (acc : Nat) (count : Nat) :
    (Nat × Nat × ParserState) :=
  match peek? st with
  | some c =>
    if '0' ≤ c && c ≤ '9' then
      parseDigits (advance st) (acc * 10 + (c.toNat - '0'.toNat)) (count + 1)
    else
      (acc, count, st)
  | none => (acc, count, st)

private def parseNumber (st : ParserState) : Except String (Json × ParserState) := do
  let startPos := st.pos
  let (neg, st1) :=
    match peek? st with
    | some '-' => (true, advance st)
    | _ => (false, st)
  let (mag, st2) ←
    match peek? st1 with
    | some '0' =>
      let afterZero := advance st1
      match peek? afterZero with
      | some c =>
        if '0' ≤ c && c ≤ '9' then
          throw "leading zero not allowed in JSON number"
        else
          pure (0, afterZero)
      | none => pure (0, afterZero)
    | some c =>
      if '1' ≤ c && c ≤ '9' then
        let (m, _, nextSt) := parseDigits st1 0 0
        pure (m, nextSt)
      else
        throw "expected integer digit"
    | none => throw "expected integer digit"
  let mut cur := st2
  let mut isFloat := false
  if peek? cur == some '.' then
    isFloat := true
    let (_, fracCount, stFrac) := parseDigits (advance cur) 0 0
    if fracCount == 0 then
      throw "expected digit after decimal point"
    cur := stFrac
  match peek? cur with
  | some 'e' | some 'E' =>
    isFloat := true
    let stExp0 := advance cur
    let stExp1 :=
      match peek? stExp0 with
      | some '+' | some '-' => advance stExp0
      | _ => stExp0
    let (_, expCount, stExp2) := parseDigits stExp1 0 0
    if expCount == 0 then
      throw "expected digit in exponent"
    cur := stExp2
  | _ => pure ()
  if isFloat || (neg && mag == 0) then
    return (.float (st.src.extract startPos cur.pos), cur)
  else
    let val : Int := if neg then -(Int.ofNat mag) else Int.ofNat mag
    return (.num val, cur)

mutual
  private partial def parseValue (depth : Nat) (st : ParserState) : Except String (Json × ParserState) := do
    if depth == 0 then
      throw "JSON nesting depth exceeded"
    let st := skipWs st
    match peek? st with
    | none => throw "unexpected EOF while parsing JSON value"
    | some 'n' =>
      let st1 ← expectLiteral st "null"
      return (.null, st1)
    | some 't' =>
      let st1 ← expectLiteral st "true"
      return (.bool true, st1)
    | some 'f' =>
      let st1 ← expectLiteral st "false"
      return (.bool false, st1)
    | some '"' =>
      let (s, st1) ← parseString st
      return (.str s, st1)
    | some '[' =>
      parseArray (depth - 1) (advance st)
    | some '{' =>
      parseObject (depth - 1) (advance st)
    | some c =>
      if c == '-' || ('0' ≤ c && c ≤ '9') then
        parseNumber st
      else
        throw s!"unexpected character '{c}' in JSON"

  private partial def parseArray (depth : Nat) (st : ParserState) : Except String (Json × ParserState) := do
    let st := skipWs st
    match peek? st with
    | some ']' => return (.arr [], advance st)
    | _ => parseArrayItems depth st []

  private partial def parseArrayItems (depth : Nat) (st : ParserState) (acc : List Json) :
      Except String (Json × ParserState) := do
    let (v, st1) ← parseValue depth st
    let st2 := skipWs st1
    match peek? st2 with
    | some ',' => parseArrayItems depth (advance st2) (v :: acc)
    | some ']' => return (.arr (v :: acc).reverse, advance st2)
    | _ => throw "expected ',' or ']' in JSON array"

  private partial def parseObject (depth : Nat) (st : ParserState) : Except String (Json × ParserState) := do
    let st := skipWs st
    match peek? st with
    | some '}' => return (.obj [], advance st)
    | _ => parseObjectFields depth st []

  private partial def parseObjectFields (depth : Nat) (st : ParserState) (acc : List (String × Json)) :
      Except String (Json × ParserState) := do
    let st := skipWs st
    let (k, st1) ← parseString st
    if acc.any (fun p => p.1 == k) then
      throw s!"duplicate JSON object key '{k}'"
    let st2 := skipWs st1
    match peek? st2 with
    | some ':' =>
      let (v, st3) ← parseValue depth (advance st2)
      let st4 := skipWs st3
      match peek? st4 with
      | some ',' => parseObjectFields depth (advance st4) ((k, v) :: acc)
      | some '}' => return (.obj ((k, v) :: acc).reverse, advance st4)
      | _ => throw "expected ',' or '}' in JSON object"
    | _ => throw "expected ':' after JSON object key"
end

def defaultMaxDepth : Nat := 128

def parse (input : String) : Except String Json := do
  let (val, st) ← parseValue defaultMaxDepth { src := input, pos := ⟨0⟩ }
  let st := skipWs st
  if !st.src.atEnd st.pos then
    throw "trailing characters after JSON value"
  return val

end OracleJSON
end TreeDBProofs
