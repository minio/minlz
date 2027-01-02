import Minlz.Embed
import Minlz.Encode.Better.Code
import Minlz.Omega
/-! One proof for all listings of the better level, with a phrase book or without. -/
namespace Minlz.Encode.Better
open Lean in
/-- A theorem `n : P v a` for every `v`, with one proof that is checked for one listing at a time. Lean keeps about 700 MB for each listing of a long proof
until the file ends, so that each CPU has its own file. -/
macro "each_case " n:ident a:ident " : " P:ident " := " "by " t:tacticSeq : command => do
  let a' := mkIdent (`Minlz.Asm.Arch ++ a.getId)
  let mut cs := #[]
  let mut ns := #[]
  for v in [`s, `b, `m, `l, `x] do
    let i := mkIdent (n.getId ++ v)
    cs := cs.push (← `(theorem $i : $P $(mkIdent (`Minlz.Encode.Better.V ++ v)) $a' := by $t))
    ns := ns.push i
  cs := cs.push (← `(theorem $n {v} : $P v $a' := by
    cases v
    $[exact $ns]*))
  return ⟨mkNullNode cs⟩
end Minlz.Encode.Better
