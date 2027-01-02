import Minlz.Embed
import Minlz.Simd.AVX512.Code
import Minlz.Simd.AMD64.Check
/-! The loops with AVX-512 begin with the check for room that those with AVX2 have. -/
namespace Minlz.Simd.AVX512
open Minlz.Asm

/-- The labels of the check, and of what comes after it. -/
def lab : AMD64.Lab → Lab
  | .entry => .entry | .fits => .fits | .refuse => .refuse | .split => .split | .splitloop => .splitloop | .splitlit => .splitlit | .splitoff => .splitoff
  | .splitnext => .splitnext | .splitdone => .splitdone | .firstok => .firstok | .first => .first | .headdone => .headdone | .head => .head
  | .headloop => .headloop | .headlit => .headlit | .headoff => .headoff | .headnext => .headnext | _ => .start
theorem chk {f d : Bool} {e : Esc} : AMD64.Chk (code true f d e) lab f d (e != .no) := fun l h => by
  cases f <;> cases d <;> cases e <;> cases l <;> first | rfl | exact absurd h (by decide)
end Minlz.Simd.AVX512
