import Minlz.Encode.Phrase
/-! What an entry of the phrase book would cost. The number that this leaves decides only whether an encoder takes the entry, and either way is right. So all that is
said here is what stays as it was. -/
namespace Minlz.Encode.Cost
open Minlz.Asm
variable {v : Sh} {a : Arch} {W : World} {P : St → Prop}
/-- What the routine leaves alone. -/
@[reducible] def keep (v : Sh) (a : Arch) : List R :=
  [.ax, .bx, .dx, .si, .di, .r10, .r11, .r12, .r13, .r14, .r15, .bp, .t1, .t2, .f1, .f2, .f3, .g 0, .g 1, .g 2, .g 3, .g 4, .g 5, .g 6, .g 7, .g 8, .g 9, .g 10, .g 11, .g 12, .g 13] ++
  match v, a with | _, .amd64 => [.f0, .f4] | .a, .arm64 => [.cx, .f0] | .b, .arm64 => [.cx] | .c, .arm64 => [.cx, .f0, .f4]
/-- Where the number of the entry is at the end as well. -/
@[reducible] def also : Sh → Arch → R | _, .amd64 => .cx | .b, .arm64 => .f0 | _, .arm64 => .f1
def Ends (P : St → Prop) (v : Sh) (a : Arch) (s : St) : Prop := ∀ t, Same (keep v a) s t → t.m = s.m → t.get (also v a) = s.get (Phrase.num a) → P t

theorem exit_ok {s t : St} (E : Ends P v a s) (h : Same (keep v a) s t) (m : t.m = s.m) (n : t.get (also v a) = s.get (Phrase.num a)) :
    Run (code v a) W P (code v a .exit) t := by
  cases v <;> cases a <;> exact .ret (E t h m n)
theorem lits {s0 : St} (E : Ends P v a s0) (s : St) (h : Same (keep v a) s0 s) (m : s.m = s0.m) (n : s.get (also v a) = s0.get (Phrase.num a)) :
    Run (code v a) W P (code v a .lits) s := by
  cases v <;> cases a <;>
  · uc; xs; xj c
    · exact exit_ok E (h.trans (by same)) m n
    xs; xj c
    · exact exit_ok E (h.trans (by same)) m n
    xs; xj c
    · exact exit_ok E (h.trans (by same)) m n
    xs; xj c
    · exact exit_ok E (h.trans (by same)) m n
    xs; exact .jmp (exit_ok E (h.trans (by same)) m n)
theorem unfused {s0 : St} (E : Ends P v a s0) (s : St) (h : Same (keep v a) s0 s) (m : s.m = s0.m) (n : s.get (also v a) = s0.get (Phrase.num a)) :
    Run (code v a) W P (code v a .unfused) s := by
  cases v <;> cases a <;>
  · uc; xs; xj c
    · exact lits E _ (h.trans (by same)) m n
    xs; exact .jmp (lits E _ (h.trans (by same)) m n)
theorem run (v : Sh) (a : Arch) (s : St) (E : Ends P v a s) : Run (code v a) W P (code v a .start) s := by
  cases v <;> cases a <;>
  · uc; xs; xj c
    · exact unfused E _ (by same) rfl rfl
    xs; xj c
    · exact unfused E _ (by same) rfl rfl
    xs; xj c
    · exact exit_ok E (by same) rfl rfl
    xs; exact .jmp (exit_ok E (by same) rfl rfl)
end Minlz.Encode.Cost
