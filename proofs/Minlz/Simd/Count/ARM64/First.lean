import Minlz.Embed
import Minlz.Simd.Count.Load
import Minlz.Simd.Count.ARM64.Rows
import Minlz.Simd.Count.ARM64.RecordCode
/-! The first row of a stream, of the bytes that are left over after the last whole row: two loads that overlap, put together in two
registers of 8 bytes, with the byte 1 in the other places if the function wants that. -/
namespace Minlz.Simd.Count.ARM64.Record
open Minlz.Asm Minlz.Simd
set_option linter.unusedSimpArgs false

/-! ### The loads -/
/-- What loading changes. -/
structure Tmp (s t : St) : Prop where
  ax : t.ax = s.ax
  cx : t.cx = s.cx
  si : t.si = s.si
  di : t.di = s.di
  r8 : t.r8 = s.r8
  r9 : t.r9 = s.r9
  f2 : t.f2 = s.f2
  g : t.g = s.g
  v : t.v = s.v
  m : t.m = s.m
  rt : t.rt = s.rt
theorem Tmp.trans {s t u : St} (h : Tmp s t) (k : Tmp t u) : Tmp s u :=
  ⟨k.ax.trans h.ax, k.cx.trans h.cx, k.si.trans h.si, k.di.trans h.di, k.r8.trans h.r8, k.r9.trans h.r9, k.f2.trans h.f2, k.g.trans h.g, k.v.trans h.v, k.m.trans h.m, k.rt.trans h.rt⟩
def load1 : List I := [.ld 1 .r11 ⟨.bx, none, 0, 0, .x1⟩, .shr .q .r13 (.g 0) 1, .ld 1 .r14 ⟨.bx, some .r13, 0, 0, .x1⟩, .shl .q .r13 .r13 3, .shlv .r14 .r14 .r13, .orq .r11 .r11 (.r .r14),
  .sub .r13 (.g 0) (.i 1), .ld 1 .r14 ⟨.bx, some .r13, 0, 0, .x1⟩, .shl .q .r13 .r13 3, .shlv .r14 .r14 .r13, .orq .r11 .r11 (.r .r14), .mov .q .r12 (.i 0)]
def load4 : List I := [.ld 4 .r11 ⟨.bx, none, 0, 0, .x1⟩, .sub .r13 (.g 0) (.i 4), .ld 4 .r14 ⟨.bx, some .r13, 0, 0, .x1⟩, .shl .q .r13 .r13 3, .shlv .r14 .r14 .r13, .orq .r11 .r11 (.r .r14), .mov .q .r12 (.i 0)]
def load8 : List I := [.ld 8 .r11 ⟨.bx, none, 0, 0, .x1⟩, .sub .r13 (.g 0) (.i 8), .ld 8 .r12 ⟨.bx, some .r13, 0, 0, .x1⟩, .mov .q .r14 (.i 7), .sub .r14 .r14 (.r .r13), .shl .q .r14 .r14 3, .shrv .r12 .r12 .r14, .shr .q .r12 .r12 8]
/-- The byte 1 in the places that are left, of the lower register and of the higher one. -/
def fillL : List I := [.mov .q .r12 (.i 72340172838076673), .shl .q .r13 (.g 0) 3, .shlv .r13 .r12 .r13, .orq .r11 .r11 (.r .r13)]
def fillH : List I := [.mov .q .r14 (.i 72340172838076673), .shl .q .r13 (.g 0) 3, .shlv .r13 .r14 .r13, .orq .r12 .r12 (.r .r13)]

variable {W : World} {Q : St → Prop} {code : Lab → List (Ln Lab)} {c : List (Ln Lab)} {s : St} {a r : Nat}
theorem load1_ok (bx : s.bx = a) (g0 : s.g 0 = r) (lo : W.slo ≤ a) (hi : a + r ≤ W.shi) (top : a + r < 281474976710656) (h : 1 ≤ r) (h' : r < 4)
    (k : ∀ t, Tmp s t → Loaded s.m a r 0 t.r11 t.r12 → Run code W Q c t) : Run code W Q (load1.map .i ++ c) s := by
  simp only [load1, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
  xs
  exact k _ (by constructor <;> rfl) (by dsimp only; rw [bx, g0]; exact loaded1 h h' (by omega) (by omega))
theorem load4_ok (bx : s.bx = a) (g0 : s.g 0 = r) (lo : W.slo ≤ a) (hi : a + r ≤ W.shi) (top : a + r < 281474976710656) (h : 4 ≤ r) (h' : r < 8)
    (k : ∀ t, Tmp s t → Loaded s.m a r 0 t.r11 t.r12 → Run code W Q c t) : Run code W Q (load4.map .i ++ c) s := by
  simp only [load4, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
  xs
  exact k _ (by constructor <;> rfl) (by dsimp only; rw [bx, g0]; exact loaded4 h h' (by omega))
theorem load8_ok (bx : s.bx = a) (g0 : s.g 0 = r) (lo : W.slo ≤ a) (hi : a + r ≤ W.shi) (top : a + r < 281474976710656) (h : 8 ≤ r) (h' : r < 16)
    (k : ∀ t, Tmp s t → Loaded s.m a r 0 t.r11 t.r12 → Run code W Q c t) : Run code W Q (load8.map .i ++ c) s := by
  simp only [load8, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
  xs
  exact k _ (by constructor <;> rfl) (by dsimp only; rw [bx, g0]; exact loaded8 h h' (by omega))
theorem fillL_ok (g0 : s.g 0 = r) (h : r < 8) {m : Nat → Byte} (l : Loaded m a r 0 s.r11 s.r12)
    (k : ∀ t, Tmp s t → Loaded m a r 1 t.r11 t.r12 → Run code W Q c t) : Run code W Q (fillL.map .i ++ c) s := by
  simp only [fillL, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
  xs
  exact k _ (by constructor <;> rfl) (by dsimp only; rw [g0]; exact l.fillL h (by omega))
theorem fillH_ok (g0 : s.g 0 = r) (h : 8 ≤ r) (h' : r < 16) {m : Nat → Byte} (l : Loaded m a r 0 s.r11 s.r12)
    (k : ∀ t, Tmp s t → Loaded m a r 1 t.r11 t.r12 → Run code W Q c t) : Run code W Q (fillH.map .i ++ c) s := by
  simp only [fillH, List.map_cons, List.map_nil, List.cons_append, List.nil_append]
  xs
  exact k _ (by constructor <;> rfl) (by dsimp only; rw [g0]; exact l.fillH h h' (by omega))
end Minlz.Simd.Count.ARM64.Record
