import Minlz.Encode.Memory
import Minlz.Encode.Lit
import Minlz.Encode.Rep
/-! The calls of the routines: what each leaves of what holds between the steps of an encoder. -/
namespace Minlz.Encode
open Minlz.Asm
set_option maxHeartbeats 1000000
variable {W : World} {src b : Bytes} {w N B e last : Nat} {m m' : Nat → Byte}

/-! ### Copies of the routines -/
/-! No routine writes a slot. -/
theorem Lit.spares (v : Lit.Sh) (a : Arch) : ∀ l, (Lit.code v a l).all (Ln.spares R.slot) = true := by cases v <;> cases a <;> spares
theorem LitEnd.spares (v : LitEnd.Sh) (a : Arch) : ∀ l, (LitEnd.code v a l).all (Ln.spares R.slot) = true := by cases v <;> cases a <;> spares
theorem MatchLen.spares (a : Arch) : ∀ l, (MatchLen.code a l).all (Ln.spares R.slot) = true := by cases a <;> spares
theorem Rep.spares (a : Arch) : ∀ l, (Rep.code a l).all (Ln.spares R.slot) = true := by cases a <;> spares
theorem Copy.spares (v : Copy.Sh) (a : Arch) : ∀ l, (Copy.code v a l).all (Ln.spares R.slot) = true := by cases v <;> cases a <;> spares

section
variable {L : Type} {code : L → List (Ln L)} {ρ : Ren} {Q : St → Prop} {a : Arch}
theorem Lit.call {v : Lit.Sh} {f : Lit.Lab → L} (C : Emb (Lit.code v a) code f ρ .exit) (E : Env W src w N) (hw : 0 < w) {n : Nat} (h x : Nat) (hx : v.pad ≤ x) (s : St) (hD : s.get (ρ.to .cx) = D)
    (H : Blk W src w N s.m B D e last) (hS : s.get (ρ.to (base a)) = W.slo + e) (hn : s.get (ρ.to .si) = n) (h1 : 1 ≤ n)
    (big : (v.big = true ∧ h = 4) ∨ (n < 65566 ∧ h = 3)) (hi : D + h + max n x ≤ W.hi) (hr : e + n ≤ src.length) (hr' : e + x ≤ src.length)
    (k : ∀ u : St, Same ((keep a).map ρ.to) s u → Blk W src w N u.m B (u.get (ρ.to .cx)) (e + n) last → u.get (ρ.to .cx) ≤ D + n + h → Slots ρ.to s u → Run code W Q (code (f .exit)) u) :
    Run code W Q (code (f .start)) s := by
  have ⟨e1, e2, e3, e4, e5, e6, e7, e8, e9, e10, _, _⟩ := E
  have lo := H.lo
  have c1 : ∀ s : St, (s.ren ρ.to).cx = s.get (ρ.to .cx) := fun _ => rfl
  have hl := litB_length (n := n) (h := h) (by omega)
  refine C.calls (Lit.spares v a) .start (fun h => nomatch h) s (P := fun v => Same (keep a) (s.ren ρ.to) v ∧ v.cx = D + (litB n).length + n ∧
    Wrote W s.m v.m D (litB n ++ stretch s.m (W.slo + e) n))
    (Lit.run v a (S := W.slo + e) (h := h) hx _ ((get_ren _ _ _).trans hS) (by first | exact hn | exact (get_ren _ _ _).trans hn)
      (by rw [c1, hD]; exact ⟨lo, hi, ⟨hl, by omega⟩, by omega, h1, by omega, by omega, by omega, by omega⟩) (big.imp And.left And.left)
      fun t h1 h2 h3 => ⟨h1, by rw [h2, c1, hD], by rw [c1, hD] at h3; exact h3⟩) fun u ⟨p1, h2, h3⟩ sl => ?_
  rw [c1] at h2
  refine k u p1.ren ?_ (by omega) sl
  obtain ⟨b, g, d, m⟩ := H
  rw [m.stretch rfl hr] at h3
  exact ⟨_, g.lit h1 (by omega) hr, by simp only [List.length_append, List.length_take, List.length_drop]; omega, m.wrote E hw d h3⟩
theorem LitEnd.call {v : LitEnd.Sh} {f : LitEnd.Lab → L} (C : Emb (LitEnd.code v a) code f ρ .exit) (E : Env W src w N) (hw : 0 < w) {n : Nat} (h : Nat) (s : St) (hD : s.get (ρ.to .cx) = D)
    (H : Blk W src w N s.m B D e last) (hS : s.get (ρ.to (base a)) = W.slo + e) (hn : s.get (ρ.to (num v)) = n) (h1 : 1 ≤ n)
    (big : (v.big = true ∧ h = 4) ∨ (n < 65566 ∧ h = 3)) (hi : D + h + n ≤ W.hi) (hr : e + n ≤ src.length) 
    (k : ∀ u : St, Same (keep.map ρ.to) s u → Blk W src w N u.m B (u.get (ρ.to .cx)) (e + n) last → u.get (ρ.to .cx) ≤ D + n + h → Slots ρ.to s u → Run code W Q (code (f .exit)) u) :
    Run code W Q (code (f .start)) s := by
  have ⟨e1, e2, e3, e4, e5, e6, e7, e8, e9, e10, _, _⟩ := E
  have lo := H.lo
  have c1 : ∀ s : St, (s.ren ρ.to).cx = s.get (ρ.to .cx) := fun _ => rfl
  have hl := litB_length (n := n) (h := h) (by omega)
  refine C.calls (LitEnd.spares v a) .start (fun h => nomatch h) s (P := fun v => Same keep (s.ren ρ.to) v ∧ v.cx = D + (litB n).length + n ∧
    Wrote W s.m v.m D (litB n ++ stretch s.m (W.slo + e) n))
    (LitEnd.run v a (S := W.slo + e) (h := h) _ ((get_ren _ _ _).trans hS) (by first | exact hn | exact (get_ren _ _ _).trans hn)
      (by rw [c1, hD]; exact ⟨lo, hi, ⟨hl, by omega⟩, by omega, h1, by omega, by omega, by omega, by omega⟩) (big.imp And.left And.left)
      fun t h1 h2 h3 => ⟨h1, by rw [h2, c1, hD], by rw [c1, hD] at h3; exact h3⟩) fun u ⟨p1, h2, h3⟩ sl => ?_
  rw [c1] at h2
  refine k u p1.ren ?_ (by omega) sl
  obtain ⟨b, g, d, m⟩ := H
  rw [m.stretch rfl hr] at h3
  exact ⟨_, g.lit h1 (by omega) hr, by simp only [List.length_append, List.length_take, List.length_drop]; omega, m.wrote E hw d h3⟩
theorem MatchLen.call {f : MatchLen.Lab → L} (C : Emb (MatchLen.code a) code f ρ .exit) (E : Env W src w N) (x y off n : Nat) (s : St)
    (H : Blk W src w N s.m B D e last) (h9 : s.get (ρ.to .r9) = W.slo + x) (hsi : s.get (ρ.to .si) = W.slo + y) (h8 : s.get (ρ.to .r8) = n)
    (hx : x + n ≤ src.length) (hy : y + off = x)
    (k : ∀ u : St, Same (keep.map ρ.to) s u → u.m = s.m → Rpt src x off (u.get (ρ.to .r11)) → u.get (ρ.to .r11) ≤ n →
      (∀ j, j ≤ n → Rpt src x off j → j ≤ u.get (ρ.to .r11)) → Slots ρ.to s u → Run code W Q (code (f .exit)) u) :
    Run code W Q (code (f .start)) s := by
  have ⟨e1, e2, e3, e4, e5, e6, e7, e8, e9, e10, _, _⟩ := E
  refine C.calls (MatchLen.spares a) .start (fun h => nomatch h) s (P := fun v => Same keep (s.ren ρ.to) v ∧ v.m = s.m ∧
    At W s.m (W.slo + x) (W.slo + y) n v.r11 ∧ Cap 1 (n - v.r11) s.m (W.slo + x + v.r11) (W.slo + y + v.r11))
    (MatchLen.run a _ h9 hsi h8 ⟨fun a w _ _ => .inr (.inl (by omega)), fun a w _ _ => .inr (.inl (by omega)), by omega, by omega, by omega, fun i hi => by omega⟩
      fun t h1 h2 h3 h4 => ⟨h1, h2, h3, h4⟩) fun u ⟨h1, h2, h3, h4⟩ sl => ?_
  obtain ⟨b, g, d, m⟩ := H
  refine k u h1.ren h2 (m.at_eq h3 hx hy) h3.le (fun j hj q => ?_) sl
  have l : (u.ren ρ.to).r11 = u.get (ρ.to .r11) := rfl
  rw [← l]
  refine Nat.le_of_not_lt fun c => ?_
  rcases h4 with h4 | ⟨i, h4, h5⟩
  · omega
  · obtain rfl : i = 0 := by omega
    refine h5 ?_
    rw [Nat.add_zero, Nat.add_zero, Nat.add_assoc, Nat.add_assoc, m.src _ (by omega), m.src _ (by omega), q _ c]
    congr 1; omega
theorem Rep.call {f : Rep.Lab → L} (C : Emb (Rep.code a) code f ρ .exit) (E : Env W src w N) (hw : 0 < w) {n : Nat} (s : St) (hD : s.get (ρ.to .cx) = D)
    (H : Blk W src w N s.m B D e last) (nb : (∀ K, K ∈ W.bks → K = none) ∨ n < 26 ∨ 30 ≤ n) (hn : s.get (ρ.to .si) = n) (h1 : 1 ≤ n) (hi : D + 5 ≤ W.hi) (hr : e + n ≤ src.length)
    (o : last ≤ e) (q : Rpt src e last n)
    (k : ∀ u : St, Same (keep.map ρ.to) s u → Blk W src w N u.m B (u.get (ρ.to .cx)) (e + n) last → u.get (ρ.to .cx) ≤ D + 4 → Slots ρ.to s u → Run code W Q (code (f .exit)) u) :
    Run code W Q (code (f .start)) s := by
  have ⟨e1, e2, e3, e4, e5, e6, e7, e8, e9, e10, _, _⟩ := E
  have lo := H.lo
  have c1 : ∀ s : St, (s.ren ρ.to).cx = s.get (ρ.to .cx) := fun _ => rfl
  have hl := repB_length (n := n)
  refine C.calls (Rep.spares a) .start (fun h => nomatch h) s (P := fun v => Same keep (s.ren ρ.to) v ∧ v.cx = D + (repB n).length ∧
    Wrote W s.m v.m D (repB n))
    (Rep.run a _ (by exact hn) h1 (by omega) (by rw [c1, hD]; exact lo) (by rw [c1, hD]; exact hi) (by omega)
      fun t h1 h2 h3 => ⟨h1, by rw [h2, c1, hD], by rw [c1, hD] at h3; exact h3⟩) fun u ⟨p1, h2, h3⟩ sl => ?_
  rw [c1] at h2
  refine k u p1.ren ?_ (by omega) sl
  obtain ⟨b, g, d, m⟩ := H
  exact ⟨_, g.rep nb h1 (by omega) hr o q, by simp only [List.length_append]; omega, m.wrote E hw d h3⟩
theorem Copy.call {v : Copy.Sh} {f : Copy.Lab → L} (C : Emb (Copy.code v a) code f ρ .exit) (E : Env W src w N) (hw : 0 < w) {n : Nat} (o : Nat) (s : St)
    (hD : s.get (ρ.to .cx) = D) (H : Blk W src w N s.m B D e last) (hn : s.get (ρ.to .r11) = n) (ho : s.get (ρ.to .si) = o) (h1 : 4 ≤ n) (hi : D + 8 ≤ W.hi)
    (hr : e + n ≤ src.length) (o0 : 0 < o) (o1 : o ≤ e) (o2 : o < 2162688) (far : v.far = true ∨ o < 65600) (q : Rpt src e o n)
    (k : ∀ u : St, Same (keep.map ρ.to) s u → Blk W src w N u.m B (u.get (ρ.to .cx)) (e + n) o → u.get (ρ.to .cx) ≤ D + 7 → Slots ρ.to s u → Run code W Q (code (f .exit)) u) :
    Run code W Q (code (f .start)) s := by
  have ⟨e1, e2, e3, e4, e5, e6, e7, e8, e9, e10, _, _⟩ := E
  have lo := H.lo
  have c1 : ∀ s : St, (s.ren ρ.to).cx = s.get (ρ.to .cx) := fun _ => rfl
  have hl := copyB_length (off := o) (n := n)
  refine C.calls (Copy.spares v a) .start (fun h => nomatch h) s (P := fun v => Same keep (s.ren ρ.to) v ∧ v.cx = D + (copyB o n).length ∧
    Wrote W s.m v.m D (copyB o n))
    (Copy.run v a _ (by exact hn) (by exact ho) h1 (by omega) o0 o2 far (by rw [c1, hD]; exact lo) (by rw [c1, hD]; exact hi) (by omega)
      fun t h1 h2 h3 => ⟨h1, by rw [h2, c1, hD], by rw [c1, hD] at h3; exact h3⟩) fun u ⟨p1, h2, h3⟩ sl => ?_
  rw [c1] at h2
  refine k u p1.ren ?_ (by omega) sl
  obtain ⟨b, g, d, m⟩ := H
  exact ⟨_, g.copy h1 (by omega) hr o0 o1 o2 q, by simp only [List.length_append]; omega, m.wrote E hw d h3⟩
end
end Minlz.Encode
