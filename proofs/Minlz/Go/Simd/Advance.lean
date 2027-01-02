import Minlz.Go.Simd.Off
import Minlz.Go.Simd.Moves
/-! # The positions in the streams after some operations

`advance` counts parts of the streams, and adds the counts to the positions before them. -/
open Go2Lean Std.WP
namespace minlz
variable {d : simdChunk} {f g : Nat → UInt8}
theorem countP_part (p : UInt8 → Bool) {a m : Nat} (h : ∀ j, j < m → g j = f (a + j)) : (List.range (a + m)).countP (fun k => p (f k)) = (List.range a).countP (fun k => p (f k)) + (List.range m).countP fun k => p (g k) := by
  rw [List.range_add, List.countP_append, List.countP_map]
  congr 1
  exact List.countP_congr fun x hx => by simp only [Function.comp, h x (List.mem_range.1 hx)]
theorem sm_part (q : UInt8 → Nat) {a m : Nat} (h : ∀ j, j < m → g j = f (a + j)) : sm (fun k => q (f k)) (a + m) = sm (fun k => q (f k)) a + sm (fun k => q (g k)) m := by
  unfold sm
  rw [List.range_add, List.map_append, List.sum_append, List.map_map]
  congr 2
  exact List.map_congr_left fun x hx => by simp only [Function.comp, h x (List.mem_range.1 hx)]
theorem sum_part (q : UInt8 → Int) {a m : Nat} (h : ∀ j, j < m → g j = f (a + j)) :
    ((List.range (a + m)).map fun k => q (f k)).sum = ((List.range a).map fun k => q (f k)).sum + ((List.range m).map fun k => q (g k)).sum := by
  rw [List.range_add, List.map_append, List.sum_append, List.map_map]
  congr 2
  exact List.map_congr_left fun x hx => by simp only [Function.comp, h x (List.mem_range.1 hx)]
/-- How many matches of the first `i` operations have an escape, and how many bits their entries' numbers have. -/
def Ts (d : simdChunk) (i : Nat) : Nat := (List.range i).countP fun k => (d.tok.data[k]!).toNat / 4 = 33
def Us (d : simdChunk) (i : Nat) : Int := ((List.range i).map fun k => offBits (d.offc.data[k]!)).sum
theorem Gs_eq {i : Nat} : Gs d i = Ts d i + Es d (Ls d i) := rfl
theorem Bs_eq {i : Nat} : Bs d i = Us d (Os d i) + (Vs d i : Nat) := rfl
/-- The counts of the tokens `s` from operation `K` on. -/
theorem tok_part {s : Slice UInt8} {K : Nat} {out nLit nOff nEsc nEnt bits : Int64} (h : ∀ j : Nat, j < s.data.size → s.data[j]! = d.tok.data[K + j]!) (t : tokCounts s out nLit nOff nEsc) (e : entCounts s nEnt bits) :
    Ls d (K + s.data.size) = Ls d K + nLit.toInt ∧ Os d (K + s.data.size) = Os d K + nOff.toInt ∧ Ts d (K + s.data.size) = Ts d K + nEsc.toInt ∧ Vs d (K + s.data.size) = Vs d K + bits.toInt := by
  obtain ⟨-, t1, t2, t3⟩ := t; obtain ⟨-, e⟩ := e
  simp only [litsIn, offsIn, escsIn, entBitsIn, nat_len] at t1 t2 t3 e
  rw [t1, t2, t3, e]
  refine ⟨?_, ?_, ?_, ?_⟩
  · exact_mod_cast countP_part (f := fun k => d.tok.data[k]!) (g := fun k => s.data[k]!) (fun t => t.toNat / 2 % 2 = 1) h
  · exact_mod_cast countP_part (f := fun k => d.tok.data[k]!) (g := fun k => s.data[k]!) (fun t => t.toNat % 2 = 0 ∧ t.toNat < 136) h
  · exact_mod_cast countP_part (f := fun k => d.tok.data[k]!) (g := fun k => s.data[k]!) (fun t => t.toNat / 4 = 33) h
  · exact_mod_cast sm_part (f := fun k => d.tok.data[k]!) (g := fun k => s.data[k]!) (fun t => if 136 ≤ t.toNat then t.toNat / 4 - 34 else 0) h
/-- How many of the literal lengths `s` from number `K` on have an escape. -/
theorem ll_part {s : Slice UInt8} {K : Nat} {sum n : Int64} {ok : Bool} (h : ∀ j : Nat, j < s.data.size → s.data[j]! = d.ll.data[K + j]!) (l : lengths d.ll d.nLL) (z : (K + s.data.size : Int) ≤ d.nLL.toInt) (t : llCounts s sum n ok) :
    Es d (K + s.data.size) = Es d K + n.toInt := by
  obtain ⟨-, t1, t2⟩ := t
  have e := (t1 (t2 fun k hk => by rw [Int64.toInt_ofNat_of_lt s.size_lt] at hk; rw [h k (by omega)]; exact l _ (by omega))).2
  simp only [longIn, nat_len] at e
  rw [e]
  exact_mod_cast countP_part (f := fun k => d.ll.data[k]!) (g := fun k => s.data[k]!) (fun t => 32 < t.toNat) h
/-- How many raw bits the offset symbols `s` from number `K` on have. -/
theorem off_part {s : Slice UInt8} {K : Nat} {n : Int64} {ok : Bool} (h : ∀ j : Nat, j < s.data.size → s.data[j]! = d.offc.data[K + j]!) (l : symbols d.offc d.nOff) (z : (K + s.data.size : Int) ≤ d.nOff.toInt) (t : offCounts s n ok) :
    Us d (K + s.data.size) = Us d K + n.toInt := by
  have e := (t.1 (t.2 fun k hk => by rw [Int64.toInt_ofNat_of_lt s.size_lt] at hk; rw [h k (by omega)]; exact l _ (by omega))).2
  simp only [symBitsIn, nat_len] at e
  rw [e]
  exact sum_part (f := fun k => d.offc.data[k]!) (g := fun k => s.data[k]!) offBits h
theorem Us_nonneg {i : Nat} : 0 ≤ Us d i := by
  induction i with
  | zero => simp [Us]
  | succ i ih => unfold Us at *; rw [List.range_succ, List.map_append, List.sum_append]; have := offBits_le (d.offc.data[i]!); simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil]; omega
theorem Us_mono {i j : Nat} (l : i ≤ j) : Us d i ≤ Us d j := by
  induction l with
  | refl => exact Int.le_refl _
  | @step m _ ih => unfold Us at *; rw [List.range_succ, List.map_append, List.sum_append]; have := offBits_le (d.offc.data[m]!); simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil]; omega
theorem Es_mono {i j : Nat} (l : i ≤ j) : Es d i ≤ Es d j := mono (fun i => by rw [Es_succ]; omega) l
/-- What the first count says: how many literal lengths and offset symbols the operations `k` to `kk` use, and where they are. -/
theorem adv_tok {k kk : Int64} {cur : Slice Int64} {s : Slice UInt8} {out nLit nOff nEsc nEnt bits : Int64} {ok : Bool} (A : «at» (some d) k cur) (c : counted (some d)) (v : valid (some d))
    (h : ∀ j : Nat, j < s.data.size → s.data[j]! = d.tok.data[k.toInt.toNat + j]!) (k0 : 0 ≤ k.toInt) (k1 : k.toInt ≤ kk.toInt) (k2 : kk.toInt ≤ d.tok.data.size) (k3 : (d.tok.data.size : Int) ≤ 65535) (z : (s.data.size : Int) = kk.toInt - k.toInt)
    (T : tokens s → (ok = true ∧ tokCounts s out nLit nOff nEsc) ∧ entCounts s nEnt bits) :
    cur.data.size = 4 ∧ (cur.data[0]!).toInt = Ls d k.toInt.toNat ∧ (cur.data[1]!).toInt = Os d k.toInt.toNat ∧ (cur.data[2]!).toInt = Gs d k.toInt.toNat ∧ (cur.data[3]!).toInt = Bs d k.toInt.toNat ∧
    ((cur.data[0]!).toInt + nLit.toInt).bmod (2 ^ 64) = Ls d kk.toInt.toNat ∧ ((cur.data[1]!).toInt + nOff.toInt).bmod (2 ^ 64) = Os d kk.toInt.toNat ∧
    Ls d k.toInt.toNat ≤ Ls d kk.toInt.toNat ∧ Ls d kk.toInt.toNat ≤ d.nLL.toInt ∧ d.nLL.toInt ≤ d.ll.data.size ∧ (Ls d kk.toInt.toNat : Int) ≤ kk.toInt ∧
    Os d k.toInt.toNat ≤ Os d kk.toInt.toNat ∧ Os d kk.toInt.toNat ≤ d.nOff.toInt ∧ d.nOff.toInt ≤ d.offc.data.size ∧ (Os d kk.toInt.toNat : Int) ≤ kk.toInt ∧
    Ts d kk.toInt.toNat = Ts d k.toInt.toNat + nEsc.toInt ∧ Vs d kk.toInt.toNat = Vs d k.toInt.toNat + bits.toInt ∧ (Gs d kk.toInt.toNat : Int) < 9223372036854775808 ∧ Bs d kk.toInt.toNat < 9223372036854775808 := by
  obtain ⟨n1, n2, n3, n4, m1, m2, m3, -⟩ := ends c d.tok.size_lt
  obtain ⟨_, e, v, -⟩ := v; cases e
  obtain ⟨a0, a1, a2, a3, a4⟩ := A
  simp only [litsTo_eq, offsTo_eq, escsTo_eq, bitsTo_eq] at a1 a2 a3 a4
  have T := T fun j hj => by rw [h j hj]; exact v _ (by omega)
  obtain ⟨t1, t2, t3, t4⟩ := tok_part h T.1.2 T.2
  rw [show k.toInt.toNat + s.data.size = kk.toInt.toNat by omega] at t1 t2 t3 t4
  have l1 := Ls_mono (d := d) (show k.toInt.toNat ≤ kk.toInt.toNat by omega); have l2 := Ls_mono (d := d) (show kk.toInt.toNat ≤ d.tok.data.size by omega); have l3 := Ls_le (d := d) (i := kk.toInt.toNat)
  have o1 := Os_mono (d := d) (show k.toInt.toNat ≤ kk.toInt.toNat by omega); have o2 := Os_mono (d := d) (show kk.toInt.toNat ≤ d.tok.data.size by omega); have o3 := Os_le (d := d) (i := kk.toInt.toNat)
  have g2 := Gs_mono (d := d) (show kk.toInt.toNat ≤ d.tok.data.size by omega)
  have := d.esc.size_lt; have := Bs_le (d := d) (i := kk.toInt.toNat); have := d.tok.size_lt
  refine ⟨a0, a1, a2, a3, a4, ?_, ?_, l1, by omega, by omega, by omega, o1, by omega, by omega, by omega, t3, t4, by omega, by omega⟩
  · rw [bm (by omega) (by omega)]; omega
  · rw [bm (by omega) (by omega)]; omega
theorem Ts_mono {i j : Nat} (l : i ≤ j) : Ts d i ≤ Ts d j := mono (fun i => by simp only [Ts, countP_succ]; omega) l
theorem Vs_mono {i j : Nat} (l : i ≤ j) : Vs d i ≤ Vs d j := mono (fun i => by simp only [Vs, sm_succ]; omega) l
/-- The positions after operation `kk`, from what the other two counts say. -/
theorem adv_at {k kk : Int64} {cur : Slice Int64} {ll offc : Slice UInt8} {nLit nOff nEsc bits sum llEsc ob : Int64} {ok ok' : Bool} (v : valid (some d)) (le : k.toInt ≤ kk.toInt)
    (a1 : (cur.data[0]!).toInt = Ls d k.toInt.toNat) (a2 : (cur.data[1]!).toInt = Os d k.toInt.toNat) (a3 : (cur.data[2]!).toInt = Gs d k.toInt.toNat) (a4 : (cur.data[3]!).toInt = Bs d k.toInt.toNat)
    (b1 : ((cur.data[0]!).toInt + nLit.toInt).bmod (2 ^ 64) = Ls d kk.toInt.toNat) (b2 : ((cur.data[1]!).toInt + nOff.toInt).bmod (2 ^ 64) = Os d kk.toInt.toNat)
    (c1 : Ls d k.toInt.toNat ≤ Ls d kk.toInt.toNat) (c2 : Ls d kk.toInt.toNat ≤ d.nLL.toInt) (d1 : Os d k.toInt.toNat ≤ Os d kk.toInt.toNat) (d2 : Os d kk.toInt.toNat ≤ d.nOff.toInt)
    (e1 : Ts d kk.toInt.toNat = Ts d k.toInt.toNat + nEsc.toInt) (e2 : Vs d kk.toInt.toNat = Vs d k.toInt.toNat + bits.toInt) (e3 : (Gs d kk.toInt.toNat : Int) < 9223372036854775808) (e4 : Bs d kk.toInt.toNat < 9223372036854775808)
    (z1 : ll.data.size = Ls d kk.toInt.toNat - Ls d k.toInt.toNat) (p1 : ∀ j : Nat, j < ll.data.size → ll.data[j]! = d.ll.data[(cur.data[0]!).toInt.toNat + j]!) (l1 : llCounts ll sum llEsc ok)
    (z2 : offc.data.size = Os d kk.toInt.toNat - Os d k.toInt.toNat) (p2 : ∀ j : Nat, j < offc.data.size → offc.data[j]! = d.offc.data[(cur.data[1]!).toInt.toNat + j]!) (l2 : offCounts offc ob ok')
    {r : Slice Int64} (hr : r = Slice.ofList [cur.data[0]! + nLit, cur.data[1]! + nOff, cur.data[2]! + nEsc + llEsc, cur.data[3]! + ob + bits] (by simp)) : «at» (some d) kk r := by
  obtain ⟨_, e, -, v1, v2⟩ := v; cases e; subst hr
  rw [a1, Int.toNat_natCast] at p1; rw [a2, Int.toNat_natCast] at p2
  have E := ll_part p1 v1 (by omega) l1
  have U := off_part p2 v2 (by omega) l2
  rw [show Ls d k.toInt.toNat + ll.data.size = Ls d kk.toInt.toNat by omega] at E
  rw [show Os d k.toInt.toNat + offc.data.size = Os d kk.toInt.toNat by omega] at U
  have := Us_nonneg (d := d) (i := Os d k.toInt.toNat); have := Us_mono (d := d) d1; have := Es_mono (d := d) c1
  have := Ts_mono (d := d) (show k.toInt.toNat ≤ kk.toInt.toNat by omega); have := Vs_mono (d := d) (show k.toInt.toNat ≤ kk.toInt.toNat by omega)
  rw [Gs_eq] at a3 e3; rw [Bs_eq] at a4 e4
  refine ⟨rfl, ?_, ?_, ?_, ?_⟩
  · rw [litsTo_eq, ← b1]; exact Int64.toInt_add ..
  · rw [offsTo_eq, ← b2]; exact Int64.toInt_add ..
  · rw [escsTo_eq, Gs_eq]; refine (show (cur.data[2]! + nEsc + llEsc).toInt = _ from ?_)
    rw [Int64.toInt_add, Int64.toInt_add, bm (x := (cur.data[2]!).toInt + nEsc.toInt) (by omega) (by omega), bm (by omega) (by omega)]; omega
  · rw [bitsTo_eq, Bs_eq]; refine (show (cur.data[3]! + ob + bits).toInt = _ from ?_)
    rw [Int64.toInt_add, Int64.toInt_add, bm (x := (cur.data[3]!).toInt + ob.toInt) (by omega) (by omega), bm (by omega) (by omega)]; omega
set_option maxHeartbeats 4000000 in
theorem simdChunk.advance.correct : simdChunk.advance.spec := by
  intro c k kk cur
  vcgen [simdChunk.advance]
  all_goals go_norm
  all_goals go_split_ands
  all_goals try with_reducible assumption
  case vc1 => rintro rfl; obtain ⟨_, h, _⟩ := ‹minlz.counted none›; cases h
  all_goals try omega
  all_goals try (have S := (‹«at» _ _ _› : «at» _ _ _).1; omega)
  all_goals
    obtain ⟨S, a1, a2, a3, a4, b1, b2, c1, c2, c3, c4, d1, d2, d3, d4, e1, e2, e3, e4⟩ := adv_tok (by with_reducible assumption) (by with_reducible assumption) (by with_reducible assumption) (by with_reducible assumption) (by omega) (by omega) (by omega) (by omega) (by omega) (by with_reducible assumption)
    simp only [show Int.toNat 0 = 0 from rfl, show Int.toNat 1 = 1 from rfl, show Int.toNat 2 = 2 from rfl, show Int.toNat 3 = 3 from rfl] at *
    simp only [b1, b2] at *
    clear S b1 b2
    repeat (rename same _ _ => S; replace S : _ = _ := S; first | subst S | clear S)
  all_goals try omega
  all_goals
    rename ∀ k : Nat, _ = @ite UInt8 (_ ∧ _) _ _ _ => h
    rename Array.size _ = Array.size _ => z
    obtain rfl := splice_same z h (by assumption) (by omega) (by omega) (by omega)
    clear h z
    rename ∀ k : Nat, _ = @ite UInt8 (_ ∧ _) _ _ _ => h
    rename Array.size _ = Array.size _ => z
    obtain rfl := splice_same z h (by assumption) (by omega) (by omega) (by omega)
    clear h z
  all_goals try exact rfl
  all_goals
    obtain ⟨S, -, -, -, -, b1, b2, -⟩ := adv_tok (by with_reducible assumption) (by with_reducible assumption) (by with_reducible assumption) (by with_reducible assumption) (by omega) (by omega) (by omega) (by omega) (by omega) (by with_reducible assumption)
    rename llCounts _ _ _ _ => l1
    rename offCounts _ _ _ => l2
    exact adv_at (by with_reducible assumption) (by omega) a1 a2 a3 a4 b1 b2 c1 c2 d1 d2 e1 e2 e3 e4 (by omega) (by with_reducible assumption) l1 (by omega) (by with_reducible assumption) l2 rfl
go_spec simdChunk.advance.correct
end minlz
