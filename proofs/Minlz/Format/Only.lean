import Minlz.Format.Block
/-! `read` finds nothing but what a block can be read as. So comparing it with Go's decoder tests the definitions in `Minlz/TCB/Format`: a format that no block has would also have one reading at most. -/
namespace Minlz.Fmt
open Minlz.Block (Byte Book)

/-- A table that a decoder can use. -/
def Lens.Ok (t : Lens) : Prop := Complete 11 ((List.range 256).map t) ∨ ∃ v, Single t v
/-- The dictionary has only such tables. -/
def Dict.Ok (d : Dict) : Prop := ∀ k, ∀ t ∈ d.tables k, t.Ok
theorem varint_split {l v r} (h : varint l = some (v, r)) {n m} (e : v = 8 * n + m) : ∃ a, Varint a (8 * n + m) ∧ l = a ++ r := e ▸ varint_some h
theorem Entry.of {ent ts k cur n recs data xs cur' r d} (hc : ∀ t, cur = some t → t.Ok) (ht : ∀ t ∈ ts, t.Ok) (h : readEntry ent ts k cur n recs data = some (xs, cur', r, d)) :
    ∃ rec s, recs = rec ++ r ∧ data = s ++ d ∧ Entry ent ts k cur rec s xs cur' ∧ ∀ t, cur' = some t → t.Ok := by
  simp only [readEntry, Option.bind_eq_some_iff] at h
  obtain ⟨⟨v, q⟩, hv, h⟩ := h
  dsimp only at h
  split at h
  · cases h
  have l : (data.take (v / 8)).length = v / 8 := by simp; omega
  have cut : data = data.take (v / 8) ++ data.drop (v / 8) := (List.take_append_drop ..).symm
  obtain ⟨a, av, rfl⟩ := varint_split hv (n := (data.take (v / 8)).length) (m := v % 8) (by omega)
  split at h
  · cases h
    rename_i z; rw [z] at av
    exact ⟨a, _, rfl, cut, .plain av, hc⟩
  split at h
  · simp only [Option.bind_eq_some_iff, Option.map_eq_some_iff] at h
    obtain ⟨t, c, ys, w, e⟩ := h; cases e
    rename_i z; rw [z] at av
    exact ⟨a, _, rfl, cut, .current c av ((coded_iff (hc t c)).1 w).1, hc⟩
  split at h
  · simp only [Option.bind_eq_some_iff, Option.map_eq_some_iff] at h
    obtain ⟨t, c, ys, w, e⟩ := h; cases e
    rename_i z
    have g := ht t (List.mem_of_getElem? c)
    rw [show v % 8 = k.fromDict + (v % 8 - k.fromDict) by omega] at av
    exact ⟨a, _, rfl, cut, .dict c (by omega) av ((coded_iff g).1 w).1, hc⟩
  · simp only [Option.bind_eq_some_iff, Option.map_eq_some_iff] at h
    obtain ⟨⟨t, q'⟩, c, ys, w, e⟩ := h; cases e
    obtain ⟨b, rfl, s, g⟩ := of_readTable c
    exact ⟨a ++ b, _, (List.append_assoc ..).symm, cut, .new av s g ((coded_iff g.code).1 w).1, fun u e => by cases e; exact g.code⟩
theorem Record.of {ent d limit cur recs data c cur' r s} (hd : d.Ok) (hc : ∀ k t, cur k = some t → t.Ok) (h : readRecord ent d limit cur recs data = some (c, cur', r, s)) :
    ∃ rec a, recs = rec ++ r ∧ data = a ++ s ∧ Record ent d limit cur rec a c cur' ∧ ∀ k t, cur' k = some t → t.Ok := by
  cases recs with
  | nil => cases h
  | cons flags recs =>
  simp only [readRecord] at h
  split at h
  · cases h
  simp only [Option.bind_eq_some_iff] at h
  obtain ⟨⟨tok, t1, q1, s1⟩, e1, h⟩ := h
  dsimp only at h; split at h
  · cases h
  rename_i c1
  simp only [Option.bind_eq_some_iff] at h
  obtain ⟨⟨ll, t2, q2, s2⟩, e2, h⟩ := h
  dsimp only at h; split at h
  · cases h
  rename_i c2
  simp only [Option.bind_eq_some_iff] at h
  obtain ⟨⟨sym, t3, q3, s3⟩, e3, h⟩ := h
  dsimp only at h; split at h
  · cases h
  rename_i c3
  simp only [Option.bind_eq_some_iff] at h
  obtain ⟨⟨esc, t4, q4, s4⟩, e4, h⟩ := h
  dsimp only at h; split at h
  · cases h
  rename_i c4
  simp only [Option.bind_eq_some_iff] at h
  obtain ⟨⟨v, q5⟩, e5, h⟩ := h
  dsimp only at h; split at h
  · cases h
  rename_i c5
  cases h
  simp only [not_or, Classical.not_not] at c1 c2 c3 c4 c5
  obtain ⟨r1, d1, rfl, rfl, f1, o1⟩ := Entry.of (hc _) (hd _) e1
  obtain ⟨r2, d2, rfl, rfl, f2, o2⟩ := Entry.of (hc _) (hd _) e2
  obtain ⟨r3, d3, rfl, rfl, f3, o3⟩ := Entry.of (hc _) (hd _) e3
  obtain ⟨r4, d4, rfl, rfl, f4, o4⟩ := Entry.of (hc _) (hd _) e4
  obtain ⟨r5, f5, rfl⟩ := varint_some e5
  have l : (s4.take (nRaw tok sym)).length = nRaw tok sym := by simp; omega
  have cut : s4 = s4.take (nRaw tok sym) ++ s4.drop (nRaw tok sym) := (List.take_append_drop ..).symm
  refine ⟨flags :: (r1 ++ r2 ++ r3 ++ r4 ++ r5), d1 ++ d2 ++ d3 ++ d4 ++ s4.take (nRaw tok sym), by simp, by simp,
    .mk (c := ⟨flags, tok, ll, sym, esc, s4.take (nRaw tok sym)⟩) (by simp only; omega) f1 f2 f3 f4 (by rw [l, ← c5.1]; exact f5) (by simp only; omega) (by simp only; omega) c1.2.2 c2.2 c3.2 c2.1 c3.1 c4 l, ?_⟩
  intro k t; cases k
  · exact o1 t
  · exact o2 t
  · exact o3 t
  · exact o4 t
  · exact hc _ t
theorem Records.of {ent d limit} (hd : d.Ok) {n cur recs data cs} (hc : ∀ k t, cur k = some t → t.Ok) (h : readRecords ent d limit n cur recs data = some cs) : Records ent d limit cur recs data cs := by
  induction n generalizing cur recs data cs with
  | zero => cases recs with
    | nil => simp only [readRecords] at h; split at h
             · cases h; subst data; exact .nil
             · cases h
    | cons => cases h
  | succ n ih => cases recs with
    | nil => simp only [readRecords] at h; split at h
             · cases h; subst data; exact .nil
             · cases h
    | cons b recs =>
      simp only [readRecords, Option.bind_eq_some_iff, Option.map_eq_some_iff] at h
      obtain ⟨⟨c, cur', r, s⟩, e, cs', h, rfl⟩ := h
      obtain ⟨rec, a, e', rfl, g, o⟩ := Record.of hd hc e
      rw [e']; exact .cons g (ih o h)
theorem Literals.of {ent d} (hd : d.Ok) {n cur recs data ls} (hc : ∀ t, cur = some t → t.Ok) (h : readLiterals ent d n cur recs data = some ls) : Literals ent d cur recs data ls := by
  induction n generalizing cur recs data ls with
  | zero => cases recs with
    | nil => simp only [readLiterals] at h; split at h
             · cases h; subst data; exact .nil
             · cases h
    | cons => cases h
  | succ n ih => cases recs with
    | nil => simp only [readLiterals] at h; split at h
             · cases h; subst data; exact .nil
             · cases h
    | cons b recs =>
      simp only [readLiterals, Option.bind_eq_some_iff] at h
      obtain ⟨⟨l, cur', r, s⟩, e, h⟩ := h
      dsimp only at h; split at h
      · cases h
      simp only [Option.map_eq_some_iff] at h
      obtain ⟨ls', h, rfl⟩ := h
      obtain ⟨rec, a, e', rfl, g, o⟩ := Entry.of hc (hd _) e
      rw [e']; exact .cons g (by omega) (by omega) (ih o h)
theorem Simd.of {own ent d size b out} (hd : d.Ok) (h : readSimd own ent d size b = some out) : Simd own ent d size b out := by
  cases b with
  | nil => cases h
  | cons flags body =>
  simp only [readSimd] at h
  split at h
  · cases h
  rename_i c1
  simp only [Option.bind_eq_some_iff] at h
  obtain ⟨⟨n, body'⟩, e1, h⟩ := h
  dsimp only at h; split at h
  · cases h
  rename_i c2
  simp only [Option.bind_eq_some_iff] at h
  obtain ⟨⟨recs, data⟩, e2, cs, e3, h⟩ := h
  split at h
  · cases h
  rename_i c3
  simp only [Option.bind_eq_some_iff] at h
  obtain ⟨⟨recs', data'⟩, e4, ls, e5, h⟩ := h
  split at h
  · cases h
  rename_i c4
  simp only [Option.bind_eq_some_iff] at h
  obtain ⟨⟨m, fin⟩, e6, h⟩ := h
  dsimp only at h; split at h
  · rename_i c5
    cases h
    obtain ⟨l, r, rfl⟩ := reverse_some e1
    have k : (body'.take n).length = n := by simp; omega
    simp only [not_or, not_and, Classical.not_not] at c1 c4
    refine ⟨flags, body'.take n, body'.drop n, l, recs, data, cs, recs', data', ls, m, fin, by rw [List.take_append_drop], by omega, by omega, by rw [k]; exact r, ?_,
      Records.of hd (by simp) e3, by omega, section_of e4, Literals.of hd (by simp) e5, by omega, ?_, runs_iff.1 e6, c5.1, ?_, ?_⟩
    · split at e2
      · cases e2; exact .inl ⟨by simp [*], rfl, rfl⟩
      · exact .inr (section_of e2)
    · intro o; exact ⟨(c4.2 o).1, starts_iff.1 (c4.2 o).2⟩
    · have := List.take_append_drop d.content.length (fin ++ ls.flatten.drop m)
      rw [c5.2.2] at this; exact this.symm
    · have := c5.2.1; simp only [List.length_drop]; omega
  · cases h
theorem Dict.none_ok : Dict.none.Ok := fun _ _ h => by cases h
theorem Body.of {dict b out} (hd : ∀ d, dict = some d → d.Ok) (h : readBody dict b = some out) : ∃ type, Body dict type b out := by
  have g := h
  simp only [readBody, Option.bind_eq_some_iff] at g
  obtain ⟨⟨v, r⟩, e, g⟩ := g
  dsimp only at g; split at g
  · cases g
  rename_i c
  clear g
  obtain ⟨a, hv, rfl⟩ := varint_some e
  have hh : Header a (v / 2 ^ 24) (v % 2 ^ 24) := by
    have : v % 2 ^ 24 + 2 ^ 24 * (v / 2 ^ 24) = v := by omega
    unfold Header; rw [this]; exact hv
  generalize v / 2 ^ 24 = type at hh c
  generalize v % 2 ^ 24 = size at hh c
  rw [readBody_of hh (by omega) (by omega)] at h
  refine ⟨type, ?_⟩
  split at h
  · subst type; split at h
    · cases h
    · rw [← Block.dictDecode_none] at h
      obtain ⟨o, rfl⟩ := decode_iff.1 h
      exact .plain hh (by omega) (by omega) (by omega) o
  split at h
  · subst type; split at h
    · cases h
    · have s := Simd.of Dict.none_ok h
      obtain rfl : out.length = size := by obtain ⟨_, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, s⟩ := s; exact s
      exact .simd hh (by omega) (by omega) s
  simp only [Option.bind_eq_some_iff] at h
  obtain ⟨d, rfl, h⟩ := h
  split at h
  · cases h
  rename_i c1
  have book : type = 4 ∨ type = 5 → d.book.isSome := by
    intro t; cases q : d.book
    · exact absurd (.inr (.inr ⟨by omega, by rw [q]; rfl⟩)) c1
    · rfl
  split at h
  · split at h
    · cases h
    · obtain ⟨o, rfl⟩ := decode_iff.1 h
      refine .plainDict rfl ?_ hh (by omega) (by omega) (by omega) o
      by_cases t : type = 5
      · exact .inr ⟨t, by rw [ite_eq_left t]; exact ⟨book (.inr t), rfl⟩⟩
      · exact .inl ⟨by omega, by rw [ite_eq_right t]⟩
  · split at h
    · cases h
    · have s := Simd.of (hd d rfl) h
      obtain rfl : out.length = size := by obtain ⟨_, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, s⟩ := s; exact s
      refine .simdDict rfl ?_ hh (by omega) (by omega) (by omega) s
      by_cases t : type = 4
      · exact .inr ⟨t, by simp [t], book (.inl t)⟩
      · exact .inl ⟨by omega, by simp [t]⟩
theorem read_other {dict} {i : Byte} {l} (z : ¬ i = 0) : read dict (i :: l) = none := by
  unfold read; split
  · rfl
  · rename_i e; cases e; exact absurd rfl z
  · rename_i e; cases e; exact ite_eq_left z
/-- `read` finds what a block can be read as, and nothing else. -/
theorem read_iff {dict b out} (hd : ∀ d, dict = some d → d.Ok) : read dict b = some out ↔ Block dict b out := by
  refine ⟨fun h => ?_, Block.read⟩
  match b with
  | [] => cases h
  | [i] =>
    by_cases z : i = 0
    · subst z; cases h; exact .empty
    · rw [read_other z] at h; cases h
  | i :: c :: l =>
    by_cases z : i = 0
    · subst z
      rw [read_cons] at h
      split at h
      · rename_i r e
        split at h
        · cases h
        · cases h
          obtain ⟨a, v, q⟩ := varint_some e
          rename_i g
          rw [q]; exact .stored v (by have : out ≠ [] := fun c => g (.inl c); exact List.length_pos_iff.2 this) (by omega)
      · obtain ⟨_, h⟩ := Body.of hd h; exact .body h
    · rw [read_other z] at h; cases h
end Minlz.Fmt
