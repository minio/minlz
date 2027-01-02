import Minlz.Format.ReadFile
import Minlz.Format.File
import Minlz.Format.Only
/-! `readFile` finds what a file can be read as, and nothing else. As for blocks, this lets a comparison with Go test the definitions. -/
namespace Minlz.Fmt
open Minlz.Block (Byte Book)

theorem readChunk_of {t d} (ht : t < 256) (hd : d.length < 2 ^ 24) (f) : readChunk (chunk t d ++ f) = some (t, d, f) := by
  obtain ⟨a, b⟩ := le_take (k := 3) (n := d.length) hd (d ++ f)
  simp only [readChunk, chunk, List.cons_append, List.append_assoc, a, b, byte_toNat ht]
  rw [ite_eq_right (by simp [le_length])]; simp
theorem of_readChunk {l t d f} (h : readChunk l = some (t, d, f)) : l = chunk t d ++ f ∧ t < 256 ∧ d.length < 2 ^ 24 := by
  cases l with
  | nil => cases h
  | cons b l =>
    simp only [readChunk] at h; split at h
    · cases h
    · rename_i c
      cases h
      have n := number_lt (l.take 3)
      have k : (l.take 3).length = 3 := by simp; omega
      rw [k] at n
      have q := le_number (l.take 3); rw [k] at q
      have m : ((l.drop 3).take (number (l.take 3))).length = number (l.take 3) := by rw [List.length_take]; omega
      refine ⟨?_, b.isLt, by omega⟩
      simp only [chunk, m, q, byte_of, List.cons_append, List.append_assoc, List.take_append_drop]
theorem readSized_of {b x} (h : Sized b x) (r) : readSized (b ++ r) = some (x, r) := by
  obtain ⟨s, v, rfl⟩ := h
  rw [readSized, List.append_assoc, varint_append v, Option.bind_some]; simp
theorem of_readSized {l x r} (h : readSized l = some (x, r)) : ∃ b, l = b ++ r ∧ Sized b x := by
  simp only [readSized, Option.bind_eq_some_iff] at h
  obtain ⟨⟨n, q⟩, v, h⟩ := h
  obtain ⟨a, w, rfl⟩ := varint_some v
  dsimp only at h; split at h
  · cases h
  · cases h
    have m : (q.take n).length = n := by rw [List.length_take]; omega
    exact ⟨a ++ q.take n, by rw [List.append_assoc, List.take_append_drop], a, by rw [m]; exact w, rfl⟩

/-! ### Dictionaries -/
theorem readTableList_of {k b ts} (h : TableList k b ts) (r) : readTableList k ts.length (b ++ r) = some (ts, r) := by
  induction h with
  | nil => rfl
  | cons s g _ ih =>
    simp only [List.length_cons, List.cons_append, List.append_assoc, readTableList]
    rw [readTable_of s g, Option.bind_some]; dsimp only; rw [ih]; rfl
theorem of_readTableList {k n l ts r} (h : readTableList k n l = some (ts, r)) : ∃ b, l = b ++ r ∧ TableList k b ts ∧ ts.length = n := by
  induction n generalizing l ts with
  | zero => cases h; exact ⟨[], rfl, .nil, rfl⟩
  | succ n ih => cases l with
    | nil => cases h
    | cons m l =>
      simp only [readTableList, Option.bind_eq_some_iff, Option.map_eq_some_iff] at h
      obtain ⟨⟨t, q⟩, a, ⟨ts', r'⟩, h, e⟩ := h; cases e
      obtain ⟨b, rfl, s, g⟩ := of_readTable a
      obtain ⟨c, e, i, j⟩ := ih h
      dsimp only at e; subst e
      exact ⟨m :: (b ++ c), by simp, .cons s g i, by simp [j]⟩
theorem readTables_of {b t} (h : AllTables b t) : readTables b = some t := by
  obtain ⟨b1, b2, b3, b4, b5, rfl, h1, h2, h3, h4, h5, l, m⟩ := h
  have n : ∀ k, (byte (t k).length).toNat = (t k).length := fun k => byte_toNat (by have := l k; omega)
  have a1 := l .tok; have a2 := l .ll; have a3 := l .sym; have a4 := l .esc
  simp only [List.cons_append, List.nil_append, List.append_assoc, readTables, n]
  rw [ite_eq_right (by omega), readTableList_of h1, Option.bind_some]; dsimp only
  rw [readTableList_of h2, Option.bind_some]; dsimp only
  rw [readTableList_of h3, Option.bind_some]; dsimp only
  rw [readTableList_of h4, Option.bind_some]; dsimp only
  have := readTableList_of h5 []; rw [List.append_nil] at this
  rw [this, Option.bind_some]; dsimp only
  rw [ite_eq_left rfl]
  congr 1; funext k; cases k <;> rfl
theorem of_readTables {b t} (h : readTables b = some t) : AllTables b t := by
  unfold readTables at h; split at h
  · rename_i a b c d e l
    split at h
    · cases h
    simp only [Option.bind_eq_some_iff] at h
    obtain ⟨⟨t1, l1⟩, h1, ⟨t2, l2⟩, h2, ⟨t3, l3⟩, h3, ⟨t4, l4⟩, h4, ⟨t5, l5⟩, h5, h⟩ := h
    dsimp only at h h2 h3 h4 h5; split at h
    · subst l5; cases h
      obtain ⟨b1, rfl, g1, n1⟩ := of_readTableList h1
      obtain ⟨b2, rfl, g2, n2⟩ := of_readTableList h2
      obtain ⟨b3, rfl, g3, n3⟩ := of_readTableList h3
      obtain ⟨b4, rfl, g4, n4⟩ := of_readTableList h4
      obtain ⟨b5, rfl, g5, n5⟩ := of_readTableList h5
      refine ⟨b1, b2, b3, b4, b5, ?_, g1, g2, g3, g4, g5, fun k => by cases k <;> dsimp only <;> omega, by dsimp only; omega⟩
      simp [n1, n2, n3, n4, n5, byte_of]
    · cases h
  · cases h
theorem cut_iff {ns l es} : cut ns l = some es ↔ es.map List.length = ns ∧ es.flatten = l := by
  induction ns generalizing l es with
  | nil =>
    simp only [cut, List.map_eq_nil_iff]; split
    · subst l; constructor
      · intro h; cases h; exact ⟨rfl, rfl⟩
      · rintro ⟨rfl, _⟩; rfl
    · exact ⟨fun h => (nomatch h), fun ⟨a, b⟩ => by subst a; simp at b; simp_all⟩
  | cons n ns ih =>
    simp only [cut]; constructor
    · intro h; split at h
      · cases h
      · simp only [Option.map_eq_some_iff] at h
        obtain ⟨es', h, rfl⟩ := h
        obtain ⟨a, b⟩ := ih.1 h
        refine ⟨?_, ?_⟩
        · simp only [List.map_cons, a, List.length_take]; congr 1; omega
        · rw [List.flatten_cons, b, List.take_append_drop]
    · rintro ⟨a, rfl⟩
      cases es with
      | nil => cases a
      | cons x es =>
        simp only [List.map_cons, List.cons.injEq] at a
        obtain ⟨rfl, a⟩ := a
        rw [ite_eq_right (by simp)]
        simp only [List.flatten_cons, List.take_left', List.drop_left']
        rw [ih.2 ⟨a, rfl⟩]; rfl
theorem readEntries_of {b k} (h : Entries b k) : readEntries b = some k := by
  obtain ⟨es, l, m, rfl, rfl⟩ := h
  obtain ⟨a, b⟩ := le_take (k := 2) (n := es.length) (by omega) (es.map (fun e => byte e.length) ++ es.flatten)
  have c : (es.map fun e => byte e.length).map (·.toNat) = es.map List.length := by
    rw [List.map_map]; exact List.map_congr_left fun e h => byte_toNat (by have := m e h; omega)
  simp only [readEntries, List.append_assoc, a, b]
  rw [ite_eq_right (by simp [le_length]), List.take_left' (by simp), List.drop_left' (by simp), c, ite_eq_left (by simpa using m), cut_iff.2 ⟨rfl, rfl⟩]; rfl
theorem of_readEntries {b k} (h : readEntries b = some k) : Entries b k := by
  simp only [readEntries] at h; split at h
  · cases h
  rename_i c
  split at h
  · rename_i g
    simp only [Option.map_eq_some_iff] at h
    obtain ⟨es, h, rfl⟩ := h
    obtain ⟨a, d⟩ := cut_iff.1 h
    have n : es.length = number (b.take 2) := by
      have := congrArg List.length a; simp only [List.length_map, List.length_take] at this; omega
    have k : (b.take 2).length = 2 := by rw [List.length_take]; omega
    have q := number_lt (b.take 2); rw [k] at q
    have p := le_number (b.take 2); rw [k] at p
    have m : ∀ e ∈ es, e.length ≤ 64 := fun e i => g _ (by rw [← a]; exact List.mem_map_of_mem i)
    refine ⟨es, by omega, m, ?_, rfl⟩
    have r : es.map (fun e => byte e.length) = (b.drop 2).take (number (b.take 2)) := by
      have := congrArg (List.map byte) a
      simp only [List.map_map] at this
      rw [show (es.map fun e => byte e.length) = es.map (byte ∘ List.length) from rfl, this]
      exact (List.map_congr_left fun x _ => byte_of x).trans (List.map_id _)
    rw [n, p, r, d, List.append_assoc, List.take_append_drop, List.take_append_drop]
  · cases h
theorem toList_loop (b : ByteArray) (n i : Nat) (r : List UInt8) (h : b.size - i ≤ n) : ByteArray.toList.loop b i r = r.reverse ++ b.data.toList.drop i := by
  induction n generalizing i r with
  | zero =>
    unfold ByteArray.toList.loop
    rw [ite_eq_right (by omega), List.drop_of_length_le (by have : b.data.toList.length = b.size := rfl; omega), List.append_nil]
  | succ n ih =>
    unfold ByteArray.toList.loop; split
    · rename_i l
      have l' : i < b.data.toList.length := l
      rw [ih _ _ (by omega), List.reverse_cons, List.append_assoc, List.drop_eq_getElem_cons l']
      congr 1
      show b.data[i]! :: _ = _
      rw [getElem!_pos b.data i l]; rfl
    · rw [List.drop_of_length_le (by have : b.data.toList.length = b.size := rfl; omega), List.append_nil]
theorem isText_iff {l : List Byte} : isText l = true ↔ ∃ s : String, l = s.toUTF8.toList.map (·.toBitVec) := by
  have e : ∀ b : ByteArray, b.toList = b.data.toList := fun b => by unfold ByteArray.toList; rw [toList_loop b _ 0 [] (Nat.le_refl _)]; rfl
  unfold isText
  rw [ByteArray.validateUTF8_eq_true_iff]
  constructor
  · intro h
    refine ⟨⟨_, h⟩, ?_⟩
    show l = (ByteArray.toList ⟨_⟩).map _
    rw [e]; simp [Function.comp_def]
  · rintro ⟨s, rfl⟩
    rw [e]
    have : (⟨((s.toUTF8.data.toList.map (·.toBitVec)).map UInt8.ofBitVec).toArray⟩ : ByteArray) = s.toByteArray := by
      simp [Function.comp_def]
    rw [this]; exact s.isValidUTF8
theorem readStored_of {e b d} (h : Stored e b d) : readStored e b = some d := by
  obtain ⟨fl, com, rep, tab, bk, cont, hf, rfl, c, r, t, k, w, lim⟩ := h
  have l := le_length 8 (e.xxh3 (byte (fl % 8) :: (rep ++ tab ++ bk ++ cont)))
  have n : (byte fl).toNat = fl := byte_toNat (by omega)
  simp only [readStored, List.drop_left' l, List.take_left' l, n]
  have s3 : readComment (fl.testBit 3) (com ++ (rep ++ tab ++ bk ++ cont)) = some (rep ++ tab ++ bk ++ cont) := by
    unfold readComment
    by_cases z : fl.testBit 3 = true
    · rw [ite_eq_left z] at c ⊢
      obtain ⟨x, text, c, b, l, s⟩ := c
      rw [readSized_of c, Option.bind_some]; dsimp only
      rw [b.read, Option.bind_some, ite_eq_left ⟨l, isText_iff.2 s⟩]
    · rw [ite_eq_right z] at c ⊢; subst c; rfl
  obtain ⟨p, s0, q⟩ : ∃ p, readRepeat (fl.testBit 0) (rep ++ (tab ++ (bk ++ cont))) = some (p, tab ++ (bk ++ cont)) ∧ lastOf d.content.length p = some d.last := by
    unfold readRepeat
    by_cases z : fl.testBit 0 = true
    · rw [ite_eq_left z] at r ⊢
      obtain ⟨p, v, a, r⟩ := r
      exact ⟨some p, by rw [varint_append v]; rfl, by rw [lastOf, ite_eq_left a, r]⟩
    · rw [ite_eq_right z] at r ⊢
      obtain ⟨rfl, r⟩ := r
      exact ⟨none, rfl, by rw [r]; rfl⟩
  have s1 : readAllTables (fl.testBit 1) (tab ++ (bk ++ cont)) = some (d.tables, bk ++ cont) := by
    unfold readAllTables
    by_cases z : fl.testBit 1 = true
    · rw [ite_eq_left z] at t ⊢
      obtain ⟨x, s, t⟩ := t
      rw [readSized_of s, Option.bind_some]; dsimp only; rw [readTables_of t]; rfl
    · rw [ite_eq_right z] at t ⊢
      obtain ⟨rfl, t⟩ := t; rw [t]; rfl
  have s2 : readBook (fl.testBit 2) (bk ++ cont) = some (d.book, cont) := by
    unfold readBook
    by_cases z : fl.testBit 2 = true
    · rw [ite_eq_left z] at k ⊢
      obtain ⟨x, all, k', s, b, n, k⟩ := k
      rw [readSized_of s, Option.bind_some]; dsimp only; rw [b.read, Option.bind_some, readEntries_of n, k]; rfl
    · rw [ite_eq_right z] at k ⊢
      obtain ⟨rfl, k⟩ := k; rw [k]; rfl
  rw [ite_eq_right (by omega), s3, Option.bind_some, ite_eq_right (by simp), List.append_assoc, List.append_assoc, s0, Option.bind_some]; dsimp only
  rw [s1, Option.bind_some]; dsimp only
  rw [s2, Option.bind_some]; dsimp only
  rw [w.read, Option.bind_some, ite_eq_right (by omega), q]; rfl
theorem of_readBlock {b out} (h : read none b = some out) : Block none b out := (read_iff (by simp)).1 h
theorem AllTables.ok {b t} (h : AllTables b t) : ∀ k, ∀ x ∈ t k, x.Ok := by
  have one : ∀ {k b ts}, TableList k b ts → ∀ x ∈ ts, x.Ok := fun h => by
    induction h with
    | nil => intro x h; cases h
    | cons _ g _ ih => intro x h; rcases List.mem_cons.1 h with rfl | h; exact g.code; exact ih x h
  obtain ⟨_, _, _, _, _, _, h1, h2, h3, h4, h5, _⟩ := h
  intro k; cases k
  · exact one h1
  · exact one h2
  · exact one h3
  · exact one h4
  · exact one h5
theorem of_readStored {e b d} (h : readStored e b = some d) : Stored e b d ∧ d.Ok := by
  unfold readStored at h; split at h
  · cases h
  rename_i f r0 q
  split at h
  · cases h
  simp only [Option.bind_eq_some_iff] at h
  obtain ⟨r1, h3, h⟩ := h
  split at h
  · cases h
  rename_i id
  simp only [Option.bind_eq_some_iff] at h
  obtain ⟨⟨p, r2⟩, h0, ⟨t, r3⟩, h1, ⟨k, cont⟩, h2, c, hc, h⟩ := h
  dsimp only at h h0 h1 h2 hc; split at h
  · cases h
  simp only [Option.map_eq_some_iff] at h
  obtain ⟨last, hl, rfl⟩ := h
  have ⟨com, e3, c3⟩ : ∃ com, r0 = com ++ r1 ∧ (if f.toNat.testBit 3 then ∃ x text, Sized com x ∧ Block .none x text ∧ text.length ≤ 16384 ∧ ∃ s : String, text = s.toUTF8.toList.map (·.toBitVec) else com = []) := by
    unfold readComment at h3
    by_cases z : f.toNat.testBit 3 = true
    · rw [ite_eq_left z] at h3; simp only [z, ↓reduceIte]
      simp only [Option.bind_eq_some_iff] at h3
      obtain ⟨⟨x, r⟩, a, text, b, h3⟩ := h3
      split at h3
      · cases h3
        rename_i g
        obtain ⟨com, rfl, s⟩ := of_readSized a
        exact ⟨com, rfl, x, text, s, of_readBlock b, g.1, isText_iff.1 g.2⟩
      · cases h3
    · rw [ite_eq_right z] at h3; simp only [z]; cases h3; exact ⟨[], rfl, rfl⟩
  have ⟨rep, e0, c0⟩ : ∃ rep, r1 = rep ++ r2 ∧ (if f.toNat.testBit 0 then ∃ p, Varint rep p ∧ p < c.length ∧ last = c.length - p else rep = [] ∧ last = 1) := by
    unfold readRepeat at h0
    by_cases z : f.toNat.testBit 0 = true
    · rw [ite_eq_left z] at h0; simp only [z, ↓reduceIte]
      simp only [Option.map_eq_some_iff] at h0
      obtain ⟨⟨v, r⟩, a, h0⟩ := h0; cases h0
      obtain ⟨rep, v', rfl⟩ := varint_some a
      simp only [lastOf] at hl; split at hl
      · cases hl; exact ⟨rep, rfl, v, v', by assumption, rfl⟩
      · cases hl
    · rw [ite_eq_right z] at h0; simp only [z]; cases h0; cases hl; exact ⟨[], rfl, rfl, rfl⟩
  have ⟨tab, e1, c1, ok⟩ : ∃ tab, r2 = tab ++ r3 ∧ (if f.toNat.testBit 1 then ∃ x, Sized tab x ∧ AllTables x t else tab = [] ∧ t = fun _ => []) ∧ ∀ k, ∀ x ∈ t k, x.Ok := by
    unfold readAllTables at h1
    by_cases z : f.toNat.testBit 1 = true
    · rw [ite_eq_left z] at h1; simp only [z, ↓reduceIte]
      simp only [Option.bind_eq_some_iff, Option.map_eq_some_iff] at h1
      obtain ⟨⟨x, r⟩, a, t', b, h1⟩ := h1; cases h1
      obtain ⟨tab, rfl, s⟩ := of_readSized a
      have b := of_readTables b
      exact ⟨tab, rfl, ⟨x, s, b⟩, b.ok⟩
    · rw [ite_eq_right z] at h1; simp only [z]; cases h1; exact ⟨[], rfl, ⟨rfl, rfl⟩, fun _ _ h => by cases h⟩
  have ⟨bk, e2, c2⟩ : ∃ bk, r3 = bk ++ cont ∧ (if f.toNat.testBit 2 then ∃ x all bk', Sized bk x ∧ Block .none x all ∧ Entries all bk' ∧ k = some bk' else bk = [] ∧ k = .none) := by
    unfold readBook at h2
    by_cases z : f.toNat.testBit 2 = true
    · rw [ite_eq_left z] at h2; simp only [z, ↓reduceIte]
      simp only [Option.bind_eq_some_iff, Option.map_eq_some_iff] at h2
      obtain ⟨⟨x, r⟩, a, all, b, k', g, h2⟩ := h2; cases h2
      obtain ⟨bk, rfl, s⟩ := of_readSized a
      exact ⟨bk, rfl, x, all, k', s, of_readBlock b, of_readEntries g, rfl⟩
    · rw [ite_eq_right z] at h2; simp only [z]; cases h2; exact ⟨[], rfl, rfl, rfl⟩
  subst e3 e0 e1 e2
  refine ⟨⟨f.toNat, com, rep, tab, bk, cont, by omega, ?_, c3, c0, c1, c2, of_readBlock hc, by dsimp only; omega⟩, ok⟩
  have := List.take_append_drop 8 b
  rw [q, Classical.not_not.1 id] at this
  rw [← this, byte_of]; simp only [List.append_assoc]

/-! ### Chunks -/
theorem readBlock_of {s : Stream} {type b out types right} (h : Body s.dict type b out) (t : type ∈ types) (f : s.Fits type out) (r : right out = true) :
    readBlock s types b right = some out := by
  have g := h.read
  obtain ⟨a, x, rfl, v, _, l⟩ := h.header
  have v : Varint a (out.length + 2 ^ 24 * type) := v
  rw [readBlock, varint_append v, Option.bind_some]; dsimp only
  rw [(Header.parts l).2, ite_eq_right (by simpa using t), g, Option.bind_some, ite_eq_right]
  have f : s.taken type + out.length ≤ s.most := f
  rintro (h | h)
  · omega
  · rw [r] at h; cases h
theorem of_readBlockIn {s : Stream} {b out types right} (hd : ∀ d, s.dict = some d → d.Ok) (h : readBlock s types b right = some out) :
    ∃ type ∈ types, Body s.dict type b out ∧ s.Fits type out ∧ right out = true := by
  simp only [readBlock, Option.bind_eq_some_iff] at h
  obtain ⟨⟨v, r⟩, a, h⟩ := h
  dsimp only at h; split at h
  · cases h
  rename_i t
  simp only [Option.bind_eq_some_iff] at h
  obtain ⟨o, g, h⟩ := h
  split at h
  · cases h
  rename_i c; cases h
  obtain ⟨type, g⟩ := Body.of hd g
  have e : v / 2 ^ 24 = type := by
    obtain ⟨x, y, rfl, w, _, l⟩ := g.header
    have w : Varint x (out.length + 2 ^ 24 * type) := w
    rw [varint_append w] at a; cases a; exact (Header.parts l).2
  rw [e] at c t
  exact ⟨type, Classical.not_not.1 t, g, by show s.taken type + out.length ≤ s.most; omega, by simpa using fun q => c (.inr q)⟩
theorem readData_of {e s b o} (h : Data e s b o) (m : s.most ≤ maxSize) : ∃ t d, b = chunk t d ∧ (t = 1 ∨ t = 2 ∨ t = 3 ∨ t = 16) ∧ d.length < 2 ^ 24 ∧ readData e s t d = some o := by
  have cut : ∀ k n (x : List Byte), (le k n ++ x).take k = le k n ∧ (le k n ++ x).drop k = x := fun k n x => ⟨List.take_left' (le_length ..), List.drop_left' (le_length ..)⟩
  unfold maxSize at m
  cases h with
  | plain l =>
    refine ⟨_, _, rfl, .inl rfl, by simp only [List.length_append, le_length]; omega, ?_⟩
    simp only [readData, cut, ↓reduceIte]
    rw [ite_eq_right (by simp [le_length]; omega)]
  | block l t b f =>
    refine ⟨_, _, rfl, .inr (.inl rfl), by simp only [List.length_append, le_length]; omega, ?_⟩
    simp only [readData, cut]
    exact readBlock_of b (by rcases t with rfl | rfl | rfl <;> simp) f (by simp)
  | blockCrc l t v b f =>
    refine ⟨_, _, rfl, .inr (.inr (.inl rfl)), by rw [List.length_append, le_length]; omega, ?_⟩
    simp only [readData, cut, varint_append v]
    exact readBlock_of b (by rcases t with rfl | rfl | rfl <;> simp) f (by simp)
  | simd i l t b f =>
    refine ⟨_, _, rfl, .inr (.inr (.inr rfl)), by simp only [List.length_append, le_length]; omega, ?_⟩
    simp only [readData, cut, i]
    exact readBlock_of b (by rcases t with rfl | rfl | rfl <;> simp) f (by simp)
theorem of_readData {e s t d o} (hd : ∀ d, s.dict = some d → d.Ok) (l : d.length < 2 ^ 24) (h : readData e s t d = some o) : Data e s (chunk t d) o := by
  have pos : ∀ {type b o}, Body s.dict type b o → 1 ≤ b.length := fun h => by
    obtain ⟨x, y, rfl, w, _⟩ := h.header
    have := List.length_pos_iff.2 w.1.ne; simp; omega
  have cut : ∀ k n, d.take k = le k n → d = le k n ++ d.drop k := fun k n h => by rw [← h, List.take_append_drop]
  unfold readData at h
  split at h
  · subst t; split at h
    · cases h
    · rename_i c; cases h
      simp only [not_or, Classical.not_not] at c
      have := Data.plain (e := e) (s := s) (out := d.drop 4) (by omega)
      rwa [← cut _ _ c.2.2] at this
  split at h
  · subst t
    obtain ⟨type, t, b, f, r⟩ := of_readBlockIn hd h
    have := Data.block (e := e) (by have := pos b; simp only [List.length_drop] at this ⊢; omega) (by simpa using t) b f
    rwa [← cut _ _ (of_decide_eq_true r)] at this
  split at h
  · subst t
    simp only [Option.bind_eq_some_iff] at h
    obtain ⟨⟨v, ops⟩, a, h⟩ := h
    obtain ⟨type, t, b, f, r⟩ := of_readBlockIn hd h
    obtain ⟨x, w, q⟩ := varint_some a
    have p := pos b
    have k : (x ++ ops).length < 2 ^ 24 - 4 := by rw [← q]; simp only [List.length_drop] at p ⊢; omega
    rw [q] at b
    have := Data.blockCrc (e := e) k (by simpa using t) w b f
    rwa [← q, ← cut _ _ (of_decide_eq_true r)] at this
  split at h
  · rename_i c; obtain ⟨rfl, c⟩ := c
    obtain ⟨type, t, b, f, r⟩ := of_readBlockIn hd h
    have := Data.simd (e := e) c (by have := pos b; simp only [List.length_drop] at this ⊢; omega) (by simpa using t) b f
    rwa [← cut _ _ (of_decide_eq_true r)] at this
  · cases h
/-- What is behind an identifier. -/
def HasDict (e : Env) (info : Nat) (c : List Byte) (dict : Option Dict) : Prop := if info.testBit 7 then ∃ d, DictChunk e c d ∧ dict = some d else c = [] ∧ dict = .none
theorem readDict_of {e info c dict} (h : HasDict e info c dict) (f) : readDict e info (c ++ f) = some (dict, f) := by
  unfold HasDict at h; unfold readDict
  by_cases z : info.testBit 7 = true
  · rw [ite_eq_left z] at h ⊢
    obtain ⟨d, h, rfl⟩ := h
    cases h with
    | whole l s => rw [readChunk_of (by omega) l, Option.bind_some]; dsimp only; rw [ite_eq_left rfl, readStored_of s]; rfl
    | @known id _ l k =>
      rw [readChunk_of (by omega) (by simp [le_length]), Option.bind_some]; dsimp only
      rw [ite_eq_right (by omega), ite_eq_left ⟨rfl, le_length ..⟩, number_le (k := 8) (by omega), k]; rfl
  · rw [ite_eq_right z] at h ⊢
    obtain ⟨rfl, rfl⟩ := h; rfl
theorem of_readDict {e info l dict f} (hk : ∀ id d, e.known id = some d → d.Ok) (h : readDict e info l = some (dict, f)) : ∃ c, l = c ++ f ∧ HasDict e info c dict ∧ ∀ d, dict = some d → d.Ok := by
  unfold readDict at h; unfold HasDict
  by_cases z : info.testBit 7 = true
  · rw [ite_eq_left z] at h; simp only [z, ↓reduceIte]
    simp only [Option.bind_eq_some_iff] at h
    obtain ⟨⟨t, c, g⟩, a, h⟩ := h
    obtain ⟨rfl, _, l⟩ := of_readChunk a
    dsimp only at h; split at h
    · subst t
      simp only [Option.map_eq_some_iff] at h
      obtain ⟨d, s, h⟩ := h; cases h
      obtain ⟨s, o⟩ := of_readStored s
      exact ⟨_, rfl, ⟨d, .whole l s, rfl⟩, fun _ h => by cases h; exact o⟩
    split at h
    · rename_i q; obtain ⟨rfl, q⟩ := q
      simp only [Option.map_eq_some_iff] at h
      obtain ⟨d, k, h⟩ := h; cases h
      have n := number_lt c; have w := le_number c; rw [q] at n w
      have := DictChunk.known (e := e) (by omega) k
      rw [w] at this
      exact ⟨_, rfl, ⟨d, this, rfl⟩, fun _ h => by cases h; exact hk _ _ k⟩
    · cases h
  · rw [ite_eq_right z] at h; simp only [z]
    cases h; exact ⟨[], rfl, ⟨rfl, rfl⟩, by simp⟩

/-! ### Files -/
theorem ident_info {i} (h : i < 256) : ((ident i).getD 5 0).toNat = i := by simp [ident, byte_toNat h]
theorem readRest_chunk {e n p t d f} (ht : t < 256) (hd : d.length < 2 ^ 24) (l : (chunk t d ++ f).length ≤ n) :
    ∃ m, f.length ≤ m ∧ readRest e n p (chunk t d ++ f) = readNext e (readRest e m) p t d f := by
  have c := readChunk_of ht hd f
  simp only [chunk, List.cons_append, List.length_cons, List.length_append] at l c ⊢
  obtain ⟨m, rfl⟩ : ∃ m, n = m + 1 := ⟨n - 1, by omega⟩
  refine ⟨m, by omega, ?_⟩
  rw [readRest]
  · rw [c]; rfl
  · intro h; cases h
  · intro _ _ h; cases h
theorem chunk_same {t d d'} (h : t < 256) (l : d.length < 2 ^ 24) (l' : d'.length < 2 ^ 24) (e : chunk t d = chunk t d') : d = d' :=
  (chunk_inj h h l l' (congrArg (· ++ []) e)).2.1
theorem readNext_eof {e go p d f} (h : Eof p.size (chunk 0x20 d)) (l : d.length < 2 ^ 24) : readNext e go p 0x20 d f = go .between f := by
  rw [readNext, ite_eq_left rfl, ite_eq_left]
  rcases h with h | ⟨v, w, h⟩
  · exact .inl (chunk_same (by omega) l (by simp) h)
  · obtain rfl := chunk_same (by omega) l (by have := w.2.1; omega) h
    have := varint_append w []; rw [List.append_nil] at this; exact .inr this
theorem readRest_of {e p b out} (h : Rest e p b out) (m : ∀ s, p = .inside s → s.most ≤ maxSize) : ∀ n, b.length ≤ n → readRest e n p b = some out := by
  induction h with
  | done a => intro n _; rcases a with rfl | rfl <;> cases n <;> rfl
  | @empty p b f out a h _ ih =>
    intro n l
    obtain ⟨d, rfl, k⟩ := h.parts
    obtain ⟨m, j, q⟩ := readRest_chunk (e := e) (p := p) (by omega) k l
    rw [q, readNext_eof (by rcases a with rfl | rfl <;> exact h) k]; exact ih (by simp) _ j
  | @eof s b f out h _ ih =>
    intro n l
    obtain ⟨d, rfl, k⟩ := h.parts
    obtain ⟨m, j, q⟩ := readRest_chunk (e := e) (p := .inside s) (by omega) k l
    rw [q, readNext_eof (p := .inside s) h k]; exact ih (by simp) _ j
  | @skip p t x f out a k w _ ih =>
    intro n l
    obtain ⟨r, j, q⟩ := readRest_chunk (e := e) (p := p) (by unfold Skipped at k; omega) w l
    have : p.isFirst = false := by cases p <;> simp_all [At.isFirst]
    rw [q, readNext, ite_eq_right (by unfold Skipped at k; omega), ite_eq_right (by unfold Skipped at k; omega), ite_eq_left k, this]; exact ih m _ j
  | @data s b o f out h _ ih =>
    intro n l
    obtain ⟨t, d, rfl, a, k, g⟩ := readData_of h (m _ rfl)
    obtain ⟨r, j, q⟩ := readRest_chunk (e := e) (p := .inside s) (by omega) k l
    rw [q, readNext, ite_eq_right (by omega), ite_eq_right (by omega), ite_eq_right (by unfold Skipped; omega), At.stream, Option.bind_some, g, Option.bind_some,
      ih (by intro _ h; cases h; exact m s rfl) _ j]; rfl
  | @ident p info c dict f out a i k h _ ih =>
    intro n l
    rw [List.append_assoc] at l ⊢
    obtain ⟨r, j, q⟩ := readRest_chunk (e := e) (p := p) (by omega) (ident_length _) l
    have : p.stream.isSome = false := by rcases a with rfl | rfl <;> rfl
    rw [q, readNext, ite_eq_right (by omega), ite_eq_left rfl]; dsimp only
    rw [ident_info i, this, ite_eq_right (by simp; omega), readDict_of h, Option.bind_some]
    exact ih (by intro _ h; cases h; exact Nat.pow_le_pow_right (by omega) (by omega : 10 + info % 16 ≤ 23)) _ (by simp only [List.length_append] at j; omega)
theorem readRest_nil {e n p out} (h : readRest e n p [] = some out) : (p = .first ∨ p = .between) ∧ out = [] := by
  cases p <;> cases n <;> simp_all [readRest]
theorem of_readRest {e} (hk : ∀ id d, e.known id = some d → d.Ok) {n p b out} (hp : ∀ s, p = .inside s → ∀ d, s.dict = some d → d.Ok) (h : readRest e n p b = some out) : Rest e p b out := by
  induction n generalizing p b out with
  | zero => cases b with
    | nil => obtain ⟨a, rfl⟩ := readRest_nil h; exact .done a
    | cons => cases p <;> simp [readRest] at h
  | succ n ih => cases b with
    | nil => obtain ⟨a, rfl⟩ := readRest_nil h; exact .done a
    | cons x l =>
      rw [readRest] at h
      rotate_left
      · intro h; cases h
      · intro _ _ h; cases h
      simp only [Option.bind_eq_some_iff] at h
      obtain ⟨⟨t, d, f⟩, c, h⟩ := h
      obtain ⟨e', ht, hd⟩ := of_readChunk c
      rw [e']
      dsimp only at h; unfold readNext at h
      split at h
      · subst t; split at h
        · rename_i q
          have z : Eof p.size (chunk 0x20 d) := by
            rcases q with rfl | q
            · exact .inl rfl
            · obtain ⟨a, v, q⟩ := varint_some q; rw [List.append_nil] at q; subst q; exact .inr ⟨_, v, rfl⟩
          have r := ih (by simp) h
          cases p with
          | first => exact .empty (.inl rfl) z r
          | between => exact .empty (.inr rfl) z r
          | inside s => exact .eof z r
        · cases h
      split at h
      · subst t; dsimp only at h; split at h
        · cases h
        rename_i q
        simp only [not_or, Classical.not_not] at q
        obtain ⟨q1, q2, q3⟩ := q
        simp only [Option.bind_eq_some_iff] at h
        obtain ⟨⟨dict, g⟩, a, h⟩ := h
        obtain ⟨c, rfl, k, o⟩ := of_readDict hk a
        rw [q2, ← List.append_assoc]
        have lt := (d.getD 5 0).isLt
        refine .ident ?_ lt (by omega) k (ih (by intro s h; cases h; exact o) h)
        cases p with
        | first => exact .inl rfl
        | between => exact .inr rfl
        | inside => exact absurd rfl q1
      split at h
      · split at h
        · cases h
        · rename_i k q
          exact .skip (by rintro rfl; exact q rfl) k hd (ih hp h)
      · simp only [Option.bind_eq_some_iff, Option.map_eq_some_iff] at h
        obtain ⟨s, a, o, b, out', h, rfl⟩ := h
        cases p with
        | first => cases a
        | between => cases a
        | inside s' =>
          obtain rfl : s' = s := Option.some.inj a
          exact .data (of_readData (hp _ rfl) hd b) (ih (by intro s h; cases h; exact hp s' rfl) h)
/-- `readFile` finds what a file can be read as, and nothing else. -/
theorem readFile_iff {e b out} (hk : ∀ id d, e.known id = some d → d.Ok) : readFile e b = some out ↔ File e b out :=
  ⟨of_readRest hk (by simp), fun h => readRest_of h (by simp) _ (Nat.le_refl _)⟩
end Minlz.Fmt
