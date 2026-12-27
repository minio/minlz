import Minlz.TCB.Format.File
import Minlz.Format.Block
/-! No file can be read in two ways: what is at its start decides what is there, and so what follows. -/
namespace Minlz.Fmt
open Minlz.Block (Byte)

theorem le_inj {k n m x y} (hn : n < 256 ^ k) (hm : m < 256 ^ k) (e : le k n ++ x = le k m ++ y) : n = m ∧ x = y := by
  have a := le_take hn x
  have b := le_take hm y
  rw [e] at a
  exact ⟨a.1.symm.trans b.1, a.2.symm.trans b.2⟩
theorem le_cancel {k n m x y} (e : le k n ++ x = le k m ++ y) : x = y :=
  (List.append_inj e (by rw [le_length, le_length])).2
theorem byte_inj {n m} (hn : n < 256) (hm : m < 256) (e : byte n = byte m) : n = m := by
  rw [← byte_toNat hn, ← byte_toNat hm, e]
theorem chunk_inj {t t' d d' f f'} (ht : t < 256) (ht' : t' < 256) (hd : d.length < 2 ^ 24) (hd' : d'.length < 2 ^ 24) (e : chunk t d ++ f = chunk t' d' ++ f') :
    t = t' ∧ d = d' ∧ f = f' := by
  simp only [chunk, List.cons_append, List.append_assoc, List.cons.injEq] at e
  obtain ⟨l, e'⟩ := le_inj (k := 3) hd hd' e.2
  exact ⟨byte_inj ht ht' e.1, List.append_inj e' l⟩

/-! ### Dictionaries -/
theorem Sized.unique {b b' x x' r r'} (h : Sized b x) (g : Sized b' x') (e : b ++ r = b' ++ r') : x = x' ∧ r = r' := by
  obtain ⟨s, v, rfl⟩ := h
  obtain ⟨s', v', rfl⟩ := g
  rw [List.append_assoc, List.append_assoc] at e
  obtain ⟨l, _, e⟩ := v.unique v' e
  exact List.append_inj e l
theorem TableList.unique {k b b' ts ts' r r'} (h : TableList k b ts) (g : TableList k b' ts') (l : ts.length = ts'.length) (e : b ++ r = b' ++ r') : ts = ts' ∧ r = r' := by
  induction h generalizing b' ts' with
  | nil => cases g with
    | nil => exact ⟨rfl, e⟩
    | cons => cases l
  | cons s c _ ih => cases g with
    | nil => cases l
    | cons s' c' g =>
      simp only [List.cons_append, List.append_assoc, List.cons.injEq] at e
      obtain ⟨rfl, e⟩ := e
      have a := (readTable_of s c _).symm.trans ((congrArg (readTable true k _) e).trans (readTable_of s' c' _))
      simp only [Option.some.injEq, Prod.mk.injEq] at a
      obtain ⟨rfl, a⟩ := a
      obtain ⟨rfl, e⟩ := ih g (by simpa using l) a
      exact ⟨rfl, e⟩
theorem AllTables.unique {b t t'} (h : AllTables b t) (g : AllTables b t') : t = t' := by
  obtain ⟨b1, b2, b3, b4, b5, rfl, h1, h2, h3, h4, h5, l, _⟩ := h
  obtain ⟨c1, c2, c3, c4, c5, e, g1, g2, g3, g4, g5, m, _⟩ := g
  simp only [List.cons_append, List.nil_append, List.append_assoc, List.cons.injEq] at e
  obtain ⟨e1, e2, e3, e4, e5, e⟩ := e
  have n : ∀ k, byte (t k).length = byte (t' k).length → (t k).length = (t' k).length := fun k => byte_inj (by have := l k; omega) (by have := m k; omega)
  obtain ⟨q1, e⟩ := h1.unique g1 (n _ e1) e
  obtain ⟨q2, e⟩ := h2.unique g2 (n _ e2) e
  obtain ⟨q3, e⟩ := h3.unique g3 (n _ e3) e
  obtain ⟨q4, e⟩ := h4.unique g4 (n _ e4) e
  obtain ⟨q5, _⟩ := h5.unique g5 (n _ e5) (congrArg (· ++ []) e)
  funext k; cases k <;> assumption
theorem Entries.unique {b k k'} (h : Entries b k) (g : Entries b k') : k = k' := by
  obtain ⟨es, l, m, rfl, rfl⟩ := h
  obtain ⟨es', l', m', e, rfl⟩ := g
  simp only [List.append_assoc] at e
  obtain ⟨n, e⟩ := le_inj (k := 2) (by omega) (by omega) e
  obtain ⟨a, f⟩ := List.append_inj e (by simp [n])
  have c : ∀ es : List (List Byte), (∀ e ∈ es, e.length ≤ 64) → es.map List.length = (es.map fun e => byte e.length).map BitVec.toNat := fun es m => by
    rw [List.map_map]; exact List.map_congr_left fun e h => (byte_toNat (by have := m e h; omega)).symm
  have : es = es' := List.eq_iff_flatten_eq.2 ⟨f, by rw [c _ m, c _ m', a]⟩
  rw [this]
theorem Stored.unique {e b d d'} (h : Stored e b d) (g : Stored e b d') : d = d' := by
  obtain ⟨fl, com, rep, tab, bk, cont, hf, q, c, r, t, k, w, _⟩ := h
  obtain ⟨fl', com', rep', tab', bk', cont', hf', q', c', r', t', k', w', _⟩ := g
  have q := le_cancel (q.symm.trans q')
  simp only [List.cons.injEq, List.append_assoc] at q
  obtain ⟨f, q⟩ := q
  obtain rfl := byte_inj (by omega) (by omega) f
  have q : rep ++ (tab ++ (bk ++ cont)) = rep' ++ (tab' ++ (bk' ++ cont')) := by
    by_cases z : fl.testBit 3 = true
    · rw [ite_eq_left z] at c c'
      obtain ⟨_, _, c, _⟩ := c
      obtain ⟨_, _, c', _⟩ := c'
      exact (c.unique c' q).2
    · rw [ite_eq_right z] at c c'
      subst c c'; exact q
  have ⟨u, q⟩ : (d.content = d'.content → d.last = d'.last) ∧ tab ++ (bk ++ cont) = tab' ++ (bk' ++ cont') := by
    by_cases z : fl.testBit 0 = true
    · rw [ite_eq_left z] at r r'
      obtain ⟨p, v, _, r⟩ := r
      obtain ⟨p', v', _, r'⟩ := r'
      obtain ⟨rfl, _, q⟩ := v.unique v' q
      exact ⟨fun c => by rw [r, r', c], q⟩
    · rw [ite_eq_right z] at r r'
      obtain ⟨rfl, r⟩ := r
      obtain ⟨rfl, r'⟩ := r'
      exact ⟨fun _ => r.trans r'.symm, q⟩
  have ⟨v, q⟩ : d.tables = d'.tables ∧ bk ++ cont = bk' ++ cont' := by
    by_cases z : fl.testBit 1 = true
    · rw [ite_eq_left z] at t t'
      obtain ⟨x, s, t⟩ := t
      obtain ⟨x', s', t'⟩ := t'
      obtain ⟨rfl, q⟩ := s.unique s' q
      exact ⟨t.unique t', q⟩
    · rw [ite_eq_right z] at t t'
      obtain ⟨rfl, t⟩ := t
      obtain ⟨rfl, t'⟩ := t'
      exact ⟨t.trans t'.symm, q⟩
  have ⟨x, q⟩ : d.book = d'.book ∧ cont = cont' := by
    by_cases z : fl.testBit 2 = true
    · rw [ite_eq_left z] at k k'
      obtain ⟨x, a, b, s, h, n, k⟩ := k
      obtain ⟨x', a', b', s', h', n', k'⟩ := k'
      obtain ⟨rfl, q⟩ := s.unique s' q
      obtain rfl := h.unique h'
      obtain rfl := n.unique n'
      exact ⟨k.trans k'.symm, q⟩
    · rw [ite_eq_right z] at k k'
      obtain ⟨rfl, k⟩ := k
      obtain ⟨rfl, k'⟩ := k'
      exact ⟨k.trans k'.symm, q⟩
  subst q
  have y := w.unique w'
  have z := u y
  cases d; cases d'; simp_all

/-! ### Chunks -/
theorem DictChunk.unique {e b b' d d' r r'} (h : DictChunk e b d) (g : DictChunk e b' d') (q : b ++ r = b' ++ r') : d = d' ∧ r = r' := by
  cases h with
  | whole l s => cases g with
    | whole l' s' =>
      obtain ⟨_, rfl, i⟩ := chunk_inj (by omega) (by omega) l l' q
      exact ⟨s.unique s', i⟩
    | known => have := chunk_inj (by omega) (by omega) l (by simp [le_length]) q; omega
  | known l s => cases g with
    | whole l' s' => have := chunk_inj (by omega) (by omega) (by simp [le_length]) l' q; omega
    | known l' s' =>
      obtain ⟨_, a, i⟩ := chunk_inj (by omega) (by omega) (by simp [le_length]) (by simp [le_length]) q
      obtain ⟨rfl, _⟩ := le_inj (k := 8) (x := []) (y := []) (by omega) (by omega) (congrArg (· ++ []) a)
      exact ⟨Option.some.inj (s.symm.trans s'), i⟩
/-- What a chunk with output is, by its type. -/
theorem Data.parts {e s b o} (h : Data e s b o) (m : s.most ≤ maxSize) : ∃ t d, b = chunk t d ∧ t < 256 ∧ d.length < 2 ^ 24 ∧
    (t = 1 ∧ (∃ c, d = le 4 c ++ o) ∨ (t = 2 ∨ t = 3) ∧ (∃ c x type, d = le 4 c ++ x ∧ Body s.dict type x o) ∨ t = 16 ∧ ∃ c x type, d = le 8 c ++ x ∧ Body s.dict type x o) := by
  unfold maxSize at m
  cases h with
  | plain l => exact ⟨_, _, rfl, by omega, by simp only [List.length_append, le_length]; omega, .inl ⟨rfl, _, rfl⟩⟩
  | block l _ b => exact ⟨_, _, rfl, by omega, by simp only [List.length_append, le_length]; omega, .inr (.inl ⟨.inl rfl, _, _, _, rfl, b⟩)⟩
  | blockCrc l _ _ b => exact ⟨_, _, rfl, by omega, by rw [List.length_append, le_length]; omega, .inr (.inl ⟨.inr rfl, _, _, _, rfl, b⟩)⟩
  | simd _ l _ b => exact ⟨_, _, rfl, by omega, by simp only [List.length_append, le_length]; omega, .inr (.inr ⟨rfl, _, _, _, rfl, b⟩)⟩
theorem Data.unique {e s b o o'} (h : Data e s b o) (g : Data e s b o') (m : s.most ≤ maxSize) : o = o' := by
  obtain ⟨t, d, rfl, a, l, h⟩ := h.parts m
  obtain ⟨t', d', q, a', l', g⟩ := g.parts m
  obtain ⟨rfl, rfl, _⟩ := chunk_inj (f := []) (f' := []) a a' l l' (by rw [q])
  rcases h with ⟨h, c, rfl⟩ | ⟨h, c, x, _, rfl, b⟩ | ⟨h, c, x, _, rfl, b⟩ <;> rcases g with ⟨g, c', q⟩ | ⟨g, c', x', _, q, b'⟩ | ⟨g, c', x', _, q, b'⟩ <;>
    first | omega | (obtain rfl := le_cancel q; first | rfl | exact (b.unique b').2)
theorem Eof.parts {n b} (h : Eof n b) : ∃ d, b = chunk 0x20 d ∧ d.length < 2 ^ 24 := by
  rcases h with rfl | ⟨v, h, rfl⟩
  · exact ⟨_, rfl, by simp⟩
  · exact ⟨_, rfl, by have := h.2.1; omega⟩
theorem ident_length (info) : (ident info).length < 2 ^ 24 := by unfold ident; split <;> simp
theorem ident_inj {i j} (h : i < 256) (h' : j < 256) (e : ident i = ident j) : i = j := by
  simp only [ident, List.cons_append, List.cons.injEq] at e
  exact byte_inj h h' e.2.2.2.2.2.1

/-! ### Files -/
/-- What is at the start of the rest of a file, by the type of the chunk. -/
theorem Rest.parts {e p b out} (h : Rest e p b out) (m : ∀ s, p = .inside s → s.most ≤ maxSize) : b = [] ∧ out = [] ∨ ∃ t d f, b = chunk t d ++ f ∧ t < 256 ∧ d.length < 2 ^ 24 ∧
    (t = 0x20 ∧ Rest e .between f out ∨
     t = 0xff ∧ (∃ info c dict f', d = Fmt.ident info ∧ info < 256 ∧ info % 16 ≤ 13 ∧
       (if info.testBit 7 then ∃ d, DictChunk e c d ∧ dict = some d else c = [] ∧ dict = .none) ∧ f = c ++ f' ∧
       Rest e (.inside ⟨info.testBit 6, 2 ^ (10 + info % 16), dict, 0⟩) f' out) ∨
     (t = 1 ∨ t = 2 ∨ t = 3 ∨ t = 16) ∧ (∃ s o out', p = .inside s ∧ Data e s (chunk t d) o ∧ Rest e (.inside { s with size := s.size + o.length }) f out' ∧ out = o ++ out') ∨
     Skipped t ∧ Rest e p f out) := by
  cases h with
  | done _ => exact .inl ⟨rfl, rfl⟩
  | empty _ h r => obtain ⟨d, rfl, l⟩ := h.parts; exact .inr ⟨_, _, _, rfl, by omega, l, .inl ⟨rfl, r⟩⟩
  | eof h r => obtain ⟨d, rfl, l⟩ := h.parts; exact .inr ⟨_, _, _, rfl, by omega, l, .inl ⟨rfl, r⟩⟩
  | ident _ a b c r => exact .inr ⟨_, _, _, List.append_assoc .., by omega, ident_length _, .inr (.inl ⟨rfl, _, _, _, _, rfl, a, b, c, rfl, r⟩)⟩
  | skip _ k l r => exact .inr ⟨_, _, _, rfl, by unfold Skipped at k; omega, l, .inr (.inr (.inr ⟨k, r⟩))⟩
  | data h r =>
    obtain ⟨t, d, rfl, a, l, q⟩ := h.parts (m _ rfl)
    have : t = 1 ∨ t = 2 ∨ t = 3 ∨ t = 16 := by rcases q with ⟨q, _⟩ | ⟨q, _⟩ | ⟨q, _⟩ <;> omega
    exact .inr ⟨_, _, _, rfl, a, l, .inr (.inr (.inl ⟨this, _, _, _, rfl, h, r, rfl⟩))⟩
theorem Rest.unique {e} : ∀ n b, b.length ≤ n → ∀ p out out', (∀ s, p = .inside s → s.most ≤ maxSize) → Rest e p b out → Rest e p b out' → out = out' := by
  intro n
  induction n with
  | zero =>
    intro b l p out out' m h g
    obtain rfl := List.length_eq_zero_iff.1 (Nat.le_zero.1 l)
    rcases h.parts m with ⟨_, rfl⟩ | ⟨_, _, _, h, _⟩
    · rcases g.parts m with ⟨_, rfl⟩ | ⟨_, _, _, g, _⟩
      · rfl
      · simp [chunk] at g
    · simp [chunk] at h
  | succ n ih =>
    intro b l p out out' m h g
    rcases h.parts m with ⟨rfl, rfl⟩ | ⟨t, d, f, rfl, ht, hd, h'⟩
    · rcases g.parts m with ⟨_, rfl⟩ | ⟨_, _, _, g, _⟩
      · rfl
      · simp [chunk] at g
    · rcases g.parts m with ⟨g, _⟩ | ⟨t', d', f', q, ht', hd', g'⟩
      · simp [chunk] at g
      · obtain ⟨rfl, rfl, rfl⟩ := chunk_inj ht ht' hd hd' q
        have l : f.length ≤ n := by simp only [chunk, List.length_append, List.length_cons] at l; omega
        clear h g
        unfold Skipped at h' g'
        rcases h' with ⟨a, h⟩ | ⟨a, i, c, dict, f1, rfl, i1, i2, i3, rfl, h⟩ | ⟨a, s, o, o1, rfl, h1, h2, rfl⟩ | ⟨a, h⟩ <;>
          rcases g' with ⟨b, g⟩ | ⟨b, i', c', dict', f1', j, j1, j2, j3, j4, g⟩ | ⟨b, s', o', o1', j, g1, g2, rfl⟩ | ⟨b, g⟩ <;> try omega
        · exact ih _ l _ _ _ (by simp) h g
        · obtain rfl := ident_inj i1 j1 j
          have ⟨u, v⟩ : dict = dict' ∧ f1 = f1' := by
            by_cases z : i.testBit 7 = true
            · rw [ite_eq_left z] at i3 j3
              obtain ⟨x, y, rfl⟩ := i3
              obtain ⟨x', y', rfl⟩ := j3
              obtain ⟨rfl, z⟩ := y.unique y' j4
              exact ⟨rfl, z⟩
            · rw [ite_eq_right z] at i3 j3
              obtain ⟨rfl, rfl⟩ := i3
              obtain ⟨rfl, rfl⟩ := j3
              exact ⟨rfl, j4⟩
          subst u v
          refine ih f1 (by have := List.length_append (as := c) (bs := f1); omega) _ _ _ ?_ h g
          intro s k; cases k
          exact Nat.pow_le_pow_right (by omega) (by omega : 10 + i % 16 ≤ 23)
        · cases j
          obtain rfl := h1.unique g1 (m _ rfl)
          rw [ih _ l _ _ _ (by intro _ k; cases k; exact m s rfl) h2 g2]
        · exact ih _ l _ _ _ m h g
/-- A file has one output. -/
theorem File.unique {e b out out'} (h : File e b out) (g : File e b out') : out = out' := Rest.unique _ _ (Nat.le_refl _) _ _ _ (by simp) h g
end Minlz.Fmt
