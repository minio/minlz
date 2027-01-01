import Minlz.Quiet
import Minlz.TCB.HuffmanTree
/-! # The tree of a table of codes

`Table.build` in internal/pivco/table.go makes the tree in the order in which the encoder walks it, from chunks of ranks that are sorted by depth. Here is why each record of the schedule codes the ranks that it says. -/
namespace Minlz.Huffman.Build
variable {s s' : Nat → Node} {r lo hi e : Nat}
theorem Tree.grows (t : Tree s r lo hi e) : r < e ∧ lo + 1 < hi ∧ e - r < hi - lo := by
  induction t with
  | @flat r lo d _ _ h => have := Nat.pow_le_pow_right (n := 2) (by decide) h; omega
  | both => omega
  | leafLeft => omega
  | full => omega
theorem Tree.keep (t : Tree s r lo hi e) (h : ∀ i, r ≤ i → i < e → s' i = s i) : Tree s' r lo hi e := by
  induction t with
  | flat k p g => exact .flat (by rw [h _ (by omega) (by omega)]; exact k) (by rw [h _ (by omega) (by omega)]; exact p) g
  | both k p => exact .both (by rw [h _ (by omega) (by omega)]; exact k) (by rw [h _ (by omega) (by omega)]; exact p)
  | leafLeft k p t ih =>
    have g := t.grows
    have q := h _ (Nat.le_refl _) (by omega)
    exact .leafLeft (by rw [q]; exact k) (by rw [q]; exact p) (ih fun i a b => h i (by omega) b)
  | full k p o t u ih ih' =>
    have g := t.grows; have g' := u.grows
    have q := h _ (Nat.le_refl _) (by omega)
    exact .full (by rw [q]; exact k) (by rw [q]; exact p) (by rw [q]; exact o) (ih fun i a b => h i (by omega) (by omega)) (ih' fun i a b => h i (by omega) b)
theorem Child.grows (t : Child s r lo hi e) : r ≤ e ∧ lo < hi ∧ e - r < hi - lo := by
  rcases t with t | t
  · omega
  · have := t.grows; omega
theorem Child.keep (t : Child s r lo hi e) (h : ∀ i, r ≤ i → i < e → s' i = s i) : Child s' r lo hi e := t.imp_right (·.keep h)
theorem Chain.keep : ∀ {l : List Frame} {r k : Nat}, Chain s l r k → (∀ i, i < r → s' i = s i) → Chain s' l r k
  | [], _, _, c, _ => c
  | f :: fs, r, k, c, h => by
    obtain ⟨c, d⟩ := c
    refine ⟨?_, d.keep fun i hi => h i ?_⟩
    · split at c <;> rename_i g
      · rw [ite_eq_left g]; exact ⟨c.1.keep fun i a b => h i (by omega), c.2⟩
      · rw [ite_eq_right g]; exact c
    · split at c
      · have := c.1.grows; omega
      · omega
/-- How many nodes wait for their left child. -/
def lefts (l : List Frame) : Nat := (l.filter (!·.right)).length
theorem Chain.count : ∀ {l : List Frame} {r k : Nat}, Chain s l r k → r ≤ k + lefts l
  | [], _, _, c => by simp only [Chain] at c; omega
  | f :: fs, r, k, c => by
    have := c.2.count
    have c := c.1
    split at c <;> rename_i g
    · have := c.1.grows; simp only [lefts, List.filter_cons, g, Bool.not_true, Bool.false_eq_true, ite_false] at *; omega
    · simp only [Bool.not_eq_true] at g; simp only [lefts, List.filter_cons, g, Bool.not_false, ite_true, List.length_cons] at *; omega
/-- A new node. -/
theorem Chain.push {l : List Frame} {r k : Nat} (c : Chain s l r k) (a b : Nat) : Chain s (⟨r, k, a, b, false⟩ :: l) (r + 1) k := ⟨by simp, c⟩
/-- The left child is done. -/
theorem Chain.flip {f : Frame} {l : List Frame} {r k k' r' : Nat} (c : Chain s (f :: l) r k) (g : f.right = false) (t : Child s r k k' r') : Chain s ({ f with right := true, rrec := r', rrank := k' } :: l) r' k' := by
  obtain ⟨c, d⟩ := c
  rw [g] at c; simp only [Bool.false_eq_true, ite_false] at c
  obtain ⟨rfl, rfl⟩ := c
  exact ⟨by rw [ite_eq_left rfl]; exact ⟨t, rfl, rfl⟩, d⟩
/-- What `build` writes for a node when both children are done. -/
def closed (f : Frame) : Node := ⟨if f.rrec = f.self + 1 ∧ f.rrank = f.lrank + 1 then 3 else 0, f.rrank - 1, f.rrec - f.self⟩
/-- The right child is done, and is no leaf: the node is, too. -/
theorem Chain.pop {f : Frame} {l : List Frame} {r k k' r' : Nat} (c : Chain s (f :: l) r k) (g : f.right = true) (t : Tree s r k k' r') (w : s' f.self = closed f) (h : ∀ i, i ≠ f.self → s' i = s i) :
    Chain s' l f.self f.lrank ∧ Tree s' f.self f.lrank k' r' := by
  obtain ⟨c, d⟩ := c
  rw [ite_eq_left g] at c
  obtain ⟨a, rfl, rfl⟩ := c
  have := a.grows
  refine ⟨d.keep fun i hi => h i (by omega), ?_⟩
  have t := t.keep (s' := s') fun i a b => h i (by omega)
  rcases a with ⟨e, e'⟩ | a
  · have w : s' f.self = ⟨3, f.rrank - 1, f.rrec - f.self⟩ := by rw [w, closed, ite_eq_left ⟨e', e⟩]
    rw [e, e'] at t
    exact .leafLeft (by rw [w]) (by rw [w]; show f.rrank - 1 = _; omega) t
  · have y := a.grows
    have w : s' f.self = ⟨0, f.rrank - 1, f.rrec - f.self⟩ := by rw [w, closed, ite_eq_right (by omega)]
    exact .full (by rw [w]) (by rw [w]; show f.rrank - 1 + 1 = _; omega) (by rw [w]; show f.self + (f.rrec - f.self) = _; omega) (a.keep fun i a b => h i (by omega)) t
theorem before_lt : ∀ {l : List Frame}, l.length ≤ 11 → before l + 2 ^ (11 - l.length) ≤ 2 ^ 11 ∧ 2 ^ (11 - l.length) ∣ before l
  | [], _ => by simp [before]
  | f :: fs, h => by
    simp only [List.length_cons] at h ⊢
    obtain ⟨a, b⟩ := before_lt (l := fs) (by omega)
    have p : 2 ^ (11 - fs.length) = 2 * 2 ^ (11 - (fs.length + 1)) := by rw [← Nat.pow_succ']; congr 1; omega
    have q : 10 - fs.length = 11 - (fs.length + 1) := by omega
    have b' : 2 ^ (11 - (fs.length + 1)) ∣ before fs := Nat.dvd_trans ⟨2, by rw [p]; omega⟩ b
    simp only [before, q]
    split
    · exact ⟨by omega, (Nat.dvd_add_iff_right (Nat.dvd_refl _)).1 b'⟩
    · exact ⟨by omega, by simpa using b'⟩
/-- What is still to come is at least one chunk for the next node, and one for each node that waits for its left child. -/
theorem before_lefts : ∀ {l : List Frame}, l.length ≤ 11 → before l + (1 + lefts l) * 2 ^ (11 - l.length) ≤ 2 ^ 11
  | [], _ => by simp [before, lefts]
  | f :: fs, h => by
    simp only [List.length_cons] at h ⊢
    have a := before_lefts (l := fs) (by omega)
    have p : 2 ^ (11 - fs.length) = 2 * 2 ^ (11 - (fs.length + 1)) := by rw [← Nat.pow_succ']; congr 1; omega
    have q : 10 - fs.length = 11 - (fs.length + 1) := by omega
    simp only [before, q]
    rw [p] at a
    generalize 2 ^ (11 - (fs.length + 1)) = x at *
    rw [Nat.add_mul, Nat.mul_left_comm (lefts fs) 2 x] at a
    cases g : f.right
    · have : lefts (f :: fs) = lefts fs + 1 := by simp [lefts, g]
      rw [this, show 1 + (lefts fs + 1) = lefts fs + 2 by omega, Nat.add_mul]
      simp only [Bool.false_eq_true, ite_false]; omega
    · have : lefts (f :: fs) = lefts fs := by simp [lefts, g]
      rw [this, Nat.add_mul, ite_eq_left rfl]; omega
theorem weights_dvd {d : Nat} (h : d ≤ 11) : ∀ {l : List Chunk}, (∀ c ∈ l, c.depth ≤ d) → 2 ^ (11 - d) ∣ weights l
  | [], _ => ⟨0, by simp [weights]⟩
  | c :: l, g => by
    have a := weights_dvd h (l := l) fun c hc => g c (List.mem_cons_of_mem _ hc)
    have b : 2 ^ (11 - d) ∣ c.weight := Nat.pow_dvd_pow 2 (by have := g c List.mem_cons_self; omega)
    simpa [weights] using Nat.dvd_add b a
theorem weights_le {d : Nat} : ∀ {l : List Chunk}, (∀ c ∈ l, d ≤ c.depth) → weights l ≤ ranks l * 2 ^ (11 - d)
  | [], _ => by simp [weights]
  | c :: l, g => by
    have a := weights_le (l := l) fun c hc => g c (List.mem_cons_of_mem _ hc)
    have b : c.weight ≤ 2 ^ (11 - d) := Nat.pow_le_pow_right (by decide) (by have := g c List.mem_cons_self; omega)
    have p : 1 ≤ 2 ^ c.bit := Nat.one_le_two_pow
    have q := Nat.mul_le_mul p b
    simp only [weights, ranks, List.map_cons, List.sum_cons, Nat.add_mul] at *; omega
/-- **A lone leaf is never a right child**: all chunks before it are less deep, so that the next node is a left child. -/
theorem leaf_left {f : Frame} {fs : List Frame} (h : fs.length < 11) (D : 2 ^ (11 - fs.length) ∣ before (f :: fs)) : f.right = false := by
  cases g : f.right
  · rfl
  · have b := (before_lt (l := fs) (by omega)).2
    simp only [before, g, ite_true] at D
    have := Nat.le_of_dvd (Nat.two_pow_pos _) ((Nat.dvd_add_iff_left b).2 D)
    have := Nat.pow_lt_pow_right (a := 2) (by decide) (show 10 - fs.length < 11 - fs.length by omega)
    omega
/-- There is a record left for the next node: there are fewer records than ranks. -/
theorem Chain.room {l : List Frame} {r k : Nat} {done todo : List Chunk} (c : Chain s l r k) (h : l.length ≤ 11) (W : weights (done ++ todo) = 2 ^ 11) (b : before l = weights done) (t : ∀ c ∈ todo, l.length ≤ c.depth) :
    r + 1 ≤ k + ranks todo := by
  have a := c.count
  have e := before_lefts h
  have f := weights_le t
  have p := Nat.two_pow_pos (11 - l.length)
  have w : weights done + weights todo = 2 ^ 11 := by rw [← W]; simp [weights]
  have := Nat.le_of_mul_le_mul_right (show (1 + lefts l) * 2 ^ (11 - l.length) ≤ ranks todo * 2 ^ (11 - l.length) by omega) p
  omega
theorem weights_snoc (done : List Chunk) (c : Chunk) : weights (done ++ [c]) = weights done + c.weight := by simp [weights]
/-- The next chunk is a leaf. -/
theorem Closing.leaf {l : List Frame} {r k : Nat} {done : List Chunk} {c : Chunk} (C : Chain s l r k) (h : l.length ≤ 11) (d : c.depth = l.length) (b : before l = weights done) (D : ∀ a ∈ done, a.depth < c.depth) : Closing s l r (k + 1) (done ++ [c]) where
  child := ⟨r, k, C, .inl ⟨rfl, rfl⟩, .inr fun f fs e => by
    subst e
    simp only [List.length_cons] at h d
    refine leaf_left (fs := fs) (by omega) ?_
    rw [b]; exact weights_dvd (by omega) fun a ha => by have := D a ha; omega⟩
  short := h
  sum := by rw [weights_snoc, b, Chunk.weight, d]
/-- The next chunk has a record. -/
theorem Closing.tree {l : List Frame} {r k k' : Nat} {done : List Chunk} {c : Chunk} (C : Chain s l r k) (h : l.length ≤ 11) (d : c.depth = l.length) (b : before l = weights done) (w : ∀ i, i < r → s' i = s i) (t : Tree s' r k k' (r + 1)) :
    Closing s' l (r + 1) k' (done ++ [c]) where
  child := ⟨r, k, C.keep w, .inr t, .inl t⟩
  short := h
  sum := by rw [weights_snoc, b, Chunk.weight, d]
theorem Closing.pop {f : Frame} {l : List Frame} {r k : Nat} {done : List Chunk} (C : Closing s (f :: l) r k done) (g : f.right = true) (w : s' f.self = closed f) (h : ∀ i, i ≠ f.self → s' i = s i) : Closing s' l r k done := by
  obtain ⟨⟨r₀, k₀, c, _, t⟩, n, e⟩ := C
  simp only [List.length_cons] at n e
  have t := t.resolve_right fun a => by rw [a f l rfl] at g; exact absurd g (by decide)
  have := c.pop g t w h
  refine ⟨⟨_, _, this.1, .inr this.2, .inl this.2⟩, by omega, ?_⟩
  have p : 2 ^ (11 - l.length) = 2 * 2 ^ (11 - (l.length + 1)) := by rw [← Nat.pow_succ']; congr 1; omega
  simp only [before, g, ite_true, show 10 - l.length = 11 - (l.length + 1) by omega] at e
  omega
theorem Closing.flip {f : Frame} {l : List Frame} {r k : Nat} {done : List Chunk} (C : Closing s (f :: l) r k done) (g : f.right = false) : Open s ({ f with right := true, rrec := r, rrank := k } :: l) r k done := by
  obtain ⟨⟨r₀, k₀, c, t, _⟩, n, e⟩ := C
  refine ⟨c.flip g t, n, ?_⟩
  simp only [List.length_cons] at n e
  simp only [before, g, ite_true, Bool.false_eq_true, ite_false, show 10 - l.length = 11 - (l.length + 1) by omega] at e ⊢
  omega
theorem Closing.last {r k : Nat} {done : List Chunk} (C : Closing s [] r k done) : weights done = 2 ^ 11 ∧ Child s 0 0 k r := by
  obtain ⟨⟨r₀, k₀, c, t, _⟩, n, e⟩ := C
  obtain ⟨rfl, rfl⟩ := c
  exact ⟨by rw [← e]; rfl, t⟩
/-- The stack is empty only after the last chunk. -/
theorem Closing.more {l : List Frame} {r k : Nat} {done todo : List Chunk} (C : Closing s l r k done) (W : weights (done ++ todo) = 2 ^ 11) (h : todo ≠ []) : l ≠ [] := by
  rintro rfl
  have := C.last.1
  obtain ⟨c, t, rfl⟩ := List.exists_cons_of_ne_nil h
  have p : 1 ≤ c.weight := Nat.one_le_two_pow
  simp [weights] at *; omega
theorem Open.push {l : List Frame} {r k : Nat} {done : List Chunk} (C : Open s l r k done) (h : l.length < 11) (a b : Nat) : Open s (⟨r, k, a, b, false⟩ :: l) (r + 1) k done :=
  ⟨C.chain.push a b, h, by simpa [before] using C.sum⟩
/-! ## What the contracts in internal/pivco/table_lean.go say -/
theorem frames_length (F : Nat → Frame) : ∀ n, (frames F n).length = n
  | 0 => rfl
  | n + 1 => by rw [frames, List.length_cons, frames_length F n]
theorem frames_eq {F G : Nat → Frame} : ∀ {n : Nat}, (∀ i, i < n → G i = F i) → frames G n = frames F n
  | 0, _ => rfl
  | n + 1, h => by rw [frames, frames, h n (by omega), frames_eq fun i hi => h i (by omega)]
variable {F F' : Nat → Frame} {D D' : Nat → Nat} {sp k d j n : Nat} {c : Nat → Chunk} {x : Nat → Nat}
theorem first_succ (c : Nat → Chunk) (j : Nat) : first c (j + 1) = first c j ++ [c j] := by simp [first, List.range_succ]
theorem first_add (c : Nat → Chunk) (j m : Nat) : first c (j + m) = first c j ++ first (fun i => c (j + i)) m := by simp [first, List.range_add]
theorem weights_append (a b : List Chunk) : weights (a ++ b) = weights a + weights b := by simp [weights]
theorem ranks_append (a b : List Chunk) : ranks (a ++ b) = ranks a + ranks b := by simp [ranks]
theorem Planned.sorted (P : Planned c x n) {i : Nat} (h : i < j) (g : j < n) : (c i).depth ≤ (c j).depth ∧ ((c i).depth = (c j).depth → (c j).bit ≠ 0) := by
  have o := P.order
  rw [Ordered, first, List.pairwise_map] at o
  have := List.pairwise_iff_getElem.1 o i j (by simp; omega) (by simp; omega) h
  simpa using this
theorem Planned.later (P : Planned c x n) {i : Nat} (h : j ≤ i) (g : i < n) : (c j).depth ≤ (c i).depth := by
  rcases Nat.lt_or_eq_of_le h with h | rfl
  · exact (P.sorted h g).1
  · exact Nat.le_refl _
/-- What the chunks from `j` on are, if all of them are at least as deep as the next node. -/
theorem Planned.rest (P : Planned c x n) (h : j ≤ n) {e : Nat} (g : ∀ i, j ≤ i → i < n → e ≤ (c i).depth) :
    2 ^ 11 = weights (first c j) + weights (first (fun i => c (j + i)) (n - j)) ∧ weights (first (fun i => c (j + i)) (n - j)) ≤ ranks (first (fun i => c (j + i)) (n - j)) * 2 ^ (11 - e) ∧ ranks (first c j) + ranks (first (fun i => c (j + i)) (n - j)) ≤ 256 := by
  have a := P.whole; have b := P.few
  rw [show n = j + (n - j) by omega, first_add, weights_append] at a
  rw [show n = j + (n - j) by omega, first_add, ranks_append] at b
  refine ⟨a.symm, weights_le fun a ha => ?_, b⟩
  simp only [first, List.mem_map, List.mem_range] at ha
  obtain ⟨i, hi, rfl⟩ := ha
  exact g _ (by omega) (by omega)
theorem lefts_le (l : List Frame) : lefts l ≤ l.length := List.length_filter_le _ _
theorem Ready.small (R : Ready s F D sp r k d c j) (P : Planned c x n) (h : j ≤ n) : k ≤ 256 ∧ r ≤ 267 ∧ sp ≤ 11 := by
  have a := (P.rest (e := 0) h fun _ _ _ => Nat.zero_le _).2.2
  have b := R.now.chain.count
  have e := lefts_le (frames F sp)
  have f := R.now.short
  rw [frames_length] at e f
  have := R.rank
  omega
/-- A new node goes on the stack. -/
theorem Ready.push (R : Ready s F D sp r k d c j) (h : sp < 11) {a b : Nat} (e : F' sp = ⟨r, k, a, b, false⟩) (f : D' sp = d) (g : ∀ i, i < sp → F' i = F i ∧ D' i = D i) : Ready s F' D' (sp + 1) (r + 1) k (d + 1) c j where
  now := by
    rw [frames, e, frames_eq fun i hi => (g i hi).1]
    exact R.now.push (by rw [frames_length]; exact h) a b
  rank := R.rank
  same := by rw [R.same]
  depths i hi := by
    by_cases q : i = sp
    · subst q; exact f.trans R.same
    · rw [(g i (by omega)).2]; exact R.depths i (by omega)
theorem Ready.leaf (R : Ready s F D sp r k d c j) (P : Planned c x n) (h : j < n) (e : sp = (c j).depth) (b : (c j).bit = 0) : Placed s F D sp r (k + 1) c j where
  now := by
    rw [first_succ]
    refine .leaf R.now.chain R.now.short (by rw [frames_length]; exact e.symm) R.now.sum fun a ha => ?_
    simp only [first, List.mem_map, List.mem_range] at ha
    obtain ⟨i, hi, rfl⟩ := ha
    have := P.sorted hi h
    have : (c i).depth ≠ (c j).depth := fun q => this.2 q b
    omega
  rank := by rw [first_succ, ranks_append, ← R.rank]; simp [ranks, b]
  le := by omega
  depths := R.depths
theorem Ready.tree (R : Ready s F D sp r k d c j) (e : sp = (c j).depth) (w : ∀ i, i < r → s' i = s i) (t : Tree s' r k (k + 2 ^ (c j).bit) (r + 1)) : Placed s' F D sp (r + 1) (k + 2 ^ (c j).bit) c j where
  now := by
    rw [first_succ]
    exact .tree R.now.chain R.now.short (by rw [frames_length]; exact e.symm) R.now.sum w t
  rank := by rw [first_succ, ranks_append, ← R.rank]; simp [ranks]
  le := by omega
  depths := R.depths
/-- The record of a chunk that is not a leaf. -/
def record (b k : Nat) : Node := ⟨if b = 1 then 2 else 1 + 4 * b, k, 0⟩
theorem Ready.place (R : Ready s F D sp r k d c j) (e : sp = (c j).depth) (b : (c j).bit ≠ 0) (w : s' r = record (c j).bit k) (h : ∀ i, i ≠ r → s' i = s i) : Placed s' F D sp (r + 1) (k + 2 ^ (c j).bit) c j := by
  refine R.tree e (fun i hi => h i (by omega)) ?_
  by_cases q : (c j).bit = 1
  · rw [q] at w ⊢; exact .both (by rw [w]; rfl) (by rw [w]; rfl)
  · exact .flat (by rw [w, record, ite_eq_right q]) (by rw [w]; rfl) (by omega)
/-- There is room for the records, and the ranks are bytes. -/
theorem Placed.room (C : Placed s F D sp r k c j) (P : Planned c x n) (h : j < n) : k + lefts (frames F sp) ≤ 256 ∧ r + 1 ≤ k + lefts (frames F sp) := by
  obtain ⟨⟨r₀, k₀, c', t, _⟩, m, e⟩ := C.now
  have a := c'.count
  have b := t.grows
  have f := before_lefts m
  rw [frames_length] at e f
  have g := P.rest (j := j + 1) (e := sp) (by omega) fun i hi hn => Nat.le_trans C.le (P.later (by omega) hn)
  have p := Nat.two_pow_pos (11 - sp)
  rw [Nat.add_mul] at f
  have := Nat.le_of_mul_le_mul_right (show lefts (frames F sp) * 2 ^ (11 - sp) ≤ ranks (first (fun i => c (j + 1 + i)) (n - (j + 1))) * 2 ^ (11 - sp) by omega) p
  have := C.rank
  omega
theorem Ready.room (R : Ready s F D sp r k d c j) (P : Planned c x n) (h : j < n) (e : sp = (c j).depth) (b : (c j).bit ≠ 0) : r < 255 ∧ k + 2 ^ (c j).bit ≤ 256 := by
  have := (R.place (s' := fun i => if i = r then record (c j).bit k else s i) e b (ite_eq_left rfl) fun i hi => ite_eq_right hi).room P h
  omega
/-- What the last frame has, if its right child is done. -/
theorem Placed.top (C : Placed s F D (sp + 1) r k c j) (P : Planned c x n) (h : j < n) (g : (F sp).right = true) :
    (F sp).self + 2 ≤ r ∧ r ≤ 255 ∧ (F sp).self + 1 ≤ (F sp).rrec ∧ (F sp).rrec ≤ (F sp).self + 255 ∧ (F sp).lrank < (F sp).rrank ∧ (F sp).rrank ≤ 255 := by
  obtain ⟨a, b⟩ := C.room P h
  obtain ⟨r₀, k₀, c', t, q⟩ := C.now.child
  obtain ⟨c', _⟩ := c'
  rw [ite_eq_left g] at c'
  obtain ⟨c', rfl, rfl⟩ := c'
  have := c'.grows
  have t := (q.resolve_right fun q => by rw [q _ _ rfl] at g; exact absurd g (by decide)).grows
  omega
theorem Placed.pop (C : Placed s F D (sp + 1) r k c j) (g : (F sp).right = true) (w : s' (F sp).self = closed (F sp)) (h : ∀ i, i ≠ (F sp).self → s' i = s i) : Placed s' F D sp r k c j :=
  ⟨C.now.pop g w h, C.rank, by have := C.le; omega, fun i hi => C.depths i (by omega)⟩
theorem Placed.flip (C : Placed s F D (sp + 1) r k c j) (g : (F sp).right = false) (e : F' sp = { F sp with right := true, rrec := r, rrank := k }) (f : D' sp = D sp) (h : ∀ i, i < sp → F' i = F i ∧ D' i = D i) : Ready s F' D' (sp + 1) r k (D sp + 1) c (j + 1) where
  now := by rw [frames, e, frames_eq fun i hi => (h i hi).1]; exact C.now.flip g
  rank := C.rank
  same := by rw [C.depths sp (by omega)]
  depths i hi := by
    by_cases q : i = sp
    · subst q; rw [f]; exact C.depths i (by omega)
    · rw [(h i (by omega)).2]; exact C.depths i (by omega)
theorem weights_half : ∀ {l : List Chunk}, (∀ c ∈ l, 1 ≤ c.depth + c.bit) → weights l ≤ ranks l * 2 ^ 10
  | [], _ => by simp [weights]
  | c :: l, g => by
    have a := weights_half (l := l) fun c hc => g c (List.mem_cons_of_mem _ hc)
    have b : c.weight ≤ 2 ^ c.bit * 2 ^ 10 := by rw [← Nat.pow_add]; exact Nat.pow_le_pow_right (by decide) (by have := g c List.mem_cons_self; omega)
    simp only [weights, ranks, List.map_cons, List.sum_cons, Nat.add_mul] at *; omega
/-- The stack is empty only after the last chunk, and then the tree is whole. -/
theorem Placed.done (C : Placed s F D 0 r k c j) (P : Planned c x n) (h : j < n) : j + 1 = n ∧ Tree s 0 0 k r ∧ k ≤ 256 := by
  obtain ⟨a, t⟩ := C.now.last
  have w := P.whole
  have u : j + 1 = n := by
    refine Nat.le_antisymm h (Nat.le_of_not_lt fun g => ?_)
    rw [show n = j + 1 + ((n - (j + 2)) + 1) by omega, first_add, weights_append, a, first_succ, weights_append] at w
    have : 1 ≤ weights [c (j + 1 + (n - (j + 2)))] := by simp only [weights, List.map_cons, List.map_nil, List.sum_cons, List.sum_nil, Chunk.weight]; have := Nat.two_pow_pos (11 - (c (j + 1 + (n - (j + 2)))).depth); omega
    omega
  subst u
  refine ⟨rfl, t.resolve_left fun q => ?_, by rw [C.rank]; exact P.few⟩
  have := weights_half (l := first c (j + 1)) fun a ha => by
    simp only [first, List.mem_map, List.mem_range] at ha
    obtain ⟨i, hi, rfl⟩ := ha
    exact (P.each i hi).2.2.1
  rw [w, ← C.rank, q.1] at this
  exact absurd this (by decide)
theorem Walking.start (P : Planned c x n) : Walking s F D 0 0 0 0 c n 0 where
  le := Nat.zero_le _
  now _ := ⟨⟨⟨⟨rfl, rfl⟩, Nat.zero_le _, rfl⟩, rfl, rfl, fun _ h => absurd h (by omega)⟩, fun _ _ _ => Nat.zero_le _⟩
  last e := by subst e; exact absurd (show 0 = 2 ^ 11 from P.whole) (by decide)
theorem Walking.more (P : Planned c x n) (h : j < n) (R : Ready s F D sp r k d c (j + 1)) (g : sp ≤ (c j).depth) : Walking s F D sp r k d c n (j + 1) where
  le := h
  now _ := ⟨R, fun i hi hn => Nat.le_trans g (P.later (by omega) hn)⟩
  last e := by
    subst e
    have a := (before_lt R.now.short).1
    rw [R.now.sum, P.whole] at a
    have := Nat.two_pow_pos (11 - (frames F sp).length); omega
theorem Walking.stop (P : Planned c x n) (h : j < n) (C : Placed s F D 0 r k c j) : Walking s F D 0 r k d c n (j + 1) :=
  ⟨h, fun g => absurd (C.done P h).1 (by omega), fun _ => (C.done P h).2⟩
end Minlz.Huffman.Build
