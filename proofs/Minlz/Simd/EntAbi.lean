import Minlz.Simd.Abi
import Minlz.Simd.Ent
import Minlz.Simd.Cont
/-! What the loops for SIMD blocks with a phrase book, or with a dictionary's content in a buffer of its own, are given, and what they do, in Verified Garbage's terms: `Pre` and `Done`. The theorems of both
architectures are about them. -/
namespace Minlz.Simd.Ent
open Minlz.Asm
open VG (Mem Addr Region InRegions)

/-- The number of 32 bits that the directory of a phrase book has for entry `e`: where in the book it begins, and in the top byte how long it is. -/
def ptrAt (mem : Mem) (dir : Addr) (e : Nat) : Nat := (mem.readW (dir + BitVec.ofNat 64 (4 * e)) 32).toNat
/-- The phrase book that is in memory. -/
def bookAt (mem : Mem) (book dir : Addr) : Book := fun e =>
  (List.range (ptrAt mem dir e / 2 ^ 24)).map fun j => mem (book + BitVec.ofNat 64 (ptrAt mem dir e % 2 ^ 24 + j))

/-- The arguments of a loop: those of the other loops, and the phrase book. `phrases` is its size, or none if there is no phrase book, and `top` is where
the operations have to end that the loop runs. Positions in the output count from the start of the content, if there is one. The loops with AVX-512 take the length
of `raw` too, and no content. -/
structure Call extends Simd.Call where
  (book dir : Addr)
  phrases : Option Nat
  top : Nat
  /-- The content of a dictionary, and its size, for the loops that leave it in a buffer of its own. With the others all of the output is in `dst`. -/
  cont : Option (Addr × Nat) := none
namespace Call
variable (a : Call) (mem : Mem)
def phr : Book := bookAt mem a.book a.dir
def chunk : Chunk := a.toCall.chunk mem
def pos : Pos := a.toCall.pos mem
/-- Where the operations end, if the loop runs all of them. -/
def fin : Pos := go (a.phr mem) (a.chunk mem) 0 a.n (a.pos mem)
/-- How long the content is, and where: the output from position `cl` on is in `dst`. -/
def cl : Nat := match a.cont with | some c => c.2 | none => 0
def ct : Addr := match a.cont with | some c => c.1 | none => 0
/-- The first `n` bytes of the output. -/
def out (n : Nat) : Bytes := match a.cont with | some c => bytes mem c.1 c.2 ++ bytes mem a.dst (n - c.2) | none => bytes mem a.dst n
/-- What may be read: of each stream what the operations use of it and 8 bytes more, or 64 of the literals; all of `raw` if its length is given; the phrase book with its directory; and the content and 64 bytes more. -/
def bufs : List (Addr × Nat) :=
  [(a.tok, a.n + 8), (a.ll, (a.fin mem).ll + 8), (a.offc, (a.fin mem).sym + 8), (a.esc, (a.fin mem).esc + 8), (a.raw, max ((a.fin mem).bit / 8 + 8) (a.nraw.getD 0)), (a.lits, (a.fin mem).lit + 64)] ++
    (match a.phrases with | some s => [(a.dir, 262144), (a.book, s)] | none => []) ++ match a.cont with | some c => [(c.1, c.2 + 64)] | none => []
/-- The arguments in their order. The loops that have the content in `dst` do not use the last two. -/
def args : List Addr := match a.nraw with
  | some k => [a.dst, a.lits, a.tok, a.ll, a.offc, a.raw, BitVec.ofNat 64 k, a.esc, BitVec.ofNat 64 a.n, BitVec.ofNat 64 a.bit, a.st, a.book, a.dir, BitVec.ofNat 64 a.top] ++ []
  | none => [a.dst, a.lits, a.tok, a.ll, a.offc, a.raw, a.esc, BitVec.ofNat 64 a.n, BitVec.ofNat 64 a.bit, a.st, a.book, a.dir, BitVec.ofNat 64 a.top] ++
    match a.cont with | some c => [c.1, BitVec.ofNat 64 c.2] | none => []
/-- How far the result is after the first argument. -/
def ret : Nat := if a.nraw.isSome then 112 else 120
theorem ret_or : a.ret = 112 ∨ a.ret = 120 := by unfold ret; split <;> simp
theorem args_le : 8 * a.args.length ≤ a.ret := by unfold args ret; split <;> rename_i h <;> rw [h] <;> simp; split <;> simp
/-- How many operations the loop says it ran. -/
def ran (mem' : Mem) (P : Addr) : Nat := (mem'.readW (P + BitVec.ofNat 64 a.ret) 64).toNat
end Call

/-- That a number is less than the length of a list that is written out. -/
macro "ln" : term => `(Nat.le_of_ble_eq_true rfl)

/-- What a loop is given, at its first instruction after Go's prologue. Its arguments are at `P`, and the place for its result is after them. It may
read the streams, the phrase book, the content, its tables `tabs` and its arguments, may read and write `dst`, `st`, the arguments from `esc` on and `fr`, which is in
the `low` bytes below the arguments, and may touch nothing else. -/
structure Pre (mem : Mem) (rd wr : List Region) (P : Addr) (a : Call) (tabs : List (Addr × Nat)) (fr : List Region := []) (low : Nat := 0) : Prop where
  rd : rd = (a.bufs mem ++ tabs).map (fun b => ⟨b.1, b.2⟩) ++ [⟨P, a.ret + 8⟩]
  wr : wr = [⟨a.dst, a.dlen⟩, ⟨a.st, 32⟩, ⟨P + 48, 8⟩, ⟨P + 56, a.ret - 48⟩, ⟨P + BitVec.ofNat 64 a.ret, 8⟩] ++ fr
  args : ∀ k, (h : k < a.args.length) → mem.readW (P + BitVec.ofNat 64 (8 * k)) 64 = a.args[k]
  /-- The directory's entries are in the phrase book, with 64 bytes to read at each. Without a phrase book, no token asks for an entry. -/
  phr : match a.phrases with
    | some s => ∀ e, e < 65535 → ptrAt mem a.dir e % 2 ^ 24 + 64 ≤ s ∧ ptrAt mem a.dir e / 2 ^ 24 ≤ 64
    | none => ∀ i, i < a.n → ((a.chunk mem).tok i).toNat < 136
  /-- The length of `raw`: it has all bits that the operations use. -/
  raw : ∀ k, a.nraw = some k → (a.fin mem).bit ≤ 8 * k
  /-- User addresses. -/
  dhi : a.dst.toNat + a.dlen < 2 ^ 48
  shi : a.st.toNat + 32 < 2 ^ 48
  bhi : ∀ b ∈ a.bufs mem ++ tabs, b.1.toNat + b.2 < 2 ^ 48
  phi : P.toNat + a.ret + 8 < 2 ^ 63
  plo : low ≤ P.toNat
  /-- What is written is apart from everything else. -/
  ds : Apart a.dst a.dlen a.st 32
  bd : ∀ b ∈ a.bufs mem ++ tabs, Apart b.1 b.2 a.dst a.dlen
  bs : ∀ b ∈ a.bufs mem ++ tabs, Apart b.1 b.2 a.st 32
  dP : a.dst.toNat + a.dlen + low ≤ P.toNat ∨ P.toNat + a.ret + 8 ≤ a.dst.toNat
  sP : a.st.toNat + 32 + low ≤ P.toNat ∨ P.toNat + a.ret + 8 ≤ a.st.toNat
  bP : ∀ b ∈ a.bufs mem ++ tabs, b.1.toNat + b.2 + low ≤ P.toNat ∨ P.toNat + a.ret + 8 ≤ b.1.toNat
  /-- The output of a SIMD block has more than 64 bytes. `top` is in `dst`, or all operations end at least 64 bytes before the end of `dst`: then `top` can be a number that is out of reach. -/
  min : 64 ≤ a.dlen
  room : a.top ≤ a.dlen + a.cl ∨ (a.fin mem).len + 64 ≤ a.dlen + a.cl
  top : a.top ≤ 2 ^ 62
  /-- Go code runs the operations itself up to position 1, or 32 in chunks without overlap, and has checked the streams. -/
  first : 0 < (a.pos mem).len ∧ (a.flat = true → 32 ≤ (a.pos mem).len) ∧ a.cl ≤ (a.pos mem).len ∧ (a.pos mem).len ≤ a.dlen + a.cl
  /-- A content is not empty. If it were before `dst`, it would not begin below address 0. The stack is at user addresses too. -/
  cont : ∀ c, a.cont = some c → 0 < c.2 ∧ c.2 ≤ a.dst.toNat ∧ P.toNat < 2 ^ 48
  last : (a.pos mem).last ≠ 0
  good : ∀ i, i < a.n → Good (a.chunk mem) i (go (a.phr mem) (a.chunk mem) 0 i (a.pos mem))
  /-- No error was found yet. -/
  flag : mem.readW (a.st + 24) 64 = 0

/-- What holds when it returns. The last word of `st` is not 0 if it reports an error. -/
structure Done (mem mem' : Mem) (P : Addr) (a : Call) (fr : List Region := []) : Prop where
  le : a.ran mem' P ≤ a.n
  /-- The operations that it ran did what the spec says, or it reports an error, for which there is a reason. -/
  stops : let q := go (a.phr mem) (a.chunk mem) 0 (a.ran mem' P) (a.pos mem)
    Stops (a.phr mem) (a.chunk mem) a.n a.top (a.ran mem' P) (a.pos mem) (a.out mem (a.pos mem).len) (a.out mem' q.len) (mem'.readW (a.st + 24) 64 ≠ 0) ∧
    /- If it reports no error, `st` has where it stopped. -/
    (mem'.readW (a.st + 24) 64 = 0 → (mem'.readW a.st 64).toNat = q.len ∧ (mem'.readW (a.st + 8) 64).toNat = q.lit ∧ (mem'.readW (a.st + 16) 64).toNat = q.last)
  /-- Nothing has changed but `dst`, `st`, the arguments from `esc` on, and `fr`. -/
  frame : ∀ x : Addr, ¬ (⟨a.dst, a.dlen⟩ : Region).Contains x 1 → ¬ (⟨a.st, 32⟩ : Region).Contains x 1 → ¬ (⟨P + 48, a.ret - 40⟩ : Region).Contains x 1 →
    (∀ r ∈ fr, ¬ r.Contains x 1) → mem' x = mem x

variable {mem mem' : Mem} {rd wr fr : List Region} {P : Addr} {a : Call} {tabs : List (Addr × Nat)} {low sp vec slots arr : Nat} {x : Addr × Nat} {sym : Nat → Option String}

/-- The world of the proof's machine. `x` is a buffer in the frame. -/
@[reducible] def world (mem : Mem) (P : Addr) (a : Call) (tabs : List (Addr × Nat)) (keep : (Fin 26 → Nat) → Nat → Nat → Prop := fun _ _ _ => True) (arr : Nat := 0) (x : Addr × Nat := (0, 0)) : World :=
  { worldOf mem P a.dst a.dlen a.st (a.tok, a.n + 8) (a.bufs mem) tabs x with keep, arr }
/-- How amd64's loops use the stack. All arguments after `esc` are slots, and so is the result; `esc` is what `Lay.ret` is for. The frame has a buffer of `slots` numbers. -/
@[reducible] def lay (sp vec : Nat) (sym : Nat → Option String) (slots : Nat := 0) : Lay :=
  { args := 128, ret := 48, sp, slots, arr := slots, vec, sym, ptrs := true, shx := true, ups := 9, upa := 56 }
/-- arm64's loops leave the arguments as they are. `buf` is the buffer in the frame, if there is one. -/
@[reducible] def lay64 (sp : Nat) (sym : Nat → Option String) (buf : Option (Nat × Nat) := none) : Lay := { args := 128, ret := 120, sp, slots := 0, sym, ptrs := true, shx := true, buf }

theorem Pre.lib (p : Pre mem rd wr P a tabs fr low) {K} (i : Nat) (hi : i < a.n) (h : ¬ ((a.chunk mem).tok i).toNat < 136) :
    Lib (world mem P a tabs K arr x) (flat mem) (a.phr mem) a.book.toNat a.dir.toNat := by
  have q := p.phr
  cases e : a.phrases with
  | none => rw [e] at q; exact absurd (q i hi) h
  | some s =>
    rw [e] at q; dsimp only at q
    have m1 : (a.dir, 262144) ∈ a.bufs mem := by simp [Call.bufs, e]
    have m2 : (a.book, s) ∈ a.bufs mem := by simp [Call.bufs, e]
    have b1 := p.bhi _ (List.mem_append_left _ m1); have b2 := p.bhi _ (List.mem_append_left _ m2)
    dsimp only at b1 b2
    have v : ∀ e, e < 65535 → le (flat mem) (a.dir.toNat + 4 * e) 4 = ptrAt mem a.dir e := fun e he => by
      rw [ptrAt, Mem.readW, BitVec.setWidth_eq]
      exact (read_le _ _ _ _ _ fun j hj => by simp only [flat]; congr 1; bv_omega).symm
    refine ⟨fun e he => ⟨_, List.mem_append_left _ m1, by dsimp only; omega, by dsimp only; omega⟩, fun e he => ?_, fun e x w he h1 h2 => ⟨_, List.mem_append_left _ m2, by dsimp only; omega, ?_⟩, fun e j he hj => ?_⟩
    · rw [v e he]; have := (q e he).2
      constructor
      · simp [Call.phr, bookAt]
      · simp only [Call.phr, bookAt, List.length_map, List.length_range]; exact this
    · have := (q e he).1; rw [v e he] at h2; dsimp only; omega
    · have hj' : j < ptrAt mem a.dir e / 2 ^ 24 := by simpa [Call.phr, bookAt] using hj
      have := (q e he).1; have := (q e he).2
      rw [v e he]
      simp only [Call.phr, bookAt, List.getD_eq_getElem?_getD, List.getElem?_map, List.getElem?_range hj', Option.map_some, Option.getD_some, flat]
      congr 1; bv_omega

theorem Pre.given (p : Pre mem rd wr P a tabs fr low) {K} :
    Given (world mem P a tabs K arr x) (adrs a.toCall) a.n a.top (flat mem) (a.phr mem) (a.chunk mem) (a.pos mem) a.book.toNat a.dir.toNat a.cl := by
  have h64 := p.min
  refine ⟨?_, has a.toCall mem, p.good, ⟨p.first.1, p.first.2.1⟩, ⟨BitVec.isLt _, Nat.pos_of_ne_zero p.last⟩, fun i hi h => p.lib i hi h, ?_, Nat.lt_succ_of_le p.top, ?_⟩
  · refine env_of (bufs := a.bufs mem ++ tabs) ⟨rfl, rfl⟩ ⟨rfl, rfl⟩ rfl p.dhi p.shi p.ds (fun b hb => ⟨p.bhi b hb, p.bd b hb, p.bs b hb⟩) (by show a.dst.toNat + a.dlen - a.dst.toNat - 64 + 64 ≤ a.dlen; omega) fun q hq => ?_
    simp only [List.mem_cons, List.not_mem_nil, or_false] at hq
    rcases hq with rfl | rfl | rfl | rfl | rfl | rfl
    · exact ⟨(a.tok, a.n + 8), by simp [Call.bufs], rfl, Nat.le_refl _⟩
    · exact ⟨(a.ll, (a.fin mem).ll + 8), by simp [Call.bufs], rfl, Nat.le_refl _⟩
    · exact ⟨(a.offc, (a.fin mem).sym + 8), by simp [Call.bufs], rfl, Nat.le_refl _⟩
    · exact ⟨(a.esc, (a.fin mem).esc + 8), by simp [Call.bufs], rfl, Nat.le_refl _⟩
    · exact ⟨(a.raw, max ((a.fin mem).bit / 8 + 8) (a.nraw.getD 0)), by simp [Call.bufs], rfl, Nat.le_max_left ..⟩
    · exact ⟨(a.lits, (a.fin mem).lit + 64), by simp [Call.bufs], rfl, Nat.le_refl _⟩
  · have := p.room; show a.top ≤ a.dst.toNat + a.dlen - a.dst.toNat + a.cl ∨ _ ≤ a.dst.toNat + a.dlen - a.dst.toNat + a.cl; rw [Nat.add_sub_cancel_left]; exact this
  · show _ ∧ _ ≤ a.dst.toNat + a.dlen - a.dst.toNat + a.cl; rw [Nat.add_sub_cancel_left]; exact p.first.2.2
/-- Where the content is. -/
theorem Pre.content (p : Pre mem rd wr P a tabs fr low) {K} (hx : a.cont ≠ none → x.2 = 64 ∧ P.toNat ≤ x.1.toNat + low ∧ x.1.toNat + 64 ≤ P.toNat) :
    Cont (world mem P a tabs K arr x) a.cont.isSome a.cl a.ct.toNat (a.dst.toNat - a.cl) := by
  have q := p.cont; have dP := p.dP; have sP := p.sP
  unfold Call.cl Call.ct
  cases e : a.cont with
  | none => exact ⟨rfl, fun _ => rfl, (fun h => nomatch h), (fun h => nomatch h), (fun h => nomatch h), (fun h => nomatch h)⟩
  | some c =>
    obtain ⟨q1, q2, q3⟩ := q c e; obtain ⟨x1, x2, x3⟩ := hx (by rw [e]; exact fun h => nomatch h)
    have hc : (c.1, c.2 + 64) ∈ a.bufs mem ++ tabs := by simp [Call.bufs, e]
    refine ⟨by dsimp only; omega, (fun h => nomatch h), fun _ => q1, fun _ y w h1 h2 => ⟨_, hc, h1, by dsimp only; omega⟩, fun _ => ⟨?_, ?_, ?_, ?_⟩, fun _ y w h hw => ?_⟩
    · dsimp only; omega
    · dsimp only; omega
    · dsimp only; omega
    · dsimp only; omega
    · obtain ⟨b, hb, h1, h2⟩ := h
      have := p.bP b hb; dsimp only; omega

theorem Pre.fixed (p : Pre mem rd wr P a tabs fr low) {K} {L : Lay} (ok : L.Ok) (hl : L.low ≤ low) (hL : L.args = a.ret + 8 ∧ L.res = false ∧ (L.ret = 48 ∨ L.ret = a.ret))
    (hu : L.upa + 8 * L.ups ≤ L.args ∧ (L.upa + 8 * L.ups ≤ L.ret ∨ L.ret + 8 ≤ L.upa)) (hu' : 0 < L.ups → (⟨P + BitVec.ofNat 64 L.upa, 8 * L.ups⟩ : Region) ∈ wr)
    (hf : 0 < L.slots → (⟨P - BitVec.ofNat 64 L.low, 8 * L.slots⟩ : Region) ∈ fr)
    (hx : 0 < x.2 → (⟨x.1, x.2⟩ : Region) ∈ fr ∧ x.1.toNat + x.2 < 2 ^ 48 ∧ x.1.toNat + x.2 + L.low ≤ P.toNat) : Fixed (world mem P a tabs K L.arr x) L P.toNat rd wr := by
  obtain ⟨l1, l2, l5⟩ := hL
  have re := a.ret_or
  have dhi := p.dhi; have shi := p.shi; have phi := p.phi; have plo := p.plo; have dP := p.dP; have sP := p.sP
  have hr := p.rd; have hw := p.wr
  have ht : (a.tok, a.n + 8) ∈ a.bufs mem ++ tabs := by simp [Call.bufs]
  have t1 := p.bhi _ ht; have t2 := p.bP _ ht
  dsimp only at t1 t2
  obtain ⟨lw, hlw⟩ : ∃ x, x = L.low := ⟨_, rfl⟩
  rw [← hlw] at hl hf hx
  refine ⟨ok, ⟨dhi, t1, shi⟩, by omega, by omega, fun _ => ?_, ?_, ?_, fun _ => ?_, fun _ => ?_, fun h => ?_, by dsimp only; omega, by dsimp only; omega,
    fun _ => by dsimp only; omega, ?_, fun h => ?_, fun h => absurd h (by simp [l2]), rfl, fun h => ?_, hu⟩
  · rw [hr]; exact List.mem_append_left _ (List.mem_map.2 ⟨_, ht, by simp⟩)
  · rw [hr, l1]; exact List.mem_append_right _ (by simp)
  · rw [hw]; simp
  · rw [hw]; simp
  · rw [BitVec.ofNat_add, BitVec.ofNat_toNat, BitVec.setWidth_eq, hw]; rcases l5 with h | h <;> rw [h] <;> simp
  · rw [← hlw, show BitVec.ofNat 64 (P.toNat - lw) = P - BitVec.ofNat 64 lw by bv_omega, hw]; exact List.mem_append_right _ (hf h)
  · rintro y w ⟨b, hb, h1, h2⟩ hw
    have b1 := p.bhi b hb; have b2 := p.bP b hb
    refine ⟨⟨⟨b.1, b.2⟩, ?_, ?_⟩, by omega, by omega⟩
    · rw [hr]; exact List.mem_append_left _ (List.mem_map.2 ⟨b, hb, rfl⟩)
    · simp only [Region.Contains]; bv_omega
  · dsimp only at h ⊢
    obtain ⟨h1, h2, h3⟩ := hx (by omega)
    refine ⟨?_, h2, .inl (by omega)⟩
    rw [Nat.add_sub_cancel_left, BitVec.ofNat_toNat, BitVec.setWidth_eq, hw]; exact List.mem_append_right _ h1
  · rw [BitVec.ofNat_add, BitVec.ofNat_toNat, BitVec.setWidth_eq]; exact hu' h

/-- An argument, `l` being the first ones. -/
theorem Pre.arg (p : Pre mem rd wr P a tabs fr low) {l l' : List Addr} (e : a.args = l ++ l') (k : Nat) (h : k < l.length) : le (flat mem) (P.toNat + 8 * k) 8 = (l[k]).toNat := by
  have := p.phi; have := a.args_le; have re := a.ret_or
  have h' : k < a.args.length := by rw [e, List.length_append]; omega
  have t := p.args k h'
  rw [show a.args[k] = l[k] by simp only [e]; exact List.getElem_append_left h] at t
  exact flat_arg t (by bv_omega) rfl
theorem Call.args_none (a : Call) (h : a.nraw = none) : a.args = [a.dst, a.lits, a.tok, a.ll, a.offc, a.raw, a.esc, BitVec.ofNat 64 a.n, BitVec.ofNat 64 a.bit, a.st, a.book, a.dir, BitVec.ofNat 64 a.top] ++
    match a.cont with | some c => [c.1, BitVec.ofNat 64 c.2] | none => [] := by unfold args; rw [h]
/-- With a content. -/
theorem Call.args_cont (a : Call) (h : a.nraw = none) {c : Addr × Nat} (e : a.cont = some c) :
    a.args = [a.dst, a.lits, a.tok, a.ll, a.offc, a.raw, a.esc, BitVec.ofNat 64 a.n, BitVec.ofNat 64 a.bit, a.st, a.book, a.dir, BitVec.ofNat 64 a.top, c.1, BitVec.ofNat 64 c.2] ++ [] := by rw [a.args_none h, e]; rfl
theorem Call.args_some (a : Call) {k : Nat} (h : a.nraw = some k) :
    a.args = [a.dst, a.lits, a.tok, a.ll, a.offc, a.raw, BitVec.ofNat 64 k, a.esc, BitVec.ofNat 64 a.n, BitVec.ofNat 64 a.bit, a.st, a.book, a.dir, BitVec.ofNat 64 a.top] ++ [] := by unfold args; rw [h]
/-- The same as 8 bytes that an instruction reads. -/
theorem Pre.word (p : Pre mem rd wr P a tabs fr low) {l l' : List Addr} (e : a.args = l ++ l') (k : Nat) (h : k < l.length) : (mem.read (BitVec.ofNat 64 (P.toNat + 8 * k)) 8).toNat = (l[k]).toNat := by
  rw [← p.arg e k h]
  exact read_le _ _ _ _ _ fun j _ => by simp only [flat, BitVec.ofNat_add]
/-- Numbers among the arguments are below 2^64. -/
theorem Pre.nums (p : Pre mem rd wr P a tabs fr low) : a.n < 2 ^ 64 ∧ a.bit < 2 ^ 64 ∧ a.top < 2 ^ 64 := by
  have t := p.bhi (a.tok, a.n + 8) (by simp [Call.bufs]); have r := p.bhi (a.raw, max ((a.fin mem).bit / 8 + 8) (a.nraw.getD 0)) (by simp [Call.bufs])
  have l : a.bit ≤ (a.fin mem).bit := (go_le (a.phr mem) (a.chunk mem) 0 a.n (a.pos mem)).bit
  have := p.top
  dsimp only at t r; omega
/-- What `st` has at first. -/
theorem Pre.st (p : Pre mem rd wr P a tabs fr low) : le (flat mem) a.st.toNat 8 = (a.pos mem).len ∧ le (flat mem) (a.st.toNat + 8) 8 = (a.pos mem).lit ∧ le (flat mem) (a.st.toNat + 16) 8 = (a.pos mem).last := by
  have := p.shi
  exact ⟨flat_arg rfl (by simp) rfl, flat_arg rfl (by bv_omega) rfl, flat_arg rfl (by bv_omega) rfl⟩

/-- The output so far, by positions, is what `Call.out` says. -/
theorem Call.out_iff (a : Call) {W : World} {m : Nat → Byte} {n : Nat} {o : Bytes} (lo : W.lo = a.dst.toNat ∧ W.hi = a.dst.toNat + a.dlen) (dhi : a.dst.toNat + a.dlen < 2 ^ 48) (dlo : a.cl ≤ a.dst.toNat) (chi : a.ct.toNat + a.cl < 2 ^ 48)
    (h1 : a.cl ≤ n) (h2 : n ≤ a.dlen + a.cl) (hd : ∀ x : Addr, a.dst.toNat ≤ x.toNat → x.toNat < a.dst.toNat + a.dlen → m x.toNat = mem x) (hc : ∀ x : Addr, a.ct.toNat ≤ x.toNat → x.toNat < a.ct.toNat + a.cl → m x.toNat = mem x) :
    Out (W.virt a.cl) (vw W a.cl a.ct.toNat m) n o ↔ a.out mem n = o := by
  have len : (a.out mem n).length = n := by
    unfold Call.out; unfold Call.cl at h1
    split at h1 <;> simp only [List.length_append, bytes_length] <;> omega
  have dst_ : ∀ i, i < a.dlen → m (a.dst.toNat + i) = mem (a.dst + BitVec.ofNat 64 i) := fun i hi => by
    have q : (a.dst + BitVec.ofNat 64 i).toNat = a.dst.toNat + i := by bv_omega
    rw [← hd _ (by omega) (by omega), q]
  have at_ : ∀ i, i < n → vw W a.cl a.ct.toNat m (0 + i) = (a.out mem n).getD i 0 := fun i hi => by
    rw [Nat.zero_add]
    by_cases c : i < a.cl
    · rw [vw_cont c]
      have q : (a.ct + BitVec.ofNat 64 i).toNat = a.ct.toNat + i := by bv_omega
      rw [← q, hc _ (by omega) (by omega)]
      unfold Call.cl at c; unfold Call.out Call.ct
      cases e : a.cont with
      | none => rw [e] at c; exact absurd c (Nat.not_lt_zero _)
      | some k => rw [e] at c; dsimp only at c ⊢; rw [getD_app, bytes_length, ite_eq_left c, bytes_getD c]
    · rw [vw_dst (B := a.dst.toNat - a.cl) (by omega) (by omega) (by omega), show a.dst.toNat - a.cl + i = a.dst.toNat + (i - a.cl) by omega, dst_ _ (by omega)]
      unfold Call.cl at c h2 ⊢; unfold Call.out
      cases e : a.cont with
      | none => dsimp only; rw [Nat.sub_zero, bytes_getD hi]
      | some k => rw [e] at c; dsimp only at c ⊢; rw [getD_app, bytes_length, ite_eq_right c, bytes_getD (by omega)]
  constructor
  · intro ⟨l, b⟩
    refine List.ext_getElem (by rw [len, l]) fun i h1 h2 => ?_
    have := (at_ i (by omega)).symm.trans (b i (by omega))
    simpa [List.getD_eq_getElem?_getD, h1, h2] using this
  · rintro rfl; exact ⟨len, at_⟩

/-- What a loop leaves that ran `k` operations on the proof's machine. -/
theorem Pre.done (p : Pre mem rd wr P a tabs fr low) {K} {m' : Nat → Byte} {k : Nat}
    (q : Final ((world mem P a tabs K arr x).virt a.cl) (a.phr mem) (a.chunk mem) a.n a.top k (a.pos mem) (vw (world mem P a tabs K arr x) a.cl a.ct.toNat (flat mem)) (vw (world mem P a tabs K arr x) a.cl a.ct.toNat m'))
    (same : ∀ i, ¬ Wr (world mem P a tabs K arr x) i 1 → m' i = flat mem i) (hx : 0 < x.2 → (⟨x.1, x.2⟩ : Region) ∈ fr ∧ x.1.toNat + x.2 < 2 ^ 48)
    (hk : a.ran mem' P = k) (b : ∀ x : Addr, ¬ (⟨P + 48, a.ret - 40⟩ : Region).Contains x 1 → (∀ r ∈ fr, ¬ r.Contains x 1) → m' x.toNat = mem' x)
    (far : ∀ r ∈ fr, ∀ x : Addr, r.Contains x 1 → P.toNat ≤ x.toNat + low ∧ x.toNat < P.toNat + a.ret + 8) : Done mem mem' P a fr := by
  have dhi := p.dhi; have shi := p.shi; have phi := p.phi; have plo := p.plo; have dP := p.dP; have sP := p.sP; have fi := p.first.2.2; have re := a.ret_or
  have ds := p.ds; unfold Apart at ds
  have hc : a.cl = 0 ∨ (a.cl ≤ a.dst.toNat ∧ a.ct.toNat + a.cl + 64 < 2 ^ 48 ∧ (a.ct.toNat + a.cl + 64 + low ≤ P.toNat ∨ P.toNat + a.ret + 8 ≤ a.ct.toNat)) := by
    have q := p.cont; unfold Call.cl Call.ct
    cases e : a.cont with
    | none => exact .inl rfl
    | some c =>
      have hc : (c.1, c.2 + 64) ∈ a.bufs mem ++ tabs := by simp [Call.bufs, e]
      have h1 := p.bhi _ hc; have h2 := p.bP _ hc; have := q c e
      dsimp only at h1 h2 ⊢; exact .inr ⟨by omega, by omega, by omega⟩
  have chi : a.ct.toNat + a.cl < 2 ^ 48 := by
    rcases hc with h | h
    · have q : a.cont = none ∨ ∃ c, a.cont = some c := by cases a.cont <;> simp
      rcases q with e | ⟨c, e⟩
      · unfold Call.ct Call.cl; rw [e]; decide
      · have := (p.cont c e).1; unfold Call.cl at h; rw [e] at h; dsimp only at h; omega
    · omega
  have in_ : ∀ x : Addr, (a.dst.toNat ≤ x.toNat ∧ x.toNat < a.dst.toNat + a.dlen) ∨ (a.st.toNat ≤ x.toNat ∧ x.toNat < a.st.toNat + 32) ∨ (a.ct.toNat ≤ x.toNat ∧ x.toNat < a.ct.toNat + a.cl) → m' x.toNat = mem' x := fun x hx =>
    b x (by simp only [Region.Contains]; bv_omega) fun r hr c => by have := far r hr x c; omega
  have w := st_word shi fun x l r => in_ x (.inr (.inl ⟨l, r⟩))
  have w3 : (mem.readW (a.st + 24) 64).toNat = le (flat mem) (a.st.toNat + 24) 8 := st_word (mem := mem) (m := flat mem) shi (fun x _ _ => by simp [flat]) 3 (by decide)
  have f0 : bad (world mem P a tabs K arr x) (flat mem) = 0 := by show le (flat mem) (a.st.toNat + 24) 8 = 0; rw [← w3, p.flag]; rfl
  have f' : (mem'.readW (a.st + 24) 64).toNat = bad (world mem P a tabs K arr x) m' := w 3 (by decide)
  have ne : bad (world mem P a tabs K arr x) m' = 1 → mem'.readW (a.st + 24) 64 ≠ 0 := fun h c => by rw [c, h] at f'; exact absurd f' (by decide)
  subst hk
  refine ⟨q.le, ?_, fun y h1 h2 h3 h4 => ?_⟩
  · have o := q.out (a.out mem (a.pos mem).len) ((a.out_iff ⟨rfl, rfl⟩ dhi (by omega) chi fi.1 fi.2 (fun x _ _ => by simp [flat]) (fun x _ _ => by simp [flat])).2 rfl)
    rw [vw_bad] at o
    rcases o with ⟨o2, o3, o4, o5, o', e, o1⟩ | ⟨o1, o2⟩
    · rw [vw_bad] at o2
      have z : mem'.readW (a.st + 24) 64 = 0 := BitVec.eq_of_toNat_eq (f'.trans (o2.trans f0))
      have g1 := (go_le (a.phr mem) (a.chunk mem) 0 (a.ran mem' P) (a.pos mem)).len
      have l : (go (a.phr mem) (a.chunk mem) 0 (a.ran mem' P) (a.pos mem)).len ≤ a.dlen + a.cl := by
        rcases q.room with e | e
        · rw [vw_bad, o2, f0] at e; exact absurd e (by decide)
        · dsimp only at e; omega
      have v0 := (vw_le (W := world mem P a tabs K arr x) (cl := a.cl) (ct := a.ct.toNat) (m := m') (k := 0) (w := 8) (by decide)).symm.trans o3
      have v1 := (vw_le (W := world mem P a tabs K arr x) (cl := a.cl) (ct := a.ct.toNat) (m := m') (k := 8) (w := 8) (by decide)).symm.trans o4
      have v2 := (vw_le (W := world mem P a tabs K arr x) (cl := a.cl) (ct := a.ct.toNat) (m := m') (k := 16) (w := 8) (by decide)).symm.trans o5
      refine ⟨Or.inl ⟨fun h => h z, e.trans (congrArg some ((a.out_iff ⟨rfl, rfl⟩ dhi (by omega) chi (by omega) l (fun x l r => in_ x (.inl ⟨l, r⟩)) (fun x l r => in_ x (.inr (.inr ⟨l, r⟩)))).1 o1).symm),
          q.why.resolve_left fun h => by rw [vw_bad, o2, f0] at h; exact absurd h (by decide)⟩,
        fun _ => ⟨?_, (w 1 (by decide)).trans v1, (w 2 (by decide)).trans v2⟩⟩
      have := (w 0 (by decide)).trans v0; simpa using this
    · exact ⟨Or.inr ⟨ne o1, o2⟩, fun h => absurd h (ne o1)⟩
  · have nx : ¬ (x.1.toNat ≤ y.toNat ∧ y.toNat < x.1.toNat + x.2) := by
      by_cases c : 0 < x.2
      · have := h4 _ (hx c).1; have := (hx c).2; simp only [Region.Contains] at *; bv_omega
      · omega
    simp only [Region.Contains] at h1 h2
    rw [← b y h3 h4, same]
    · simp [flat]
    · simp only [Wr, World.More]; bv_omega

/-- With all of the output in `dst`, positions are addresses in it. -/
theorem Final.virt {W : World} {b : Book} {c : Chunk} {n top k ct : Nat} {p : Pos} {m m' : Nat → Byte} (q : Final W b c n top k p m m') (lo : W.lo ≤ W.hi) (st : p.len ≤ W.hi - W.lo) (z : bad W m = 0) :
    Final (W.virt 0) b c n top k p (vw W 0 ct m) (vw W 0 ct m') := by
  have o : ∀ (m : Nat → Byte) (x : Nat) (o : Bytes), x ≤ W.hi - W.lo → (Out (W.virt 0) (vw W 0 ct m) x o ↔ Out W m x o) := fun m x o hx => by
    have e : ∀ i, i < x → vw W 0 ct m (0 + i) = m (W.lo + i) := fun i hi => by rw [Nat.zero_add]; exact vw_dst (B := W.lo) (Nat.add_zero _) (Nat.zero_le _) (by omega)
    exact ⟨fun ⟨l, h⟩ => ⟨l, fun i hi => (e i hi).symm.trans (h i hi)⟩, fun ⟨l, h⟩ => ⟨l, fun i hi => (e i hi).trans (h i hi)⟩⟩
  refine ⟨vw_kept, q.le, ?_, by rw [vw_bad]; exact q.why, fun out h => ?_⟩
  · rw [vw_bad]; exact q.room.imp id fun h => by show 0 + _ ≤ W.hi - W.lo + 0; omega
  · rcases q.out out ((o _ _ _ st).1 h) with ⟨a1, a2, a3, a4, o', e', a5⟩ | ⟨a1, a2⟩
    · refine .inl ⟨by rw [vw_bad, vw_bad]; exact a1, (vw_le (k := 0) (by decide)).trans a2, (vw_le (k := 8) (by decide)).trans a3, (vw_le (k := 16) (by decide)).trans a4, o', e', (o _ _ _ ?_).2 a5⟩
      rcases q.room with h | h
      · rw [a1, z] at h; exact absurd h (by decide)
      · omega
    · exact .inr ⟨by rw [vw_bad]; exact a1, a2⟩

/-- An amd64 loop that does the operations on the proof's machine does what `Done` says on the CPU. `x` is the buffer in its frame, if it has one, and `slots` how many numbers the arrays there have. -/
theorem Pre.runs {C : Cpu} (K : C.Link) (amd : C.arch = .amd64) {v : C.State} (p : Pre (C.mem v) (C.rd v) (C.wr v) (C.sp v + BitVec.ofNat 64 sp) a tabs fr low) (hn : a.nraw = none)
    {Lab : Type} {code : Lab → List (Ln Lab)} {entry : Lab} {keep : (Fin 26 → Nat) → Nat → Nat → Prop} (all : K.Whole (lay sp vec sym slots) code) (hsp : (C.sp v).toNat + sp < 2 ^ 64)
    (hs : ∀ k n, sym k = some n → (tabs[k]?).map (·.1) = some (C.syms v n)) (ok : (lay sp vec sym slots).Ok) (hl : (lay sp vec sym slots).low ≤ low)
    (hf : 0 < slots → (⟨C.sp v + BitVec.ofNat 64 sp - BitVec.ofNat 64 (lay sp vec sym slots).low, 8 * slots⟩ : Region) ∈ fr)
    (hx : 0 < x.2 → (⟨x.1, x.2⟩ : Region) ∈ fr ∧ x.1.toNat + x.2 < 2 ^ 48 ∧ x.1.toNat + x.2 + (lay sp vec sym slots).low ≤ (C.sp v + BitVec.ofNat 64 sp).toNat)
    (far : ∀ r ∈ fr, ∀ x : Addr, r.Contains x 1 → (C.sp v + BitVec.ofNat 64 sp).toNat ≤ x.toNat + low ∧ x.toNat < (C.sp v + BitVec.ofNat 64 sp).toNat)
    (r : ∀ s : St, s.m = flat (C.mem v) → s.rt = a.esc.toNat → s.t2 = (C.sp v).toNat → (s.f4 = a.n ∧ s.g 0 = a.bit ∧ s.g 2 = a.st.toNat ∧ s.g 3 = a.book.toNat ∧ s.g 4 = a.dir.toNat ∧ s.g 5 = a.top) →
      (a.cont.isSome = true → s.f0 = a.ct.toNat ∧ s.f1 = a.cl) → Run code (world (C.mem v) (C.sp v + BitVec.ofNat 64 sp) a tabs keep slots x)
        (fun t => Final ((world (C.mem v) (C.sp v + BitVec.ofNat 64 sp) a tabs keep slots x).virt a.cl) (a.phr (C.mem v)) (a.chunk (C.mem v)) a.n a.top t.f2 (a.pos (C.mem v))
          (vw (world (C.mem v) (C.sp v + BitVec.ofNat 64 sp) a tabs keep slots x) a.cl a.ct.toNat (flat (C.mem v))) (vw (world (C.mem v) (C.sp v + BitVec.ofNat 64 sp) a tabs keep slots x) a.cl a.ct.toNat t.m)) (code entry) s) :
    C.Runs (lay sp vec sym slots) code (fun t => Done (C.mem v) (C.mem t) (C.sp v + BitVec.ofNat 64 sp) a fr ∧ C.Kept v t) entry v := by
  have phi := p.phi; have plo := p.plo; have nums := p.nums; have re : a.ret = 120 := by simp [Call.ret, hn]
  have ls : 8 * slots ≤ (lay sp vec sym slots).low := ok.slots
  generalize hP : C.sp v + BitVec.ofNat 64 sp = P at *
  have num : ∀ {x : Nat}, x < 2 ^ 64 → (BitVec.ofNat 64 x).toNat = x := fun h => by rw [BitVec.toNat_ofNat, Nat.mod_eq_of_lt h]
  have up := fun {l l' : List Addr} (e : a.args = l ++ l') k (h : k + 7 < l.length) => (show BitVec.ofNat 64 (P.toNat + 56 + 8 * k) = BitVec.ofNat 64 (P.toNat + 8 * (k + 7)) by congr 1; omega) ▸ p.word e (k + 7) h
  refine K.mono ?post
    (K.runUp (sl := fun k => if k < slots then ((C.mem v).read (BitVec.ofNat 64 (P.toNat - (lay sp vec sym slots).low + 8 * k)) 8).toNat else ((C.mem v).read (BitVec.ofNat 64 (P.toNat + 56 + 8 * (k - slots))) 8).toNat)
      all (by dsimp only; omega) (fun h => by rw [amd] at h; cases h) hP.symm hsp (p.fixed (x := x) ok hl ⟨by rw [re], rfl, .inl rfl⟩ ⟨by dsimp only; omega, .inr (by dsimp only; omega)⟩ (fun _ => by rw [p.wr, re]; simp) hf hx) ?mem (fun k n e => by
      obtain ⟨b, h1, h2⟩ := Option.map_eq_some_iff.mp (hs k n e); simp [h1, h2]) (fun _ _ h => nomatch h) fun s h1 h2 h3 => r s h1 h2 (h3 amd).1 ?regs ?cont)
  case post =>
    rintro t ⟨⟨u, sl, ⟨q, same⟩, g, e2⟩, e⟩
    refine ⟨p.done q same (fun h => ⟨(hx h).1, (hx h).2.1⟩) ?_ (fun x h1 h2 => ?_) (fun r h x c => by have := far r h x c; omega), e⟩
    · have := g.up 8 (show 8 < 9 by decide)
      rw [e2 amd (show 0 < 9 by decide)] at this
      rw [← this, Call.ran, re, Mem.readW, BitVec.setWidth_eq]; congr 3 <;> bv_omega
    · rw [re] at h1
      refine g.byte x ?_ ?_ ?_
      · dsimp only; simp only [Region.Contains] at h1; bv_omega
      · dsimp only; intro ⟨c1, c2⟩
        generalize (lay sp vec sym slots).low = lw at *
        have := h2 _ (hf (by omega)); simp only [Region.Contains] at this; bv_omega
      · dsimp only; simp only [Region.Contains] at h1; bv_omega
  case mem =>
    refine ⟨fun x _ _ _ => by simp [flat], fun g hg => ?_, ?_, fun k hk => (ite_eq_left hk).symm, fun k hk => by rw [ite_eq_right (by dsimp only; omega), Nat.add_sub_cancel_left]⟩
    · cases g
      case p k => rfl
      all_goals exact absurd hg.2.2.2 (by simp)
    · exact (show BitVec.ofNat 64 (P.toNat + 48) = BitVec.ofNat 64 (P.toNat + 8 * 6) by congr 1) ▸ p.word (a.args_none hn) 6 ln
  all_goals
    obtain ⟨_, h3⟩ := h3 amd
    obtain ⟨e1, e2, e3, e4, e5, e6, e7, e8, _⟩ := h3 (show 0 < 9 by decide)
    have at_ : ∀ {l l' : List Addr} (e : a.args = l ++ l') k, (h : k + 7 < l.length) → (if slots + k < slots then ((C.mem v).read (BitVec.ofNat 64 (P.toNat - (lay sp vec sym slots).low + 8 * (slots + k))) 8).toNat else ((C.mem v).read (BitVec.ofNat 64 (P.toNat + 56 + 8 * (slots + k - slots))) 8).toNat) = (l[k + 7]'h).toNat := fun e k h => by
      rw [ite_eq_right (by omega), Nat.add_sub_cancel_left]; exact up e k h
  case regs =>
    have at_ := fun k h => at_ (a.args_none hn) k h
    exact ⟨(e1.trans (at_ 0 ln)).trans (num nums.1), (e2.trans (at_ 1 ln)).trans (num nums.2.1), e3.trans (at_ 2 ln), e4.trans (at_ 3 ln), e5.trans (at_ 4 ln),
      (e6.trans (at_ 5 ln)).trans (num nums.2.2)⟩
  case cont =>
    intro h
    obtain ⟨c, e⟩ := Option.isSome_iff_exists.1 h
    have hc : (c.1, c.2 + 64) ∈ a.bufs (C.mem v) ++ tabs := by simp [Call.bufs, e]
    have c1 := p.bhi _ hc
    dsimp only at c1
    have at_ := fun k h => at_ (a.args_cont hn e) k h
    have a6 := e7.trans (at_ 6 ln); have a7 := e8.trans (at_ 7 ln)
    unfold Call.ct Call.cl
    simp only [e]
    exact ⟨a6, a7.trans (num (by omega))⟩

/-- How the loops for AVX-512 use the stack: 1168 bytes of arrays and two slots. All arguments from `ll` on are slots too. -/
@[reducible] def lay512 (sym : Nat → Option String) : Lay := { args := 120, ret := 112, sp := 1200, slots := 148, arr := 146, vec := 0, sym, ptrs := true, shx := true, ups := 11, upa := 24 }
@[reducible] def fr512 (sp : Addr) : List Region := [⟨sp, 1184⟩, ⟨sp + BitVec.ofNat 64 1200 + BitVec.ofNat 64 24, 88⟩]
/-- The same for the loops with AVX-512. -/
theorem Pre.runs512 {C : Cpu} (K : C.Link) (amd : C.arch = .amd64) {v : C.State} (p : Pre (C.mem v) (C.rd v) (C.wr v) (C.sp v + BitVec.ofNat 64 1200) a tabs (fr512 (C.sp v)) 1200)
    {nr : Nat} (hn : a.nraw = some nr) (hc : a.cont = none) {Lab : Type} {code : Lab → List (Ln Lab)} {entry : Lab} (all : K.Whole (lay512 sym) code) (hsp : (C.sp v).toNat + 1200 < 2 ^ 64)
    (hs : ∀ k n, sym k = some n → (tabs[k]?).map (·.1) = some (C.syms v n))
    (r : ∀ s : St, s.m = flat (C.mem v) → (s.g 2 = a.ll.toNat ∧ s.g 3 = a.offc.toNat ∧ s.g 4 = a.raw.toNat ∧ s.g 5 = nr ∧ s.f0 = a.esc.toNat ∧ s.f1 = a.n ∧ s.f2 = a.bit ∧ s.f3 = a.st.toNat ∧
        s.g 1 = a.book.toNat ∧ s.g 6 = a.dir.toNat ∧ s.g 7 = a.top) → Run code (world (C.mem v) (C.sp v + BitVec.ofNat 64 1200) a tabs (arr := 146))
      (fun t => Final (world (C.mem v) (C.sp v + BitVec.ofNat 64 1200) a tabs (arr := 146)) (a.phr (C.mem v)) (a.chunk (C.mem v)) a.n a.top t.rt (a.pos (C.mem v)) (flat (C.mem v)) t.m) (code entry) s) :
    C.Runs (lay512 sym) code (fun t => Done (C.mem v) (C.mem t) (C.sp v + BitVec.ofNat 64 1200) a (fr512 (C.sp v)) ∧ C.Kept v t) entry v := by
  have phi := p.phi; have plo := p.plo; have nums := p.nums; have re : a.ret = 112 := by simp [Call.ret, hn]
  have c0 : a.cl = 0 := by unfold Call.cl; rw [hc]
  have nr48 := p.bhi (a.raw, max ((a.fin (C.mem v)).bit / 8 + 8) (a.nraw.getD 0)) (by simp [Call.bufs])
  rw [hn] at nr48; simp only [Option.getD_some] at nr48
  have wo := fun k h => p.word (a.args_some hn) k h
  have num : ∀ {x : Nat}, x < 2 ^ 64 → (BitVec.ofNat 64 x).toNat = x := fun h => by rw [BitVec.toNat_ofNat, Nat.mod_eq_of_lt h]
  have fr1 : (⟨C.sp v, 1184⟩ : Region) ∈ fr512 (C.sp v) := List.mem_cons_self ..
  have fr2 : (⟨C.sp v + BitVec.ofNat 64 1200 + BitVec.ofNat 64 24, 88⟩ : Region) ∈ fr512 (C.sp v) := List.mem_cons_of_mem _ (List.mem_cons_self ..)
  have hv : C.sp v + BitVec.ofNat 64 1200 - BitVec.ofNat 64 1200 = C.sp v := BitVec.add_sub_cancel ..
  have hP' : (C.sp v + BitVec.ofNat 64 1200).toNat = (C.sp v).toNat + 1200 := by rw [BitVec.toNat_add, BitVec.toNat_ofNat]; omega
  generalize hP : C.sp v + BitVec.ofNat 64 1200 = P at *
  have rt : ∀ mem : Mem, (mem.read (BitVec.ofNat 64 (P.toNat + 112)) 8).toNat = a.ran mem P := fun mem => by
    rw [Call.ran, re, Mem.readW, BitVec.setWidth_eq, BitVec.ofNat_add, BitVec.ofNat_toNat, BitVec.setWidth_eq]
  refine K.mono ?post (K.runUp (rt := a.ran (C.mem v) P)
    (sl := fun k => if k < 148 then ((C.mem v).read (BitVec.ofNat 64 (P.toNat - 1200 + 8 * k)) 8).toNat else ((C.mem v).read (BitVec.ofNat 64 (P.toNat + 24 + 8 * (k - 148))) 8).toNat)
    all (by dsimp only; decide) (fun h => by rw [amd] at h; cases h) hP.symm hsp
    (p.fixed (x := (0, 0)) ⟨by dsimp only; decide, by dsimp only; decide, by rw [show (lay512 sym).low = 1200 from rfl]; dsimp only; decide, by dsimp only; decide, by dsimp only; decide, by dsimp only; decide⟩ (Nat.le_of_eq rfl) ⟨by rw [re], rfl, .inr re.symm⟩ ⟨by dsimp only; decide, .inl (by dsimp only; decide)⟩ (fun _ => by rw [p.wr]; exact List.mem_append_right _ fr2)
      (fun _ => by show (⟨P - BitVec.ofNat 64 1200, 1184⟩ : Region) ∈ _; rw [hv]; exact fr1) fun h => absurd h (Nat.lt_irrefl 0))
    ?mem (fun k n e => by obtain ⟨b, h1, h2⟩ := Option.map_eq_some_iff.mp (hs k n e); simp [h1, h2]) (fun _ _ h => nomatch h) fun s h1 _ h3 => r s h1 ?regs)
  case post =>
    rintro t ⟨⟨u, sl, ⟨q, same⟩, g, _⟩, e⟩
    have st := p.first.2.2.2
    have z : bad (world (C.mem v) P a tabs (arr := 146)) (flat (C.mem v)) = 0 := by
      show le (flat (C.mem v)) (a.st.toNat + 24) 8 = 0
      have := st_word (mem := C.mem v) (m := flat (C.mem v)) p.shi (fun x _ _ => by simp [flat]) 3 (by decide)
      rw [← this]; exact congrArg BitVec.toNat p.flag
    refine ⟨p.done (x := (0, 0)) (arr := 146) (by rw [c0]; exact q.virt (Nat.le_add_right ..) (by show _ ≤ a.dst.toNat + a.dlen - a.dst.toNat; omega) z) same (fun h => absurd h (Nat.lt_irrefl 0)) ((rt _).symm.trans g.rt) (fun x h1 h2 => ?_) fun r hr x hx => ?_, e⟩
    · have b1 := h2 _ fr1; have b2 := h2 _ fr2
      rw [re] at h1
      simp only [Region.Contains] at h1 b1 b2
      refine g.byte x ?_ ?_ ?_ <;> dsimp only
      · bv_omega
      · show ¬ (P.toNat - 1200 ≤ x.toNat ∧ x.toNat < P.toNat - 1200 + 1184)
        bv_omega
      · bv_omega
    · rw [re]
      simp only [fr512, List.mem_cons, List.not_mem_nil, or_false] at hr
      rcases hr with rfl | rfl <;> simp only [Region.Contains] at hx <;> bv_omega
  case mem =>
    refine ⟨fun x _ _ _ => by simp [flat], fun g hg => ?_, rt _, fun k hk => (ite_eq_left hk).symm, fun k hk => by rw [ite_eq_right (by dsimp only; omega), Nat.add_sub_cancel_left]⟩
    cases g
    case p k => rfl
    all_goals exact absurd hg.2.2.2 (by simp)
  case regs =>
    obtain ⟨_, _, e2, e3, e4, e5, e6, e7, e8, e9, e10, e11, e12⟩ := (h3 amd).2 (by dsimp only; decide)
    have at_ := fun k (h : k + 3 < 14) => (show (if 148 + k < 148 then ((C.mem v).read (BitVec.ofNat 64 (P.toNat - 1200 + 8 * (148 + k))) 8).toNat else ((C.mem v).read (BitVec.ofNat 64 (P.toNat + 24 + 8 * (148 + k - 148))) 8).toNat) =
        ((C.mem v).read (BitVec.ofNat 64 (P.toNat + 8 * (k + 3))) 8).toNat by rw [ite_eq_right (by omega), Nat.add_sub_cancel_left, show P.toNat + 24 + 8 * k = P.toNat + 8 * (k + 3) by omega]).trans (wo (k + 3) h)
    exact ⟨e2.trans (at_ 0 (by decide)), e3.trans (at_ 1 (by decide)), e4.trans (at_ 2 (by decide)), (e5.trans (at_ 3 (by decide))).trans (num (by omega)), e6.trans (at_ 4 (by decide)), (e7.trans (at_ 5 (by decide))).trans (num nums.1),
      (e8.trans (at_ 6 (by decide))).trans (num nums.2.1), e9.trans (at_ 7 (by decide)), e10.trans (at_ 8 (by decide)), e11.trans (at_ 9 (by decide)), (e12.trans (at_ 10 (by decide))).trans (num nums.2.2)⟩

/-- The same for a loop of arm64, whose arguments stay as they are. -/
theorem Pre.runs64 {C : Cpu} (K : C.Link) {v : C.State} (p : Pre (C.mem v) (C.rd v) (C.wr v) (C.sp v + BitVec.ofNat 64 sp) a tabs fr low) (hn : a.nraw = none) {Lab : Type} {code : Lab → List (Ln Lab)} {entry : Lab}
    {buf : Option (Nat × Nat)} (all : K.Whole (lay64 sp sym buf) code) (hsp : (C.sp v).toNat + sp < 2 ^ 64)
    (bf : ∀ k o, buf = some (k, o) → ((tabs[k]?).getD x).1.toNat = (C.sp v).toNat + o) (hs : ∀ k n, sym k = some n → (tabs[k]?).map (·.1) = some (C.syms v n)) (ok : (lay64 sp sym buf).Ok)
    (hx : 0 < x.2 → (⟨x.1, x.2⟩ : Region) ∈ fr ∧ x.1.toNat + x.2 < 2 ^ 48 ∧ x.1.toNat + x.2 ≤ (C.sp v + BitVec.ofNat 64 sp).toNat)
    (far : ∀ r ∈ fr, ∀ x : Addr, r.Contains x 1 → (C.sp v + BitVec.ofNat 64 sp).toNat ≤ x.toNat + low ∧ x.toNat < (C.sp v + BitVec.ofNat 64 sp).toNat)
    (r : ∀ s : St, s.m = flat (C.mem v) → Run code (world (C.mem v) (C.sp v + BitVec.ofNat 64 sp) a tabs (x := x))
      (fun t => Final ((world (C.mem v) (C.sp v + BitVec.ofNat 64 sp) a tabs (x := x)).virt a.cl) (a.phr (C.mem v)) (a.chunk (C.mem v)) a.n a.top t.rt (a.pos (C.mem v))
        (vw (world (C.mem v) (C.sp v + BitVec.ofNat 64 sp) a tabs (x := x)) a.cl a.ct.toNat (flat (C.mem v))) (vw (world (C.mem v) (C.sp v + BitVec.ofNat 64 sp) a tabs (x := x)) a.cl a.ct.toNat t.m)) (code entry) s) :
    C.Runs (lay64 sp sym buf) code (fun t => Done (C.mem v) (C.mem t) (C.sp v + BitVec.ofNat 64 sp) a fr ∧ C.Kept v t) entry v := by
  have phi := p.phi; have re : a.ret = 120 := by simp [Call.ret, hn]
  have hP' : (C.sp v + BitVec.ofNat 64 sp).toNat = (C.sp v).toNat + sp := by
    have : sp < 2 ^ 64 := by omega
    rw [BitVec.toNat_add, BitVec.toNat_ofNat, Nat.mod_eq_of_lt this, Nat.mod_eq_of_lt hsp]
  generalize hP : C.sp v + BitVec.ofNat 64 sp = P at *
  have res : ∀ mem : Mem, (mem.read (BitVec.ofNat 64 (P.toNat + 120)) 8).toNat = a.ran mem P := fun mem => by
    rw [Call.ran, re, Mem.readW, BitVec.setWidth_eq, show BitVec.ofNat 64 (P.toNat + 120) = P + BitVec.ofNat 64 120 by bv_omega]
  refine K.mono ?post (K.run (rt := a.ran (C.mem v) P) (sl := fun _ => 0) all (Nat.zero_le _) hP.symm hsp (p.fixed (x := x) ok (Nat.zero_le _) ⟨by rw [re], rfl, .inr re.symm⟩ ⟨Nat.zero_le _, .inl (Nat.zero_le _)⟩ (fun h => absurd h (Nat.lt_irrefl 0)) (fun h => absurd h (Nat.lt_irrefl 0)) hx) ?mem
    (fun k n e => by obtain ⟨b, h1, h2⟩ := Option.map_eq_some_iff.mp (hs k n e); simp [h1, h2]) (fun s h1 _ => r s h1) rfl ?buf)
  case post =>
    rintro t ⟨⟨u, sl, ⟨q, same⟩, g⟩, e⟩
    refine ⟨p.done q same (fun h => ⟨(hx h).1, (hx h).2.1⟩) ((res _).symm.trans g.rt) (fun x h1 _ => ?_) (fun r h x c => by have := far r h x c; omega), e⟩
    rw [re] at h1; simp only [Region.Contains] at h1
    refine g.byte x ?_ ?_ ?_ <;> dsimp only <;> first | omega | bv_omega
  case buf => exact fun k o h => (bf k o h).trans (by rw [hP']; dsimp only; omega)
  case mem =>
    refine ⟨fun x _ _ _ => by simp [flat], fun g hg => ?_, res _, fun k hk => absurd hk (Nat.not_lt_zero _), fun k hk => absurd hk (Nat.not_lt_zero _)⟩
    cases g
    case p k => rfl
    all_goals exact absurd hg.2.2.2 (by simp)
end Minlz.Simd.Ent
