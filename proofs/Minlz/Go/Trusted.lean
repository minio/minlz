import Minlz.TCB.Go.Calls
import minlz_gen
import Minlz.AMD64.Search
import Minlz.ARM64.Search
import Minlz.Phrases
/-! # What Go promises to the assembly, and the assembly to Go

go2lean assumes the contract of a function marked `//lean:trusted`. Here the one of `packBits` is proved, from what is proved of its assembly and what is **trusted** in
its place: that a call in Go is a run of the machine code (`packBits.IsAsm`). -/
open Go2Lean Std.WP
open VG (Mem Addr)
open Minlz (Cpu)
open Minlz.Huffman (Job Given Leaves buf)

namespace Minlz
/-- What a run leaves, if the call was right. -/
theorem Job.Ran.does {J : Job} {C : Cpu} {L : Asm.Lay} {Lab : Type} {code : Lab → List (Asm.Ln Lab)} {l : Lab} {v t : C.State} (r : Job.Ran J C L code l v t) (d : J.Done C L code l v)
    (f : J.fine (C.mem v)) : Leaves (C.mem v) (C.mem t) (L.frame (C.sp v)) (C.sp v + BitVec.ofNat 64 L.sp) J.args J.writes (J.does (C.mem v)) :=
  (r.ends _ (d r.given f r.sp)).1
/-- A frame is in the stack below the arguments. -/
theorem frame_low {L : Asm.Lay} {sp : Addr} (ok : 8 * L.slots ≤ L.low) (h : sp.toNat + L.sp < 2 ^ 64) : ∀ r ∈ L.frame sp, ∀ x : Addr, r.Contains x 1 →
    (sp + BitVec.ofNat 64 L.sp).toNat - L.low ≤ x.toNat ∧ x.toNat < (sp + BitVec.ofNat 64 L.sp).toNat := by
  intro r hr x hx
  unfold Asm.Lay.frame at hr
  split at hr
  · cases hr
  · rename_i z
    have e : L.low = L.sp - L.base := ite_eq_right z
    simp only [List.mem_cons, List.not_mem_nil, or_false] at hr; subst hr
    simp only [VG.Region.Contains] at hx
    bv_omega

namespace Search
end Search
end Minlz

namespace Minlz.Search
open Minlz.Asm Minlz.Huffman
theorem Job.leaves {d s : Addr} {n w : Nat} {c c' : BitVec 64} {C : Cpu} {vec : Nat} {Lab : Type} {code : Lab → List (Asm.Ln Lab)} {l : Lab} {v t : C.State}
    (r : Job.Ran (packBits w d s n c c') C (encLay 0 8 0 vec 6 false fun _ => none) code l v t) (dn : (packBits w d s n c c').Done C (encLay 0 8 0 vec 6 false fun _ => none) code l v)
    (h : n % w = 0) (h8 : n % 8 = 0) (e : Entries (buf (C.mem v) s) n) :
    Bits (buf (C.mem v) s) (buf (C.mem t) d) n ∧ ∀ i, i < n → C.mem t (s + BitVec.ofNat 64 i) = C.mem v (s + BitVec.ofNat 64 i) := by
  obtain ⟨⟨m, b, same⟩, fr⟩ := r.does dn ⟨h, e⟩
  have g := r.given
  have hs := g.hi (s, n) (by simp [packBits])
  have sep := g.sep (d, n / 8) (by simp [packBits]) (s, n) (by simp [packBits])
  have hd := g.hi (d, n / 8) (by simp [packBits])
  have own := g.own (s, n) (by simp [packBits])
  have phi := g.phi
  dsimp only [Simd.Apart] at sep hs hd own
  constructor
  · intro i hi
    have q := same (d, n / 8) (by simp [packBits]) (i / 8) (by dsimp only; omega)
    have b := b i hi
    dsimp only at b q
    rw [q] at b; exact b
  · intro i hi
    refine fr _ (fun b hb => ?_) ?_ (fun r hr => by simp [Asm.Lay.frame] at hr)
    · obtain rfl : b = (d, n / 8) := by simpa [packBits] using hb
      simp only [VG.Region.Contains]; bv_omega
    · simp only [VG.Region.Contains, packBits, List.length_cons, List.length_nil] at own phi ⊢; bv_omega
theorem Ran.ok {d s : Addr} {n : Nat} {c c' : BitVec 64} {m m' : Mem} (r : Ran d s n c c' m m') (h : n % 256 = 0) (e : Entries (buf m s) n) :
    Bits (buf m s) (buf m' d) n ∧ ∀ i, i < n → m' (s + BitVec.ofNat 64 i) = m (s + BitVec.ofNat 64 i) := by
  cases r with
  | sse2 r => exact Job.leaves r (AMD64.packBitsSSE2_vg _ _ _ _ _ _) h (by omega) e
  | avx2 r => exact Job.leaves r (AMD64.packBitsAVX2_vg _ _ _ _ _ _) h (by omega) e
  | neon r => exact Job.leaves r (ARM64.packBitsNEON_vg _ _ _ _ _ _) (by omega) (by omega) e
end Minlz.Search

namespace minlz
theorem io_triple {α : Type} {x : GoIO α} {P : Prop} {Q : α → Prop} (h : P → ∀ w, ∃ r, x w = .ok (r, w) ∧ Q r) : ⦃ fun _ => P ⦄ x ⦃ fun r _ => Q r ⦄ := by
  refine Triple.intro fun w p => ?_
  obtain ⟨r, e, q⟩ := h p w
  rw [StateT.wp_apply_eq]
  exact (Go2Lean.Std.triple_of fun _ => ⟨_, e, q⟩ : ⦃ True ⦄ x.run w ⦃ fun p => Q p.1 ⦄).le_wp trivial

theorem byte_eq {x : UInt8} {k : UInt8} : x.toBitVec = k.toBitVec ↔ x = k := UInt8.toBitVec_inj
theorem slice_ext {α : Type} [Inhabited α] {a b : Slice α} (h : a.data.size = b.data.size) (e : ∀ i, i < a.data.size → a.data[i]! = b.data[i]!) : a = b := by
  obtain ⟨a, ha⟩ := a; obtain ⟨b, hb⟩ := b
  have : a = b := Array.ext h fun i h1 h2 => by simpa [h1, h2] using e i h1
  subst this; rfl
theorem packBits.contract (h : packBits.IsAsm) : packBits.spec := by
  refine fun dst src => io_triple fun ⟨⟨⟨mk, md⟩, sz⟩, le⟩ w => ?_
  have sz : src.data.size = 8 * dst.data.size := by
    have q : (src.data.size : Int) = 8 * (dst.data.size : Int) := sz
    clear sz; omega
  have le : src.data.size ≤ 8388608 := Int.ofNat_le.1 le
  have md : src.data.size % 256 = 0 := by
    have q : Int.tmod (src.data.size : Int) 256 = 0 := md
    exact Int.ofNat.inj ((Int.ofNat_tmod _ 256).trans q)
  obtain ⟨d, s, c, c', m, m', r, a, dst', src', e, z, z', b, b'⟩ := h dst src w sz md le
  obtain ⟨bits, keep⟩ := r.ok md fun i hi => by
    rw [show buf m s i = _ from a i hi]
    exact (mk i hi).imp (fun h => by rw [h]; rfl) fun h => by rw [h]; rfl
  have se : src' = src := slice_ext z' fun i hi => byte_eq.1 ((b' i hi).symm.trans ((keep i (by omega)).trans (a i (by omega))))
  subst se
  refine ⟨_, e, ⟨?_, rfl⟩, fun i hi => ?_⟩
  · show (dst'.data.size : Int) = dst.data.size; omega
  · have q := bits i hi
    rw [show buf m s i = _ from a i hi, show buf m' d (i / 8) = _ from b _ (by omega)] at q
    show (dst'.data[i / 8]!).toNat / 2 ^ (i % 8) % 2 = if src'.data[i]! = 255 then 1 else 0
    by_cases k : src'.data[i]! = 255
    · rw [k] at q ⊢; exact q
    · rw [ite_eq_right k]; exact q.trans (ite_eq_right fun h => k (byte_eq.1 h))

/-! ### The phrase book that Go makes is one that the assembly takes -/
/-- If `phrases` holds of the parts of a book, and they are in the memory, the assembly's `Phrases` holds, for the entries that the parts say. -/
theorem phrases.book {mem : Mem} {d b : Addr} {buf : Slice UInt8} {dir : Slice UInt32} {count : Int64} (h : phrases buf (some dir) count)
    (hd : ∀ e, e < 65536 → mem.readW (d + BitVec.ofNat 64 (4 * e)) 32 = (dir.data[e]!).toBitVec)
    (hb : ∀ i, i < buf.data.size → mem (b + BitVec.ofNat 64 i) = (buf.data[i]!).toBitVec) :
    Minlz.Phrases mem (entry buf dir) d b buf.data.size ∧ (entry buf dir 65535).length = 0 := by
  obtain ⟨dir', q, _, last, _, _, en⟩ := h
  cases q
  refine ⟨fun e he => ⟨(dir.data[e]!).toNat % 2 ^ 24, ?_, ?_, Nat.mod_lt _ (by decide), (en e he).2, ?_⟩, ?_⟩
  · rw [hd e he, entry, List.length_map, List.length_range]; show (dir.data[e]!).toNat = _; omega
  · rw [entry, List.length_map, List.length_range]; exact (en e he).1
  · have := en e he
    refine List.ext_getElem (by simp [Minlz.Asm.bytes, entry]) fun i h1 h2 => ?_
    have hi : i < (dir.data[e]!).toNat / 2 ^ 24 := by simpa [entry] using h2
    have := hb ((dir.data[e]!).toNat % 2 ^ 24 + i) (by omega)
    simp only [Minlz.Asm.bytes, entry, List.getElem_map, List.getElem_range]
    rw [← this, BitVec.ofNat_add, BitVec.add_assoc]
  · rw [entry, List.length_map, List.length_range, last]; rfl
end minlz
