import Minlz.TCB.Go.Simd
import Minlz.Go.Trusted
import Minlz.Go.Simd.Ready
import Minlz.Simd.Count.Record
/-! # How Go keeps a chunk in memory

go2lean assumes the contracts of the functions that call assembly with a chunk. CountCalls.lean and RunCalls.lean prove them, from what is proved of the assembly and what is **trusted**
in their place: how Go keeps a chunk in memory (`Rec`), and that a call in Go is a run of the machine code. -/
open Go2Lean Std.WP
open VG (Mem Addr)

namespace minlz
open Minlz.Simd (Part)
open Minlz.Simd.Count.Record (nums nums_eq)
/-! ### What stays as it was -/
section
variable {m m' : Mem} {p : Place} {d d' : simdChunk} {S : List Nat}
/-- `a` is in the record of the chunk, or in one of its streams. -/
def Mine (p : Place) (d : simdChunk) (a : Addr) : Prop := (p.c.toNat ≤ a.toNat ∧ a.toNat < p.c.toNat + 264) ∨
  ∃ x ∈ [(p.tok, d.tok), (p.ll, d.ll), (p.offc, d.offc), (p.esc, d.esc), (p.raw, d.raw)], x.1.toNat ≤ a.toNat ∧ a.toNat < x.1.toNat + x.2.data.size
/-- Nothing of the chunk has changed but the numbers in `S`. -/
def Only (m m' : Mem) (p : Place) (d : simdChunk) (S : List Nat) : Prop := ∀ a : Addr, Mine p d a → (∀ k ∈ S, ¬ (⟨p.c + BitVec.ofNat 64 k, 8⟩ : VG.Region).Contains a 1) → m' a = m a
theorem Only.nums (h : Only m m' p d S) (top : p.c.toNat + 264 < 2 ^ 48) {k : Nat} (hk : k + 8 ≤ 264) (hS : ∀ j ∈ S, j + 8 ≤ 264 ∧ (j + 8 ≤ k ∨ k + 8 ≤ j)) : nums m' p.c k = nums m p.c k := by
  rw [nums_eq top (by omega), nums_eq top (by omega)]
  refine Minlz.Asm.le_congr fun j hj => ?_
  refine h _ (.inl (by bv_omega)) fun i hi => ?_
  have := hS i hi
  simp only [VG.Region.Contains]; bv_omega
theorem Only.byte (h : Only m m' p d S) (top : p.c.toNat + 264 < 2 ^ 48) {a : Addr} (ha : Mine p d a) (hS : ∀ j ∈ S, j + 8 ≤ 264 ∧ (a.toNat < p.c.toNat + j ∨ p.c.toNat + j + 8 ≤ a.toNat)) : m' a = m a := by
  refine h _ ha fun i hi => ?_
  have := hS i hi
  simp only [VG.Region.Contains]; bv_omega
theorem Holds.eq {k : Nat} {b : Addr} {s s' : Slice UInt8} (h : Holds m p.c k b s) (h' : Holds m' p.c k b s') (o : Only m m' p d S) (top : p.c.toNat + 264 < 2 ^ 48) (hk : k ≤ 96)
    (hS : ∀ j ∈ S, 160 ≤ j ∧ j ≤ 256) (hs : (b, s) ∈ [(p.tok, d.tok), (p.ll, d.ll), (p.offc, d.offc), (p.esc, d.esc), (p.raw, d.raw)]) : s' = s := by
  have z : s'.data.size = s.data.size := h'.len.symm.trans ((o.nums top (by omega) fun j hj => by have := hS j hj; omega).trans h.len)
  refine slice_ext z fun i hi => byte_eq.1 ?_
  have t := h.top; have a := h.apart
  rw [← h'.bytes i hi, ← h.bytes i (by omega)]
  exact o.byte top (.inr ⟨_, hs, by dsimp only; bv_omega⟩) fun j hj => by have := hS j hj; bv_omega
theorem Rec.eq (r : Rec m p d) (r' : Rec m' p d') (o : Only m m' p d S) (hS : ∀ j ∈ S, 160 ≤ j ∧ j ≤ 256 ∧ j % 8 = 0) :
    (d'.tok = d.tok ∧ d'.ll = d.ll ∧ d'.offc = d.offc ∧ d'.esc = d.esc ∧ d'.raw = d.raw ∧ d'.delta = d.delta ∧ d'.flat = d.flat) ∧ ∀ k ∈ fields, k ∉ S → d'.num k = d.num k := by
  have s := fun j hj => (⟨(hS j hj).1, (hS j hj).2.1⟩ : 160 ≤ j ∧ j ≤ 256)
  have top := r.top
  have bit : ∀ x y : Bool, (if x then (1 : BitVec 8) else 0) = (if y then 1 else 0) → x = y := by decide
  refine ⟨⟨r.tok.eq r'.tok o top (by decide) s (by simp), r.ll.eq r'.ll o top (by decide) s (by simp), r.offc.eq r'.offc o top (by decide) s (by simp), r.esc.eq r'.esc o top (by decide) s (by simp), r.raw.eq r'.raw o top (by decide) s (by simp),
    bit _ _ ?_, bit _ _ ?_⟩, fun k hk hn => ?_⟩
  · rw [← r'.delta, ← r.delta]; exact o.byte top (.inl (by bv_omega)) fun j hj => by have := s j hj; bv_omega
  · rw [← r'.flat, ← r.flat]; exact o.byte top (.inl (by bv_omega)) fun j hj => by have := s j hj; bv_omega
  · refine Int64.toBitVec_inj.1 (BitVec.eq_of_toNat_eq ?_)
    rw [← r'.num k hk, ← r.num k hk]
    have hk' : k % 8 = 0 ∧ k ≤ 256 := by simp only [fields, List.mem_cons, List.not_mem_nil, or_false] at hk; omega
    exact o.nums top (by omega) fun j hj => by
      have := hS j hj
      have : j ≠ k := fun e => hn (e ▸ hj)
      omega
theorem cut_eq (r : Rec m p d) (r' : Rec m' p d') (h : ∀ k ∈ [232, 240, 248, 256], d'.num k = d.num k) : d'.cut = d.cut := by
  refine slice_ext (r'.cut.trans r.cut.symm) fun i hi => ?_
  have z := r'.cut
  match i with
  | 0 => exact h 232 (by simp)
  | 1 => exact h 240 (by simp)
  | 2 => exact h 248 (by simp)
  | 3 => exact h 256 (by simp)
  | i + 4 => omega
end

/-! ### Numbers -/
theorem toInt_nonneg {x : Int64} (h : 0 ≤ x.toInt) : x.toInt = x.toBitVec.toNat := by
  rw [← Int64.toInt_toBitVec] at h ⊢; rw [BitVec.toInt_eq_toNat_cond] at h ⊢; have := x.toBitVec.isLt; split <;> omega
theorem to_int {x : Int64} {n : Nat} (h : n = x.toBitVec.toNat) (hn : n < 2 ^ 63) : x.toInt = n := by
  rw [← Int64.toInt_toBitVec, BitVec.toInt_eq_toNat_of_lt (by omega), h]
theorem num_eq {a b : Int64} (h : a.toBitVec.toNat = b.toBitVec.toNat) : a = b := Int64.toBitVec_inj.1 (BitVec.eq_of_toNat_eq h)
end minlz
