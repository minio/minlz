import Minlz.AMD64.Simd
import Minlz.Simd.AVX512.Whole
import Minlz.Simd.AVX512.EntLoop
/-! The AVX-512 loops that run the operations of SIMD blocks, and those that also check the room for them, proved on Verified Garbage's x86-64 machine, to which `Minlz.AMD64.Avx512`
adds the instructions with AVX-512. -/
namespace Minlz.AMD64
open Minlz.Asm Minlz.Simd
open Minlz.Simd.AVX512 (Esc many)
open VG (Mem Addr)

/-- The names of the tables, and what they hold: `simdOffTab` as for AVX2; `simdPermTab`, whose byte `j` of row `r` is the number of the byte that byte `j` of a copy
from `r` back is of the source; `simdLowByteTab`, which is 4 times 0, 4 times 4, 4 times 8 and 4 times 12; and `simdIotaTab`, the numbers of 32 bits from 0 to 15.
check/check.py checks it of the tables that Go has. -/
def simdSym512 : Nat → Option String | 0 => some "simdOffTab" | 1 => some "simdPermTab" | 2 => some "simdLowByteTab" | 3 => some "simdIotaTab" | _ => none
def TabOk512 (off : Nat → Nat) (perm : Nat → Nat → Nat) (low iota : Nat → Nat) : Prop :=
  (∀ s, s < 176 → 1 ≤ s → off s = symBase s + symBits s * 2 ^ 24) ∧ (∀ r, r < 33 → ∀ j, j < 32 → perm r j = if r = 0 then 0 else j % r) ∧
  (∀ j, j < 16 → low j = j / 4 * 4) ∧ ∀ i, i < 16 → iota i = i
instance (off : Nat → Nat) (perm : Nat → Nat → Nat) (low iota : Nat → Nat) : Decidable (TabOk512 off perm low iota) := inferInstanceAs (Decidable (_ ∧ _ ∧ _ ∧ _))
def Tables512 (mem : Mem) (off perm low iota : Addr) : Prop :=
  TabOk512 (fun s => (mem.readW (off + BitVec.ofNat 64 (4 * s)) 32).toNat) (fun r j => (mem (perm + BitVec.ofNat 64 (32 * r + j))).toNat)
    (fun j => (mem (low + BitVec.ofNat 64 j)).toNat) fun i => (mem.readW (iota + BitVec.ofNat 64 (4 * i)) 32).toNat
@[reducible] def tabs512 (off perm low iota : Addr) : List (Addr × Nat) := [(off, 1024), (perm, 1056), (low, 16), (iota, 64)]

theorem Tables512.tabs {mem : Mem} {off perm low iota P dst st : Addr} {dlen : Nat} {src x : Addr × Nat} {bufs more : List (Addr × Nat)} (T : Tables512 mem off perm low iota) :
    Simd.AVX512.Tabs (worldOf mem P dst dlen st src bufs (tabs512 off perm low iota ++ more) x) (flat mem) := by
  refine ⟨off_tab rfl T.1, fun r h => tab_ro (b := (perm, 1056)) rfl (by dsimp only; omega), fun r j hr hj => ?_, ?_, fun j hj => ?_, ?_, fun i hi => ?_⟩
  · rw [Nat.add_assoc, tab_byte (b := (perm, 1056)) rfl]; exact T.2.1 r (by omega) j hj
  · exact tab_ro (b := (low, 16)) (i := 0) rfl (Nat.le_refl 16)
  · rw [tab_byte (b := (low, 16)) rfl]; exact BitVec.eq_of_toNat_eq ((T.2.2.1 j hj).trans (by rw [BitVec.toNat_ofNat]; omega))
  · exact tab_ro (b := (iota, 64)) (i := 0) rfl (Nat.le_refl 64)
  · refine (tab_le (b := (iota, 64)) rfl _ _).trans (Eq.trans ?_ (T.2.2.2 i hi))
    show _ = (mem.readW (iota + BitVec.ofNat 64 (4 * i)) 32).toNat
    rw [Mem.readW, BitVec.setWidth_eq]

theorem _root_.Minlz.Simd.AVX512.Tabs.arr {W : World} {m : Nat → Byte} (t : Simd.AVX512.Tabs W m) (arr : Nat) : Simd.AVX512.Tabs { W with arr } m :=
  ⟨⟨t.off, t.top, t.offv⟩, t.pat, t.patv, t.low, t.lowv, t.iota, t.iotav⟩

/-- The use of the stack by the loops that do not check the room: 320 bytes of arrays, or 576 in those for many escapes, and two slots. Four arguments are slots too. -/
@[reducible] def execLay512 (a : Call) : Esc → Lay | .many => lay a 608 0 simdSym512 74 72 4 24 | _ => lay a 352 0 simdSym512 42 40 4 24
theorem exec_all512 (a : Call) (d : Bool) (e : Esc) {k : Nat} (hn : a.nraw = some k) : link.Whole (execLay512 a e) (Simd.AVX512.code false a.flat d e) := by
  cases e <;>
  · simp only [execLay512, lay, Call.size, Call.more, hn, Option.isSome_some, ite_true]
    generalize a.flat = f
    intro l; cases f <;> cases d <;> cases l <;> decide +kernel
theorem exec_lay512 (a : Call) (e : Esc) : (execLay512 a e).Ok := by
  have mo := a.more_le
  have sz : a.size ≤ 128 := by unfold Call.size; split <;> omega
  have rt : 48 + a.more ≤ 120 := by omega
  cases e with
  | many => exact ⟨sz, rt, (by decide : 8 * 74 ≤ if 74 = 0 then 0 else 608 - 0), (by decide : 8 ≤ 608 ∧ 608 ≤ 4096 ∧ 608 % 8 = 0), .inr (.inr rfl), (by decide : 72 ≤ 74)⟩
  | _ => exact ⟨sz, rt, (by decide : 8 * 42 ≤ if 42 = 0 then 0 else 352 - 0), (by decide : 8 ≤ 352 ∧ 352 ≤ 4096 ∧ 352 % 8 = 0), .inr (.inr rfl), (by decide : 40 ≤ 42)⟩

/-- **minlz's twelve older loops for AVX-512, `simdExecAVX512` and those like it, are right on Verified Garbage's machine**, as `simdExec_vg` says it of those for AVX2.
They take the length of the raw bits as well, write to their frame and to the arguments from `ll` to that length, and read no more than 32 bits of the repeat offset in
`st`. `esc` is which loop it is: one that reads no escapes, for operations that have none, one for few of them, or one for many. -/
theorem simdExec512_vg (v : cpu.State) (a : Call) (esc : Esc) (k : Nat) : let L := execLay512 a esc; let P := cpu.sp v + BitVec.ofNat 64 L.sp
    let tabs := tabs512 (v.syms "simdOffTab") (v.syms "simdPermTab") (v.syms "simdLowByteTab") (v.syms "simdIotaTab"); let fr := [⟨cpu.sp v, 8 * L.slots⟩, ⟨P + 24, 32⟩]
    Pre v.mem v.rd v.wr P a tabs fr L.sp → Tables512 v.mem (v.syms "simdOffTab") (v.syms "simdPermTab") (v.syms "simdLowByteTab") (v.syms "simdIotaTab") → a.nraw = some k →
    (esc = .no → (a.fin v.mem).esc = 0) → (v.mem.readW (a.st + 16) 64).toNat < 2 ^ 32 → (cpu.sp v).toNat + L.sp < 2 ^ 64 →
    cpu.Runs L (Simd.AVX512.code false a.flat a.delta esc) (fun t => Done v.mem (cpu.mem t) P a fr ∧ cpu.Kept v t) .entry v := by
  intro L P tabs fr p T hn he rep hsp
  have all : link.Whole L _ := exec_all512 a a.delta esc hn
  have syms : ∀ k n, simdSym512 k = some n → (tabs[k]?).map (·.1) = some (cpu.syms v n) :=
    fun | 0, _, h => by cases h; rfl | 1, _, h => by cases h; rfl | 2, _, h => by cases h; rfl | 3, _, h => by cases h; rfl
  have T' : ∀ arr, Simd.AVX512.Tabs (world v.mem P a tabs arr) (flat v.mem) := fun arr =>
    (T.tabs (P := P) (dst := a.dst) (dlen := a.dlen) (st := a.st) (src := (a.tok, a.n + 8)) (bufs := a.bufs v.mem) (x := (0, 0)) (more := [])).arr arr
  have ⟨r1, r2⟩ := p.raw k hn
  have hb : (a.raw, max ((a.fin v.mem).bit / 8 + 8) (a.nraw.getD 0)) ∈ a.bufs v.mem ++ tabs := by simp [Call.bufs]
  have top := p.bhi _ hb
  simp only [hn, Option.getD_some] at top hb
  have ro : ∀ arr x, a.raw.toNat ≤ x → x < a.raw.toNat + k → (world v.mem P a tabs arr).ro x 1 := fun arr x h h' => ⟨_, hb, h, by dsimp only; omega⟩
  have rd : ∀ {x y : Addr}, v.mem.readW x 64 = y → (v.mem.read x 8).toNat = y.toNat := fun h => by rw [← h, Mem.readW, BitVec.setWidth_eq]
  have r := fun arr h s h1 h2 (g : ∀ k : Fin 4, s.g ⟨k.val + 2, by omega⟩ = (v.mem.read (P + BitVec.ofNat 64 (24 + 8 * k.val)) 8).toNat) =>
    Simd.AVX512.run (e := esc) (p.env arr) (has a v.mem) (T' arr) (p.args512 hn arr) p.sound' h rfl rfl ⟨rfl, rfl, rfl⟩ rfl p.bit he p.st rep r2 (by show a.raw.toNat + k < _; omega) (ro arr) s h1 h2
      ((g 0).trans (rd p.a24)) ((g 1).trans (rd p.a32)) ((g 2).trans (rd p.a40)) ((g 3).trans ((rd r1).trans (show (BitVec.ofNat 64 k).toNat = k from Nat.mod_eq_of_lt (by omega))))
  have e : P - BitVec.ofNat 64 L.sp = cpu.sp v := BitVec.add_sub_cancel ..
  have ok := exec_lay512 a esc
  cases esc
  all_goals
    exact p.runsUps link all hsp syms ok rfl
      (fun _ => by rw [e]; exact List.mem_cons_self) (fun _ => List.mem_cons_of_mem _ List.mem_cons_self) (by simp only [Call.more, hn, Option.isSome_some, ite_true]; decide) (by decide) (fun h => by cases h)
      fun s h1 h2 g => r _ (Nat.le_of_ble_eq_true rfl) s h1 h2 (g rfl (by decide) rfl)
#print axioms simdExec512_vg

/-- The use of the stack: 320 bytes of arrays, or 576 in the loops for many escapes, and 13 slots. Above them are BP and the return address. -/
@[reducible] def runLay512 : Esc → Lay | .many => Run.lay 85 696 0 simdSym512 72 | _ => Run.lay 53 440 0 simdSym512 40
theorem run_all512 (f d : Bool) (e : Esc) : link.Whole (runLay512 e) (Simd.AVX512.code true f d e) := by
  intro l; cases f <;> cases d <;> cases e <;> cases l <;> decide +kernel

/-- **minlz's twelve `simdRun` loops for AVX-512 are right on Verified Garbage's machine**, as `simdRun_vg` says it of those for AVX2, if the repeat offset in `st` is
less than 2^32: they read no more of it. In Go code it is an offset of the block, less than 2^25, or that of a dictionary, which has at most 128 KB. `esc` is which
loop it is: one that reads no escapes, and runs nothing if the chunk has any, one for few of them, or one for many. -/
theorem simdRun512_vg (v : cpu.State) (a : Run.Call) (esc : Esc) : let L := runLay512 esc; let P := cpu.sp v + BitVec.ofNat 64 L.sp
    let tabs := tabs512 (v.syms "simdOffTab") (v.syms "simdPermTab") (v.syms "simdLowByteTab") (v.syms "simdIotaTab")
    Run.Pre v.mem v.rd v.wr (L.frame (cpu.sp v)) L.low P a tabs → Tables512 v.mem (v.syms "simdOffTab") (v.syms "simdPermTab") (v.syms "simdLowByteTab") (v.syms "simdIotaTab") →
    (v.mem.readW (a.st + 16) 64).toNat < 2 ^ 32 → (cpu.sp v).toNat + L.sp < 2 ^ 64 →
    cpu.Runs L (Simd.AVX512.code true a.flat a.delta esc) (fun t => Run.Done v.mem (cpu.mem t) (L.frame (cpu.sp v)) P a ∧ cpu.Kept v t) .entry v := by
  intro L P tabs p T rep hsp
  have all : link.Whole L _ := run_all512 a.flat a.delta esc
  have syms : ∀ k n, simdSym512 k = some n → (tabs[k]?).map (·.1) = some (cpu.syms v n) :=
    fun | 0, _, h => by cases h; rfl | 1, _, h => by cases h; rfl | 2, _, h => by cases h; rfl | 3, _, h => by cases h; rfl
  have rep' : le (flat v.mem) (a.st.toNat + 16) 8 < W32 := by
    have := p.shi; rw [flat_arg (mem := v.mem) (A := a.st + 16) rfl (n := a.st.toNat + 16) (by bv_omega) rfl]; exact rep
  have T' : ∀ arr, Simd.AVX512.Tabs (Run.world v.mem P a tabs arr) (flat v.mem) := fun arr =>
    (T.tabs (P := P) (dst := a.dst) (dlen := a.dlen) (st := a.st) (src := (a.tok, a.cap.tok)) (bufs := a.bufs) (x := (a.c, 264)) (more := [])).arr arr
  have r := fun arr h s h' => Simd.AVX512.room_ok (e := esc) (p.env arr) (T' arr) h rep' p.counted' p.zero' p.k0 s h'
  cases esc
  all_goals exact p.runs link rfl all hsp syms (r _ (Nat.le_of_ble_eq_true rfl)) ⟨by decide, by decide, by decide, by decide, by decide, by decide⟩ (by decide)
#print axioms simdRun512_vg

/-- The loops for blocks with a phrase book have one more table, `simdEntTab`: 64 bytes each of the first token for an entry, of what is taken from a fourth of such a token for
the number of raw bits, and of the bits that a fourth of it has. -/
def entSym512 (k : Nat) : Option String := if k = 4 then some "simdEntTab" else simdSym512 k
def EntTabOk512 (t : Nat → Nat) : Prop := ∀ r, r < 3 → ∀ j, j < 64 → t (64 * r + j) = [136, 34, 63].getD r 0
instance (t : Nat → Nat) : Decidable (EntTabOk512 t) := by unfold EntTabOk512; infer_instance
theorem ent_whole512 (f d : Bool) : link.Whole (Ent.lay512 entSym512) (Simd.AVX512.ent false f d) := by
  intro l; cases f <;> cases d <;> cases l <;> decide +kernel

/-- **minlz's four loops with AVX-512 for SIMD blocks with a phrase book, `simdExecEntAVX512` and those like it, are right on Verified Garbage's machine**, as `simdExecEnt_vg` says
it of those for AVX2, if the repeat offset in `st` is less than 2^32: they read no more of it. They take the length of the raw bits as well, and write to their frame and to the arguments from
`ll` on. -/
theorem simdExecEnt512_vg (v : cpu.State) (a : Ent.Call) (nr : Nat) : let P := cpu.sp v + BitVec.ofNat 64 1200
    let tabs := tabs512 (v.syms "simdOffTab") (v.syms "simdPermTab") (v.syms "simdLowByteTab") (v.syms "simdIotaTab") ++ [(v.syms "simdEntTab", 192)]
    Ent.Pre v.mem v.rd v.wr P a tabs (Ent.fr512 (cpu.sp v)) 1200 → Tables512 v.mem (v.syms "simdOffTab") (v.syms "simdPermTab") (v.syms "simdLowByteTab") (v.syms "simdIotaTab") →
    EntTabOk512 (fun i => (v.mem (v.syms "simdEntTab" + BitVec.ofNat 64 i)).toNat) → a.nraw = some nr → a.cont = none → (v.mem.readW (a.st + 16) 64).toNat < 2 ^ 32 → (cpu.sp v).toNat + 1200 < 2 ^ 64 →
    cpu.Runs (Ent.lay512 entSym512) (Simd.AVX512.ent false a.flat a.delta) (fun t => Ent.Done v.mem (cpu.mem t) P a (Ent.fr512 (cpu.sp v)) ∧ cpu.Kept v t) .entry v := by
  intro P tabs p T TE hn hc rep hsp
  have c0 : a.cl = 0 := by unfold Ent.Call.cl; rw [hc]
  obtain ⟨lim, hlim⟩ : ∃ lim, (128 ≤ a.top ∧ lim + 128 = a.top) ∨ (a.top < 128 ∧ lim + 128 = 18446744073709551616 + a.top) := by
    by_cases h : 128 ≤ a.top
    · exact ⟨a.top - 128, .inl ⟨h, by omega⟩⟩
    · exact ⟨18446744073709551616 + a.top - 128, .inr ⟨by omega, by omega⟩⟩
  have t := T.tabs (P := P) (dst := a.dst) (dlen := a.dlen) (st := a.st) (src := (a.tok, a.n + 8)) (bufs := a.bufs v.mem) (x := (0, 0)) (more := [(v.syms "simdEntTab", 192)])
  have hb : (a.raw, max ((a.fin v.mem).bit / 8 + 8) (a.nraw.getD 0)) ∈ a.bufs v.mem ++ tabs := by simp [Ent.Call.bufs]
  have top := p.bhi _ hb
  simp only [hn, Option.getD_some] at top hb
  have ar := fun k h => p.arg (a.args_some hn) k h
  have te : ∀ r, r < 3 → ∀ j, j < 64 → flat v.mem ((v.syms "simdEntTab").toNat + 64 * r + j) = BitVec.ofNat 8 ([136, 34, 63].getD r 0) := fun r hr j hj => by
    rw [Nat.add_assoc, ← TE r hr j hj]; simp [flat, BitVec.ofNat_add]
  have G := p.given (K := fun _ _ _ => True) (arr := 146) (x := (0, 0))
  rw [c0] at G
  exact p.runs512 link rfl hn hc (ent_whole512 _ _) hsp (fun | 0, _, h => by cases h; rfl | 1, _, h => by cases h; rfl | 2, _, h => by cases h; rfl | 3, _, h => by cases h; rfl | 4, _, h => by cases h; rfl)
    fun s hm ⟨g2, g3, g4, g5, f0, f1, f2, f3, g1, g6, g7⟩ => Simd.AVX512.erun (lim := lim)
      ⟨G, ⟨⟨t.off, t.top, t.offv⟩, t.pat, t.patv, t.low, t.lowv, t.iota, t.iotav⟩, ⟨fun a h h' => ⟨(v.syms "simdEntTab", 192), by simp [tabs], h, h'⟩, te 0 (by decide), te 1 (by decide), te 2 (by decide)⟩, by show 1168 ≤ 8 * 146; decide, rfl, rfl,
        ⟨ar 0 ln, ar 1 ln, ar 2 ln⟩, rep, hlim, p.raw nr hn, by show a.raw.toNat + nr < _; omega, fun x h h' => ⟨_, hb, h, by have : (Simd.adrs a.toCall).raw = a.raw.toNat := rfl; dsimp only; omega⟩⟩
      ⟨rfl, rfl, rfl⟩ p.st (BitVec.isLt _) s hm g2 g3 g4 g5 f0 f1 f2 f3 g1 g6 g7
#print axioms simdExecEnt512_vg
end Minlz.AMD64
