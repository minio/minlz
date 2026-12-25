import Minlz.Simd.RunAbi
import Minlz.Simd.AMD64.Loops
import Minlz.Simd.AMD64.EntRun
import Minlz.Simd.EntAbi
import Minlz.AMD64.Cpu
/-! The AVX2 loops that run the operations of SIMD blocks, and those that also check the room for them, proved on Verified Garbage's x86-64 machine. -/
namespace Minlz.AMD64
open Minlz.Asm Minlz.Simd
open VG (Mem Addr)

/-- The names of the tables, and what the tables hold. `simdOffTab` is a Go variable of 256 numbers of 32 bits: for each offset symbol the
first offset, and in the top byte the number of raw bits. `simdPatternTab` has a row of 32 bytes for each offset up to 32. Byte `j` of a
copy from `r` back is byte `j % r` of the source: the row has that number, or 128 where that is `j` itself. check/check.py checks it of the
tables that Go has. -/
def simdSym : Nat → Option String | 0 => some "simdOffTab" | 1 => some "simdPatternTab" | _ => none
def TabOk (off : Nat → Nat) (pat : Nat → Nat → Nat) : Prop :=
  (∀ s, s < 176 → 1 ≤ s → off s = symBase s + symBits s * 2 ^ 24) ∧
  ∀ r, r < 33 → ∀ j, j < 32 → pat r j = 128 ∧ j = (if r = 0 then 0 else j % r) ∨ pat r j < 16 ∧ pat r j = if r = 0 then 0 else j % r
instance (off : Nat → Nat) (pat : Nat → Nat → Nat) : Decidable (TabOk off pat) := inferInstanceAs (Decidable (_ ∧ _))
def Tables (mem : Mem) (off pat : Addr) : Prop :=
  TabOk (fun s => (mem.readW (off + BitVec.ofNat 64 (4 * s)) 32).toNat) (fun r j => (mem (pat + BitVec.ofNat 64 (32 * r + j))).toNat)

/-- `simdOffTab`, as the proof's machine reads it. -/
theorem off_tab {mem : Mem} {off P dst st : Addr} {dlen : Nat} {src x : Addr × Nat} {bufs tabs : List (Addr × Nat)} (h : tabs[0]? = some (off, 1024))
    (T : ∀ s, s < 176 → 1 ≤ s → (mem.readW (off + BitVec.ofNat 64 (4 * s)) 32).toNat = symBase s + symBits s * 2 ^ 24) : Simd.AMD64.OffTab (worldOf mem P dst dlen st src bufs tabs x) (flat mem) := by
  have rd : ∀ i, le (flat mem) ((worldOf mem P dst dlen st src bufs tabs x).glob 0 + i) 4 = (mem.readW (off + BitVec.ofNat 64 i) 32).toNat := fun i => by
    rw [Mem.readW, BitVec.setWidth_eq]; exact tab_le (b := (off, 1024)) h _ _
  exact ⟨fun _ _ => tab_ro h (by dsimp only; omega), fun s _ => by rw [Nat.add_assoc]; exact tab_ro h (by dsimp only; omega), fun s x y => (rd _).trans (T s (by omega) x)⟩
/-- The tables, as the proof's machine reads them. -/
theorem Tables.tabs {mem : Mem} {off pat P dst st : Addr} {dlen : Nat} {src x : Addr × Nat} {bufs : List (Addr × Nat)} (T : Tables mem off pat) :
    Simd.AMD64.Tabs (worldOf mem P dst dlen st src bufs [(off, 1024), (pat, 1056)] x) (flat mem) := by
  have r1 : ∀ {i w}, i + w ≤ 1056 → (worldOf mem P dst dlen st src bufs [(off, 1024), (pat, 1056)] x).ro ((worldOf mem P dst dlen st src bufs [(off, 1024), (pat, 1056)] x).glob 1 + i) w :=
    fun h => tab_ro (b := (pat, 1056)) rfl h
  refine ⟨off_tab rfl T.1, fun _ _ => r1 (by omega), fun r j hr hj => ?_⟩
  rw [Nat.add_assoc, tab_byte (b := (pat, 1056)) rfl]; exact T.2 r (by omega) j hj

theorem simd_all (a : Call) (d e : Bool) (hn : a.nraw = none) : link.Whole (lay a 24 32 simdSym) (Simd.AMD64.code false a.flat d e) := by
  simp only [lay, Call.size, Call.more, hn, Option.isSome_none, Bool.false_eq_true, ite_false, Nat.add_zero]
  generalize a.flat = f
  intro l; cases f <;> cases d <;> cases e <;> cases l <;> decide +kernel

/-- **minlz's AVX2 loops for SIMD blocks are right on Verified Garbage's machine.** From any state that `Pre` and `Tables` allow, a loop
returns, no instruction having faulted, and there `Done` holds. `esc` is whether the loop is one of those that read escapes; the others
are only for chunks that have none. The frame is 8 bytes, below which Go saves BP, so that the arguments begin at 24(SP). -/
theorem simdExec_vg (v : cpu.State) (a : Call) (esc : Bool) (p : Pre v.mem v.rd v.wr (cpu.sp v + 24) a [(v.syms "simdOffTab", 1024), (v.syms "simdPatternTab", 1056)])
    (T : Tables v.mem (v.syms "simdOffTab") (v.syms "simdPatternTab")) (hn : a.nraw = none) (he : esc = false → (a.fin v.mem).esc = 0) (hsp : (cpu.sp v).toNat + 24 < 2 ^ 64) :
    cpu.Runs (lay a 24 32 simdSym) (Simd.AMD64.code false a.flat a.delta esc) (fun t => Done v.mem (cpu.mem t) (cpu.sp v + 24) a ∧ cpu.Kept v t) .entry v :=
  p.runs link (simd_all a _ _ hn) hsp (fun | 0, _, h => by cases h; rfl | 1, _, h => by cases h; rfl)
    (Simd.AMD64.run p.env (has a v.mem) T.tabs (p.args hn) p.sound' rfl rfl ⟨rfl, rfl, rfl⟩ rfl p.bit he p.st fun _ _ _ => trivial)
#print axioms simdExec_vg

/-- The use of the stack: a flat loop has four slots. -/
@[reducible] def runLay (f : Bool) : Lay := if f then Run.lay 4 48 32 simdSym else Run.lay 0 24 32 simdSym
theorem run_all (f d e : Bool) : link.Whole (runLay f) (Simd.AMD64.code true f d e) := by
  intro l; cases f <;> cases d <;> cases e <;> cases l <;> decide +kernel

/-- **minlz's eight `simdRun` loops for AVX2 are right on Verified Garbage's machine.** They find out themselves whether the slices have room for the
operations. From any state that `Run.Pre` and `Tables` allow, a loop returns, no instruction having faulted, and there `Run.Done` holds. `esc` is whether the
loop is one of those that read escapes. The others run nothing if the chunk has any. -/
theorem simdRun_vg (v : cpu.State) (a : Run.Call) (esc : Bool) : let L := runLay a.flat; let P := cpu.sp v + BitVec.ofNat 64 L.sp
    Run.Pre v.mem v.rd v.wr (L.frame (cpu.sp v)) L.low P a [(v.syms "simdOffTab", 1024), (v.syms "simdPatternTab", 1056)] → Tables v.mem (v.syms "simdOffTab") (v.syms "simdPatternTab") →
    (cpu.sp v).toNat + L.sp < 2 ^ 64 → cpu.Runs L (Simd.AMD64.code true a.flat a.delta esc) (fun t => Run.Done v.mem (cpu.mem t) (L.frame (cpu.sp v)) P a ∧ cpu.Kept v t) .entry v := by
  intro L P p T hsp
  have all : link.Whole L _ := run_all a.flat a.delta esc
  have syms : ∀ k n, simdSym k = some n → (([(v.syms "simdOffTab", 1024), (v.syms "simdPatternTab", 1056)] : List (Addr × Nat))[k]?).map (·.1) = some (cpu.syms v n) :=
    fun | 0, _, h => by cases h; rfl | 1, _, h => by cases h; rfl
  have r := fun s h => Simd.AMD64.room_ok (e := esc) p.env T.tabs p.counted' p.zero' p.k0 s h
  have hL : L = if a.flat then Run.lay 4 48 32 simdSym else Run.lay 0 24 32 simdSym := rfl
  by_cases f : a.flat = true
  · rw [ite_eq_left f] at hL
    exact p.runs link hL all hsp syms r (hL ▸ ⟨by decide, by decide, by decide, by decide, by decide, Nat.zero_le _⟩) (by decide)
  · rw [ite_eq_right f] at hL
    exact p.runs link hL all hsp syms r (hL ▸ ⟨by decide, by decide, by decide, by decide, by decide, Nat.zero_le _⟩) (by decide)
#print axioms simdRun_vg

theorem ent_whole (f d : Bool) : link.Whole (Ent.lay 24 32 simdSym) (Simd.AMD64.ent f d) := by
  intro l; cases f <;> cases d <;> cases l <;> decide +kernel

/-- **minlz's AVX2 loops for SIMD blocks with a phrase book are right on Verified Garbage's machine.** From any state that `Ent.Pre` and `Tables` allow, a loop returns, no instruction having
faulted, and there `Ent.Done` holds: it says how many operations it ran, and these did what the spec says, or it reports an error. -/
theorem simdExecEnt_vg (v : cpu.State) (a : Ent.Call) (p : Ent.Pre v.mem v.rd v.wr (cpu.sp v + 24) a [(v.syms "simdOffTab", 1024), (v.syms "simdPatternTab", 1056)])
    (T : Tables v.mem (v.syms "simdOffTab") (v.syms "simdPatternTab")) (hsp : (cpu.sp v).toNat + 24 < 2 ^ 64) :
    cpu.Runs (Ent.lay 24 32 simdSym) (Simd.AMD64.ent a.flat a.delta) (fun t => Ent.Done v.mem (cpu.mem t) (cpu.sp v + 24) a ∧ cpu.Kept v t) .entry v := by
  obtain ⟨lim, hlim⟩ : ∃ lim, (96 ≤ a.top ∧ lim + 96 = a.top) ∨ (a.top < 96 ∧ lim + 96 = 18446744073709551616 + a.top) := by
    by_cases h : 96 ≤ a.top
    · exact ⟨a.top - 96, .inl ⟨h, by omega⟩⟩
    · exact ⟨18446744073709551616 + a.top - 96, .inr ⟨by omega, by omega⟩⟩
  let keep := fun (g : Fin 8 → Nat) (_ _ : Nat) => g 2 = a.st.toNat ∧ g 3 = a.book.toNat ∧ g 4 = a.dir.toNat ∧ g 5 = lim
  have t : Simd.AMD64.Tabs (worldOf v.mem (cpu.sp v + 24) a.dst a.dlen a.st (a.tok, a.n + 8) (a.bufs v.mem) [(v.syms "simdOffTab", 1024), (v.syms "simdPatternTab", 1056)]) (flat v.mem) := T.tabs
  refine p.runs link rfl (keep := keep) (ent_whole _ _) hsp (fun | 0, _, h => by cases h; rfl | 1, _, h => by cases h; rfl) ⟨by decide, by decide, by decide, by decide, by decide, by decide⟩ rfl rfl
    fun s h1 h2 h3 => Simd.AMD64.ent_run (p.given (K := keep)) ⟨⟨t.off, t.top, t.offv⟩, t.pat, t.patv⟩ ⟨fun _ _ _ => Iff.rfl, hlim⟩
      ⟨p.arg 0 (show 0 < 13 by decide), p.arg 1 (show 1 < 13 by decide), p.arg 2 (show 2 < 13 by decide), p.arg 3 (show 3 < 13 by decide), p.arg 4 (show 4 < 13 by decide), p.arg 5 (show 5 < 13 by decide)⟩ rfl rfl ⟨rfl, rfl, rfl⟩ p.st s h1 h2 h3
#print axioms simdExecEnt_vg
end Minlz.AMD64
