import Minlz.Encode.Entry
import Minlz.Encode.Level
/-! What an encoder of plain blocks is, what it uses of a dictionary, and what it means that it is right. -/
namespace Minlz.Encode
open Minlz.Asm

/-- An encoder: its name in Go, its listing with the listing's labels and first label, how long a source must be and may be with the content of a dictionary before it, and
its table, of `N` entries of `w` bytes. Those that are only for blocks with a dictionary also take a number of tables from it, `dict`, and their source can have at most `most`
bytes without the content. Those with a phrase book also get tables of phrases, of `pts` entries each. -/
structure Fn where
  name : String
  Lab : Type
  labels : List Lab
  word : Lab → String
  code : Arch → Lab → List (Ln Lab)
  entry : Lab
  (lo hi w N : Nat)
  (dict most : Nat)
  pts : List Nat
/-- Such an encoder, from one of the others with its listing by those names. -/
def Fn.only (f : Fn) (ρ : Arch → Ren) (lo dict most : Nat) : Fn := { f with code := fun a l => (f.code a l).map (.ren (ρ a).to id), lo, dict, most }

/-- What an encoder uses of a dictionary: `dict` tables of the positions of its content, and, if it uses the phrase book, tables of phrases with `pts` entries each. -/
structure Kind where
  dict : Nat
  pts : List Nat
@[reducible] def Fn.kind (f : Fn) : Kind := ⟨f.dict, f.pts⟩
/-- What it gets for that. With a phrase book, the directory and the entries come behind the tables. -/
def Books (W : World) (K : Nat → List Byte) : Kind → Prop
  | ⟨d, []⟩ => Tables W d
  | ⟨d, n :: l⟩ => (0 < d → Lookup W 7 8) ∧ (1 < d → Lookup W 10 8) ∧ (∀ i (h : i < (n :: l).length), Pt W (7 + 3 * d + 3 * i) (n :: l)[i]) ∧
      (∀ m, W.given m → Book W m K (W.args (10 + 3 * d + 3 * l.length)) (W.args (11 + 3 * d + 3 * l.length))) ∧
      W.args (14 + 3 * d + 3 * l.length) = W.s0 ∧ W.args (15 + 3 * d + 3 * l.length) = W.r0
/-- What it returns: 0, or the length of a block of the source, and 2^32 more if the block has entries, which only one with a phrase book writes. -/
def Ends (W : World) (src : Asm.Bytes) (K : Nat → List Byte) (pts : List Nat) (u : St) : Prop :=
  u.rt = 0 ∨ ∃ f b, (f = true → pts ≠ []) ∧ Block.BookEncodes K (src.take W.s0) W.r0 f (src.drop W.s0) b ∧ W.lo + b.length ≤ W.hi ∧ u.rt = b.length + 4294967296 * f.toNat ∧ Has u.m W.lo b
theorem Plain.ends {W : World} {src : Asm.Bytes} {K : Nat → List Byte} {pts : List Nat} {u : St} (h : Plain W src u) : Ends W src K pts u :=
  h.imp id fun ⟨b, e, h1, h2, h3⟩ => ⟨false, b, nofun, ⟨e.1, e.2, e.3⟩, h1, by rw [h2]; rfl, h3⟩
theorem Out.ends {W : World} {src : Asm.Bytes} {K : Nat → List Byte} {pts : List Nat} {u : St} (hp : pts ≠ []) (h : Out W src K u) : Ends W src K pts u :=
  h.imp id fun ⟨f, b, e, h⟩ => ⟨f, b, fun _ => hp, by
    cases f
    · exact (e none (List.mem_cons_self ..)).none
    · exact (e (some K) (List.mem_cons_self ..)).book, h⟩

/-- On both architectures an encoder is right for the sources and the tables that it takes: it stops, does nothing that is not allowed, and gives
back 0 or the length of a block of the source. -/
def Fn.Right (f : Fn) : Prop :=
  ∀ (a : Arch) {W : World} {src : Asm.Bytes} {K : Nat → List Byte}, Env W src f.w f.N → f.lo ≤ blen W src → src.length ≤ f.hi → blen W src ≤ f.most → Books W K f.kind → ∀ s : St,
    (∀ i, i < src.length → s.m (W.slo + i) = at' src i) → (∀ i, i < f.N → le s.m (W.tlo + f.w * i) f.w < max W.s0 1) → W.given s.m →
    Run (f.code a) W (Ends W src K f.pts) (f.code a f.entry) s
/-- By other names it does the same. -/
theorem Fn.moved {f : Fn} {a : Arch} {W : World} {src : Asm.Bytes} {K : Nat → List Byte} (ρ : Arch → Ren) (lo dict most : Nat) (s : St)
    (h : Run (f.code a) W (Ends W src K f.pts) (f.code a f.entry) (s.ren (ρ a).to)) :
    Run ((f.only ρ lo dict most).code a) W (Ends W src K f.pts) ((f.only ρ lo dict most).code a f.entry) s :=
  (Run.moved (ρ a) h s rfl).mono fun _ q => q
section
variable {Lab : Type} {code : Lab → List (Ln Lab)} {c : List (Ln Lab)} {s : St} {W : World} {src : Asm.Bytes} {K : Nat → List Byte} {pts : List Nat}
theorem ends (h : Run code { W with bks := [none] } (Fin { W with bks := [none] } src) c s) : Run code W (Ends W src K pts) c s := (Fin.plain h).mono fun _ => Plain.ends
theorem booked (hp : pts ≠ []) (h : Run code (W.booked K false) (Out (W.booked K false) src K) c s) : Run code W (Ends W src K pts) c s := h.ghost.mono fun _ h => Out.ends (W := W) hp h
end
end Minlz.Encode
