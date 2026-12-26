import Minlz.Simd.Encode.Fits
/-! An operation's token, and the operations that are left of a match that is too long for one: `Mtch`. -/
namespace Minlz.SimdEnc.Mtch
open Minlz.Asm
open Minlz.Simd (Streams)
open Minlz.SimdEnc.Fits (Enough)
set_option maxHeartbeats 1000000
variable {a : Arch} {W : World} {P : St → Prop} {src : Bytes} {H : Nat → Byte} {w N B : Nat} {z z0 zh : Streams} {l o M : Nat} {r : Bool} {s0 : St}
@[reducible] def keep : List R := [.ax, .bx, .dx, .si, .di, .r13, .r14, .r15, .f0, .f2, .f4, .g 0, .g 1, .g 2, .g 3, .g 5, .g 6, .g 12, .g 13, .g 14, .g 15, .g 19]
@[reducible] def Sh.any : Sh → Bool | .s0 | .s1 | .s8 => false | _ => true
def bit (b : Bool) : Nat := if b then 1 else 0
theorem or_bit {p q : Bool} : bit p ||| bit q = bit (p || q) := by cases p <;> cases q <;> rfl
/-- The low bits of a token. -/
def low (l : Nat) (r : Bool) : Nat := 2 * (if l = 0 then 0 else 1) + if r then 1 else 0
theorem low_or (l : Nat) (r : Bool) : low l r ||| 132 = low l r + 4 * 33 ∧ low l r ||| 128 = low l r + 4 * 32 ∧ low l r < 4 := by
  unfold low; split <;> cases r <;> decide
theorem low_eq {t n : Nat} (h : t = low l r + 4 * min n 33) : t = 2 * (if l = 0 then 0 else 1) + (if r then 1 else 0) + 4 * min n 33 := h

/-- What a call must go on right from: `z'` has all operations of the match. -/
structure Fin (W : World) (src : Bytes) (H : Nat → Byte) (w N B : Nat) (P : St → Prop) (z0 : Streams) (o : Nat) (s0 : St) : Prop where
  E : Env W src H w N
  k : ∀ t n z', Same keep s0 t → Mm W src H w N t.m B z' → Regs W z' t → t.g 4 = bit z'.overlap → t.f1 = z'.pos → z'.pos = s0.bx → z'.rep = o → Room W src z' →
    z'.nacc < 32 ∧ z'.acc < 2 ^ z'.nacc → Keeps src z0 z' → n ≤ 1 → (n = 0 → z'.nTok < 32768) → (n = 1 → z'.nTok = 32768) → P { t with rt := n }
/-- In the middle of it: `M` bytes are left, after `z` and `l` literals. -/
structure Cur (W : World) (src : Bytes) (H : Nat → Byte) (w N B : Nat) (z0 : Streams) (o : Nat) (s0 : St) (any : Bool) (zh z : Streams) (l : Nat) (r : Bool) (M : Nat) (s : St) : Prop where
  same : Same keep s0 s
  mm : Mm W src H w N s.m B zh
  G : Regs W zh s
  hf : Half W src z0 zh z l o r M
  r10 : s.r10 = M
  bx : s.bx = z.pos + l + M
  cx : s.cx = low l r
  en : Enough any M o (32768 - z.nTok)
theorem Mm.fin {m : Nat → Byte} (h : Mm W src H w N m B z) (d o n : Nat) : Mm W src H w N m B (z.fin d o n) := { h with }

theorem half_n {z0 zh : Streams} (h : Half W src z0 zh z l o r M) : zh.nTok = z.nTok ∧ zh.nLL ≤ 32768 ∧ zh.nSym ≤ 32768 ∧ zh.nEsc ≤ 2 * z.nTok + 1 ∧ zh.nLits + W.s0 ≤ src.length := by
  have := h.mt.le
  obtain ⟨r1, r2, r3, r4, r5, r6, r7⟩ := h.room
  have := h.lt
  rw [h.eq]
  cases r <;> simp only [Streams.lit, Streams.offs, Streams.raws, Bool.false_eq_true, ite_false, ite_true] <;> refine ⟨trivial, ?_, ?_, ?_, ?_⟩ <;> (try split) <;> omega
/-- What the streams are after an operation, apart from the token's count. -/
theorem regs_op {n t : Nat} {s s' : St} (h : Regs W zh s) (f3 : s'.f3 = zh.nTok + 1) (e : s'.f4 = s.f4 ∧ s'.g 0 = s.g 0 ∧ s'.g 1 = s.g 1 ∧ s'.g 2 = s.g 2 ∧ s'.g 3 = s.g 3 ∧ s'.g 5 = s.g 5) :
    Regs W (fins zh t l n o) s' := by
  obtain ⟨g1, g2, g3, g4, g5, g6, g7⟩ := h
  obtain ⟨e1, e2, e3, e4, e5, e6⟩ := e
  unfold fins
  split <;> exact ⟨f3, e1.trans g2, e2.trans g3, e3.trans g4, e4.trans g5, e5.trans g6, e6.trans g7⟩

/-- The last token. -/
theorem tok (v : Sh) (F : Fin W src H w N B P z0 o s0) (s : St) (same : Same keep s0 s) (hf : Half W src z0 zh z l o r M)
    (mm : Mm W src H w N s.m B (if 32 < M then zh.escd (M - 33) else zh)) (G : Regs W zh s) (bx : s.bx = z.pos + l + M) (cx : s.cx = low l r + 4 * min M 33)
    (h288 : M ≤ 288) (h32 : 32 < M → 32 ≤ o) (ov : s.g 4 = bit (z.overlap || decide (o < min M 32))) : Run (code v a) W P (code v a .match_tok) s := by
  obtain ⟨E, k⟩ := F
  have ⟨e1, e2, e3, e4, e5, e6, e7, e8, e9, e10, e11, e12, e13, e14, er, a1, _⟩ := E
  have ⟨n1, n2, n3, n4, n5⟩ := half_n hf
  have lt := hf.lt
  have g1 := G.tok
  have op := hf.op hf.mt.pos (Nat.le_refl _) h288 h32
  have eq := hf.op_eq M _ (low_eq cx)
  have ll := (low_or l r).2.2
  have f : Free W (if 32 < M then zh.escd (M - 33) else zh) (W.lo + 105 + z.nTok) 1 := by
    unfold Free; split <;> (try simp only [Streams.escd]) <;> omega
  have mm' := Mm.fin (mm.tk E (a := W.lo + 105 + z.nTok) (v := s.cx) (t := s.cx) (by split <;> (try simp only [Streams.escd]) <;> omega) f rfl) (l + M) o M
  rw [show ((if 32 < M then zh.escd (M - 33) else zh).tk s.cx).fin (l + M) o M = fins zh s.cx l M o from rfl, eq] at mm'
  have at' := Simd.op_at (s := z) (src := src) (l := l) (n := M) (o := o) (r := r)
  simp only [Streams.at, Simd.Pos.mk.injEq] at at'
  have fin : ∀ t n, Same keep s t → t.m = Asm.put s.m (W.lo + 105 + z.nTok) 1 (byteOf s.cx) → t.f3 = z.nTok + 1 → t.g 4 = s.g 4 → t.f1 = s.bx → n ≤ 1 → (n = 0 → z.nTok + 1 ≠ 32768) →
      (n = 1 → z.nTok + 1 = 32768) → P { t with rt := n } := fun t n h1 h2 h3 h4 h5 h6 h7 h8 => by
    have h1' := h1
    simp only [Same, St.get, and_true] at h1
    refine k t n (z.op src l M o r) ?_ (by rw [h2]; exact mm') ?_ ?_ ?_ ?_ at'.2.2.2.2.2.1 op.2 (op_acc' hf.acc) op.1 h6 (fun h => ?_) (fun h => ?_)
    · simp only [Same, St.get, and_true] at same h1' ⊢; simp only [same, h1', and_self]
    · rw [← eq]; exact regs_op G (by omega) (by simp only [h1, and_self])
    · rw [h4, ov, Simd.op_ov]
    · rw [h5, bx, at'.2.2.2.2.2.2]; omega
    · simp only [Same, St.get, and_true] at same; rw [← same.2.1, bx, at'.2.2.2.2.2.2]; omega
    · rw [Simd.op_nTok]; have := h7 h; omega
    · rw [Simd.op_nTok]; exact h8 h
  clear mm' op eq
  rw [n1] at g1
  cases v <;> cases a <;>
  · uc; ys
    rw [show ∀ x y, (x + y) + 105 = x + 105 + y from fun x y => by omega, a1, g1]
    ys; xj c
    · exact .i trivial (.ret (fin _ 1 (by same) (by dsimp only) (by dsimp only) (by dsimp only) (by dsimp only) (by omega) (fun h => nomatch h) (fun _ => by omega)))
    · exact .jmp (.i trivial (.ret (fin _ 0 (by same) (by dsimp only) (by dsimp only) (by dsimp only) (by dsimp only) (by omega) (fun _ => by omega) (fun h => nomatch h))))

/-- With the length in the escapes. -/
theorem esc (v : Sh) (F : Fin W src H w N B P z0 o s0) (s : St) (C : Cur W src H w N B z0 o s0 v.any zh z l r M s) (h : 32 < M) (h288 : M ≤ 288) (h32 : 32 ≤ o)
    (ov : s.g 4 = bit z.overlap) : Run (code v a) W P (code v a .match_esc) s := by
  obtain ⟨same, mm, G, hf, r10, bx, cx, en⟩ := C
  have E := F.E
  have ⟨e1, e2, e3, e4, e5, e6, e7, e8, e9, e10, e11, e12, e13, e14, er, a1, _⟩ := E
  have ⟨n1, n2, n3, n4, n5⟩ := half_n hf
  have lt := hf.lt
  have e := mm.nEsc
  have ⟨l1, _, l3⟩ := low_or l r
  have f : Free W zh (W.lo + 98409 + zh.nEsc) 1 := by unfold Free; omega
  have M3 := mm.escd E (a := W.lo + 98409 + zh.nEsc) (v := M - 33) (b := W.lo + 24) (n := zh.nEsc + 1) (by omega) f rfl (by omega)
  have go : ∀ t, Same keep s t → t.m = Asm.put (Asm.put s.m (W.lo + 98409 + zh.nEsc) 1 (byteOf (M - 33))) (W.lo + 24) 8 (byteOf (zh.nEsc + 1)) → t.f3 = s.f3 → t.g 4 = s.g 4 →
      t.cx = s.cx ||| 132 → Run (code v a) W P (code v a .match_tok) t := fun t h1 h2 h3 h4 h5 => by
    have h1' := h1
    simp only [Same, St.get, and_true] at h1
    refine tok v F t ?_ hf (by rw [ite_eq_left h, h2]; exact M3) ⟨h3.trans G.tok, ?_, ?_, ?_, ?_, ?_, ?_⟩ (by simp only [h1]; exact bx) (by rw [h5, cx, l1]; omega) h288 (fun _ => h32) ?_
    · simp only [Same, St.get, and_true] at same h1' ⊢; simp only [same, h1', and_self]
    all_goals try (simp only [h1]; first | exact G.ll | exact G.sym | exact G.raw | exact G.lits | exact G.nacc | exact G.acc)
    rw [h4, ov, show decide (o < min M 32) = false by simp; omega, Bool.or_false]
  cases v <;> cases a <;>
  · uc; iterate 3 y1
    rw [a1, e]
    ys
    refine .jmp (go _ (by same) ?_ (by dsimp only) (by dsimp only) (by dsimp only))
    dsimp only; rw [r10, show W.lo + zh.nEsc + 98409 = W.lo + 98409 + zh.nEsc by omega]

/-- An operation of `n` bytes was written, and more are left. -/
theorem Cur.next {any : Bool} {s t : St} (C : Cur W src H w N B z0 o s0 any zh z l r M s) {n : Nat} (h0 : 0 < n) (hn : n < M) (h288 : n ≤ 288) (h32 : 32 < n → 32 ≤ o)
    (k : M - n ≤ 32 ∧ 1 < 32768 - z.nTok ∨ (32 ≤ o ∧ M ≤ n + 288 * (32768 - z.nTok - 1)) ∨ (o < 32 ∧ M ≤ n + 32 * (32768 - z.nTok - 1))) (b : any = false → 32 ≤ o)
    (h1 : Same keep s t) (h2 : Mm W src H w N t.m B (fins zh (low l r + 4 * min n 33) l n o)) (h3 : t.f3 = s.f3 + 1) (h4 : t.cx = 1) (h5 : t.r10 = M - n) :
    Cur W src H w N B z0 o s0 any ((z.op src l n o r).lit src 0) (z.op src l n o r) 0 true (M - n) t := by
  obtain ⟨same, mm, G, hf, r10, bx, cx, en⟩ := C
  have at' := Simd.op_at (s := z) (src := src) (l := l) (n := n) (o := o) (r := r)
  simp only [Streams.at, Simd.Pos.mk.injEq] at at'
  have ⟨n1, _⟩ := half_n hf
  have eq := hf.op_eq n _ (low_eq rfl)
  rw [eq] at h2
  have h1' := h1
  simp only [Same, St.get, and_true] at h1
  have lt := hf.lt
  refine ⟨?_, h2.lit0, ?_, hf.next h0 hn h288 h32 (by omega) rfl, h5, ?_, h4, ⟨fun h => by have := b h; omega, ?_⟩⟩
  · simp only [Same, St.get, and_true] at same h1' ⊢; simp only [same, h1', and_self]
  · refine Regs.lit0 ?_
    rw [← eq]; exact regs_op G (by rw [h3, G.tok]) (by simp only [h1, and_self])
  · rw [at'.2.2.2.2.2.2]; simp only [h1]; omega
  · rw [Simd.op_nTok]; omega

/-- What is left goes in the token. -/
@[reducible] def restL : Arch → List (Ln Lab)
  | .amd64 => [.i (.lea .q .cx ⟨.cx, some .r10, 0, 0, .x4⟩), .jmp .match_tok]
  | .arm64 => [.i (.adds .cx .cx .r10 2), .jmp .match_tok]
theorem rest (v : Sh) (F : Fin W src H w N B P z0 o s0) (s : St) (C : Cur W src H w N B z0 o s0 v.any zh z l r M s) (h : M ≤ 32)
    (ov : s.g 4 = bit (z.overlap || decide (o < M))) : Run (code v a) W P (restL a) s := by
  obtain ⟨same, mm, G, hf, r10, bx, cx, en⟩ := C
  have l3 := (low_or l r).2.2
  cases a <;>
  · ys
    refine .jmp (tok v F _ (by exact same) hf (by rw [ite_eq_right (by omega)]; exact mm) ?_ (by exact bx) (by dsimp only; omega) (by omega) (by omega)
      (by dsimp only; rw [ov, show min M 32 = M by omega]))
    exact ⟨G.tok, G.ll, G.sym, G.raw, G.lits, G.nacc, G.acc⟩

/-- 288 bytes at a time. -/
theorem big (v : Sh) (F : Fin W src H w N B P z0 o s0) (s : St) (C : Cur W src H w N B z0 o s0 v.any zh z l r M s) (h : 288 < M) (h32 : 32 ≤ o)
    (ov : s.g 4 = bit z.overlap) :
    Run (code v a) W P (code v a .match_big) s := by
  induction M using Nat.strongRecOn generalizing s zh z l r with
  | _ M ih =>
  have ⟨same, mm, G, hf, r10, bx, cx, en⟩ := C
  have E := F.E
  have ⟨e1, e2, e3, e4, e5, e6, e7, e8, e9, e10, e11, e12, e13, e14, er, a1, _⟩ := E
  have ⟨n1, n2, n3, n4, n5⟩ := half_n hf
  have lt := hf.lt
  have e := mm.nEsc
  have g1 := G.tok
  have ek := en.k
  have ml := hf.mt.le
  have ⟨l1, _, l3⟩ := low_or l r
  have f : Free W zh (W.lo + 98409 + zh.nEsc) 1 := by unfold Free; omega
  have M3 := mm.escd E (a := W.lo + 98409 + zh.nEsc) (v := 255) (b := W.lo + 24) (n := zh.nEsc + 1) (by omega) f rfl (by omega)
  have f' : Free W (zh.escd 255) (W.lo + 105 + z.nTok) 1 := by unfold Free; simp only [Streams.escd]; omega
  have M4 := Mm.fin (M3.tk E (a := W.lo + 105 + z.nTok) (v := s.cx ||| 132) (t := low l r + 4 * min 288 33) (by simp only [Streams.escd]; omega) f' (by rw [cx, l1, show min 288 33 = 33 from rfl])) (l + 288) o 288
  have ov' : bit z.overlap = bit (z.op src l 288 o r).overlap := by rw [Simd.op_ov, show decide (o < min 288 32) = false by simp; omega, Bool.or_false]
  have go : ∀ t, Same keep s t → t.m = Asm.put (Asm.put (Asm.put s.m (W.lo + 98409 + zh.nEsc) 1 (byteOf 255)) (W.lo + 24) 8 (byteOf (zh.nEsc + 1))) (W.lo + 105 + z.nTok) 1 (byteOf (s.cx ||| 132)) →
      t.f3 = s.f3 + 1 → t.cx = 1 → t.r10 = M - 288 →
      Cur W src H w N B z0 o s0 v.any ((z.op src l 288 o r).lit src 0) (z.op src l 288 o r) 0 true (M - 288) t := fun t h1 h2 h3 h4 h5 =>
    C.next (by omega) h (by omega) (fun _ => h32) (by omega) (fun _ => h32) h1 (by rw [h2]; exact M4) h3 h4 h5
  clear M3 M4 f f'
  rw [n1] at g1
  cases v <;> cases a <;>
  · uc; iterate 3 y1
    rw [a1, e]
    ys
    rw [a1, g1, show W.lo + zh.nEsc + 98409 = W.lo + 98409 + zh.nEsc by omega]
    ys; xj c
    · refine ih (M - 288) (by omega) _ (go _ (by same) ?_ (by dsimp only; omega) (by dsimp only) (by dsimp only; omega)) (by omega) (by dsimp only; rw [ov, ov'])
      dsimp only; rw [show W.lo + z.nTok + 105 = W.lo + 105 + z.nTok by omega]
    ys; xj c1
    · refine esc _ F _ (go _ (by same) ?_ (by dsimp only; omega) (by dsimp only) (by dsimp only; omega)) (by omega) (by omega) h32 (by dsimp only; rw [ov, ov'])
      dsimp only; rw [show W.lo + z.nTok + 105 = W.lo + 105 + z.nTok by omega]
    first
    | (refine rest _ F _ (go _ (by same) ?_ (by dsimp only; omega) (by dsimp only) (by dsimp only; omega)) (by omega) (by dsimp only; rw [ov, ov', show decide (o < M - 288) = false by simp; omega, Bool.or_false])
       dsimp only; rw [show W.lo + z.nTok + 105 = W.lo + 105 + z.nTok by omega])
    | (refine .jmp (rest _ F _ (go _ (by same) ?_ (by dsimp only; omega) (by dsimp only) (by dsimp only; omega)) (by omega) (by dsimp only; rw [ov, ov', show decide (o < M - 288) = false by simp; omega, Bool.or_false]))
       dsimp only; rw [show W.lo + z.nTok + 105 = W.lo + 105 + z.nTok by omega])

/-- 32 bytes at a time, with a short offset. -/
theorem short (v : Sh) (hv : v.any = true) (F : Fin W src H w N B P z0 o s0) (s : St) (C : Cur W src H w N B z0 o s0 v.any zh z l r M s) (h : 32 < M) (h32 : o < 32)
    (ov : s.g 4 = 1) : Run (code v a) W P (code v a .match_short_loop) s := by
  induction M using Nat.strongRecOn generalizing s zh z l r with
  | _ M ih =>
  have ⟨same, mm, G, hf, r10, bx, cx, en⟩ := C
  have E := F.E
  have ⟨e1, e2, e3, e4, e5, e6, e7, e8, e9, e10, e11, e12, e13, e14, er, a1, _⟩ := E
  have ⟨n1, n2, n3, n4, n5⟩ := half_n hf
  have lt := hf.lt
  have g1 := G.tok
  have ek := en.k
  have ml := hf.mt.le
  have ⟨_, l1, l3⟩ := low_or l r
  have f' : Free W zh (W.lo + 105 + z.nTok) 1 := by unfold Free; omega
  have M4 := Mm.fin (mm.tk E (a := W.lo + 105 + z.nTok) (v := s.cx ||| 128) (t := low l r + 4 * min 32 33) (by omega) f' (by rw [cx, l1, show min 32 33 = 32 from rfl])) (l + 32) o 32
  have ov' : (z.op src l 32 o r).overlap = true := by rw [Simd.op_ov, show decide (o < min 32 32) = true by simp; omega, Bool.or_true]
  have go : ∀ t, Same keep s t → t.m = Asm.put s.m (W.lo + 105 + z.nTok) 1 (byteOf (s.cx ||| 128)) →
      t.f3 = s.f3 + 1 → t.cx = 1 → t.r10 = M - 32 →
      Cur W src H w N B z0 o s0 v.any ((z.op src l 32 o r).lit src 0) (z.op src l 32 o r) 0 true (M - 32) t := fun t h1 h2 h3 h4 h5 =>
    C.next (by omega) h (by omega) (fun h => by omega) (by omega) (fun h => by rw [hv] at h; exact absurd h (by decide)) h1 (by rw [h2]; exact M4) h3 h4 h5
  clear M4 f'
  rw [n1] at g1
  cases v <;> first | (exact absurd hv (by decide)) | skip
  all_goals cases a
  all_goals
    uc; iterate 3 y1
    rw [a1, g1]
    ys; xj c
    · refine ih (M - 32) (by omega) _ (go _ (by same) ?_ (by dsimp only; omega) (by dsimp only) (by dsimp only; omega)) (by omega) (by dsimp only; exact ov)
      dsimp only; rw [show W.lo + z.nTok + 105 = W.lo + 105 + z.nTok by omega]
    · refine .jmp (rest _ F _ (go _ (by same) ?_ (by dsimp only; omega) (by dsimp only) (by dsimp only; omega)) (by omega) (by dsimp only; rw [ov, ov']; rfl))
      dsimp only; rw [show W.lo + z.nTok + 105 = W.lo + 105 + z.nTok by omega]

theorem run (v : Sh) (F : Fin W src H w N B P z0 o s) (C : Cur W src H w N B z0 o s v.any zh z l r M s) (r8 : v.any = true → s.r8 = o) (ov : s.g 4 = bit z.overlap) :
    Run (code v a) W P (code v a .start) s := by
  have ⟨same, mm, G, hf, r10, bx, cx, en⟩ := C
  have e0 := hf.mt.le; have e1 := F.E.small; have := hf.mt.back
  have near := en.near
  have cur : ∀ t, Same keep s t → t.m = s.m → t.f3 = s.f3 → t.r10 = s.r10 → t.cx = s.cx → Cur W src H w N B z0 o s v.any zh z l r M t := fun t h1 h2 h3 h4 h5 => by
    have h1' := h1
    simp only [Same, St.get, and_true] at h1
    refine ⟨h1', by rw [h2]; exact mm, ⟨by rw [h3]; exact G.tok, ?_, ?_, ?_, ?_, ?_, ?_⟩, hf, by rw [h4]; exact r10, by simp only [h1]; exact bx, by rw [h5]; exact cx, en⟩
    all_goals simp only [h1]; first | exact G.ll | exact G.sym | exact G.raw | exact G.lits | exact G.nacc | exact G.acc
  have l3 := (low_or l r).2.2
  cases v
  case s0 | s1 | s8 =>
    replace near := near rfl
    cases a <;>
    · uc; ys; xj c
      · uc; ys; xj c1
        · exact big _ F _ (cur _ (by same) rfl rfl rfl rfl) (by omega) (by omega) (by exact ov)
        · exact .jmp (esc _ F _ (cur _ (by same) rfl rfl rfl rfl) (by omega) (by omega) (by omega) (by exact ov))
      · refine rest _ F _ (cur _ (by same) rfl rfl rfl rfl) (by omega) ?_
        dsimp only; rw [ov, show decide (o < M) = false by simp; omega, Bool.or_false]
  all_goals
    replace r8 := r8 rfl
    cases a
    all_goals
      uc; y1; xj c
      · uc; ys; xj c1
        · uc; ys
          refine .jmp (short _ rfl F _ (cur _ (by same) rfl rfl rfl rfl) (by omega) (by omega) ?_)
          gs; rw [ov]; cases z.overlap <;> rfl
        ys; xj c2
        · exact big _ F _ (cur _ (by same) rfl rfl rfl rfl) (by omega) (by omega) (by exact ov)
        · exact .jmp (esc _ F _ (cur _ (by same) rfl rfl rfl rfl) (by omega) (by omega) (by omega) (by exact ov))
      · have mm' : Mm W src H w N s.m B (if 32 < M then zh.escd (M - 33) else zh) := by rw [ite_eq_right (by omega)]; exact mm
        first
        | (y1; y1; y1; refine Run.setb' _ rfl rfl fun x hx => ?_)
        | (y1; y1; refine Run.cset' _ rfl fun x hx => ?_)
        dsimp only [St.get, St.set] at hx ⊢
        have hx : x = bit (decide (o < M)) := by rw [hx, r8, r10]; rfl
        ys
        refine .jmp (tok _ F _ (by same) hf (by exact mm') ⟨G.tok, G.ll, G.sym, G.raw, G.lits, G.nacc, G.acc⟩ (by exact bx) (by dsimp only; omega) (by omega) (by omega) ?_)
        dsimp only; gs; rw [ov, hx, or_bit, show min M 32 = M by omega]
end Minlz.SimdEnc.Mtch
