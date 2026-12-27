import Minlz.Syntax
/-! A listing with other names for its registers and labels: a routine that avo writes out in many places has one listing, and each copy has its own registers. -/
namespace Minlz.Asm
/-- The registers of the copy, and the way back. -/
structure Ren where
  to : R → R
  inv : R → R
  inv_to : ∀ r, inv (to r) = r

@[reducible] def Src.ren (ρ : R → R) : Src → Src | .r q => .r (ρ q) | .i n => .i n
@[reducible] def Adr.ren (ρ : R → R) (a : Adr) : Adr := { a with b := ρ a.b, x := match a.x with | none => none | some x => some (ρ x) }
@[reducible] def Cond.ren (ρ : R → R) : Cond → Cond
  | .odd r => .odd (ρ r) | .even r => .even (ρ r) | .z r => .z (ρ r) | .nz r => .nz (ρ r) | .e => .e | .ne => .ne | .b => .b | .ae => .ae | .a => .a | .be => .be
  | .lt => .lt | .ge => .ge | .gt => .gt | .le => .le | .bit v k r => .bit v k (ρ r)
@[reducible] def Z.ren (ρ : R → R) : Z → Z
  | .reg f d a b k => .reg f d a b k | .cmp op d k a b => .cmp op d k a b | .kshr d a n => .kshr d a n | .kset w d n => .kset w d (ρ n) | .kget d a => .kget (ρ d) a
  | .low w d a => .low w (ρ d) a | .bcast w d n => .bcast w d (ρ n) | .popcnt d n => .popcnt (ρ d) (ρ n) | .pdep d n k => .pdep (ρ d) (ρ n) (ρ k)
  | .ld w d a => .ld w d (a.ren ρ) | .ldg w d t => .ldg w d t | .bcm w d a => .bcm w d (a.ren ρ) | .bcg w d t => .bcg w d t | .ldk d k a => .ldk d k (a.ren ρ)
  | .expand d k a => .expand d k (a.ren ρ) | .permbm d i a => .permbm d i (a.ren ρ) | .st w a s => .st w (a.ren ρ) s | .lda w d x k o => .lda w (ρ d) (ρ x) k o
  | .sta o s => .sta o s | .vzero => .vzero
  | .kandn d a b => .kandn d a b | .kor d a b => .kor d a b | .kxor d a b => .kxor d a b | .knot d a => .knot d a | .b2m d a => .b2m d a | .kld d a => .kld d (a.ren ρ) | .kst a k => .kst (a.ren ρ) k | .ktst a b => .ktst a b
  | .binm op w d a m => .binm op w d a (m.ren ρ) | .tern w n d a t o => .tern w n d a t o | .ldgo w d t o => .ldgo w d t o | .bcgo w d t o => .bcgo w d t o
  | .ldkx d k a => .ldkx d k (a.ren ρ) | .stk a k s => .stk (a.ren ρ) k s | .zxq d a => .zxq d (a.ren ρ) | .ldal d a => .ldal d (a.ren ρ) | .negl d => .negl (ρ d)
  | .bing op d a t o => .bing op d a t o | .cmpg op d k a t o => .cmpg op d k a t o | .lds w d o => .lds w (ρ d) o | .sts w o n => .sts w o (ρ n) | .stv w o s => .stv w o s | .stx w x k o n => .stx w (ρ x) k o (ρ n)
  | .subs d o => .subs (ρ d) o | .bsf d n => .bsf (ρ d) (ρ n)
@[reducible] def N.ren (ρ : R → R) : N → N
  | .tbl k d i t => .tbl k d i t | .cnt d n => .cnt d n | .sum8 d n => .sum8 d n | .sli d n k => .sli d n k | .ushl w d n m => .ushl w d n m | .tst d n m => .tst d n m
  | .orr d n m => .orr d n m | .sel d n m => .sel d n m | .uzp d n m => .uzp d n m | .mov d n => .mov d n | .dup w d n => .dup w d (ρ n) | .lit d l h => .lit d l h
  | .low d n => .low (ρ d) n | .ldm x b k => .ldm x (ρ b) k | .stm x b k => .stm x (ρ b) k | .ldr d b k => .ldr d (ρ b) (ρ k) | .str n b k => .str n (ρ b) (ρ k)
  | .ldd d b k => .ldd d (ρ b) k | .ldh d b k => .ldh d (ρ b) k | .st w n b k => .st w (ρ n) (ρ b) k | .csinc c d n m => .csinc (c.ren ρ) (ρ d) (ρ n) (ρ m)
  | .czero c d m => .czero (c.ren ρ) (ρ d) (ρ m) | .madd d n m a => .madd (ρ d) (ρ n) (ρ m) (ρ a)
  | .subsl d n m k => .subsl (ρ d) (ρ n) (ρ m) k | .add0 b d n => .add0 b (ρ d) (ρ n) | .subsi d n k => .subsi (ρ d) (ρ n) k
  | .gtu d n m => .gtu d n m | .addp d n m => .addp d n m | .sumb d n => .sumb d n | .extr d n m k => .extr d n m k | .getb d n => .getb (ρ d) n
  | .std a n => .std (a.ren ρ) n | .orsr d n m k => .orsr (ρ d) (ρ n) (ρ m) k
@[reducible] def Y.ren (ρ : R → R) : Y → Y
  | .bin f z d a b => .bin f z d a b | .binm f z d a m => .binm f z d a (m.ren ρ) | .shi l z k d a => .shi l z k d a | .blend z d m a b => .blend z d m a b
  | .ldq d a => .ldq d (a.ren ρ) | .sto w a n => .sto w (a.ren ρ) n | .ins d a m => .ins d a (m.ren ρ) | .bcd d a => .bcd d (a.ren ρ) | .getq d n => .getq (ρ d) n
  | .ror d n k => .ror (ρ d) (ρ n) k | .popc d n => .popc (ρ d) (ρ n) | .bzl d n m => .bzl (ρ d) (ρ n) (ρ m) | .andl d k => .andl (ρ d) k | .bit n k => .bit (ρ n) k
  | .tst w a k => .tst w (ρ a) k | .cmov c d a => .cmov (c.ren ρ) (ρ d) (a.ren ρ) | .subs d k => .subs (ρ d) k | .addz d k => .addz (ρ d) k | .orz d n => .orz (ρ d) (ρ n) | .andz d n => .andz (ρ d) (ρ n) | .muli d n k => .muli (ρ d) (ρ n) k | .shr d k => .shr (ρ d) k
  | .shq z k d a => .shq z k d a | .shb k d a => .shb k d a | .perm k d a => .perm k d a | .wide d m => .wide d (m.ren ρ) | .sth a n => .sth (a.ren ρ) n
  | .getd d n => .getd (ρ d) n | .mask d n => .mask (ρ d) n | .hi d n => .hi (ρ d) (ρ n) | .notl d => .notl (ρ d) | .xorl d k => .xorl (ρ d) k | .addw d x k o => .addw (ρ d) (ρ x) k o | .sta o n => .sta o n
@[reducible] def I.ren (ρ : R → R) : I → I
  | .mov z d s => .mov z (ρ d) (s.ren ρ) | .zero z d => .zero z (ρ d) | .lea z d a => .lea z (ρ d) (a.ren ρ)
  | .add z d n s => .add z (ρ d) (ρ n) (s.ren ρ) | .sub d n s => .sub (ρ d) (ρ n) (s.ren ρ) | .subs d n s => .subs (ρ d) (ρ n) (s.ren ρ)
  | .sub32 d n s => .sub32 (ρ d) (ρ n) (s.ren ρ) | .subs32 d n s => .subs32 (ρ d) (ρ n) (s.ren ρ)
  | .adds d n m k => .adds (ρ d) (ρ n) (ρ m) k | .mul d n m => .mul (ρ d) (ρ n) (ρ m) | .xor d n m => .xor (ρ d) (ρ n) (ρ m)
  | .shl z d n k => .shl z (ρ d) (ρ n) k | .shlb d k => .shlb (ρ d) k | .sar d n k => .sar (ρ d) (ρ n) k
  | .ctz d n => .ctz (ρ d) (ρ n) | .clz d n => .clz (ρ d) (ρ n) | .rbit d n => .rbit (ρ d) (ρ n)
  | .inc z d => .inc z (ρ d) | .dec z d => .dec z (ρ d) | .or d n m => .or (ρ d) (ρ n) (ρ m) | .shr z d n k => .shr z (ρ d) (ρ n) k
  | .low z d n k => .low z (ρ d) (ρ n) k | .lows z d n k => .lows z (ρ d) (ρ n) k | .ext d n k => .ext (ρ d) (ρ n) k
  | .cmp z a s => .cmp z (ρ a) (s.ren ρ) | .cmpb a b => .cmpb (ρ a) (ρ b) | .tst z a => .tst z (ρ a) | .tsts a b => .tsts (ρ a) (ρ b) | .bt n => .bt (ρ n)
  | .csel c z d n m => .csel (c.ren ρ) z (ρ d) (ρ n) (ρ m)
  | .ld w d a => .ld w (ρ d) (a.ren ρ) | .ldlo w d a => .ldlo w (ρ d) (a.ren ρ) | .bfi w d n => .bfi w (ρ d) (ρ n)
  | .st w a s => .st w (a.ren ρ) (ρ s) | .sti a n => .sti (a.ren ρ) n | .cmpm w r a => .cmpm w (ρ r) (a.ren ρ) | .xorm d a => .xorm (ρ d) (a.ren ρ)
  | .ldx d a => .ldx d (a.ren ρ) | .stx a s => .stx (a.ren ρ) s | .stxa a s => .stxa (a.ren ρ) s
  | .arg d a => .arg (ρ d) a | .result s => .result (s.ren ρ)
  | .addm d a => .addm (ρ d) (a.ren ρ) | .saved d => .saved (ρ d) | .neg d n => .neg (ρ d) (ρ n) | .and z d n m => .and z (ρ d) (ρ n) (ρ m) | .bic d n m => .bic (ρ d) (ρ n) (ρ m)
  | .xori d n k => .xori (ρ d) (ρ n) k | .orl d n m k => .orl (ρ d) (ρ n) (ρ m) k | .shrv d n m => .shrv (ρ d) (ρ n) (ρ m)
  | .bzhi d n m => .bzhi (ρ d) (ρ n) (ρ m) | .bfx d n l w => .bfx (ρ d) (ρ n) l w | .addr d n m k => .addr (ρ d) (ρ n) (ρ m) k
  | .addrs d n m k => .addrs (ρ d) (ρ n) (ρ m) k | .cmpr a m k => .cmpr (ρ a) (ρ m) k | .ccmp a b => .ccmp (ρ a) (ρ b)
  | .glob d k => .glob (ρ d) k | .stn a n => .stn (a.ren ρ) n | .ldp w d b k => .ldp w (ρ d) (ρ b) k | .ldxp x b k => .ldxp x (ρ b) k
  | .ld2p x y b k => .ld2p x y (ρ b) k | .st2p x y b k => .st2p x y (ρ b) k | .ld2 x y a => .ld2 x y (a.ren ρ) | .st2 a x y => .st2 (a.ren ρ) x y
  | .movxr d n => .movxr d (ρ n) | .ldd d a => .ldd d (a.ren ρ) | .movrx d n => .movrx (ρ d) n | .tbl8 d t i => .tbl8 d t i
  | .tbl d t u i => .tbl d t u i | .vadd d n m => .vadd d n m | .ldy d a => .ldy d (a.ren ρ) | .sty a x => .sty (a.ren ρ) x
  | .bcast d a => .bcast d (a.ren ρ) | .shuf d t i => .shuf d t i | .blend d m a b => .blend d m a b | .vzero => .vzero
  | .orq d n s => .orq (ρ d) (ρ n) (s.ren ρ) | .andi d n k => .andi (ρ d) (ρ n) k | .ori d n k => .ori (ρ d) (ρ n) k | .bsr d n => .bsr (ρ d) (ρ n) | .shlv d n m => .shlv (ρ d) (ρ n) (ρ m)
  | .setb c d => .setb (c.ren ρ) (ρ d) | .cset c d => .cset (c.ren ρ) (ρ d) | .subm d a => .subm (ρ d) (a.ren ρ) | .cmpmi a n => .cmpmi (a.ren ρ) n
  | .vop o z d n m => .vop o z d n m | .vopg f d n t k => .vopg f d n t k | .vsr w k d n => .vsr w k d n | .vimm d b => .vimm d b | .movd d n => .movd d (ρ n) | .dupb d n => .dupb d n
  | .high d n => .high d n | .swap d n => .swap d n | .mask d n => .mask (ρ d) n | .addv w d n => .addv w d n | .movl w i d n => .movl w i (ρ d) n
  | .res w k r => .res w k (ρ r) | .subr d n m k => .subr (ρ d) (ρ n) (ρ m) k | .insd i d n => .insd i d (ρ n)
  | .tsti a k => .tsti (ρ a) k | .cmpr8 r a => .cmpr8 (ρ r) (a.ren ρ) | .ldz d a => .ldz d (a.ren ρ) | .argb d a k => .argb (ρ d) a k | .resb r => .resb (ρ r) | .avx o => .avx (o.ren ρ) | .neon o => .neon (o.ren ρ) | .avx2 o => .avx2 (o.ren ρ)
@[reducible] def Ln.ren {S L : Type} (ρ : R → R) (f : S → L) : Ln S → Ln L
  | .i j => .i (j.ren ρ) | .jcc c l => .jcc (c.ren ρ) (f l) | .jmp l => .jmp (f l) | .ret => .ret

end Minlz.Asm
macro "ren_ok" : tactic => `(tactic| (intro r; cases r with | g n => (revert n; decide) | _ => rfl))
