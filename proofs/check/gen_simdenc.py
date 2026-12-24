#!/usr/bin/env python3
"""Prints the encoders of SIMD blocks from asm_amd64.s and asm_arm64.s as Lean data, in the terms of Minlz/Machine.lean.

As gen_encode.py does, this prints each routine that avo writes out again and again once, and each copy as the routine with its registers
and labels renamed (Minlz/Embed.lean). These routines have no labels of their own that say where they begin and end, so this cuts blocks
at the first instruction of each. arm64 keeps the encoder's stack slots in registers, in other ones at each level: `code` has them in the
registers of amd64's slots, so that one proof goes through all levels and both architectures, and `real` has the registers of the
assembly. None of this is trusted: check.py compares `real` with the machine code that Go links.

Usage: gen_simdenc.py asm_amd64.s asm_arm64.s routines|levels"""
import os,re,sys
sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
from asm import Amd64,Arm64,lines,parse

LAB={}
LEVELS={'fast':'Fast','mid':'','better':'Better'}; SIZES={'w4':'','w2':'64K'}; ARCH=('amd64','arm64')
fn=lambda L,v:f'encode{LEVELS[L]}BlockSIMDAsm{SIZES[v]}'
REGS=[f'.{r}' for r in 'ax bx cx dx si di r8 r9 r10 r11 r12 r13 r14 r15 bp t1 t2 f0 f1 f2 f3 f4'.split()]+[f'(.g {i})' for i in range(6)]
REG=re.compile(r'(?<![\w.])(\.(?:ax|bx|cx|dx|si|di|r8|r9|r10|r11|r12|r13|r14|r15|bp|t1|t2|f0|f1|f2|f3|f4)\b|\(\.g \d\))')
ren=lambda M,x:REG.sub(lambda m:M[m[1]],x)
# Where each level has the slots: litLimit nextEmit repSrc nTok ll offc raw lits nacc ov acc, which `code` has in `slots`.
slots=[f'.f{i}' for i in range(5)]+[f'(.g {i})' for i in range(6)]
HOME={'mid':'8 R20 R23 R19 R24 R25 R26 R17 R21 R22 88','fast':'8 R20 R22 R19 R23 R24 R25 R26 R21 80 R17','better':'8 R20 R21 R19 R22 R26 R17 R23 R25 R24 88'}
def homes(L):
    f=lambda o:'.bp' if o=='8' else '(.g 5)' if o in('80','88') else Arm64.N[o]
    M=dict(zip(map(f,HOME[L].split()),slots)); left=[r for r in REGS if r not in M]; free=[r for r in REGS if r not in M.values()]
    for r in list(left):
        if r in free: M[r]=r; left.remove(r); free.remove(r)
    return M|dict(zip(left,free))

def rename(order):
    """Names for the labels that are the same at all levels: which copy of a block it is, instead of avo's numbers."""
    seen={}; new={}
    for l in order:
        m=re.fullmatch(r'(.*?)_(\d+)',l); b=m[1] if m else l
        if re.fullmatch(r'exit\d_\d.*',l): b=re.match(r'exit\d_\d',l)[0]
        elif not m: new[l]=l; continue
        seen.setdefault(b,[]).append(l)
    for b,ls in seen.items():
        two=('copy','post') if b=='exit2_1' else ('copy','rep')
        if b in('match_back','match_back_end','rep_back','rep_back_end','near','five','short'): assert len(ls)==1; ctx=('',)
        elif b in('exit0_0','exit1_1','exit1_0','exit3_0'): assert len(ls)==1; new[ls[0]]={'exit0_0':'done','exit1_1':'full1','exit1_0':'full0','exit3_0':'slow_rep'}[b]; continue
        elif len(ls)==1: ctx=('copy',)
        else: ctx={2:two,3:('copy','post','rep')}[len(ls)]
        for l,c in zip(ls,ctx): new[l]=({'exit2_1':'slow','exit2_0':'slow'}.get(b,b)+'_'+c).strip('_')+('_offset' if b=='short' else '')
    assert len(set(new.values()))==len(new),new
    return new

class Fn:
    def __init__(s,a,path,L,v):
        A=dict(amd64=Amd64,arm64=Arm64)[a](('st','src_base','src_len','_','tab')+(('maxOff4','maxOff5') if L=='better' else ()))
        B,order=parse(path,fn(L,v)); N=rename(order); M=homes(L) if a=='arm64' else {r:r for r in REGS}
        lab=lambda x:re.sub(r'\.(\w+)$',lambda m:'.'+N[m[1]],x) if x.startswith(('.jcc','.jmp')) else x
        s.B={N[l]:[ren(M,lab(x)) for x in lines(A,b)] for l,b in B.items()}; s.order=[N[l] for l in order]; s.M=M
        s.cut(a)
    def split(s,l,i,n):
        """Cuts the block `l` before its instruction `i`. The rest is block `n`."""
        assert n not in s.B,n
        s.B[n]=s.B[l][i:]; s.B[l]=s.B[l][:i]+[f'.jmp .{n}']; s.order.insert(s.order.index(l)+1,n)
    def find(s,l,p):
        b=s.B[l]; r=[i for i in range(len(b)-1) if p(b[i],b[i+1])]; return r[0] if r else None
    def cut(s,a):
        amd=a=='amd64'; F=re.fullmatch
        for c in('copy','post','rep'):
            if 'ext_end_'+c not in s.B: continue
            l='ext_end_'+c if 'indexed_'+c not in s.B else 'indexed_'+c
            i=s.find(l,lambda x,y:(F(r'\.i \(\.mov \.q (\S+) \(\.r \.(cx|bx)\)\)',x) and F(r'\.i \(\.subs (\S+) \1 \(\.r \.(f1|cx)\)\)',y)) if amd else F(r'\.i \(\.sub \S+ \.(cx|bx) \(\.r \.(f1|cx)\)\)',x)); s.split(l,i,'fits_'+c)
            l='one_op_'+c
            if c!='rep':
                i=s.find(l,lambda x,y:F(r'\.i \(\.mov \.q \.cx \(\.r \S+\)\)',x) and y=='.i (.shr .q .cx .cx 3)' if amd else F(r'\.i \(\.shr \.q \.cx \S+ 3\)',x)); assert i==0
                i=s.find(l,lambda x,y:x.startswith('.i (.mov .q (.g 3) ')); n='lits_'+c if c=='copy' else 'join_'+c; s.split(l,i+1,n)
            if c!='post':
                if c=='rep': s.B['lits_rep']=s.B.pop(l); s.order[s.order.index(l)]='lits_rep'; [s.B.__setitem__(q,[x.replace('.one_op_rep','.lits_rep') for x in b]) for q,b in s.B.items()]
                assert s.B['lits_'+c][0]=='.i (.mov .q .cx (.i 33))'
                l='lits_done_'+c; assert F(r'\.i \(\.add \.q \(\.g 2\) \(\.g 2\) \(\.r \S+\)\)',s.B[l][0]); s.split(l,1,'join_'+c)
            i=s.find('join_'+c,lambda x,y:F(r'\.i \(\.cmp \.q \S+ \(\.i 32\)\)',x) and y=='.jcc .a .match_long_'+c); s.split('join_'+c,i,'mtch_'+c)
            i=s.find('match_tok_'+c,lambda x,y:F(r'\.jcc \.e \.full\d',x)); s.split('match_tok_'+c,i+1,'next_'+c)
    def out(s,l): return [x.split()[-1][1:] for x in s.B[l] if x.startswith(('.jcc','.jmp'))]

# The routines: where they begin, and where they go on. What is in between belongs to them.
SITES={'Ext':('ext_check_{}',['ext_end_{}']),'MBack':('match_back',['match_back_end']),'RBack':('rep_back',['rep_back_end']),
  'Fits':('fits_{}',['one_op_{}|lits_{}','slow_{}']),'Offs':('one_op_{}',['lits_{}|join_{}']),'Lits':('lits_{}',['join_{}']),'Mtch':('mtch_{}',['next_{}','full1|full0'])}
def sites(F):
    r=[]
    for t,(b,xs) in SITES.items():
        for c in('copy','post','rep') if '{}' in b else ('copy',) if t=='MBack' else ('rep',):
            b0=b.format(c)
            if b0 not in F.B or (t=='Offs' and c=='rep'): continue
            alt=[[y.format(c) for y in x.split('|')] for x in xs]; R=[b0]; X=set()
            for l in R:
                for q in F.out(l):
                    if any(q in y for y in alt): X.add(q)
                    elif q not in R: R.append(q)
            ex=[[y for y in ys if y in X] for ys in alt]; assert all(len(y)==1 for y in ex),(t,c,ex,X)
            r.append((t,c,[l for l in F.order if l in R],b0,[y[0] for y in ex]))
    return r
def unify(T,B,F,b0,xs):
    """The renaming of the registers that makes the blocks at a site of the routine `T`, or None."""
    start,tb=T; lab={start:b0}|{f'x{i}':x for i,x in enumerate(xs)}; reg={}; todo=[start]; done=set()
    while todo:
        l=todo.pop()
        if l in done or re.fullmatch(r'x\d',l): continue
        done.add(l)
        if len(tb[l])!=len(F.B[lab[l]]): return None
        for p,q in zip(tb[l],F.B[lab[l]]):
            if p.startswith(('.jcc','.jmp')):
                p,_,x=p.rpartition(' '); q,_,y=q.rpartition(' ')
                if lab.setdefault(x[1:],y[1:])!=y[1:]: return None
                todo.append(x[1:])
            if REG.sub('?',p)!=REG.sub('?',q): return None
            for x,y in zip(REG.findall(p),REG.findall(q)):
                if reg.setdefault(x,y)!=y: return None
    if len(set(reg.values()))!=len(reg): return None
    free=[r for r in REGS if r not in reg.values()]; left=[r for r in REGS if r not in reg]
    for r in list(left):
        if r in free: reg[r]=r; free.remove(r); left.remove(r)
    return lab,reg|dict(zip(left,free))
def routine(F,R,b0,xs,post):
    """The blocks at a site as a routine: its labels are without the site, and end in `x0` and `x1`. Behind a match, there is no number of
    literals in r9, and the length of the match is there; `post` moves it to r10, where the other copies have it."""
    if post: W={r:r for r in REGS}|{'.r9':'.r10','.r10':'.r9'}; F=type('',(),{'B':{l:[ren(W,x) for x in F.B[l]] for l in R}})
    f=lambda l:f'x{xs.index(l)}' if l in xs else 'start' if l==b0 else re.sub('_(copy|post|rep)$','',l)
    return 'start',{f(l):[re.sub(r'\.(\w+)$',lambda m:'.'+f(m[1]),x) if x.startswith(('.jcc','.jmp')) else x for x in F.B[l]] for l in R}

def show(b): return '[\n    '+',\n    '.join(b)+']'
def union(P): r=[]; [r.append(l) for p in P for l in p if l not in r]; return r
def main():
    paths=dict(zip(ARCH,sys.argv[1:3])); what=sys.argv[3]
    FF={(L,v,a):Fn(a,paths[a],L,v) for L in LEVELS for v in SIZES for a in ARCH}
    T={}; M={}   # T[routine][arch] are its shapes. M has the shape and the renaming at each site.
    for (L,v,a),F in FF.items():
        F.inside={}
        for t,c,R,b0,xs in sites(F):
            S=T.setdefault(t,{}).setdefault(a,[])
            for i,t0 in enumerate(S):
                m=unify(t0,None,F,b0,xs)
                if m: break
            else: S.append(routine(F,R,b0,xs,c=='post' and t in('Fits','Mtch'))); i=len(S)-1; m=unify(S[i],None,F,b0,xs); assert m,(t,c,L,a)
            M[t,c,L,v,a]=(i,m,xs); F.inside|={l:(t,c) for l in R}
    # A routine's shapes are named by the first site that has each: the pair of its shapes in amd64 and arm64.
    SH={}; at={}
    for (t,c,L,v,a),(i,_,_) in M.items():
        if a=='amd64': SH.setdefault(t,[]); q=(i,M[t,c,L,v,'arm64'][0]); q in SH[t] or SH[t].append(q); at[t,c,L]=SH[t].index(q)
    for t in SITES: LAB[t]=['start']+[l for l in union([list(x[1]) for a in ARCH for x in T[t][a]]) if l!='start']
    if what=='routines': routines(T,SH)
    else: levels(FF,M,SH,at)

def lean_ren(M):
    """A renaming that is a bijection, with its way back."""
    f=lambda P:' '.join(f'| {p} => {q}' for p,q in P if p!=q)+' | r => r'
    P=sorted(M.items(),key=lambda e:REGS.index(e[0])); assert sorted(M.values())==sorted(M)
    return f'⟨fun {f(P)},\n    fun {f([(q,p) for p,q in P])}, by ren_ok⟩'
def routines(T,SH):
    print('import Minlz.Embed\n/-! Generated by check/gen_simdenc.py from asm_amd64.s and asm_arm64.s: the routines that avo writes out in the encoders of SIMD blocks, from\n`start` to `x0` and `x1`, which leave in the result which of them it was. -/\nnamespace Minlz.SimdEnc\nopen Minlz.Asm')
    for t,(_,xs) in SITES.items():
        S=[{a:T[t][a][i][1] for a,i in zip(ARCH,q)} for q in SH[t]]; labs=['start']+[l for l in union([list(s[a]) for s in S for a in ARCH]) if l!='start']; ex=[f'x{i}' for i in range(len(xs))]
        print(f'\nnamespace {t}\ninductive Lab '+' '.join('| '+l for l in labs+ex)+'\n  deriving Repr\ninductive Sh '+' '.join(f'| s{i}' for i in range(len(S))))
        for i,s in enumerate(S):
            for a in ARCH:
                print(f'def {a}{i} : Lab → List (Ln Lab)')
                for l in labs:
                    if l in s[a]: print(f'  | .{l} => {show(s[a][l])}')
                for k,x in enumerate(ex): print(f'  | .{x} => [.i (.result (.i {k})), .ret]')
                if len(s[a])<len(labs): print('  | _ => []')
        print('def code : Sh → Arch → Lab → List (Ln Lab)\n  '+' '.join(f'| .s{i}, .{a} => {a}{i}' for i in range(len(S)) for a in ARCH))
        print('/-- The ends. -/\ndef ex : Lab → Option Nat '+' '.join(f'| .{x} => some {k}' for k,x in enumerate(ex))+' | _ => none'); print(f'end {t}')
    print('\nend Minlz.SimdEnc')
def levels(FF,M,SH,at):
    CT=('copy','post','rep'); ctor=lambda t:t[0].lower()+t[1:]
    starts={L:{SITES[t][0].format(c):(t,c) for (t,c,l,v,a) in M if l==L} for L in LEVELS}
    lab=lambda L,l:f'(.{ctor(starts[L][l][0])} .{starts[L][l][1]} .start)' if l in starts[L] else '.'+l
    jump=lambda L,x:re.sub(r'\.(\w+)$',lambda m:lab(L,m[1]),x) if x.startswith(('.jcc','.jmp')) else x
    own=union([[l for l in F.order if l not in F.inside] for F in FF.values()])
    print(f"""import Minlz.Simd.Encode.Routines
/-! Generated by check/gen_simdenc.py from asm_amd64.s and asm_arm64.s: {', '.join(fn(L,v) for L in LEVELS for v in SIZES)}.
`V` is the size of a table's entries. `C` is which copy of a routine it is: for a match, for one right behind it, or for a repeat. -/
namespace Minlz.SimdEnc
open Minlz.Asm
inductive L {' '.join('| '+l for l in LEVELS)}
inductive V {' '.join('| '+v for v in SIZES)}
inductive C {' '.join('| '+c for c in CT)}
  deriving Repr
inductive Lab
  {' '.join('| '+l for l in own)}
  {' '.join(f'| {ctor(t)} (c : C) (l : {t}.Lab)' for t in SITES)}
  deriving Repr""")
    for t,(_,xs) in SITES.items():
        sh={(L,c):i for (u,c,L),i in at.items() if u==t}
        # A copy that a level does not have is one of a shape that it has, so that all of `code` has instructions.
        for L in LEVELS:
            for c in CT:
                if (L,c) not in sh: sh[L,c]=next((sh[L,d] for d in CT if (L,d) in sh),0)
        print(f'def {t}.sh : L → C → Sh '+' '.join(f'| .{L}, .{c} => .s{i}' for (L,c),i in sh.items() if i)+(' | _, _ => .s0' if 0 in sh.values() else ''))
        print(f'def {t}.to (l : L) (c : C) : {t}.Lab → SimdEnc.Lab')
        for i in range(len(xs)): print(f'  | .x{i} => match l, c with '+' '.join(f'| .{L}, .{c} => {lab(L,m[2][i])}' for (u,c,L,v,a),m in M.items() if u==t and v=='w4' and a=='amd64')+(' | _, _ => .entry' if len([1 for u in at if u[0]==t])<9 else ''))
        print(f'  | l => .{ctor(t)} c l')
        print(f'def {t}.ren : L → C → Arch → Ren')
        for (u,c,L,v,a),(_,m,_) in M.items():
            assert u!=t or m[1]==M[t,c,L,'w4',a][1][1]
            if u==t and v=='w4' and any(x!=y for x,y in m[1].items()): print(f'  | .{L}, .{c}, .{a} => {lean_ren(m[1])}')
        print('  | _, _, _ => ⟨id, id, fun _ => rfl⟩')
    for (L,v,a),F in FF.items():
        print(f'def {L}_{v}_{a} : Lab → List (Ln Lab)')
        for l in own:
            if l in F.B and l not in F.inside: print(f'  | .{l} => '+show([jump(L,x) for x in F.B[l]]))
        print('  '+' '.join(f'| .{ctor(t)} _ .x{i}' for t in SITES for i in range(2 if t in ('Fits','Mtch') else 1))+' => []')  # The code is not there: it goes on at `to`.
        for t in SITES: print(f'  | .{ctor(t)} c l => ({t}.code ({t}.sh .{L} c) .{a} l).map (.ren ({t}.ren .{L} c .{a}).to ({t}.to .{L} c))')
        print('  | _ => []')
    print('/-- The encoders, all with the same things in the same registers. -/\ndef code : L → V → Arch → Lab → List (Ln Lab)\n  '+'\n  '.join(f'| .{L}, .{v}, .{a} => {L}_{v}_{a}' for L,v,a in FF))
    print('/-- Where the assembly has them. -/\ndef home : L → Arch → Ren')
    for L in LEVELS: print(f'  | .{L}, .arm64 => {lean_ren({y:x for x,y in FF[L,"w4","arm64"].M.items()})}')
    print('  | _, _ => ⟨id, id, fun _ => rfl⟩\ndef real (l : L) (v : V) (a : Arch) (b : Lab) : List (Ln Lab) := (code l v a b).map (.ren (home l a).to id)')
    print('/-- The blocks that a level has. -/\ndef Lab.all : L → List Lab')
    for L in LEVELS:
        has=[f'.{ctor(t)} .{c} .{l}' for t in SITES for c in CT if (t,c,L,'w4','amd64') in M for l in LAB[t]]
        print(f'  | .{L} => ['+', '.join(['.'+l for l in own if any(l in F.B and l not in F.inside for (q,_,_),F in FF.items() if q==L)]+has)+']')
    print('end Minlz.SimdEnc')
if __name__=='__main__': main()
