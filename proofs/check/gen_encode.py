#!/usr/bin/env python3
"""Prints the encoders from asm_amd64.s and asm_arm64.s as Lean data, in the terms of Minlz/Machine.lean.

avo writes a routine out again wherever it is used, with other registers. This prints each routine once, and each copy as the
routine with its registers and labels renamed (Minlz/Embed.lean). Encoders that differ only in numbers are one listing with
parameters. None of this is trusted: check.py compares every encoder, put together again, with the machine code that Go links.

Usage: gen_encode.py asm_amd64.s asm_arm64.s routines|GROUP"""
import os,re,sys
sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
from asm import Amd64,Arm64,lines,parse

# Encoders of the same shape.
GROUPS={'Fast':['encodeFastBlockAsm64K','encodeFastBlockAsm16K','encodeFastBlockAsm4K','encodeFastBlockAsm1K']}
# avo's comment at the start of each routine, and a label in it that ends in the name of the copy.
KIND={'emitLiteral':r'one_byte_(.*)','matchLen':r'matchlen_loopback_16_(.*)','emitRepeat':r'repeat_one_(.*)','emitCopy':r'two_byte_(?!offset_)(.*)'}
# The routines: their names, and the first copy of each, which is the one printed.
ROUTINES={'Lit':('encodeFastBlockAsm1K','emitLiteral',0),'LitEnd':('encodeFastBlockAsm1K','emitLiteral',2),
  'MatchLen':('encodeFastBlockAsm1K','matchLen',0),'Rep':('encodeFastBlockAsm1K','emitRepeat',0),'Copy12':('encodeFastBlockAsm1K','emitCopy',0)}
REGS='ax bx cx dx si di r8 r9 r10 r11 r12 r13 r14 r15 bp t1 t2 f0 f1 f2 f3 f4'.split()
REG=re.compile(r'(?<![\w.])\.('+'|'.join(REGS)+r')\b')

class Fn:
    def __init__(s,arch,path,fn):
        A=dict(amd64=Amd64,arm64=Arm64)[arch]()
        B,s.order=parse(path,fn,KIND); s.B={l:lines(A,b) for l,b in B.items()}
    def out(s,l): return [x.split()[-1][1:] for x in s.B[l] if x.startswith(('.jcc','.jmp'))]
    def region(s,start):
        """The blocks from `start` up to the first label that is the only way out of them."""
        i=s.order.index(start)
        for j in range(i+1,len(s.order)):
            R=set(s.order[i:j])
            if {t for l in R for t in s.out(l)}-R=={s.order[j]}: return s.order[i:j],s.order[j]
        raise SystemExit(f'no end: {start}')

def sites(path,fn,F):
    """The copies in a function, in order: the kind, the name, its labels, and where it ends."""
    r=[]; done=set()
    for l in F.order:
        m=re.fullmatch(r'(\w+?)_\d+',l); k=m[1] if m and m[1] in KIND else None
        if not k: k=at.get((path,fn,l))
        if not k or l in done: continue
        R,x=F.region(l); done|=set(R)
        n=[m[1] for q in R if (m:=re.fullmatch(KIND[k],q))]; assert len(n)==1,(fn,l,k,n)
        r.append((k,n[0],R,x))
    return r

at={}
def comments(path,fns):
    """Where a routine starts right after a label, there is no block of its own."""
    fn=None; lab=None
    for l in open(path):
        if l.startswith('TEXT'): fn=re.match(r'TEXT ·(\w+)',l)[1]; lab=None; continue
        if fn not in fns: continue
        t=l.strip()
        if t.endswith(':'): lab=re.sub(rf'_?{fn}(?![0-9])_?','_',t[:-1]).strip('_')
        elif t.startswith('//'):
            c=t[2:].strip()
            if lab and c in KIND: at[path,fn,lab]=c
        elif t and not t.startswith('PCALIGN'): lab=None

def short(l,name): return re.sub(r'_?'+re.escape(name)+'_?','_',l).strip('_')
def unify(T,R,F):
    """Matches the blocks `R` of `F` with the routine `T`, which is (labels, exit, blocks). Returns the renaming of the registers and of
    the labels, or None."""
    (tl,tx,tb),(rl,rx)=T,R
    if len(tl)!=len(rl): return None
    lab=dict(zip(tl,rl)); lab[tx]=rx; reg={}
    for a,b in zip(tl,rl):
        if len(tb[a])!=len(F.B[b]): return None
        for p,q in zip(tb[a],F.B[b]):
            if p.startswith(('.jcc','.jmp')):
                p,_,x=p.rpartition(' '); q,_,y=q.rpartition(' ')
                if lab.get(x[1:])!=y[1:]: return None
            if REG.sub('?',p)!=REG.sub('?',q): return None
            for x,y in zip(REG.findall(p),REG.findall(q)):
                if reg.setdefault(x,y)!=y: return None
    if len(set(reg.values()))!=len(reg): return None
    free=[r for r in REGS if r not in reg.values()]; left=[r for r in REGS if r not in reg]
    for r in list(left):
        if r in free: reg[r]=r; free.remove(r); left.remove(r)
    reg|=dict(zip(left,free)); return reg

ARCH=('amd64','arm64')
def load(paths,fns):
    for p in paths: comments(p,fns)
    FF={}
    for fn in fns:
        for a,p in zip(ARCH,paths):
            F=Fn(a,p,fn); F.sites=sites(p,fn,F); FF[fn,a]=F
    return FF
def routine(FF,name):
    fn,k,i=ROUTINES[name]; T={}
    for a in ARCH:
        F=FF[fn,a]; _,n,R,x=[s for s in F.sites if s[0]==k][i]
        f=lambda l:'exit' if l==x else 'start' if l==R[0] else short(l,n)
        T[a]=([f(l) for l in R],'exit',{f(l):[re.sub(r'\.(\w+)$',lambda m:'.'+f(m[1]),q) if q.startswith(('.jcc','.jmp')) else q for q in F.B[l]] for l in R})
    return T
def show(b): return '[\n    '+',\n    '.join(b)+']'
def union(P): r=[]; [r.append(l) for p in P for l in p if l not in r]; return r

def main():
    paths,what=sys.argv[1:3],sys.argv[3]
    FF=load(paths,{ROUTINES[r][0] for r in ROUTINES}|set(GROUPS.get(what,())))
    TT={n:routine(FF,n) for n in ROUTINES}
    if what=='routines':
        print('import Minlz.Embed\n/-! Generated by check/gen_encode.py from asm_amd64.s and asm_arm64.s: the routines that avo writes out in the encoders, from\n`start` to `exit`. -/\nnamespace Minlz.Encode\nopen Minlz.Asm')
        for n,T in TT.items():
            labs=union([T[a][0] for a in ARCH])+['exit']
            print(f'\nnamespace {n}\ninductive Lab\n  '+' '.join('| '+l for l in labs)+'\n  deriving Repr\ndef Lab.all : List Lab := ['+', '.join('.'+l for l in labs)+']')
            for a in ARCH:
                print(f'def {a} : Lab → List (Ln Lab)')
                for l in T[a][0]: print(f'  | .{l} => {show(T[a][2][l])}')
                print('  | .exit => [.ret]'+('\n  | _ => []' if len(T[a][0])+1<len(labs) else ''))
            print(f'def code : Arch → Lab → List (Ln Lab) | .amd64 => amd64 | .arm64 => arm64\nend {n}')
        print('\nend Minlz.Encode'); return
    fns=GROUPS[what]; E={}; S=[]
    for a in ARCH:
        Fs=[FF[f,a] for f in fns]; F=Fs[0]
        assert all(G.order==F.order for G in Fs),what
        inside={}
        for i,(k,n,R,x) in enumerate(F.sites):
            for t in ROUTINES:
                m=ROUTINES[t][1]==k and unify(TT[t][a],(R,x),F)
                if m: break
            else: raise SystemExit(f'{a} {fns[0]}: {n} is no routine that is known')
            for G in Fs[1:]: assert all(G.B[l]==F.B[l] for l in R),(n,'differs with the size')
            for l in R: inside[l]=i
            if a==ARCH[0]: S.append((t,n,x,{}))
            assert S[i][:3]==(t,n,x),(S[i],t,n,x)
            S[i][3][a]=m
        start={R[0]:i for i,(k,n,R,x) in enumerate(F.sites)}
        E[a]=(Fs,inside,start)
    # Numbers that differ with the size are parameters.
    par={}
    def merge(L):
        P=[re.split(r'(?<![\w.])(\d+)(?!\w)',x) for x in L]; assert len({len(p) for p in P})==1 and all(len({p[i] for p in P})==1 for i in range(0,len(P[0]),2)),L
        r=''
        for i,x in enumerate(P[0]):
            v=tuple(int(p[i]) for p in P) if i%2 else None
            if v and len(set(v))>1: x='p.'+par.setdefault(v,f'k{len(par)}')
            r+=x
        return r
    labs=union([[l for l in E[a][0][0].order if l not in E[a][1]] for a in ARCH])
    names=[(t,f'c{i}') for i,(t,n,x,m) in enumerate(S)]
    body=[]
    for a in ARCH:
        Fs,inside,start=E[a]
        to=lambda q:re.sub(r'\.(\w+)$',lambda m:f'({names[start[m[1]]][1]}.to .start)' if m[1] in start else m[0],q) if q.startswith(('.jcc','.jmp')) else q
        body.append(f'def {a} (p : Par) : Lab → List (Ln Lab)')
        mine=[l for l in Fs[0].order if l not in inside]
        for l in mine:
            assert all(len(G.B[l])==len(Fs[0].B[l]) for G in Fs)
            body.append(f'  | .{l} => '+show([to(merge(x)) for x in zip(*(G.B[l] for G in Fs))]))
        for t,c in names: body.append(f'  | .{c} l => ({t}.{a} l).map (.ren ({c}.ren .{a}).to {c}.to)')
        if len(mine)<len(labs): body.append('  | _ => []')
    print(f"""import Minlz.Encode.Routines
/-! Generated by check/gen_encode.py from asm_amd64.s and asm_arm64.s: {', '.join(fns)}. They differ in the numbers `Par`. -/
namespace Minlz.Encode.{what}
open Minlz.Asm
inductive Lab
  {' '.join('| '+l for l in labs)}
  {' '.join(f'| {c} (l : {t}.Lab)' for t,c in names)}
  deriving Repr
def Lab.all : List Lab := [{', '.join('.'+l for l in labs)}] ++
  {' ++ '.join(f'{t}.Lab.all.dropLast.map .{c}' for t,c in names)}""")
    for (t,c),(_,n,x,m) in zip(names,S):
        x=f'.{x}' if all(x not in E[a][2] for a in ARCH) else f'.{names[E["amd64"][2][x]][1]} .start'
        print(f'/-- {n}: {t} -/\n@[reducible] def {c}.to : {t}.Lab → Lab | .exit => {x} | l => .{c} l')
        print(f'def {c}.ren : Arch → Ren')
        for a in ARCH:
            f=lambda M:' '.join(f'| .{p} => .{q}' for p,q in M if p!=q)+' | r => r'
            M=sorted(m[a].items(),key=lambda e:REGS.index(e[0]))
            print(f'  | .{a} => ⟨fun {f(M)},\n      fun {f([(q,p) for p,q in M])},\n      by intro r; cases r <;> rfl⟩')
    print('structure Par where\n  ('+' '.join(par.values())+' : Nat)')
    for i,f in enumerate(fns): print(f'def {f[6:]} : Par := ⟨'+', '.join(str(v[i]) for v in par)+'⟩')
    print('\n'.join(body)); print(f'def code (p : Par) : Arch → Lab → List (Ln Lab) | .amd64 => amd64 p | .arm64 => arm64 p\nend Minlz.Encode.{what}')
main()
