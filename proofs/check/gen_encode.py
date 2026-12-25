#!/usr/bin/env python3
"""Prints the encoders from asm_amd64.s and asm_arm64.s as Lean data, in the terms of Minlz/Machine.lean.

avo writes a routine out again wherever it is used, with other registers. This prints each routine once, and each copy as the
routine with its registers and labels renamed (Minlz/Embed.lean). A routine has a few shapes, such as one for longer lengths.
A level has a listing for each kind of block size, with the numbers that depend on the size as parameters, and all of them have
the same labels, so that one proof goes through them. None of this is trusted: check.py compares every encoder, put together
again, with the machine code that Go links.

Usage: gen_encode.py asm_amd64.s asm_arm64.s routines|GROUP"""
import os,re,sys
sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
from asm import Amd64,Arm64,lines,parse

# The levels, and the sizes that share a listing: `s` has a table with entries of 2 bytes, and `x` limits offsets, as its blocks can be
# longer than a Copy3 can reach.
def fns(level,v): return [f'encode{level}BlockAsm{x}' for x in v]
def fnb(level): return [f'encode{level}BlockDictBAsm{x}' for x in S]
S,M,L,X=['64K','16K','4K','1K'],['512K'],['2MB'],['']
GROUPS={'Fast':{'s':fns('Fast',S),'b':fnb('Fast'),'l':fns('Fast',L+M),'x':fns('Fast',X)},'Mid':{'s':fns('',S),'b':fnb(''),'l':fns('',L+M),'x':fns('',X)},
  'Better':{'s':fns('Better',S),'b':fnb('Better'),'m':fns('Better',M),'l':fns('Better',L),'x':fns('Better',X)}}
# The numbers that depend on the size, by where they are used: shifts of the hashes, their factors, how fast the search speeds up, and
# where a second table starts.
ROLES=[('h',re.compile(r'(\.shr \.q (\.\w+) \.\w+ )([45]\d)\b()')),('m',re.compile(r'(\.mov \.q ()\.\w+ \(\.i )(?!1099511627520)(\d{10,})(\))')),
  ('l',re.compile(r'(\.shl \.q (\.\w+) \.\w+ )(\d+)\b()')),('k',re.compile(r'(\.shr \.d (\.\w+) \.\w+ )(\d+)\b()')),
  ('t',re.compile(r'(⟨\.\w+, (none|some \.\w+), )(\d{4,})(, 0,)'))]
# avo's comment at the start of each routine, and a label in it that ends in the name of the copy.
KIND={'emitLiteral':r'one_byte_(.*)','matchLen':r'matchlen_loopback_16_(.*)','emitRepeat':r'repeat_one_(.*)','emitCopy':r'two_byte_(?!offset_)(.*)'}
# The routines, by avo's names, and their shapes with the first copy of each, which is the one printed.
ROUTINES={'Lit':('emitLiteral',{'s':('encodeFastBlockAsm1K',0),'l':('encodeFastBlockAsm2MB',0),'b':('encodeBetterBlockAsm1K',0),'c':('encodeBetterBlockAsm512K',0)}),
  'LitEnd':('emitLiteral',{'s':('encodeFastBlockAsm1K',2),'l':('encodeFastBlockAsm2MB',2),'b':('encodeBetterBlockAsm1K',2),'c':('encodeBetterBlockAsm512K',2),'d':('encodeFastBlockDictBAsm1K',2)}),
  'MatchLen':('matchLen',{'s':('encodeFastBlockAsm1K',0)}),'Rep':('emitRepeat',{'s':('encodeFastBlockAsm1K',0)}),
  'Copy':('emitCopy',{'s':('encodeFastBlockAsm1K',0),'l':('encodeFastBlockAsm2MB',0),'b':('encodeBetterBlockAsm1K',0),'c':('encodeBetterBlockAsm512K',0)})}
REGS='ax bx cx dx si di r8 r9 r10 r11 r12 r13 r14 r15 bp t1 t2 f0 f1 f2 f3 f4'.split()
REG=re.compile(r'(?<![\w.])\.('+'|'.join(REGS)+r')\b')

class Fn:
    def __init__(s,arch,path,fn):
        A=dict(amd64=Amd64,arm64=Arm64)[arch]()
        B,s.order=parse(path,fn,KIND); s.B={l:lines(A,b) for l,b in B.items()}
    def out(s,l): return [x.split()[-1][1:] for x in s.B[l] if x.startswith(('.jcc','.jmp'))]
    def region(s,start,k):
        """The blocks from `start` up to the first label that is the only way out of them. A repeat ends with its shortest form."""
        i=s.order.index(start)
        if k=='emitRepeat':
            j=next(j for j in range(i,len(s.order)) if re.fullmatch(KIND[k],s.order[j]))+1; R=set(s.order[i:j])
            x,=[*{t for l in R for t in s.out(l)}-R]; return s.order[i:j],x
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
        R,x=F.region(l,k); done|=set(R)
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
# avo gives the encoders that are only for blocks with a dictionary four registers in another order, and the shift for the dictionary's tables one that
# depends on the architecture. They are printed with the names that the others have, and with that shift in `g 0`.
TURN={'.si':'.bx','.cx':'.si','.dx':'.cx','.bx':'.dx'}
def turns(a,fn):
    if a=='amd64': return TURN
    return TURN|({'.f4':'(.g 0)','(.g 1)':'.f4','(.g 0)':'(.g 1)'} if 'Better' in fn else {'(.g 1)':'(.g 0)','(.g 0)':'(.g 1)'})
def turned(a,fn,q): T=turns(a,fn); return re.sub(r'\(\.g \d\)|(?<![\w.])\.\w+\b',lambda m:T.get(m[0],m[0]),q)
def load(paths,fns):
    for p in paths: comments(p,fns)
    FF={}
    for fn in fns:
        for a,p in zip(ARCH,paths):
            F=Fn(a,p,fn)
            if 'Dict' in fn: F.B={l:[turned(a,fn,q) for q in b] for l,b in F.B.items()}
            F.sites=sites(p,fn,F); FF[fn,a]=F
    return FF
def routine(FF,name,sh):
    k=ROUTINES[name][0]; fn,i=ROUTINES[name][1][sh]; T={}
    for a in ARCH:
        F=FF[fn,a]; _,n,R,x=[s for s in F.sites if s[0]==k][i]
        f=lambda l:'exit' if l==x else 'start' if l==R[0] else short(l,n).replace(f'mid{n}','mid')
        T[a]=([f(l) for l in R],'exit',{f(l):[re.sub(r'\.(\w+)$',lambda m:'.'+f(m[1]),q) if q.startswith(('.jcc','.jmp')) else q for q in F.B[l]] for l in R})
    return T
def canon(T,B,name,a):
    """The routine `T` with its registers named as in the first shape, `B`: by the blocks that both have, or for a copy by what is in them."""
    reg={}
    if name=='Copy':
        find=lambda rx:next(m[1] for b in T[2].values() for q in b if (m:=re.search(rx,q)))
        reg={find(r'\.cmp \.d \.(\w+) \(\.i 1024'):'si',find(r'\.cmp \.d \.(\w+) \(\.i 19\)'):'r11',find(r'\.st . ⟨\.(\w+),'):'cx'}
    else:
        for l in sorted(T[2],key=lambda l:('loop' not in l,'long' not in l,'move_' in l)):   # what the loops use matters most
            b,c=T[2][l],B[2].get(l,[])
            if [REG.sub('?',q) for q in b]==[REG.sub('?',q) for q in c]:
                new=dict(reg); ok=all(new.setdefault(x,y)==y for q,w in zip(b,c) for x,y in zip(REG.findall(q),REG.findall(w)))
                if ok and len(set(new.values()))==len(new): reg=new
    assert len(set(reg.values()))==len(reg)
    used=[]; [used.append(x) for b in T[2].values() for q in b for x in REG.findall(q) if x not in used]
    for x in used:
        if x[0]=='t': assert reg.setdefault(x,x)==x
    left=[x for x in used if x not in reg]; free=[x for x in ('di r10 r11 r12 r13 r14' if name!='LitEnd' else 'r8 r9 r10 r11').split() if x not in reg.values()]
    reg|=dict(zip(left,free,strict=False)); assert all(x in reg for x in used)
    return T[0],T[1],{l:[REG.sub(lambda m:'.'+reg[m[1]],q) for q in b] for l,b in T[2].items()}
def show(b): return '[\n    '+',\n    '.join(b)+']'
def union(P): r=[]; [r.append(l) for p in P for l in p if l not in r]; return r

def routines(TT):
    print('import Minlz.Embed\n/-! Generated by check/gen_encode.py from asm_amd64.s and asm_arm64.s: the routines that avo writes out in the encoders, from\n`start` to `exit`. -/\nnamespace Minlz.Encode\nopen Minlz.Asm')
    for n,TS in TT.items():
        labs=union([T[a][0] for T in TS.values() for a in ARCH])+['exit']; one=len(TS)==1
        print(f'\nnamespace {n}\ninductive Lab\n  '+' '.join('| '+l for l in labs)+'\n  deriving Repr\ndef Lab.all : List Lab := ['+', '.join('.'+l for l in labs)+']')
        if not one: print('inductive Sh '+' '.join('| '+s for s in TS))
        of={(s,a):next(q for q in TS if TS[q][a]==TS[s][a]) for s in TS for a in ARCH}
        for s,T in TS.items():
            for a in ARCH:
                if of[s,a]!=s: continue
                print(f'def {a}{"" if one else "_"+s} : Lab → List (Ln Lab)')
                for l in T[a][0]: print(f'  | .{l} => {show(T[a][2][l])}')
                print('  | .exit => [.ret]'+('\n  | _ => []' if len(T[a][0])+1<len(labs) else ''))
        if one: print('def code : Arch → Lab → List (Ln Lab) | .amd64 => amd64 | .arm64 => arm64')
        else: print('def code : Sh → Arch → Lab → List (Ln Lab)\n  '+' '.join(f'| .{s}, .{a} => {a}_{of[s,a]}' for s in TS for a in ARCH))
        print(f'end {n}')
    print('\nend Minlz.Encode')

def main():
    paths,what=sys.argv[1:3],sys.argv[3]; G=GROUPS.get(what,{})
    FF=load(paths,sorted({f for _,t in ROUTINES.values() for f,_ in t.values()}|{f for v in G.values() for f in v}))
    TT={n:{s:routine(FF,n,s) for s in t} for n,(_,t) in ROUTINES.items()}
    for n,TS in TT.items():
        for t in list(TS)[n!='Copy':]: TS[t]={a:canon(TS[t][a],TS['s'][a],n,a) for a in ARCH}
    if what=='routines': return routines(TT)
    E={}; S=[]; VA=[(v,a) for v in G for a in ARCH]
    def fits(v,a,i):
        k,_,R,x=FF[G[v][0],a].sites[i]
        return [(t,s) for t in ROUTINES if ROUTINES[t][0]==k for s in TT[t] if unify(TT[t][s][a],(R,x),FF[G[v][0],a])]
    for v,a in VA:
        Fs=[FF[f,a] for f in G[v]]; F=Fs[0]; inside={}
        assert all(g.order==F.order for g in Fs),(what,v)
        for i,(k,n,R,x) in enumerate(F.sites):
            both=[q for q in fits(v,'amd64',i) if q in fits(v,'arm64',i)]
            if not both: raise SystemExit(f'{a} {G[v][0]}: {k} {n} is no routine that is known')
            t,s=both[0]; m=unify(TT[t][s][a],(R,x),F)
            for g in Fs[1:]: assert all(g.B[l]==F.B[l] for l in R),(n,'differs with the size')
            for l in R: inside[l]=i
            if len(S)==i: S.append((t,n,x,{},{}))
            assert S[i][:3]==(t,n,x) and S[i][4].setdefault(v,s)==s,(S[i],t,n,x,s)
            S[i][3][v,a]=m
        E[v,a]=(Fs,inside,{R[0]:i for i,(k,n,R,x) in enumerate(F.sites)})
    par={}; field={}   # the numbers of each field by encoder; the field of each role and tuple of numbers, by kind of size
    def merge(v,L):
        """One line for all sizes, with the numbers that depend on the size as fields of `Par`."""
        for role,rx in ROLES:
            M=[rx.search(x) for x in L]
            if all(M):
                t=(v,role,tuple(int(m[3]) for m in M)); n=len({f for q,f in field.items() if q[:2]==t[:2]})
                f=field.setdefault(t,role+str(n)); par[f]=par.get(f,{})|dict(zip(G[v],t[2]))
                L=[x[:m.start()]+m[1]+'p.'+f+m[4]+x[m.end():] for x,m in zip(L,M)]
        assert len(set(L))==1,L
        return L[0]
    labs=union([[l for l in E[q][0][0].order if l not in E[q][1]] for q in VA])
    names=[(t,f'c{i}') for i,(t,*_) in enumerate(S)]
    body=[]
    for v,a in VA:
        Fs,inside,start=E[v,a]
        to=lambda q:re.sub(r'\.(\w+)$',lambda m:f'({names[start[m[1]]][1]}.to .start)' if m[1] in start else m[0],q) if q.startswith(('.jcc','.jmp')) else q
        body.append(f'def {a}_{v} (p : Par) : Lab → List (Ln Lab)')
        mine=[l for l in Fs[0].order if l not in inside]
        for l in mine:
            assert all(len(g.B[l])==len(Fs[0].B[l]) for g in Fs)
            body.append(f'  | .{l} => '+show([to(merge(v,list(x))) for x in zip(*(g.B[l] for g in Fs))]))
        for (t,c),(*_,sh) in zip(names,S):
            q=f'{t}.{a}' if len(TT[t])==1 else f'{t}.{a}_{next(q for q in TT[t] if TT[t][q][a]==TT[t][sh[v]][a])}'
            body.append(f'  | .{c} l => ({q} l).map (.ren ({c}.ren .{v} .{a}).to {c}.to)')
        if len(mine)<len(labs): body.append('  | _ => []')
    fns=[f for v in G.values() for f in v]
    print(f"""import Minlz.Encode.Routines
/-! Generated by check/gen_encode.py from asm_amd64.s and asm_arm64.s: {', '.join(fns)}.
`V` is which of the listings an encoder has, and `Par` are the numbers in it that depend on the size. -/
namespace Minlz.Encode.{what}
open Minlz.Asm
inductive V {' '.join('| '+v for v in G)}
inductive Lab
  {' '.join('| '+l for l in labs)}
  {' '.join(f'| {c} (l : {t}.Lab)' for t,c in names)}
  deriving Repr
def Lab.all : List Lab := [{', '.join('.'+l for l in labs)}] ++
  {' ++ '.join(f'{t}.Lab.all.dropLast.map .{c}' for t,c in names)}""")
    for (t,c),(_,n,x,m,sh) in zip(names,S):
        x=f'.{x}' if all(x not in E[q][2] for q in VA) else f'.{names[E[VA[0]][2][x]][1]} .start'
        print(f'/-- {n}: {t} -/\n@[reducible] def {c}.to : {t}.Lab → Lab | .exit => {x} | l => .{c} l')
        if len(TT[t])>1: print(f'@[reducible, rens] def {c}.sh : V → {t}.Sh '+' '.join(f'| .{v} => .{sh[v]}' for v in G))
        print(f'@[rens] def {c}.ren : V → Arch → Ren')
        for v,a in VA:
            f=lambda M:' '.join(f'| .{p} => .{q}' for p,q in M if p!=q)+' | r => r'
            M=sorted(m[v,a].items(),key=lambda e:REGS.index(e[0]))
            print(f'  | .{v}, .{a} => ⟨fun {f(M)},\n      fun {f([(q,p) for p,q in M])},\n      by intro r; cases r <;> rfl⟩')
    P=sorted(par,key=lambda f:([r for r,_ in ROLES].index(f[0]),f))
    print('structure Par where\n  ('+' '.join(P)+' : Nat)')
    for f in fns: print(f'def {re.sub("^encode","",f)} : Par := ⟨'+', '.join(str(par[q].get(f,0)) for q in P)+'⟩')
    print('\n'.join(body)); print('def code (p : Par) : V → Arch → Lab → List (Ln Lab)\n  '+' '.join(f'| .{v}, .{a} => {a}_{v} p' for v,a in VA)+'\nvariable {p : Par} {v : V} {a : Arch}')
    for i,(t,c) in enumerate(names):
        print(f'theorem e{i} : Emb ({t}.code {f"({c}.sh v) " if len(TT[t])>1 else ""}a) (code p v a) {c}.to ({c}.ren v a) .exit := by cases v <;> cases a <;> emb')
    print(f'end Minlz.Encode.{what}')
if __name__=="__main__": main()
