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
from asm import Amd64,Arm64,LOW,lines,parse,simd_book

# The levels, and the sizes that share a listing: `s` has a table with entries of 2 bytes, and `x` limits offsets, as its blocks can be
# longer than a Copy3 can reach.
def fns(level,v): return [f'encode{level}BlockAsm{x}' for x in v]
def fnb(level): return [f'encode{level}BlockDictBAsm{x}' for x in S]
S,M,L,X=['64K','16K','4K','1K'],['512K'],['2MB'],['']
GROUPS={'Fast':{'s':fns('Fast',S),'b':fnb('Fast'),'l':fns('Fast',L+M),'x':fns('Fast',X)},'Mid':{'s':fns('',S),'b':fnb(''),'l':fns('',L+M),'x':fns('',X)},
  'Better':{'s':fns('Better',S),'b':fnb('Better'),'m':fns('Better',M),'l':fns('Better',L),'x':fns('Better',X)}}
# With a phrase book: `s` to `x` have the dictionary's content in the block's table or none (A5), and `b` has a table for it (B5).
def fn5(level,k,v): return [f'encode{level}BlockDict{k}Asm{x}' for x in v]
GROUPS|={'MidBook':{'s':fn5('','A5',S[:1]),'b':fn5('','B5',S),'l':fn5('','A5',L+M),'x':fn5('','A5',X)},
  'BetterBook':{'s':fn5('Better','A5',S[:1]),'b':fn5('Better','B5',S),'m':fn5('Better','A5',M),'l':fn5('Better','A5',L),'x':fn5('Better','A5',X)}}
# The numbers that depend on the size, by where they are used: shifts of the hashes, their factors, how fast the search speeds up, and
# where a second table starts.
ROLES=[('h',re.compile(r'(\.shr \.q (\.\w+|\(\.g \d+\)) (?:\.\w+|\(\.g \d+\)) )([45]\d)\b()')),('m',re.compile(r'(\.mov \.q ()(?:\.\w+|\(\.g \d+\)) \(\.i )(?!1099511627520|18446744073709551615)(\d{10,})(\))')),
  ('l',re.compile(r'(\.shl \.q (\.\w+|\(\.g \d+\)) (?:\.\w+|\(\.g \d+\)) )(\d+)\b()')),('k',re.compile(r'(\.shr \.d (\.\w+|\(\.g \d+\)) (?:\.\w+|\(\.g \d+\)) )(\d+)\b()')),
  ('t',re.compile(r'(⟨\.\w+, (none|some \.\w+), )(\d{4,})(, 0,)'))]
# avo's comment at the start of each routine, and a label in it that ends in the name of the copy.
KIND={'emitLiteral':r'one_byte_(.*)','matchLen':r'matchlen_loopback_16_(.*)','emitRepeat':r'repeat_one_(.*)','emitCopy':r'two_byte_(?!offset_)(.*)'}
# The two that are not routines in avo's comments: the comparison with a phrase, and what an entry would cost; and where they end. The encoders of SIMD blocks have
# both too: the comparison's shapes `d` and `e` and the cost's `d` are theirs.
PHRASE={'phrase':r'dictb5_check_eq_\d+','cost':r'dictb5_cost_\d+'}
# The routines, by avo's names, and their shapes with the first copy of each, which is the one printed.
ROUTINES={'Lit':('emitLiteral',{'s':('encodeFastBlockAsm1K',0),'l':('encodeFastBlockAsm2MB',0),'b':('encodeBetterBlockAsm1K',0),'c':('encodeBetterBlockAsm512K',0),
    'sm':('encodeBlockDictA5Asm64K',2),'lm':('encodeBlockDictA5Asm2MB',2),'bm':('encodeBetterBlockDictA5Asm64K',2),'cm':('encodeBetterBlockDictA5Asm512K',2)}),
  'LitEnd':('emitLiteral',{'s':('encodeFastBlockAsm1K',2),'l':('encodeFastBlockAsm2MB',2),'b':('encodeBetterBlockAsm1K',2),'c':('encodeBetterBlockAsm512K',2),'d':('encodeFastBlockDictBAsm1K',2),'e':('encodeBlockDictA5Asm2MB',3)}),
  'MatchLen':('matchLen',{'s':('encodeFastBlockAsm1K',0)}),'Rep':('emitRepeat',{'s':('encodeFastBlockAsm1K',0)}),
  'Copy':('emitCopy',{'s':('encodeFastBlockAsm1K',0),'l':('encodeFastBlockAsm2MB',0),'b':('encodeBetterBlockAsm1K',0),'c':('encodeBetterBlockAsm512K',0),'d':('encodeBetterBlockDictA5Asm2MB',0)}),
  'Phrase':('phrase',{'a':('encodeBlockDictA5Asm64K',0),'b':('encodeBlockDictA5Asm64K',3),'c':('encodeBetterBlockDictA5Asm64K',0),
    'd':('encodeBlockSIMDPhrasesAsm',0),'e':('encodeBetterBlockSIMDPhrasesAsm',0)}),
  'Cost':('cost',{'a':('encodeBlockDictA5Asm64K',0),'b':('encodeBetterBlockDictA5Asm64K',0),'c':('encodeBetterBlockDictA5Asm64K',1),
    'd':('encodeBlockSIMDPhrasesAsm',0)})}
# What the registers of these are called, in the order in which each shape first has them, so that one proof goes through all shapes. They also use slots.
NAMES={('Phrase','amd64'):'cx g12 r8 r9 r10 si bx r11',('Phrase','arm64','a'):'f0 f1 r8 r9 r10 cx t2 si bx r11 t1',('Phrase','arm64','b'):'cx f1 r8 r9 r10 t2 si bx r11 t1',
  ('Phrase','arm64','c'):'f1 r8 r9 r10 cx t2 si bx r11 t1',('Phrase','amd64','d'):'r9 g12 r8 r10 cx si bx r11',('Phrase','amd64','e'):'r9 g12 r8 r10 cx si bx t1 r11',
  ('Phrase','arm64','d'):'r9 f1 r8 r10 cx t2 si bx r11 t1',('Phrase','arm64','e'):'r9 f1 r8 r10 cx t2 si bx f0 r11 t1',('Cost','amd64'):'cx g12 r8 di r9',('Cost','arm64','a'):'r8 di r9 f1 f4',('Cost','arm64','b'):'f0 f1 r8 di r9 f4',
  ('Cost','arm64','c'):'r8 di r9 f1',('Cost','arm64','d'):'f0 f1 r8 di r9'}
REGS='ax bx cx dx si di r8 r9 r10 r11 r12 r13 r14 r15 bp t1 t2 f0 f1 f2 f3 f4'.split()
REG=re.compile(r'(?<![\w.])\.('+'|'.join(REGS)+r')\b')
SLOT=re.compile(r'\(\.g (\d+)\)|'+REG.pattern)
def regs(q): return ['g'+m[1] if m[1] else m[2] for m in SLOT.finditer(q)]
def reg(x): return f'(.g {x[1:]})' if x[0]=='g' else '.'+x

class Fn:
    def __init__(s,arch,path,fn):
        simd='SIMD' in fn; A=simd_book(arch,fn) if simd else dict(amd64=Amd64,arm64=Arm64)[arch]()
        if arch=='arm64' and (m:=re.fullmatch(r'encode(Better)?Block(Dict[AB]5)Asm\w*',fn)): A.slot=LOW[(m[1] or '')+m[2]]
        B,s.order=parse(path,fn,() if simd else KIND,{'entry':'book'} if simd else {}); s.B={l:lines(A,b) for l,b in B.items()}; n=0; s.args={}
        for l in list(s.order):   # the comparison with a phrase starts inside a block, where its number is made
            k=next((i for i,x in enumerate(s.B[l]) if x.startswith('.i (.avx2 (.xorl')),None)
            if k is not None:
                n+=1; q=f'phrase_{n}'; b='\n'.join(s.B[l][k:]); s.args[q]=re.findall(r'\(\.p \d+\)',b); assert len({*s.args[q]})==2==len(s.args[q])
                s.B[q]=b.replace(s.args[q][0],'(.p d)').replace(s.args[q][1],'(.p k)').split('\n'); assert s.B[l][k-1].endswith(' 48)')
                s.B[l]=s.B[l][:k-1]+[s.B[l][k-1][:-4]+' (48))',f'.jmp .{q}'];   # not one of the numbers that depend on the size
                s.order.insert(s.order.index(l)+1,q)
    def out(s,l): return [x.split()[-1][1:] for x in s.B[l] if x.startswith(('.jcc','.jmp'))]
    def region(s,start,k):
        """The blocks from `start` up to the first label that is the only way out of them. A repeat ends with its shortest form."""
        i=s.order.index(start)
        if k in PHRASE:   # these have the blocks up to the next routine or the end of the cost, and a comparison has two ends
            j=next(j for j in range(i+1,len(s.order)) if re.fullmatch(PHRASE[k],s.order[j])); R=s.order[i:j]
            X={t for l in R for t in s.out(l)}-set(R); assert s.order[j] in X and len(X)==1+(k=='phrase'),(start,X)
            return R,(*(X-{s.order[j]}),s.order[j]) if k=='phrase' else s.order[j]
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
        if m and m[1]=='phrase': k='phrase'
        if m and m[1]=='dictb5_check_eq': k='cost'
        if not k or l in done: continue
        R,x=F.region(l,k); done|=set(R)
        n=[l] if k in PHRASE else [m[1] for q in R if (m:=re.fullmatch(KIND[k],q))]; assert len(n)==1,(fn,l,k,n)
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

ENDS=('none','eq')
def ends(x): return x if isinstance(x,tuple) else (x,)
def short(l,name):
    if m:=re.fullmatch(r'dictb5_(?:check|cost)_(\w+?)_\d+',l): return m[1]
    return re.sub(r'_?'+re.escape(name)+'_?','_',l).strip('_')
def unify(T,R,F):
    """Matches the blocks `R` of `F` with the routine `T`, which is (labels, exit, blocks). Returns the renaming of the registers and of
    the labels, or None."""
    (tl,tx,tb),(rl,rx)=T,R
    if len(tl)!=len(rl): return None
    lab=dict(zip(tl,rl))|dict(zip(ends(tx),ends(rx))); reg={}
    for a,b in zip(tl,rl):
        if len(tb[a])!=len(F.B[b]): return None
        for p,q in zip(tb[a],F.B[b]):
            if p.startswith(('.jcc','.jmp')):
                p,_,x=p.rpartition(' '); q,_,y=q.rpartition(' ')
                if lab.get(x[1:])!=y[1:]: return None
            if SLOT.sub('?',p)!=SLOT.sub('?',q): return None
            for x,y in zip(regs(p),regs(q)):
                if reg.setdefault(x,y)!=y: return None
    if len(set(reg.values()))!=len(reg): return None
    every=REGS+sorted({r for r in [*reg,*reg.values()] if r not in REGS})
    free=[r for r in every if r not in reg.values()]; left=[r for r in every if r not in reg]
    for r in list(left):
        if r in free: reg[r]=r; free.remove(r); left.remove(r)
    reg|=dict(zip(left,free)); return reg

ARCH=('amd64','arm64')
# avo gives the encoders that are only for blocks with a dictionary four registers in another order, and the shift for the dictionary's tables one that
# depends on the architecture. They are printed with the names that the others have, and with that shift in `g 0`.
TURN={'.si':'.bx','.cx':'.si','.dx':'.cx','.bx':'.dx'}
# Those with a phrase book have more slots, and the two architectures share them out in their own ways. By these names the slots are, from `g 0` on: the shift,
# whether the block needs the phrase book, and of an entry its number, its length, what it saves, the offset of a match and the literals before; then what the table of
# phrases has for the position, and the position.
def named(x): return re.sub(r'^\.g(\d+)$',r'(.g \1)','.'+x)
def pairs(s): return {named(q.split(':')[0]):named(q.split(':')[1]) for q in s.split()}
BOOK={('amd64','A5'):'g0:g1 g1:g2 g2:g3 g3:g4 g4:g5 g5:g6 g6:g7 g7:g8 g8:g0',('amd64','B5'):'r10:r11 r11:r10',
      ('arm64','A5'):'g3:f0 bp:f1 g8:f4 g7:g1 g6:g2 g5:g3 f4:g4 g1:g5 g2:g6 f0:g7 g4:g8 f1:bp',
      ('arm64','B5'):'g3:f0 bp:f1 g9:f4 g7:g1 g6:g2 g5:g3 f4:g4 g1:g5 g2:g6 f3:g7 g4:g8 f1:bp g8:g0 g0:g9 f0:f3 r10:r11 r11:r10',
      ('amd64','BetterA5'):'g0:g1 g1:g2 g2:g3 g3:g4 g4:g5 g5:g6 g6:g7 g7:g8 g8:g9 g9:g10 g10:g0 di:r11 r9:di r10:r9 r11:r10',('amd64','BetterB5'):'',
      ('arm64','BetterA5'):'f4:f1 g4:f0 g1:f4 f0:g4 f1:bp bp:g1 g12:g3 g3:g6 g8:g7 g7:g8 g6:g9 g5:g10 g9:g12 g0:g5 g10:g0 di:r11 r9:di r10:r9 r11:r10',
      ('arm64','BetterA5','Asm64K'):'g4:g6 g1:g4 f0:f1 f1:f0 bp:g1 g12:g3 g3:g2 g2:bp g8:g7 g7:g8 g6:g9 g5:g10 g9:g12 g0:g5 g10:g0 di:r11 r9:di r10:r9 r11:r10',
      ('arm64','BetterB5'):'f4:f1 bp:f0 g1:f4 g4:g0 g14:g1 g12:g3 f0:g4 g3:g6 g8:g7 g7:g8 g6:g9 g5:g10 f1:bp g0:g5 g9:g12 g10:g14'}
def turns(a,fn):
    if m:=re.search('(Better|)BlockDict([AB]5)(.*)',fn): return TURN|pairs(BOOK.get((a,m[1]+m[2],m[3])) or BOOK[a,m[1]+m[2]])
    if a=='amd64': return TURN
    return TURN|({'.f4':'(.g 0)','(.g 1)':'.f4','(.g 0)':'(.g 1)'} if 'Better' in fn else {'(.g 1)':'(.g 0)','(.g 0)':'(.g 1)'})
def turned(a,fn,q): T=turns(a,fn); return re.sub(r'\(\.g \d+\)|(?<![\w.])\.\w+\b',lambda m:T.get(m[0],m[0]),q)
def load(paths,fns):
    for p in paths: comments(p,fns)
    FF={}
    for fn in fns:
        for a,p in zip(ARCH,paths):
            F=Fn(a,p,fn)
            if 'BlockDict' in fn: F.B={l:[turned(a,fn,q) for q in b] for l,b in F.B.items()}
            F.sites=sites(p,fn,F); FF[fn,a]=F
    return FF
def routine(FF,name,sh):
    k=ROUTINES[name][0]; fn,i=ROUTINES[name][1][sh]; T={}
    for a in ARCH:
        F=FF[fn,a]; _,n,R,x=[s for s in F.sites if s[0]==k][i]
        E='exit' if not isinstance(x,tuple) else ENDS
        f=lambda l:dict(zip(ends(x),ends(E)))[l] if l in ends(x) else 'start' if l==R[0] else short(l,n).replace(f'mid{n}','mid')
        T[a]=([f(l) for l in R],E,{f(l):[re.sub(r'\.(\w+)$',lambda m:'.'+f(m[1]),q) if q.startswith(('.jcc','.jmp')) else q for q in F.B[l]] for l in R})
    return T
def canon(T,B,name,a,sh=None):
    """The routine `T` with its registers named as in the first shape, `B`: by the blocks that both have, or for a copy by what is in them."""
    if N:=NAMES.get((name,a,sh)) or NAMES.get((name,a)):
        used=[]; [used.append(x) for l in T[0] for q in T[2][l] for x in regs(q) if x not in used]; to=dict(zip(used,N.split(),strict=True))
        return T[0],T[1],{l:[SLOT.sub(lambda m:reg(to[regs(m[0])[0]]),q) for q in b] for l,b in T[2].items()}
    ren={}
    if name=='Copy':
        find=lambda rx:next(m[1] for b in T[2].values() for q in b if (m:=re.search(rx,q)))
        ren={find(r'\.cmp \.d \.(\w+) \(\.i 1024'):'si',find(r'\.cmp \.d \.(\w+) \(\.i 19\)'):'r11',find(r'\.st . ⟨\.(\w+),'):'cx'}
    else:
        for l in sorted(T[2],key=lambda l:('loop' not in l,'long' not in l,'move_' in l)):   # what the loops use matters most
            b,c=T[2][l],B[2].get(l,[])
            if [REG.sub('?',q) for q in b]==[REG.sub('?',q) for q in c]:
                new=dict(ren); ok=all(new.setdefault(x,y)==y for q,w in zip(b,c) for x,y in zip(REG.findall(q),REG.findall(w)))
                if ok and len(set(new.values()))==len(new): ren=new
    assert len(set(ren.values()))==len(ren)
    used=[]; [used.append(x) for b in T[2].values() for q in b for x in REG.findall(q) if x not in used]
    for x in used:
        if x[0]=='t': assert ren.setdefault(x,x)==x
    left=[x for x in used if x not in ren]; free=[x for x in ('di r10 r11 r12 r13 r14' if name!='LitEnd' else 'r8 r9 r10 r11').split() if x not in ren.values()]
    ren|=dict(zip(left,free,strict=False)); assert all(x in ren for x in used)
    return T[0],T[1],{l:[REG.sub(lambda m:'.'+ren[m[1]],q) for q in b] for l,b in T[2].items()}
def show(b): return '[\n    '+',\n    '.join(b)+']'
def union(P): r=[]; [r.append(l) for p in P for l in p if l not in r]; return r

def routines(TT):
    print('import Minlz.Embed\n/-! Generated by check/gen_encode.py from asm_amd64.s and asm_arm64.s: the routines that avo writes out in the encoders, from\n`start` to `exit`. -/\nnamespace Minlz.Encode\nopen Minlz.Asm')
    for n,TS in TT.items():
        labs=union([T[a][0] for T in TS.values() for a in ARCH]); last=ends(TS[next(iter(TS))]['amd64'][1]); labs+=last; one=len(TS)==1; A,V=(' (d k : Nat)',' d k') if n=='Phrase' else ('','')
        print(f'\nnamespace {n}\ninductive Lab\n  '+' '.join('| '+l for l in labs)+'\n  deriving Repr\ndef Lab.all : List Lab := ['+', '.join('.'+l for l in labs)+']')
        if not one: print('inductive Sh '+' '.join('| '+s for s in TS))
        of={(s,a):next(q for q in TS if TS[q][a]==TS[s][a]) for s in TS for a in ARCH}
        for s,T in TS.items():
            for a in ARCH:
                if of[s,a]!=s: continue
                print(f'def {a}{"" if one else "_"+s}{A} : Lab → List (Ln Lab)')
                for l in T[a][0]: print(f'  | .{l} => {show(T[a][2][l])}')
                if last==ENDS: print('\n'.join(f'  | .{l} => [.i (.result (.i {i})), .ret]' for i,l in enumerate(last)))
                else: print('  | .exit => [.ret]'+('\n  | _ => []' if len(T[a][0])+1<len(labs) else ''))
        if one: print('def code : Arch → Lab → List (Ln Lab) | .amd64 => amd64 | .arm64 => arm64')
        else: print(f'def code{A} : Sh → Arch → Lab → List (Ln Lab)\n  '+' '.join(f'| .{s}, .{a} => {a}_{of[s,a]}{V}' for s in TS for a in ARCH))
        if last==ENDS: print('/-- The number of each end, for `Emb2`. -/\ndef ends : Lab → Option Nat '+' '.join(f'| .{l} => some {i}' for i,l in enumerate(last))+' | _ => none')
        print(f'end {n}')
    print('\nend Minlz.Encode')

def main():
    paths,what=sys.argv[1:3],sys.argv[3]; G=GROUPS.get(what,{})
    FF=load(paths,sorted({f for _,t in ROUTINES.values() for f,_ in t.values()}|{f for v in G.values() for f in v}))
    TT={n:{s:routine(FF,n,s) for s in t} for n,(_,t) in ROUTINES.items()}
    for n,TS in TT.items():
        for t in list(TS)[n not in ('Copy','Phrase','Cost'):]: TS[t]={a:canon(TS[t][a],TS[next(iter(TS))][a],n,a,t) for a in ARCH}
    if what=='routines': return routines(TT)
    E={}; S=[]; args={}; VA=[(v,a) for v in G for a in ARCH]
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
            if k=='phrase':
                assert all(g.args[n]==F.args[n] for g in Fs); assert args.setdefault((n,v),F.args[n])==F.args[n]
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
        for (t,c),(__,*_,sh) in zip(names,S):
            q=f'{t}.{a}' if len(TT[t])==1 else f'{t}.{a}_{next(q for q in TT[t] if TT[t][q][a]==TT[t][sh[v]][a])}'
            if t=='Phrase': q+=' '+' '.join(x[4:-1] for x in args[_[0],v])
            body.append(f'  | .{c} l => ({q} l).map (.ren ({c}.ren .{v} .{a}).to {c}.to)')
        if len(mine)<len(labs): body.append('  | _ => []')
    fns=[f for v in G.values() for f in v]
    of=what.removesuffix('Book')   # those with a phrase book have the same variants as the others of their level
    print(f"""import Minlz.Encode.{'Routines' if of==what else of+'.Code'}
/-! Generated by check/gen_encode.py from asm_amd64.s and asm_arm64.s: {', '.join(fns)}.
`V` is which of the listings an encoder has, and `Par` are the numbers in it that depend on the size. -/
namespace Minlz.Encode.{what}
open Minlz.Asm
{'inductive V '+' '.join('| '+v for v in G) if of==what else f'abbrev V := {of}.V'}
inductive Lab
  {' '.join('| '+l for l in labs)}
  {' '.join(f'| {c} (l : {t}.Lab)' for t,c in names)}
  deriving Repr
def Lab.all : List Lab := [{', '.join('.'+l for l in labs)}] ++
  {' ++ '.join(f'{t}.Lab.all.dropLast{".dropLast" if t=="Phrase" else ""}.map .{c}' for t,c in names)}""")
    for (t,c),(_,n,x,m,sh) in zip(names,S):
        go=lambda x:f'.{x}' if all(x not in E[q][2] for q in VA) else f'.{names[E[VA[0]][2][x]][1]} .start'
        e=zip(ends(TT[t][next(iter(TT[t]))]['amd64'][1]),ends(x))
        print(f'/-- {n}: {t} -/\n@[reducible] def {c}.to : {t}.Lab → Lab '+' '.join(f'| .{l} => {go(y)}' for l,y in e)+f' | l => .{c} l')
        if t=='Phrase':
            for i,l in enumerate('dk'): print(f'@[reducible, rens] def {c}.{l} : V → Nat '+' '.join(f'| .{v} => {args[n,v][i][4:-1]}' for v in G))
        if len(TT[t])>1: print(f'@[reducible, rens] def {c}.sh : V → {t}.Sh '+' '.join(f'| .{v} => .{sh[v]}' for v in G))
        print(f'@[rens] def {c}.ren : V → Arch → Ren')
        for v,a in VA:
            f=lambda M:' '.join(f'| {reg(p)} => {reg(q)}' for p,q in M if p!=q)+' | r => r'
            M=sorted(m[v,a].items(),key=lambda e:(REGS.index(e[0]) if e[0] in REGS else 99,e[0]))
            by='ren_ok' if any(p[0]=='g' and p!=q for p,q in M) else 'intro r; cases r <;> rfl'
            print(f'  | .{v}, .{a} => ⟨fun {f(M)},\n      fun {f([(q,p) for p,q in M])},\n      by {by}⟩')
    P=sorted(par,key=lambda f:([r for r,_ in ROLES].index(f[0]),f))
    print('structure Par where\n  ('+' '.join(P)+' : Nat)')
    for f in fns: print(f'def {re.sub("^encode","",f)} : Par := ⟨'+', '.join(str(par[q].get(f,0)) for q in P)+'⟩')
    print('\n'.join(body)); print('def code (p : Par) : V → Arch → Lab → List (Ln Lab)\n  '+' '.join(f'| .{v}, .{a} => {a}_{v} p' for v,a in VA)+'\nvariable {p : Par} {v : V} {a : Arch}')
    for i,(t,c) in enumerate(names):
        if t=='Phrase': print(f'theorem e{i} : Emb2 ({t}.code ({c}.d v) ({c}.k v) ({c}.sh v) a) (code p v a) {c}.to ({c}.ren v a) {t}.ends := by cases v <;> cases a <;> emb2'); continue
        print(f'theorem e{i} : Emb ({t}.code {f"({c}.sh v) " if len(TT[t])>1 else ""}a) (code p v a) {c}.to ({c}.ren v a) .exit := by cases v <;> cases a <;> emb')
    print(f'end Minlz.Encode.{what}')
if __name__=="__main__": main()
