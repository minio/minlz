#!/usr/bin/env python3
"""Prints the loops that run the operations of SIMD blocks, from asm_amd64.s or decode-simd-batch_arm64.s, as Lean data, in the
terms of Minlz/Machine.lean: one step for each instruction, and a jump where a block runs into the next. Refuses what it does not
know. check.py compares what is printed with the machine code that Go links.

Usage: gen_simd.py AVX2 asm_amd64.s | gen_simd.py AVX512 asm_amd64.s | gen_simd.py NEON decode-simd-batch_arm64.s decode-simd.go"""
import os,re,sys
sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
from asm import Amd64,Arm64,Avx512,fields,flatten,lines,parse
FLAGS=[(f,d) for f in(0,1) for d in(0,1)]
ARGS=lambda flat:('dst','lits','tok','ll','offc','raw','esc','n')+(('pos',) if flat else ())+('st',)
# The loops that check the room themselves take slices and Go's record of the chunk, and return a number.
ARGS512=lambda flat:tuple(x for a in ARGS(flat) for x in((a,'nraw') if a=='raw' else (a,)))
RUN=(('dst_base','dst_len','dst_cap','lits_base','lits_len','lits_cap','c','k0','st'),('ret',))
# Each kind of loop: the architecture, its tables, and its functions with their flags.
KINDS=dict(
  AVX2=(Amd64,('simdOffTab','simdPatternTab'),[((r,f,d,e),f'simd{("Exec","Run")[r]}{"Flat"*f}{"Delta"*d}AVX2{"" if e else "NoEsc"}') for r in(0,1) for f,d in FLAGS for e in(0,1)]),
  AVX512=(Avx512,('simdOffTab','simdPermTab','simdLowByteTab','simdIotaTab'),[((r,f,d,e),f'simd{("Exec","Run")[r]}{"Flat"*f}{"Delta"*d}AVX512{("NoEsc","","Esc")[e]}') for r in(0,1) for f,d in FLAGS for e in(0,1,2)]),
  NEON=(Arm64,('simdOffTabNEON','simdPermTabNEON'),[((r,f,d),f'simd{("ExecBatch","Run")[r]}{"Flat"*f}{"Delta"*d}NEON') for r in(0,1) for f,d in FLAGS]))

# The batched loops write out an operation nine times: for each of eight that they read together, and for the last ones.
def parts(B,order):
    """Names the blocks of operation `i` by what they do and `i`, and gives an operation a block `op` where it begins."""
    ren=lambda l:'opt' if l=='tailloop' else l
    B={ren(l):[(o,[ren(x) for x in a]) for o,a in b] for l,b in B.items()}; r=[]
    for l in map(ren,order):
        r.append(l); i=0 if l=='batch' else int(l[-1])+1 if re.fullmatch('next[0-6]',l) else None
        if i is not None:
            n=0 if i==0 else 1; assert n==0 or B[l][0][0]=='ADD'
            B[f'op{i}']=B[l][n:]; B[l]=B[l][:n]+[('JMP',[f'op{i}'])]; r.append(f'op{i}')
    return B,r
OP=re.compile(r'\.([a-z]+)([0-7t])\b')
def merge(C):
    """One block for the operations `C`, which are 2 apart: numbers that differ are 16 apart, as each operation takes a byte."""
    T=[re.split(r'(\d+)',c) for c in C]; assert len({len(t) for t in T})==1
    out=''
    for x in zip(*T):
        if len(set(x))==1: out+=x[0]; continue
        v=[int(y) for y in x]; assert len(v)==4 and v==[v[0]+16*j for j in range(4)],x
        out+=f'({v[0]} + 16 * i.val)'
    return out
def batched(L,order,fns,names):
    """The listing with `O`, which says which operation it is."""
    show=lambda c:'['+',\n      '.join(c)+']'
    fam=[]; one=[]
    for l in order:
        m=re.fullmatch(r'([a-z]+)([0-7t])',l) if l!='next' else None
        if m and all(m[1]+j in order for j in '01234567t'): m[1] in fam or fam.append(m[1])
        else: one.append(l)
    ctor=lambda j:'t' if j=='t' else f'{"eo"[int(j)%2]} {int(j)//2}'
    def code(k,l,own=None):
        r=[]
        for x in L[k].get(l,()):
            def f(m):
                if m[1] not in fam: return m[0]
                if own is None: return f'(.{m[1]} (.{ctor(m[2])}))' if m[2]!='t' else f'(.{m[1]} .t)'
                if m[2]==own: return f'(.{m[1]} ○)'
                assert l==f'next{own}' and m[1]=='op' and int(m[2])==int(own)+1; return '○.after'
            if own=='7' and l=='next7' and x=='.jmp .loop': r.append('.jmp ○.after'); continue
            r.append(OP.sub(f,x))
        return show(r)
    print("""/-- Which operation: number `2 * i` or `2 * i + 1` of eight, or one of the last. -/
inductive O | e (i : Fin 4) | o (i : Fin 4) | t
  deriving Repr, DecidableEq
def O.all : List O := [.e 0, .o 0, .e 1, .o 1, .e 2, .o 2, .e 3, .o 3, .t]
inductive Lab
  """+' '.join('| '+l for l in one)+' '+' '.join(f'| {l} (o : O)' for l in fam)+"""
  deriving Repr
def Lab.all : List Lab := ["""+', '.join('.'+l for l in one)+'] ++ O.all.flatMap fun o => ['+', '.join(f'.{l} o' for l in fam)+"""]
/-- What follows an operation of eight. -/
def O.after : O → Lab
  | .e i => .op (.o i)
  | .o i => if h : i.val < 3 then .op (.e ⟨i.val + 1, by omega⟩) else .loop
  | .t => .op .t""")
    print(f'def code ({" ".join(names)} : Bool) : Lab → List (Ln Lab)')
    n=len(names); b=lambda x:'true' if x else 'false'
    def flags(V):
        """The flags that matter, and a value for each choice of them."""
        use=[i for i in range(n) if any(V[k]!=V[k[:i]+(1-k[i],)+k[i+1:]] for k,_ in fns)]
        return use,{tuple(k[i] for i in use):V[k] for k,_ in fns}
    for l in one:
        use,V=flags({k:code(k,l) for k,_ in fns})
        if not use: print(f'  | .{l} => '+V[()]); continue
        print(f'  | .{l} => match '+', '.join(names[i] for i in use)+' with')
        for q,c in V.items(): print('    | '+', '.join(map(b,q))+' => '+c)
    for l in fam:
        A={}
        for k,_ in fns:
            e,o=(merge([code(k,f'{l}{j}',str(j)) for j in J]) for J in((0,2,4,6),(1,3,5,7))); A[k]=(e,o,code(k,l+'t','t'))
        same=all(x[0]==x[1]==x[2] for x in A.values())
        use,V=flags(A)
        if same and not use: print(f'  | .{l} o => '+V[()][0].replace('○','o')); continue
        print(f'  | .{l} o => match '+', '.join([names[i] for i in use]+['o']*(not same))+' with')
        for q,c in V.items():
            if same: print('    | '+', '.join(map(b,q))+' => '+c[0].replace('○','o')); continue
            for p,x in zip(('(.e i)','(.o i)','.t'),c): print('    | '+', '.join([*map(b,q),p])+' => '+x.replace('○.after','(O'+p.strip('()')+').after' if p!='.t' else 'O.t.after').replace('○',p))
def main():
    kind,path=sys.argv[1:3]; A,tabs,fns=KINDS[kind]; ns='AVX512' if kind=='AVX512' else A.__name__.upper()
    L={}; order=[]; F=fields(sys.argv[3],'simdChunk') if kind=='NEON' else {}
    for k,fn in fns:
        B,o=parse(path,fn)
        if kind=='NEON': B,o=parts(flatten(B,F),o)
        arr=40 if k[-1]<2 else 72
        a=(A(arr,RUN[0],None,tabs,RUN[1]) if k[0] else A.ups(arr,('ll','offc','raw','nraw'),ARGS512(k[1]),'esc',tabs)) if kind=='AVX512' else A(RUN[0],None,tabs,RUN[1]) if k[0] else A(ARGS(k[1]),'esc',tabs)
        L[k]={l:lines(a,B[l]) for l in o}
        order+=[l for l in o if l not in order]
    b=lambda x:'true' if x else 'false'
    n=len(fns[0][0]); names=dict(AVX2='run flat delta esc',NEON='run flat delta',AVX512='run flat delta esc')[kind].split()
    print(f"""import Minlz.Machine
/-! Generated by check/gen_simd.py from {os.path.basename(path)}: {', '.join(f for _,f in fns)}. One step for each instruction, and a
jump where a block runs into the next. Blocks that are the same in several functions are printed once. -/
namespace Minlz.Simd.{ns}
open Minlz.Asm""")
    if kind=='NEON': print('set_option linter.unusedVariables false'); batched(L,order,fns,names); print(f'end Minlz.Simd.{ns}'); return
    print(f"""inductive Lab
  {' '.join('| '+l for l in order)}
  deriving Repr
def Lab.all : List Lab := [{', '.join('.'+l for l in order)}]""")
    if kind=='AVX512': print("/-- Whether the operations have escapes: none has, a loop that is for few of them, and one for many. -/\ninductive Esc | no | few | many\n  deriving Repr, DecidableEq")
    show1=lambda i,x:('.no','.few','.many')[x] if kind=='AVX512' and i==3 else b(x)
    print(f'def code ({" ".join(names)} : Bool) : Lab → List (Ln Lab)' if kind!='AVX512' else 'def code (run flat delta : Bool) (esc : Esc) : Lab → List (Ln Lab)')
    for l in order:
        V={}
        for k,_ in fns: V.setdefault(tuple(L[k].get(l,())),[]).append(k)
        show=lambda c:'['+',\n      '.join(c)+']'
        if len(V)==1: print(f'  | .{l} => '+show(next(iter(V)))); continue
        # The flags that matter.
        use=[i for i in range(n) if any(L[k].get(l,[])!=L[q].get(l,[]) for k,_ in fns for q,_ in fns if k[:i]+k[i+1:]==q[:i]+q[i+1:])]
        done=set(); print(f'  | .{l} => match '+', '.join(names[i] for i in use)+' with')
        for k,_ in fns:
            q=tuple(k[i] for i in use)
            if q in done: continue
            done.add(q); print('    | '+', '.join(show1(i,x) for i,x in zip(use,q))+' => '+show(L[k].get(l,())))
    print(f'end Minlz.Simd.{ns}')
main()
