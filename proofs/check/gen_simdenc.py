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
from asm import Amd64,Arm64,lines,parse,simd_book
import gen_encode

LAB={}
LEVELS={'fast':'Fast','mid':'','better':'Better'}; SIZES={'w4':'','w2':'64K'}; ARCH=('amd64','arm64')
# The encoders that also look into the tables of a dictionary. All of their sizes have one listing: the numbers that depend on the size are functions of `Z`.
DICT={'dmid':'','dbetter':'Better'}; ZS={'k64':'64K','k16':'16K','k4':'4K','k1':'1K'}; ALL=[*LEVELS,*DICT]
NUMS={'dmid':{'mul':None,'pre':None,'hash':None},'dbetter':{'tab2':None,'hash1':None,'hash2':None}}
# The encoders with a phrase book, by the level that each has besides it. Their numbers that depend on the size are those of that level.
BOOK={'pfast':'fast','pmid':'mid','pbetter':'better','pdmid':'dmid','pdbetter':'dbetter'}
base=lambda L:BOOK.get(L,L)
sized=lambda L:base(L) in DICT
EVERY=[*LEVELS,*DICT,*BOOK]
def fn(L,v):
    if L in BOOK: return re.sub('Asm(?!.*Asm)','PhrasesAsm',fn(BOOK[L],v))
    return f'encode{DICT[L]}BlockSIMDDictBAsm{ZS[v]}' if L in DICT else f'encode{LEVELS[L]}BlockSIMDAsm{SIZES[v]}'
# These have some registers in another order than the encoders without a dictionary. `code` has the names that the others have.
TURN={'dmid':{'.cx':'.r9','.r8':'.cx','.r9':'.r8'},'dbetter':{'.cx':'.r11','.r8':'.si','.r9':'.di','.r10':'.cx','.r11':'.r12','.r12':'.r8','.si':'.r9','.di':'.r10'}}
# Where a site of `Fits` has the number of literals, the length of the match and its offset, if not in r9, r10 and r8, which is where the routine has them. `Mtch` has the token in cx instead of the
# number of literals.
AT={('Fits',L,'post'):('.r10','.r9','.r8') for L in LEVELS}|{('Fits','dmid','copy'):('.r10','.r11','.r8'),('Fits','dbetter','rep'):('.r11','.r9','.r12')}
AT|={('Mtch',L,c):({'dmid':'.r9','dbetter':'.r11'}.get(L,'.cx'),*AT.get(('Fits',L,c),('','.r10','.r8'))[1:]) for L in ALL for c in('copy','post','rep')}
AT|={('Mtch',L,'post'):('.cx','.r9','.r8') for L in('pfast','pmid','pdmid')}|{('Fits','pfast','copy'):('.r9','.r11','.r8')}
# arm64's shape of `Offs` for them has two of its own registers in other places.
AT|={('Offs',L,c):{'.r10':'.cx','.cx':'.r11'} for L in BOOK if L!='pfast' for c in('copy','post')}
TURN|={L:{'.ax':'.bx','.dx':'.ax','.si':'.dx'}|({'.bx':'.r9','.di':'.r10','.r8':'.si','.r9':'.di','.r10':'.cx','.r13':'.r8','.cx':'.r13'} if 'better' in L else {'.bx':'.si','.r8':'.cx','.r10':'.r8','.cx':'.r10'}) for L in BOOK}
REGS=[f'.{r}' for r in 'ax bx cx dx si di r8 r9 r10 r11 r12 r13 r14 r15 bp t1 t2 f0 f1 f2 f3 f4'.split()]+[f'(.g {i})' for i in range(26)]
REG=re.compile(r'(?<![\w.])(\.(?:ax|bx|cx|dx|si|di|r8|r9|r10|r11|r12|r13|r14|r15|bp|t1|t2|f0|f1|f2|f3|f4)\b|\(\.g \d+\))')
ren=lambda M,x:REG.sub(lambda m:M[m[1]],x)
# Where each level has the slots: litLimit nextEmit repSrc nTok ll offc raw lits nacc ov acc, which `code` has in `slots`.
slots=[f'.f{i}' for i in range(5)]+[f'(.g {i})' for i in range(7)]
HOME={'mid':'8 R20 R23 R19 R24 R25 R26 R17 R21 R22 88','fast':'8 R20 R22 R19 R23 R24 R25 R26 R21 80 R17','better':'8 R20 R21 R19 R22 R26 R17 R23 R25 R24 88'}
HOME5={'mid':'.bp .f3 (.g 4) .f2 .f1 48 .f4 (.g 1) .f0 (.g 3) (.g 2)','fast':'.bp .f3 (.g 3) .f2 .f1 (.g 4) .f4 (.g 1) .f0 80 (.g 2)','better':'.bp .f2 (.g 1) .f3 .f0 48 (.g 2) .f1 .f4 (.g 4) (.g 3)'}
def homes(L):
    if L in BOOK:   # and slots for an entry, `g 6` to `g 19`, in the order in which amd64 has them
        d='d' in BOOK[L][:1]; s=lambda i:f'(.g {29+d-i})'
        h=HOME5[BOOK[L][d:]].replace('(.g ','(.g_').split(); return perm(dict(zip([s(int(o)//8) if o.isdigit() else o.replace('_',' ') for o in h],slots))|{s(i):f'(.g {i-6})' for i in range(12,25+d)})
    L=L[1:] if L in DICT else L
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
        if b in('match_back','match_back_end','rep_back','rep_back_end','near','five','short','post_found'): assert len(ls)==1; ctx=('',)
        elif b in('exit0_0','exit1_1','exit1_0','exit3_0'): assert len(ls)==1; new[ls[0]]={'exit0_0':'done','exit1_1':'full1','exit1_0':'full0','exit3_0':'slow_rep'}[b]; continue
        elif len(ls)==1: ctx=('copy',)
        else: ctx={2:two,3:('copy','post','rep')}[len(ls)]
        for l,c in zip(ls,ctx): new[l]=({'exit2_1':'slow','exit2_0':'slow'}.get(b,b)+'_'+c).strip('_')+('_offset' if b=='short' else '')
    assert len(set(new.values()))==len(new),new
    return new

# Where an encoder looks for an entry: at the search's position (the better levels in two tables), at the start of a match, right behind a match, and there if no match is.
def looks(L): return ('search','search2','copy','copy2') if 'better' in L else ('search','copy','post','none')
def rename5(L,B,order):
    """The same with a phrase book. `ent` is the copy for the literals of an entry, which is in another place at the better levels."""
    ent=['book']
    for l in ent: ent+=[q for _,a in B[l] for q in a[-1:] if re.fullmatch(r'(index_loop|indexed|lits_long|lits_loop|lits_last|lits_done)_\d+',q) and q not in ent]
    N={l:re.sub(r'_\d+$','_ent',l) for l in ent}; P=looks(L); M=[q for q in P if q[-1]!='2']; two=[q for q in P if q[-1]=='2']
    new={'dictb5_check_long':('look_long',P),'dictb5_check_loop':('look_loop',P),'dictb5_check_eq':('cost',P),'dictb5_cost_unfused':('cost_unfused',P),'dictb5_cost_lits':('cost_lits',P),
      'dictb5_cost':('keep',P),'dictb5_check_take':('take',two),'probe_next':('looked',P),'probe_lose':('lose',M),'entry_short':('gain',[q for q in M if q in('copy','post')]),
      'probe_closed':('closed',[q for q in M if q in('copy','post')]),'exit4':('exit4',None)}; n={}
    for l in order:
        b=re.sub(r'(_\d+)+$','',l)
        if l in N or b not in new: continue
        k,cs=new[b]; n[b]=n.get(b,0)+1; N[l]=k if cs is None else f'{k}_{cs[n[b]-1]}'
    for b,(k,cs) in new.items(): assert n.get(b,0)==(1 if cs is None else len(cs)),(L,b,n)
    N|=rename([l for l in order if l not in N]); assert len(set(N.values()))==len(N); return N
class Fn:
    def __init__(s,a,path,L,v):
        """The encoder for level `L` and size `v`, or for all sizes at once if there is a dictionary."""
        ps=('st','src_base','src_len','_','tab')+(('maxOff4','maxOff5') if 'better' in L else ())+(('dt_base','dt_len','_','dts_base','dts_len')[:5 if 'better' in L else 2] if L in DICT else ())
        A=simd_book(a,fn(L,v or 'k64')) if L in BOOK else dict(amd64=Amd64,arm64=Arm64)[a](ps); M=homes(L) if a=='arm64' else {r:r for r in REGS}; r=[]
        for z in ZS if base(L) in DICT else [v]:
            B,order=parse(path,fn(L,z),names={'entry':'book'} if L in BOOK else {}); N=rename5(L,B,order) if L in BOOK else rename(order)
            lab=lambda x:re.sub(r'\.(\w+)$',lambda m:'.'+N[m[1]],x) if x.startswith(('.jcc','.jmp')) else x
            r.append(({N[l]:[ren(M,lab(x)) for x in lines(A,b)] for l,b in B.items()},[N[l] for l in order]))
        s.B,s.order=r[0]; assert all(o==s.order for _,o in r)
        if base(L) in DICT: s.B={l:[s.merge(base(L),x) for x in zip(*(b[l] for b,_ in r),strict=True)] for l in s.order}
        for l in list(s.order):   # the comparison with a phrase starts inside a block, where its number is made
            i=next((i for i,x in enumerate(s.B[l]) if x.startswith('.i (.avx2 (.xorl')),None)
            if i is not None: s.split(l,i,'look_'+next(x.split('.looked_')[1] for x in s.B[l][i:] if '.looked_' in x))
        s.cut(a); T={r:r for r in REGS}|TURN.get(L,{}); s.M={p:T[q] for p,q in M.items()}; s.B={l:[ren(T,x) for x in b] for l,b in s.B.items()}
    def merge(s,L,x):
        """An instruction that has another number for each size."""
        if len(set(x))==1: return x[0]
        k=[re.findall(r'\d+',q) for q in x]; i,=[i for i,t in enumerate(zip(*k,strict=True)) if len(set(t))>1]; t=tuple(q[i] for q in k)
        n=next(n for n,u in NUMS[L].items() if u in(None,t)); NUMS[L][n]=t
        out={(m:=list(re.finditer(r'\d+',q))[i]) and q[:m.start()]+'z.'+n+q[m.end():] for q in x}; r,=out; return r
    def split(s,l,i,n):
        """Cuts the block `l` before its instruction `i`. The rest is block `n`."""
        assert n not in s.B,n
        s.B[n]=s.B[l][i:]; s.B[l]=s.B[l][:i]+[f'.jmp .{n}']; s.order.insert(s.order.index(l)+1,n)
    def find(s,l,p):
        b=s.B[l]; r=[i for i in range(len(b)-1) if p(b[i],b[i+1])]; return r[0] if r else None
    def cut(s,a):
        amd=a=='amd64'; F=re.fullmatch
        if 'book' in s.B:
            l='indexed_ent' if 'indexed_ent' in s.B else 'book'; s.split(l,s.find(l,lambda x,y:F(r'\.i \(\.mov \.q \.\w+ \(\.i 33\)\)',x)),'lits_ent')
            assert F(r'\.i \(\.add \.q \(\.g 2\) \(\.g 2\) \(\.r \S+\)\)',s.B['lits_done_ent'][0]); s.split('lits_done_ent',1,'join_ent')
        for c in('copy','post','rep'):
            if 'ext_end_'+c not in s.B: continue
            l=next(q+c for q in('indexed_','closed_','ext_end_') if q+c in s.B)
            i=s.find(l,lambda x,y:(F(r'\.i \(\.mov \.q (\S+) \(\.r \.(ax|cx|bx|r8|r10)\)\)',x) and F(r'\.i \(\.subs (\S+) \1 \(\.r \.(f1|cx|r8|r10)\)\)',y)) if amd else F(r'\.i \(\.sub \S+ \.(ax|cx|bx|r8|r10) \(\.r \.(f1|cx|r8|r10)\)\)',x)); s.split(l,i,'fits_'+c)
            l='one_op_'+c
            if c!='rep':
                i=s.find(l,lambda x,y:F(r'\.i \(\.mov \.q \.cx \(\.r \S+\)\)',x) and y=='.i (.shr .q .cx .cx 3)' if amd else F(r'\.i \(\.shr \.q \.cx \S+ 3\)',x)); assert i==0
                i=s.find(l,lambda x,y:x.startswith('.i (.mov .q (.g 3) ')); n='lits_'+c if c=='copy' else 'join_'+c; s.split(l,i+1,n)
            if c!='post':
                if c=='rep': s.B['lits_rep']=s.B.pop(l); s.order[s.order.index(l)]='lits_rep'; [s.B.__setitem__(q,[x.replace('.one_op_rep','.lits_rep') for x in b]) for q,b in s.B.items()]
                assert F(r'\.i \(\.mov \.q \.\w+ \(\.i 33\)\)',s.B['lits_'+c][0])
                l='lits_done_'+c; assert F(r'\.i \(\.add \.q \(\.g 2\) \(\.g 2\) \(\.r \S+\)\)',s.B[l][0]); s.split(l,1,'join_'+c)
            i=s.find('join_'+c,lambda x,y:F(r'\.i \(\.cmp \.q \S+ \(\.i 32\)\)',x) and y=='.jcc .a .match_long_'+c); s.split('join_'+c,i,'mtch_'+c)
            i=s.find('match_tok_'+c,lambda x,y:F(r'\.jcc \.e \.full\d',x)); s.split('match_tok_'+c,i+1,'next_'+c)
    def out(s,l): return [x.split()[-1][1:] for x in s.B[l] if x.startswith(('.jcc','.jmp'))]

# The routines: where they begin, and where they go on. What is in between belongs to them.
SITES={'Ext':('ext_check_{}',['ext_end_{}']),'MBack':('match_back',['match_back_end']),'RBack':('rep_back',['rep_back_end']),
  'Fits':('fits_{}',['one_op_{}|lits_{}','slow_{}']),'Offs':('one_op_{}',['lits_{}|join_{}']),'Lits':('lits_{}',['join_{}']),'Mtch':('mtch_{}',['next_{}','full1|full0'])}
# The comparison with a phrase and the cost of an entry are routines of Encode/Routines.lean, whose shapes gen_encode.py prints.
LOOKS={'Phrase':('look_{}',['looked_{}','cost_{}']),'Cost':('cost_{}',['keep_{}'])}; P=('search','search2','copy','copy2','post','none')
def shapes(paths):
    E=gen_encode; FF=E.load(paths,sorted({f for t in LOOKS for f,_ in E.ROUTINES[t][1].values()})); T={}
    for t in LOOKS:
        for s in E.ROUTINES[t][1]:
            R=E.routine(FF,t,s)
            for a in ARCH:
                c=E.canon(R[a],None,t,a,s); x=dict(zip(E.ends(c[1]),('x0','x1')))
                T.setdefault((t,a),{})[s]=('start',{l:[re.sub(r'\.(\w+)$',lambda m:'.'+x.get(m[1],m[1]),q) if q.startswith(('.jcc','.jmp')) else q for q in b] for l,b in c[2].items()})
    return T
def look_sites(F,L,a,T):
    """Each of these in `F`: what it is, its shape, the renaming, where it goes on, and the numbers of its arguments."""
    r=[]
    for c in looks(L):
        for t,(b,xs) in LOOKS.items():
            b,xs=b.format(c),[x.format(c) for x in xs]; ps=()
            if t=='Phrase':
                ps=re.findall(r'\(\.p (\d+)\)',' '.join(F.B[b])); assert len(ps)==2
                F.B[b]=[q.replace(f'(.p {ps[0]})','(.p d)').replace(f'(.p {ps[1]})','(.p k)') for q in F.B[b]]
            s,m=next((s,m) for s,t0 in T[t,a].items() if (m:=unify(t0,None,F,b,xs))); r.append((t,c,s,m,xs,ps))
            F.inside|={y:(t,c) for x,y in m[0].items() if x not in('x0','x1')}
    return r
def sites(F):
    r=[]
    for t,(b,xs) in SITES.items():
        for c in('copy','post','rep','ent') if '{}' in b else ('copy',) if t=='MBack' else ('rep',):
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
def perm(M):
    """`M` as a permutation of all registers."""
    left=[r for r in REGS if r not in M]; free=[r for r in REGS if r not in M.values()]; M=dict(M)
    for r in list(left):
        if r in free: M[r]=r; left.remove(r); free.remove(r)
    return M|dict(zip(left,free))
def routine(F,R,b0,xs,at):
    """The blocks at a site as a routine: its labels are without the site, and end in `x0` and `x1`. `at` is where the site has the number of literals, the length of the match, and
    its offset, which the routine has in r9, r10 and r8."""
    if at: W=perm(at if isinstance(at,dict) else dict(zip(at,('.cx' if 'match_tok' in str(R) else '.r9','.r10','.r8')))); F=type('',(),{'B':{l:[ren(W,x) for x in F.B[l]] for l in R}})
    f=lambda l:f'x{xs.index(l)}' if l in xs else 'start' if l==b0 else re.sub('_(copy|post|rep)$','',l)
    return 'start',{f(l):[re.sub(r'\.(\w+)$',lambda m:'.'+f(m[1]),x) if x.startswith(('.jcc','.jmp')) else x for x in F.B[l]] for l in R}

def show(b): return '[\n    '+',\n    '.join(b)+']'
def union(P): r=[]; [r.append(l) for p in P for l in p if l not in r]; return r
def main():
    paths=dict(zip(ARCH,sys.argv[1:3])); what=sys.argv[3]
    FF={(L,v,a):Fn(a,paths[a],L,v) for L in LEVELS for v in SIZES for a in ARCH}
    for L in DICT:
        for a in ARCH: FF[L,'w4',a]=FF[L,'w2',a]=Fn(a,paths[a],L,None)
    for L in BOOK:
        for v in SIZES:
            for a in ARCH: FF[L,v,a]=FF[L,'w4',a] if sized(L) and v!='w4' else Fn(a,paths[a],L,None if sized(L) else v)
    T={}; M={}   # T[routine][arch] are its shapes. M has the shape and the renaming at each site.
    for (L,v,a),F in FF.items():
        F.inside={}
        for t,c,R,b0,xs in sites(F):
            S=T.setdefault(t,{}).setdefault(a,[])
            for i,t0 in enumerate(S):
                m=unify(t0,None,F,b0,xs)
                if m: break
            else: S.append(routine(F,R,b0,xs,AT.get((t,L,c)))); i=len(S)-1; m=unify(S[i],None,F,b0,xs); assert m,(t,c,L,a)
            M[t,c,L,v,a]=(i,m,xs); F.inside|={l:(t,c) for l in R}
    # A routine's shapes are named by the first site that has each: the pair of its shapes in amd64 and arm64.
    SH={}; at={}
    for (t,c,L,v,a),(i,_,_) in M.items():
        if a=='amd64': SH.setdefault(t,[]); q=(i,M[t,c,L,v,'arm64'][0]); q in SH[t] or SH[t].append(q); at[t,c,L]=SH[t].index(q)
    for t in SITES: LAB[t]=['start']+[l for l in union([list(x[1]) for a in ARCH for x in T[t][a]]) if l!='start']
    if what=='routines': return routines(T,SH)
    TT=shapes([*paths.values()]); K={}   # K[routine,which,level][arch]: the shape, the renaming, and the arguments.
    for (L,v,a),F in FF.items():
        if L not in BOOK or (sized(L) and v!='w4'): continue
        for t,c,s,m,xs,ps in look_sites(F,L,a,TT): q=K.setdefault((t,c,L),{}).setdefault(a,(s,m,xs,ps)); assert q[0]==s and q[1][1]==m[1] and q[3]==ps
    levels(FF,M,SH,at,K)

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
def levels(FF,M,SH,at,K):
    CT=('copy','post','rep','ent'); ctor=lambda t:{'Phrase':'look','Cost':'cost'}.get(t,t[0].lower()+t[1:])
    starts={L:{SITES[t][0].format(c):(t,c) for (t,c,l,v,a) in M if l==L}|{LOOKS[t][0].format(c):(t,c) for (t,c,l) in K if l==L} for L in EVERY}
    lab=lambda L,l:f'(.{ctor(starts[L][l][0])} .{starts[L][l][1]} .start)' if l in starts[L] else '.'+l
    jump=lambda L,x:re.sub(r'\.(\w+)$',lambda m:lab(L,m[1]),x) if x.startswith(('.jcc','.jmp')) else x
    own=union([[l for l in F.order if l not in F.inside] for F in FF.values()])
    pat=lambda L:f'.{L} _' if sized(L) else f'.{L}'
    nums='\n'.join(f'@[reducible] def Z.{n} : Z → Nat '+' '.join(f'| .{z} => {k}' for z,k in zip(ZS,t)) for q in NUMS.values() for n,t in q.items())
    print(f"""import Minlz.Simd.Encode.Routines
import Minlz.Encode.Routines
/-! Generated by check/gen_simdenc.py from asm_amd64.s and asm_arm64.s: {', '.join(fn(L,z) for L in EVERY for z in (ZS if sized(L) else SIZES))}.
`V` is the size of a table's entries. `Z` is the size of the blocks, for those that also look into the tables of a dictionary: they have entries of 4 bytes, and no `V`. `C` is which copy of a routine it is: for a match, for one right behind it, for a repeat, or for an entry of the phrase book, which
the levels with a `p` have besides what the level without it has. `P` is where such a level looks for an entry: at the search's position, at the start of a match, right behind a match,
or there if there is no match. The two highest levels try two numbers at each. -/
namespace Minlz.SimdEnc
open Minlz.Asm
inductive Z {' '.join('| '+z for z in ZS)}
{nums}
inductive L {' '.join(f'| {l} (z : Z)' if sized(l) else '| '+l for l in EVERY)}
inductive V {' '.join('| '+v for v in SIZES)}
inductive C {' '.join('| '+c for c in CT)}
  deriving Repr
inductive P {' '.join('| '+c for c in P)}
  deriving Repr
inductive Lab
  {' '.join('| '+l for l in own)}
  {' '.join(f'| {ctor(t)} (c : C) (l : {t}.Lab)' for t in SITES)}
  {' '.join(f'| {ctor(t)} (p : P) (l : Encode.{t}.Lab)' for t in LOOKS)}
  deriving Repr""")
    for t,(_,xs) in SITES.items():
        sh={(L,c):i for (u,c,L),i in at.items() if u==t}
        # A copy that a level does not have is one of a shape that it has, so that all of `code` has instructions.
        for L in EVERY:
            for c in CT:
                if (L,c) not in sh: sh[L,c]=next((sh[L,d] for d in CT if (L,d) in sh),0)
        print(f'def {t}.sh : L → C → Sh '+' '.join(f'| {pat(L)}, .{c} => .s{i}' for (L,c),i in sh.items() if i)+(' | _, _ => .s0' if 0 in sh.values() else ''))
        print(f'def {t}.to (l : L) (c : C) : {t}.Lab → SimdEnc.Lab')
        for i in range(len(xs)): print(f'  | .x{i} => match l, c with '+' '.join(f'| {pat(L)}, .{c} => {lab(L,m[2][i])}' for (u,c,L,v,a),m in M.items() if u==t and v=='w4' and a=='amd64')+(' | _, _ => .entry' if len([1 for u in at if u[0]==t])<len(EVERY)*len(CT) else ''))
        print(f'  | l => .{ctor(t)} c l')
        print(f'def {t}.ren : L → C → Arch → Ren')
        for (u,c,L,v,a),(_,m,_) in M.items():
            assert u!=t or m[1]==M[t,c,L,'w4',a][1][1]
            if u==t and v=='w4' and any(x!=y for x,y in m[1].items()): print(f'  | {pat(L)}, .{c}, .{a} => {lean_ren(m[1])}')
        # The registers of a copy that a level with a dictionary does not have are those of one that it has: amd64's shifts want one register.
        for L in [*DICT,*BOOK]:
            for a in ARCH:
                for c in CT:
                    d=next((d for d in CT if (t,d,L,'w4',a) in M),None)
                    if (t,c,L,'w4',a) not in M and d and any(x!=y for x,y in M[t,d,L,'w4',a][1][1].items()): print(f'  | {pat(L)}, .{c}, .{a} => {lean_ren(M[t,d,L,"w4",a][1][1])}')
        print('  | _, _, _ => ⟨id, id, fun _ => rfl⟩')
    ENDS={'Phrase':('none','eq'),'Cost':('exit',)}
    for t in LOOKS:
        S={(L,c):q for (u,c,L),q in K.items() if u==t}; two=lambda q:q['amd64'][0]+q['arm64'][0]
        print(f'@[reducible] def {t}.sh : L → P → Encode.{t}.Sh '+' '.join(f'| {pat(L)}, .{c} => .{q["arm64"][0]}' for (L,c),q in S.items() if q['arm64'][0]!='d')+' | _, _ => .d')
        assert all(Q['amd64'][0]==Q['arm64'][0] or t=='Cost' for Q in S.values()),t
        print(f'def {t}.to (l : L) (p : P) : Encode.{t}.Lab → SimdEnc.Lab')
        for i,e in enumerate(ENDS[t]): print(f'  | .{e} => match l, p with '+' '.join(f'| {pat(L)}, .{c} => {lab(L,q["amd64"][2][i])}' for (L,c),q in S.items())+' | _, _ => .entry')
        print(f'  | l => .{ctor(t)} p l\ndef {t}.ren : L → P → Arch → Ren')
        for (L,c),q in S.items():
            for a in ARCH:
                if any(x!=y for x,y in q[a][1][1].items()): print(f'  | {pat(L)}, .{c}, .{a} => {lean_ren(q[a][1][1])}')
        print('  | _, _, _ => ⟨id, id, fun _ => rfl⟩')
    ARGS={L:q['amd64'][3] for (t,c,L),q in K.items() if t=='Phrase'}; assert all(q[a][3]==ARGS[L] for (t,c,L),q in K.items() if t=='Phrase' for a in ARCH)
    print('/-- The arguments that have the directory of the phrase book, and its text. -/')
    for i,n in enumerate(('dir','text')): print(f'@[reducible] def L.{n} : L → Nat '+' '.join(f'| {pat(L)} => {x[i]}' for L,x in ARGS.items())+' | _ => 0')
    for (L,v,a),F in FF.items():
        if sized(L) and v!='w4': continue
        print(f'def {L}_{a} (z : Z) : Lab → List (Ln Lab)' if sized(L) else f'def {L}_{v}_{a} : Lab → List (Ln Lab)'); l_=f'(.{L} z)' if sized(L) else f'.{L}'
        for l in own:
            if l in F.B and l not in F.inside: print(f'  | .{l} => '+show([jump(L,x) for x in F.B[l]]))
        print('  '+' '.join(f'| .{ctor(t)} _ .x{i}' for t in SITES for i in range(2 if t in ('Fits','Mtch') else 1))+' => []')  # The code is not there: it goes on at `to`.
        for t in SITES: print(f'  | .{ctor(t)} c l => ({t}.code ({t}.sh {l_} c) .{a} l).map (.ren ({t}.ren {l_} c .{a}).to ({t}.to {l_} c))')
        if L in BOOK:
            print('  | .look _ .none | .look _ .eq | .cost _ .exit => []')
            S=[c for c in P if c in looks(L)]
            for t in LOOKS:
                for c in S: print(f'  | .{ctor(t)} .{c} l => (Encode.{t}.code{" "+" ".join(ARGS[L]) if t=="Phrase" else ""} ({t}.sh {l_} .{c}) .{a} l).map (.ren ({t}.ren {l_} .{c} .{a}).to ({t}.to {l_} .{c}))')
        print('  | _ => []')
    print('/-- The encoders, all with the same things in the same registers. -/\ndef code : L → V → Arch → Lab → List (Ln Lab)\n  '+'\n  '.join([f'| .{L}, .{v}, .{a} => {L}_{v}_{a}' for L,v,a in FF if not sized(L)]+[f'| .{L} z, _, .{a} => {L}_{a} z' for L in EVERY if sized(L) for a in ARCH]))
    print('/-- Where the assembly has them. -/\ndef home : L → Arch → Ren')
    for L in EVERY:
        for a in ARCH[L in LEVELS:]: print(f'  | {pat(L)}, .{a} => {lean_ren({y:x for x,y in FF[L,"w4",a].M.items()})}')
    print('  | _, _ => ⟨id, id, fun _ => rfl⟩\ndef real (l : L) (v : V) (a : Arch) (b : Lab) : List (Ln Lab) := (code l v a b).map (.ren (home l a).to id)')
    print('/-- The blocks that a level has. -/\ndef Lab.all : L → List Lab')
    for L in EVERY:
        has=[f'.{ctor(t)} .{c} .{l}' for t in SITES for c in CT if (t,c,L,'w4','amd64') in M for l in LAB[t]]+[f'.{ctor(t)} .{c} .{l}' for t in LOOKS for c in P if (t,c,L) in K for l in K[t,c,L]['amd64'][1][0] if l not in('x0','x1')]
        print(f'  | {pat(L)} => ['+', '.join(['.'+l for l in own if any(l in F.B and l not in F.inside for (q,_,_),F in FF.items() if q==L)]+has)+']')
    print('end Minlz.SimdEnc')
if __name__=='__main__': main()
