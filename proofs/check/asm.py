"""Reads functions from asm_amd64.s and asm_arm64.s, and says their instructions in the terms of Minlz/Machine.lean: one step for
each instruction. Refuses what it does not know. The gen_*.py that print the listings use it."""
import functools,re

@functools.cache
def expand(path):
    """The lines of a file, with its macros of whole lines written out, and those that stand for a number or a field replaced. An instruction
    that Go's assembler does not have is a `WORD` whose comment says what it is, and check.py compares that with the machine code too."""
    out,src=[],iter(open(path)); macros,numbers={},{}
    def put(l):
        l=re.sub(r'WORD\s+\$0x[0-9a-f]+\s*/\*\s*(.*?)\s*\*/',lambda m:said(m[1]),l)
        c=l.partition('//'); w=re.fullmatch(r'\s*WORD\s+\$0x[0-9a-f]+\s*',c[0])
        if w and re.match(r'\s*ushl ',c[2]): l=said(c[2].strip())
        t=l.partition('//')[0].strip()
        if ';' in t:
            for x in t.split(';'): put(x)
            return
        m=re.fullmatch(r'(\w+)(?:\((.*)\))?',t)
        if m and m[1] in macros:
            names,body=macros[m[1]]; vals=[x.strip() for x in m[2].split(',')] if m[2] else []; assert len(names)==len(vals),l
            for b in body: put(re.sub(r'\b[A-Za-z_]\w*\b',lambda x:dict(zip(names,vals)).get(x[0],x[0]),b))
        else:
            l=re.sub(r'\$(\([-+()0-9]+\))',lambda x:f'${eval(x[1])}',l)
            out.append(re.sub(r'\b[A-Z]\w*\b',lambda x:numbers.get(x[0],x[0]),l) if numbers else l)
    for l in src:
        m=re.match(r'\s*#define\s+(\w+)(?:\(([^)]*)\))?\s+(.*)',l)
        if not m or re.fullmatch(r'R\d+',m[3].strip()): put(l); continue
        b=[m[3]]
        while b[-1].rstrip().endswith('\\'): b[-1]=b[-1].rstrip()[:-1]; b.append(next(src))
        if len(b)==1 and m[2] is None and re.fullmatch(r'\$\w+|\(\w+\+\d+\)',b[0].strip()): numbers[m[1]]=b[0].strip()
        else: macros[m[1]]=([x.strip() for x in (m[2] or '').split(',') if x.strip()],[x for x in b if x.strip()])
    return out
def said(t):
    """GNU as's `op vd.t, vn.t, vm.t` in the order and the names of Go's assembler."""
    o,a=t.split(None,1); return f'V{o.upper()} '+', '.join(re.sub(r'v(\d+)\.(\d+)(\w)',lambda m:f'V{m[1]}.{m[3].upper()}{m[2]}',x.strip()) for x in reversed(a.split(',')))

def simd_book(arch,fn):
    """What reads the encoder of SIMD blocks `fn`, which has a phrase book: its arguments and slots by their names. amd64's first five slots are `f0` to `f4`, and arm64's are named
    from the last one, `g 5`, down, as in Minlz/ARM64/Vg.lean."""
    b,d='Better' in fn,'Dict' in fn; s3=lambda n:[n+'_base',n+'_len',n+'_cap']
    A=dict(amd64=Amd64,arm64=Arm64)[arch](['st',*s3('src'),'tab']+['maxOff4','maxOff5']*b+s3('dt')*d+s3('dts')*(b and d)+s3('pt')+s3('pts')*b+['dir',*s3('book')])
    A.slot=dict(A.slot)|({f'{40+8*i}(SP)':f'(.g {i})' for i in range(20)} if arch=='amd64' else {f'{8*i}(RSP)':f'(.g {29+d-i})' for i in range(5,25+d)}); return A
def parse(path,fn,split=(),names={}):
    """The blocks of the function `fn`, by label, and the labels in order. A comment that is in `split` starts a block too. `names` renames labels."""
    B,cur,order={},None,[]
    ren=names; strip=lambda l:(lambda x:ren.get(x,x))(re.sub(rf'_?{fn}(?![0-9])_?','_',l).strip('_'))
    def start(n):
        nonlocal cur
        if cur is not None: B[cur].append(('JMP',[n]))
        assert n not in B,n
        cur=n; order.append(n); B[n]=[]
    on=False; n=0; names={}
    for l in expand(path):
        l,_,c=l.partition('//'); l=l.strip()
        d=re.fullmatch(r'#define\s+(\w+)\s+(R\d+)',l)
        if d: names[d[1]]=d[2]
        if names and on: l=re.sub(r'\b[A-Z][A-Z0-9]*\b',lambda m:names.get(m[0],m[0]),l)
        if on and not l and c.strip() in split and B[cur]: n+=1; start(f'{c.strip()}_{n}'); continue
        if l.startswith('TEXT'):
            if on: break
            on=l.startswith(f'TEXT ·{fn}(SB)')
            if on: start('entry')
            continue
        if not on or not l or l.startswith('#') or l.startswith('PCALIGN'): continue
        if l.endswith(':'): start(strip(l[:-1]))
        else:
            p=l.split(None,1); a=[o.strip() for o in re.split(r',(?![^(]*\))(?![^\[]*\])',p[1])] if len(p)>1 else []
            B[cur].append((dict(B='JMP').get(p[0],p[0]),[strip(o) if fn in o else o for o in a]))
    assert order,path
    for b in B.values():
        for k,(o,a) in enumerate(b):
            if o in('JMP','RET'): del b[k+1:]; break
    return B,order

def fields(path,name):
    """Where the fields of the Go struct `name` are, as Go's assembler calls them. check.py finds a wrong one, as the machine code has the numbers."""
    s=open(path).read(); i=s.index(f'type {name} struct {{'); r,at={},0
    for l in s[i:s.index('\n}',i)].split('\n')[1:]:
        m=re.fullmatch(r'(\w+(?:, \w+)*) +(\[\]byte|int|bool|\[4\]int)',l.partition('//')[0].strip())
        if not m: assert not l.partition('//')[0].strip(),l; continue
        z,al={'[]byte':(24,8),'int':(8,8),'bool':(1,1),'[4]int':(32,8)}[m[2]]
        for n in m[1].split(', '): at=-(-at//al)*al; r[f'{name}_{n}']=at; at+=z
    return r
def flatten(B,F):
    """The blocks `B` with numbers for the fields `F`."""
    f=lambda o:(lambda m:f'{F[m[1]]+int(m[2] or 0)}({m[3]})' if m else o)(re.fullmatch(r'\(?(\w+_\w+?)(?:\+(\d+))?\)?\((R\d+)\)',o))
    return {l:[(o,[f(x) for x in a]) for o,a in b] for l,b in B.items()}
def num(o): assert o[0]=='$',o; return 2**64-1-int(o[2:],0) if o[1]=='~' else int(o[1:],0)%2**64
def bits(o):
    """`k`, where the operand is 2^k-1."""
    n=num(o); k=n.bit_length(); assert k>0 and n==2**k-1,o; return k
ARG={'dst_base+0(FP)':'dstBase','dst_len+8(FP)':'dstLen','src_base+24(FP)':'srcBase','src_len+32(FP)':'srcLen','tmp+48(FP)':'tmp',
  's0+56(FP)':'s0','r0+64(FP)':'r0',
  # with a dictionary's own tables
  'dt_base+56(FP)':'(.p 7)','dt_len+64(FP)':'(.p 8)','s0+80(FP)':'(.p 10)','r0+88(FP)':'(.p 11)','dts_base+80(FP)':'(.p 10)','dts_len+88(FP)':'(.p 11)','s0+104(FP)':'(.p 13)','r0+112(FP)':'(.p 14)',
  # with a phrase book: its tables, its directory and its entries. The names tell the levels apart, as the places overlap.
  'pt_base+56(FP)':'(.p 7)','dir+80(FP)':'(.p 10)','book_base+88(FP)':'(.p 11)','s0+112(FP)':'(.p 14)','r0+120(FP)':'(.p 15)',
  'pt_base+80(FP)':'(.p 10)','pts_base+80(FP)':'(.p 10)','dir+104(FP)':'(.p 13)','book_base+112(FP)':'(.p 14)','s0+136(FP)':'(.p 17)','r0+144(FP)':'(.p 18)',
  'pt_base+104(FP)':'(.p 13)','pts_base+128(FP)':'(.p 16)','dir+152(FP)':'(.p 19)','book_base+160(FP)':'(.p 20)','s0+184(FP)':'(.p 23)','r0+192(FP)':'(.p 24)'}
RET=('ret+128(FP)','ret+136(FP)','ret+184(FP)','ret+152(FP)','ret+200(FP)','ret+104(FP)','ret+112(FP)','ret+120(FP)','ret+40(FP)','ret+48(FP)','ret+56(FP)','ret+64(FP)','ret+72(FP)','ret+80(FP)','ret+96(FP)')
# The stack slots of the encoders. arm64 has most of them in registers, and in the encoders of SIMD blocks two on the stack: the first
# and the last, which is at 80(RSP) or at 88(RSP).
SLOT={'(SP)':'.f0','8(SP)':'.f1','16(SP)':'.f2','24(SP)':'.f3','32(SP)':'.f4'}|{f'{40+8*i}(SP)':f'(.g {i})' for i in range(16)}|{'8(RSP)':'.bp','80(RSP)':'(.g 5)','88(RSP)':'(.g 5)','96(RSP)':'(.g 6)'}
# The slots that are arguments, in their order: Vg.lean's `slot` has the numbers.
UPS512=('.f4','(.g 0)','(.g 2)','(.g 3)','(.g 4)','(.g 5)','.f0','.f1','.f2','.f3','(.g 1)','(.g 6)','(.g 7)')
UPS=UPS512[:9]
def low(base,n):
    """arm64's `n` slots from `base` up, in the encoders of plain blocks with a phrase book: the first is `bp`, and `g 5` on are the others, from the last one down."""
    return {f'{base}(RSP)':'.bp'}|{f'{base+8*(n-1-i)}(RSP)':f'(.g {5+i})' for i in range(min(n-1,11))}
# By name: whether both CPUs' tables are 2 or 4 bytes wide, `B5` and `A5`, and the level.
LOW={'DictA5':low(16,7),'DictB5':low(16,8),'BetterDictA5':low(48,10),'BetterDictB5':low(8,16)}
class Args:
    """How a function names its arguments, and its tables: `names` are the arguments, in order, and `saved` is the one that it also writes.
    `results` are the names of results of 8 bytes each, of which the first one follows the arguments, and the last one may be shorter. Arguments of one
    byte that are next to each other stand together in `names`, as a tuple."""
    slot=SLOT
    # What a listing has said in the newer steps, where the older ones could say it too.
    opts=()
    def __init__(s,names=(),saved=None,tables=(),results=()):
        s.byte={f'{n}+{8*i+k}(FP)':(i,k) for i,t in enumerate(names) if type(t) is tuple for k,n in enumerate(t)}
        s.res={f'{n}+{8*(len(names)+i)}(FP)':8*i-8 for i,n in enumerate(results)}
        s.arg={f'{n}+{8*i}(FP)':f'(.p {i})' for i,n in enumerate(names) if n!=saved} if names else {k:v if v[0]=='(' else '.'+v for k,v in ARG.items()}
        s.saved=[f'{n}+{8*i}(FP)' for i,n in enumerate(names) if n==saved]
        s.mem=lambda o:'(' in o and o not in s.slot
        s.tab={x:i for i,t in enumerate(tables) for x in (f'·{t}+0(SB)',f'{t}<>+0(SB)',f'$·{t}(SB)')}
        s.tabs={t:i for i,t in enumerate(tables)}
    def tabat(s,o):
        """The table and the offset of `name<>+8(SB)`."""
        m=re.fullmatch(r'·?(\w+)(?:<>)?\+(\d+)\(SB\)',o); return m and m[1] in s.tabs and (s.tabs[m[1]],int(m[2]))
def disp(d): d=int(d or 0); return f'{max(d,0)}, {max(-d,0)}'
scale=lambda k:f'.x{k or 1}'

class Amd64(Args):
    N={r:'.'+r.lower() for r in('AX','BX','CX','DX','SI','DI','BP','R8','R9','R10','R11','R12','R13','R14','R15')}|{f'{t}{i}':f'.x{i}' for t in 'XY' for i in range(6)}|{f'{t}{i}':f'(.v {i-6})' for t in 'XY' for i in range(6,16)}
    N|={r+'L':'.'+r.lower()+'x' for r in 'ABCD'}|{'T2':'.t2'}   # Go's names of the low bytes; and gen_huffman.py's name of the stack pointer in histAsm
    C=dict(JE='e',JEQ='e',JZ='e',JNE='ne',JNZ='ne',JB='b',JC='b',JAE='ae',JNC='ae',JA='a',JHI='a',JCS='b',JGT='gt',JBE='be',JNA='be',JL='lt',JGE='ge',JG='gt',JLE='le')
    def reg(s,o): return s.slot[o] if o in s.slot else s.N[o]
    def src(s,o): return f'(.i {num(o)})' if o[0]=='$' else f'(.r {s.reg(o)})'
    def adr(s,o):
        m=re.fullmatch(r'(-?\d+)?\((\w+)\)(?:\((\w+)\*([1248])\))?',o); assert m,o
        return f'⟨{'.t2' if m[2]=='SP' else s.reg(m[2])}, {"some "+s.reg(m[3]) if m[3] else "none"}, {disp(m[1])}, {scale(m[4])}⟩'
    def jcc(s,o,a): return (f'.{s.C[o]}',a[0]) if o in s.C else None
    @classmethod
    def ups(cls,ups,names,*a,**k):
        """A function that changes some of its arguments, and has its result after them: `ups`, in the order in which they are the slots of such a function."""
        s=cls(names,*a,**k); at={o:p for o,p in s.arg.items() if o.split('+')[0] in ups}; assert len(at)==len(ups)<=9
        s.arg={o:p for o,p in s.arg.items() if o not in at}; s.slot=dict(zip(at,UPS)); return s
    def ins(s,o,a):
        reg,src,adr,mem=s.reg,s.src,s.adr,s.mem
        if o=='MOVQ' and a[0] in s.arg: return f'.arg {reg(a[1])} {s.arg[a[0]]}'
        if o=='MOVQ' and a[0] in s.saved: return f'.saved {reg(a[1])}'
        if o=='LEAQ' and a[0] in s.tab: return f'.glob {reg(a[1])} {s.tab[a[0]]}'
        if o=='MOVQ' and mem(a[1]) and a[0][0]=='$' and a[1] not in RET: return f'.stn {adr(a[1])} {num(a[0])}'
        if o=='VMOVDQU' and a[1][0]=='X': return f'.ldz {reg(a[1])} {adr(a[0])}'
        if o=='VMOVDQU': assert 'X' not in (a[0][0],a[1][0]); return f'.ldy {reg(a[1])} {adr(a[0])}' if mem(a[0]) else f'.sty {adr(a[1])} {reg(a[0])}'
        if o=='VBROADCASTI128': return f'.bcast {reg(a[1])} {adr(a[0])}'
        if o=='VPSHUFB': return f'.shuf {reg(a[2])} {reg(a[1])} {reg(a[0])}'
        if o=='VPADDB': return f'.vadd {reg(a[2])} {reg(a[1])} {reg(a[0])}'
        if o=='VPBLENDVB': return f'.blend {reg(a[3])} {reg(a[0])} {reg(a[2])} {reg(a[1])}'
        if o=='VZEROUPPER': return '.vzero'
        if o=='VMOVQ': return f'.movxr {reg(a[1])} {reg(a[0])}'
        if o=='VINSERTI128': assert num(a[0])==1; return f'.vop .join 32 {reg(a[3])} {reg(a[2])} {reg(a[1])}'
        if o=='VPUNPCKLQDQ': assert a[2][0]=='X'; return f'.vop .pack 16 {reg(a[2])} {reg(a[1])} {reg(a[0])}'
        V=dict(VPXOR='eor',VPAND='and',VPCMPEQB='eq',VPMINUB='minu',VPMAXUB='maxu',VPADDQ='addq',VPSADBW='sad')
        if o in V and (t:=s.tabat(a[0])): assert a[1][0]==a[2][0]=='Y'; return f'.vopg .{V[o]} {reg(a[2])} {reg(a[1])} {t[0]} {t[1]}'
        if o in V: return f'.vop .{V[o]} {dict(X=16,Y=32)[a[2][0]]} {reg(a[2])} {reg(a[1])} {reg(a[0])}'
        if o=='VPSRLW': return f'.vsr 2 {num(a[0])} {reg(a[2])} {reg(a[1])}'
        if o=='VMOVD': return f'.movd {reg(a[1])} {reg(a[0])}'
        if o=='VPBROADCASTB': return f'.dupb {reg(a[1])} {reg(a[0])}'
        if o=='VEXTRACTI128': assert num(a[0])==1; return f'.high {reg(a[2])} {reg(a[1])}'
        if o=='VPSHUFD': assert num(a[0])==0x4e and a[1][0]==a[2][0]=='X'; return f'.swap {reg(a[2])} {reg(a[1])}'
        if o=='VPMOVMSKB': assert a[0][0]=='Y'; return f'.mask {reg(a[1])} {reg(a[0])}'
        if o=='PMOVMSKB': return f'.avx2 (.mask {reg(a[1])} {reg(a[0])})'
        if o=='MOVQ' and a[0][0]=='X': return f'.movrx {reg(a[1])} {reg(a[0])}'
        if o in('MOVQ','MOVB') and a[1] in s.res:
            k=s.res[a[1]]; assert (o=='MOVQ')>=(k<0)
            return f'.result {src(a[0])}' if k<0 else f'.res {dict(MOVQ=8,MOVB=1)[o]} {k} {reg(a[0])}'
        if o=='BSRQ': return f'.bsr {reg(a[1])} {reg(a[0])}'
        if o in('SETNE','SETCS','SETEQ'): return f'.setb .{dict(NE="ne",CS="b",EQ="e")[o[3:]]} {reg(a[0])}'
        if o in('SHLQ','SHRQ') and a[0]=='CL': return f'.{dict(L="shlv",R="shrv")[o[2]]} {reg(a[1])} {reg(a[1])} .cx'
        if o=='ORQ': return f'.orq {reg(a[1])} {reg(a[1])} {src(a[0])}'
        if o=='SUBQ' and mem(a[0]): return f'.subm {reg(a[1])} {adr(a[0])}'
        if o=='CMPQ' and mem(a[0]) and a[1][0]=='$': return f'.cmpmi {adr(a[0])} {num(a[1])}'
        if o=='ANDQ' and a[0][0]=='$' and num(a[0])&(num(a[0])+1): return f'.andi {reg(a[1])} {reg(a[1])} {num(a[0])}'
        if o=='NEGQ': return f'.neg {reg(a[0])} {reg(a[0])}'
        if o in('SHRXQ','SHLXQ','BZHIQ'): return f'.{dict(SHRXQ="shrv",SHLXQ="shlv",BZHIQ="bzhi")[o]} {reg(a[2])} {reg(a[1])} {reg(a[0])}'
        if o=='ANDQ' and a[0][0]!='$': return f'.and .q {reg(a[1])} {reg(a[1])} {reg(a[0])}'
        if o=='XORQ' and a[0][0]=='$': return f'.xori {reg(a[1])} {reg(a[1])} {num(a[0])}'
        if o=='MOVQ' and s.res.get(a[0])==-8: return f'.saved {reg(a[1])}'
        if o=='MOVQ' and a[1] in (*RET,*s.saved) and a[1] not in s.slot: return f'.result {src(a[0])}'
        if o in('MOVQ','MOVL'):
            if o=='MOVL' and a[1] in s.slot: return f'.bfi 4 {reg(a[1])} {reg(a[0])}'   # the slot keeps its high half
            w,z=dict(MOVQ=(8,'.q'),MOVL=(4,'.d'))[o]
            if mem(a[0]): return f'.ld {w} {reg(a[1])} {adr(a[0])}'
            if mem(a[1]): return f'.st {w} {adr(a[1])} {reg(a[0])}'
            return f'.mov {z} {reg(a[1])} {src(a[0])}'
        if o in('MOVB','MOVW'):
            w=dict(MOVB=1,MOVW=2)[o]
            if mem(a[0]): return f'.ldlo {w} {reg(a[1])} {adr(a[0])}'
            assert mem(a[1])
            if a[0][0]=='$': assert w==1; return f'.sti {adr(a[1])} {num(a[0])}'
            return f'.st {w} {adr(a[1])} {reg(a[0])}'
        if o in('MOVBQZX','MOVBLZX','MOVWQZX','MOVWLZX'):
            w=dict(B=1,W=2)[o[3]]
            return f'.ld {w} {reg(a[1])} {adr(a[0])}' if mem(a[0]) else f'.ext {reg(a[1])} {reg(a[0])} {8*w}'
        if o in('MOVOU','MOVOA'):
            if mem(a[0]): assert o=='MOVOU'; return f'.ldx {reg(a[1])} {adr(a[0])}'
            return f'.{dict(MOVOU="stx",MOVOA="stxa")[o]} {adr(a[1])} {reg(a[0])}'
        z={'Q':'.q','L':'.d'}.get(o[-1])
        if o in('LEAQ','LEAL'): return f'.lea {z} {reg(a[1])} {adr(a[0])}'
        if o=='ADDQ' and mem(a[0]): return f'.addm {reg(a[1])} {adr(a[0])}'
        if o in('ADDQ','ADDL'): return f'.add {z} {reg(a[1])} {reg(a[1])} {src(a[0])}'
        if o in('CMPB','CMPW','CMPL','CMPQ') and mem(a[0]): return f'.cmpm {dict(B=1,W=2,L=4,Q=8)[o[3]]} {reg(a[1])} {adr(a[0])}'
        if o=='CMPQ' and mem(a[1]): return f'.cmpr8 {reg(a[0])} {adr(a[1])}'
        if o=='CMPB' and not mem(a[1]) and a[1][0]!='$': return f'.cmpb {reg(a[0])} {reg(a[1])}'
        if o=='ORL' and a[0][0]=='$': return f'.ori {reg(a[1])} {reg(a[1])} {num(a[0])}'
        if o=='ORL': return f'.or {reg(a[1])} {reg(a[1])} {reg(a[0])}'
        if o=='SUBL': return f'.subs32 {reg(a[1])} {reg(a[1])} {src(a[0])}'
        if o=='IMULQ': return f'.mul {reg(a[1])} {reg(a[1])} {reg(a[0])}'
        if o in('SHLQ','SHLL'): return f'.shl {z} {reg(a[1])} {reg(a[1])} {num(a[0])}'
        if o=='SHLB': return f'.shlb {reg(a[1])} {num(a[0])}'
        if o=='SARQ': return f'.sar {reg(a[1])} {reg(a[1])} {num(a[0])}'
        if o=='TZCNTQ': return f'.ctz {reg(a[1])} {reg(a[0])}'
        if o=='XORQ' and mem(a[0]): return f'.xorm {reg(a[1])} {adr(a[0])}'
        if o=='SUBQ': return f'.sub{"" if a[1] in s.slot else "s"} {reg(a[1])} {reg(a[1])} {src(a[0])}'
        if o in('INCQ','INCL'): return f'.inc {z} {reg(a[0])}'
        if o in('DECQ','DECL'): return f'.dec {z} {reg(a[0])}'
        if o in('SHRQ','SHRL'): return f'.shr {z} {reg(a[1])} {reg(a[1])} {num(a[0])}'
        if o in('ANDQ','ANDL'): assert bits(a[0])<=31; return f'.lows {z} {reg(a[1])} {reg(a[1])} {bits(a[0])}'
        if o in('CMPQ','CMPL'): return f'.cmp {z} {reg(a[0])} {src(a[1])}'
        if o=='TESTQ' and a[0][0]=='$': return f'.tsti {reg(a[1])} {num(a[0])}'
        if o=='TESTQ' and a[0]!=a[1]: return f'.tsts {reg(a[0])} {reg(a[1])}'
        if o in('TESTQ','TESTL'): assert a[0]==a[1]; return f'.tst {z} {reg(a[0])}'
        if o=='BTL': assert num(a[0])==0; return f'.bt {reg(a[1])}'
        if o=='XORQ' and a[0]!=a[1]: return f'.xor {reg(a[1])} {reg(a[1])} {reg(a[0])}'
        if o=='NEGL': return f'.avx (.negl {reg(a[0])})'
        if o=='XORL' and a[0][0]=='$': return f'.avx2 (.xorl {reg(a[1])} {num(a[0])})'
        if o in('XORQ','XORL') and a[0]!=a[1] and not mem(a[0]): return f'.xor{"32" if o=="XORL" else ""} {reg(a[1])} {reg(a[1])} {reg(a[0])}'
        if o in('XORQ','XORL'): assert a[0]==a[1]; return f'.zero {z} {reg(a[0])}'
        if o[:4]=='CMOV': return f'.csel .{dict(EQ="e",NE="ne",HI="a",CS="b",LT="lt",GE="ge",LE="le",GT="gt",CC="ae")[o[5:]]} {dict(Q=".q",L=".d")[o[4]]} {reg(a[1])} {reg(a[0])} {reg(a[1])}'
        assert 0,(o,a)

class Avx2(Amd64):
    """What the Huffman code with AVX2 has besides. All vectors of 16 bytes are of these steps, as the others mean 32."""
    def ins(s,o,a):
        reg,adr,mem,n=s.reg,s.adr,s.mem,[s.N.get(x) for x in a]; z=lambda x:dict(X=16,Y=32)[x[0]]; vec=lambda x:x in s.N and x[0] in 'XY'
        y=lambda *x:f'.avx2 (.{" ".join(map(str,x))})'
        V=dict(VPAND='and',VPOR='or',VPXOR='xor',VPADDB='add',VPCMPEQB='eq',VPSHUFB='shuf',VPMULLW='mul',VPACKUSWB='pack',VPSUBUSB='subs',VPMINUB='minu',VPMAXUB='maxu',VPMADDUBSW='mad1',VPMADDWD='mad2')
        arr=re.fullmatch(r'(\d+)?\(SP\)(?:\((\w+)\*([124])\))?',a[0] if o=='ADDW' else (a or [''])[-1])
        if o in V:
            assert z(a[1])==z(a[2]); c=(V[o],z(a[2]),n[2],n[1])
            if mem(a[0]): return y('binm','.'+c[0],*c[1:],adr(a[0]))
            assert z(a[0])==z(a[2]); return y('bin','.'+c[0],*c[1:],n[0])
        if o in('VPSLLW','VPSRLW'): assert z(a[1])==z(a[2]); return y('shi',dict(L='true',R='false')[o[3]],z(a[2]),num(a[0]),n[2],n[1])
        if o=='VPBLENDVB': assert len({z(x) for x in a})==1; return y('blend',z(a[3]),n[3],n[0],n[2],n[1])
        if o=='VMOVDQU' and a[0][0]=='X': return y('sto',16,adr(a[1]),n[0])
        if o=='VMOVQ':
            if mem(a[0]): return y('ldq',n[1],adr(a[0]))
            if mem(a[1]): return y('sto',8,adr(a[1]),n[0])
            return y('getq',n[1],n[0]) if vec(a[0]) else f'.movxr {n[1]} {n[0]}'
        if o=='VINSERTI128' and mem(a[1]): assert num(a[0])==1 and z(a[2])==z(a[3])==32; return y('ins',n[3],n[2],adr(a[1]))
        if o=='VMOVDQU' and arr: assert z(a[0])==32 and not arr[2]; return y('sta',arr[1] or 0,n[0])
        if o=='ADDW': return y('addw',n[1],s.N[arr[2]],scale(arr[3]),arr[1] or 0)
        if o=='VMOVD' and vec(a[0]): assert z(a[0])==16; return y('sto',4,adr(a[1]),n[0]) if mem(a[1]) else y('getd',n[1],n[0])
        if o=='VPSRLQ': assert z(a[1])==z(a[2]); return y('shq',z(a[2]),num(a[0]),n[2],n[1])
        if o=='VPSRLDQ': assert z(a[1])==z(a[2])==16; return y('shb',num(a[0]),n[2],n[1])
        if o=='VPERMQ': assert z(a[1])==z(a[2])==32; return y('perm',num(a[0]),n[2],n[1])
        if o=='VPMOVZXBW': assert z(a[1])==32 and mem(a[0]); return y('wide',n[1],adr(a[0]))
        if o=='VEXTRACTI128' and mem(a[2]): assert num(a[0])==1 and z(a[1])==32; return y('sth',adr(a[2]),n[1])
        if o=='VPMOVMSKB' and z(a[0])==16: return y('mask',n[1],n[0])
        if o=='MOVBLZX' and a[0] in('AH','BH','CH','DH'): return y('hi',n[1],s.N[a[0][0]+'X'])
        if o=='NOTL': return y('notl',n[0])
        if o=='XORL' and a[0][0]=='$': return y('xorl',n[1],num(a[0]))
        if o=='MOVBLZX' and a[0] in s.byte or o=='MOVBQZX' and a[0] in s.byte: return f'.argb {n[1]} {s.byte[a[0]][0]} {s.byte[a[0]][1]}'
        if o=='MOVB' and s.res.get(a[1])==-8: return f'.resb {n[0]}'
        if o=='VPBROADCASTD': assert z(a[1])==32; return y('bcd',n[1],adr(a[0]))
        if o=='RORXL': return y('ror',n[2],n[1],num(a[0]))
        if o=='POPCNTL': return y('popc',n[1],n[0])
        if o=='BZHIL': return y('bzl',n[2],n[1],n[0])
        if o=='ANDL' and a[0][0]=='$' and num(a[0])&(num(a[0])+1): return y('andl',n[1],num(a[0]))
        if o=='BTL': return y('bit',n[1],num(a[0]))
        if o in('TESTB','TESTL') and a[0][0]=='$': return y('tst',dict(B=1,L=4)[o[-1]],s.N[a[1][0]+'X'] if o=='TESTB' else n[1],num(a[0]))
        if o=='CMOVQNE' and mem(a[0]): return y('cmov','.ne',n[1],adr(a[0]))
        if o=='SUBQ' and a[0][0]=='$': return y('subs',n[1],num(a[0]))
        if o=='SHRQ' and a[0][0]=='$': return y('shr',n[1],num(a[0]))
        if o=='IMUL3Q': return y('muli',n[2],n[1],num(a[0]))
        return super().ins(o,a)

class Avx512(Amd64):
    """The loops with AVX-512, whose vectors and masks are apart from the others, and whose frame begins with arrays of 8 bytes, `arr` of them."""
    N={k:v for k,v in Amd64.N.items() if k[0] not in 'XY'}|{f'{t}{i}':str(i) for t in 'XYZ' for i in range(32)}|{f'K{i}':str(i) for i in range(8)}
    BIN='VPADDB VPADDW VPADDD VPADDQ VPSUBB VPSUBD VPSUBQ VPSUBUSB VPANDD VPANDND VPXORD VPMAXSD VPMAXUD VPMINUD VPSLLVD VPSRLVD'.split()
    def __init__(s,arr,*a,**k):
        super().__init__(*a,**k); s.slot={f'{8*(arr+i)}(SP)':x for i,x in enumerate([f'.f{i}' for i in range(5)]+[f'(.g {i})' for i in range(8)])}
    @classmethod
    def ups(cls,arr,ups,*a,**k):
        """The loops that change some of their arguments, `ups`: those are slots, and two more follow the arrays."""
        s=cls(arr,*a,**k); at={o:p for o,p in s.arg.items() if o.split('+')[0] in ups}; assert len(at)==len(ups)==4
        s.arg={o:p for o,p in s.arg.items() if o not in at}; s.slot={f'{8*arr}(SP)':'.f4',f'{8*arr+8}(SP)':'(.g 0)'}|{o:f'(.g {2+i})' for i,o in enumerate(at)}
        return s
    @classmethod
    def entries(cls,arr,ups,*a,**k):
        """The loops for blocks with a phrase book: their arguments after the first three are slots, and so are the last two numbers in the frame. The arrays are what is before them."""
        s=cls(arr,*a,**k); at=[o for o in s.arg if o.split('+')[0] in ups]; assert len(at)==len(ups)==11
        s.arg={o:p for o,p in s.arg.items() if o not in at}; s.slot=dict(zip([f'{8*arr}(SP)',f'{8*arr+8}(SP)']+at,UPS512)); s.ent=8*arr; return s
    ent=0
    def entry(s,o,a):
        """The steps that only these loops have."""
        n=[s.N.get(x) for x in a]; f=lambda f,d,a,b='0',k='0':f'.avx (.reg {f} {d} {a} {b} {k})'; x=lambda *p:f'.avx (.{" ".join(map(str,p))})'; t=next(filter(None,map(s.tabat,a[:2])),None)
        at=lambda o:(lambda m:m and int(m[1])<s.ent and int(m[1]))(re.fullmatch(r'(\d+)\(SP\)',o)); size=lambda x:dict(X=128,Y=256,Z=512)[x[0]]
        if o in('VPANDD','VPSUBB') and t: assert size(a[2])==size(a[1])==512; return x('bing','.'+o[2:].lower(),n[2],n[1],*t)
        if o=='VPCMPUB' and t: assert num(a[0])==5 and size(a[2])==512; return x('cmpg','.geu',n[4],f'(some {n[3]})',n[2],*t)
        if o=='KANDNQ': return x('kandn',n[2],n[1],n[0])
        if o=='KNOTQ': return x('knot',n[1],n[0])
        if o in('VMOVDQU8','VMOVDQU8.Z') and len(a)==3 and a[0][0]=='Z': assert size(a[2])==512; return f(f'(.movb {"true" if o[-1]=="Z" else "false"})',n[2],n[0],k=n[1])
        if o=='VPANDND' and len(a)==4: assert all(size(y)==512 for y in(a[0],a[1],a[3])); return f('(.bink .andnd false)',n[3],n[1],n[0],n[2])
        if o=='BSFQ': return x('bsf',s.reg(a[1]),s.reg(a[0]))
        if o=='MOVL' and (m:=re.fullmatch(r'(\d+)\(SP\)\((\w+)\*(\d)\)',a[1])): return x('stx',4,s.reg(m[2]),scale(m[3]),m[1],s.reg(a[0]))
        if len(a)==2 and type(q:=at(a[1])) is int:
            if o=='VMOVD': assert size(a[0])==128; return x('stv',4,q,n[0])
            if o in('MOVQ','MOVL'): return x('sts',dict(Q=8,L=4)[o[-1]],q,s.reg(a[0]))
        if len(a)==2 and type(q:=at(a[0])) is int:
            if o in('MOVQ','MOVL'): return x('lds',dict(Q=8,L=4)[o[-1]],s.reg(a[1]),q)
            if o=='SUBQ': return x('subs',s.reg(a[1]),q)
    def ins(s,o,a):
        if s.ent and (r:=s.entry(o,a)): return r
        adr,n=s.adr,[s.N.get(x) for x in a]; size=lambda x:dict(X=128,Y=256,Z=512)[x[0]]; z=lambda x:x[0] in 'XYZ' and x in s.N; k=lambda x:x[0]=='K' and x in s.N
        f=lambda f,d,a,b='0',k='0':f'.avx (.reg {f} {d} {a} {b} {k})'
        arr=lambda x:re.fullmatch(r'(\d+)?\(SP\)(?:\((\w+)\*([124])\))?',x)
        if o in s.BIN: assert size(a[0])==size(a[1])==size(a[2]); return f(f'(.bin .{o[2:].lower()} {size(a[2])})',n[2],n[1],n[0])
        if o in('VPSLLQ','VPSRLD','VPSRLW'): assert size(a[2])==size(a[1])==512; return f(f'(.shi .{o[2:].lower()} {num(a[0])})',n[2],n[1])
        if o=='VMOVDQA64': assert size(a[1])==size(a[0])==512; return f('.mov',n[1],n[0])
        if o in('VMOVDQA32','VMOVDQA32.Z'): assert size(a[2])==size(a[0])==512; return f(f'(.movk {"true" if o[-1]=="Z" else "false"})',n[2],n[0],k=n[1])
        if o in('VPSHUFB','VPERMD') or o=='VPERMB' and z(a[0]): assert size(a[2])==size(a[1])==size(a[0])==512; return f('.'+o[2:].lower() if o=='VPSHUFB' else '.'+o[1:].lower(),n[2],n[1],n[0])
        if o=='VPERMB': assert size(a[2])==size(a[1])==256; return f'.avx (.permbm {n[2]} {n[1]} {adr(a[0])})'
        if o=='VPERMI2D': assert size(a[2])==512; return f('.permi2d',n[2],n[1],n[0])
        if o=='VPTERNLOGD': assert size(a[3])==512; return f(f'(.ternlog {num(a[0])})',n[3],n[2],n[1])
        if o in('VALIGND','VALIGNQ'): assert size(a[3])==512; return f(f'(.align {dict(D=32,Q=64)[o[-1]]} {num(a[0])})',n[3],n[2],n[1])
        if o=='VPSADBW': assert size(a[2])==512; return f('.sadbw',n[2],n[1],n[0])
        if o in('VPMOVZXBD','VPMOVZXBW'): assert (size(a[0]),size(a[1]))==(dict(D=128,W=256)[o[-1]],512); return f(f'.zxb{o[-1].lower()}',n[1],n[0])
        if o in('VEXTRACTI128','VEXTRACTI32X4','VEXTRACTI64X4'): return f(f'(.extract {256 if o=="VEXTRACTI64X4" else 128} {num(a[0])})',n[2],n[1])
        if o=='VPSHUFD': assert size(a[2])==128; return f(f'(.shufd {num(a[0])})',n[2],n[1])
        if o in('VPTESTMB','VPTESTNMB','VPCMPEQB'):
            c=dict(VPTESTMB='testm',VPTESTNMB='testnm',VPCMPEQB='eq')[o]; assert size(a[0])==size(a[1])==512
            return f'.avx (.cmp .{c} {n[-1]} {f"(some {n[2]})" if len(a)==4 else "none"} {n[1]} {n[0]})'
        if o=='VPCMPUB': assert num(a[0])==5 and size(a[1])==size(a[2])==512; return f'.avx (.cmp .geu {n[3]} none {n[2]} {n[1]})'
        if o in('VMOVDQU64','VMOVDQU32'):
            if z(a[1]): w=size(a[1])//8; return f'.avx (.ldg {w} {n[1]} {s.tab[a[0]]})' if a[0] in s.tab else f'.avx (.ld {w} {n[1]} {adr(a[0])})'
            m=arr(a[1])
            if m: assert size(a[0])==512 and not m[2]; return f'.avx (.sta {int(m[1] or 0)} {n[0]})'
            return f'.avx (.st {size(a[0])//8} {adr(a[1])} {n[0]})'
        if o in('VMOVDQU8.Z','VPEXPANDB.Z'): assert size(a[2])==512; return f'.avx (.{"expand" if o[1]=="P" else "ldk"} {n[2]} {n[1]} {adr(a[0])})'
        if o=='VBROADCASTI32X4': assert size(a[1])==512; return f'.avx (.bcg 16 {n[1]} {s.tab[a[0]]})'
        if o=='VPBROADCASTD': assert size(a[1])==512; return f'.avx (.bcm 4 {n[1]} {adr(a[0])})' if s.mem(a[0]) else f'.avx (.bcast 4 {n[1]} {s.reg(a[0])})'
        if o=='VPBROADCASTQ': assert size(a[1])==512; return f'.avx (.bcast 8 {n[1]} {s.reg(a[0])})'
        if o=='KMOVQ' and k(a[0]): return f'.avx (.kget {s.reg(a[1])} {n[0]})'
        if o in('KMOVQ','KMOVW'): return f'.avx (.kset {dict(Q=8,W=2)[o[-1]]} {n[1]} {s.reg(a[0])})'
        if o=='KSHIFTRQ': return f'.avx (.kshr {n[2]} {n[1]} {num(a[0])})'
        if o in('VMOVD','VMOVQ'): assert size(a[0])==128; return f'.avx (.low {dict(D=4,Q=8)[o[-1]]} {s.reg(a[1])} {n[0]})'
        if o=='POPCNTQ': return f'.avx (.popcnt {s.reg(a[1])} {s.reg(a[0])})'
        if o=='PDEPQ': return f'.avx (.pdep {s.reg(a[2])} {s.reg(a[1])} {s.reg(a[0])})'
        if o=='VZEROUPPER': return '.avx .vzero'
        if o in('MOVBQZX','MOVWQZX','MOVL') and a[0] not in s.slot and (m:=arr(a[0])): return f'.avx (.lda {dict(MOVBQZX=1,MOVWQZX=2,MOVL=4)[o]} {s.reg(a[1])} {s.reg(m[2])} {scale(m[3])} {int(m[1] or 0)})'
        assert not any(z(x) or k(x) for x in a),(o,a)
        return super().ins(o,a)

class Kernel512(Avx512):
    """The Huffman code with AVX-512: `Avx512`, what it has besides, and the steps with numbers of `Avx2`. Its frame has no slots."""
    PLAIN=Avx2(('x',))
    def __init__(s,*a,**k): super().__init__(0,*a,**k); s.slot={}
    def ins(s,o,a):
        adr,n=s.adr,[s.N.get(x) for x in a]; size=lambda x:dict(X=128,Y=256,Z=512)[x[0]]; z=lambda x:x[0] in 'XYZ' and x in s.N; k=lambda x:x[0]=='K' and x in s.N
        f=lambda f,d,a,b='0',k='0':f'.avx (.reg {f} {d} {a} {b} {k})'; x=lambda *p:f'.avx (.{" ".join(map(str,p))})'; t=s.tabat(a[0]) if a else None
        B=dict(VPANDQ='andq',VPXORQ='xorq',VPORD='ord',VPMAXUB='maxub',VPSLLVQ='sllvq',VPMADDUBSW='maddubsw',VPMADDWD='maddwd')|{o:o[2:].lower() for o in s.BIN}
        op,_,q=o.partition('.'); assert q in('','Z','BCST'),o
        if op in B:
            d=n[-1]
            if len(a)==4: assert all(size(y)==512 for y in(a[0],a[1],a[3])) and k(a[2]); return f(f'(.bink .{B[op]} {str(q=="Z").lower()})',d,n[1],n[0],n[2])
            assert not q and size(a[1])==size(a[2])
            if s.mem(a[0]) and not t: return x('binm','.'+B[op],size(a[2])//8,d,n[1],adr(a[0]))
            assert size(a[0])==size(a[2]); return f(f'(.bin .{B[op]} {size(a[2])})',d,n[1],n[0])
        if o in('VPSLLW','VPSRLW','VPSLLD','VPSRLD','VPSLLQ','VPSRLQ'):
            w=size(a[2]); assert size(a[1])==w; c=f'.{o[2:].lower()}'
            return f(f'(.shi {c} {num(a[0])})' if w==512 else f'(.shil {c} {w} {num(a[0])})',n[2],n[1])
        if o=='VPSRLDQ': assert size(a[1])==size(a[2])==128; return f(f'(.shrb {num(a[0])})',n[2],n[1])
        if o=='VPBLENDMB': assert k(a[2]) and size(a[3])==512; return f('.blendb',n[3],n[1],n[0],n[2])
        if o=='VPERMB' and size(a[2])<512: assert size(a[0])==size(a[1])==size(a[2]); return f(f'(.permbl {size(a[2])//8})',n[2],n[1],n[0])
        if o in('VPERMI2B','VPMULTISHIFTQB'): assert size(a[2])==512; return f(dict(VPERMI2B='.permi2b',VPMULTISHIFTQB='.multishift')[o],n[2],n[1],n[0])
        if o in('VPEXPANDB','VPCOMPRESSB') and z(a[0]): assert size(a[2])==512 and k(a[1]); return f(dict(VPEXPANDB='.spread',VPCOMPRESSB='.squeeze')[o],n[2],n[0],k=n[1])
        if o=='VPOPCNTB': assert size(a[1])==512; return f('.popb',n[1],n[0])
        if o=='VGF2P8AFFINEQB': assert num(a[0])==0 and size(a[3])==512; return f('.affine',n[3],n[2],n[1])
        if o=='VPTERNLOGD.BCST': w=size(a[3]); return x('tern',w//8,num(a[0]),n[3],n[2],*s.tabat(a[1]))
        if op=='VPTERNLOGQ': assert size(a[3])==512; return f(f'(.ternlogq {num(a[0])})',n[3],n[2],n[1])
        if op=='VPTERNLOGD' and size(a[3])<512: return f(f'(.ternlogl {size(a[3])} {num(a[0])})',n[3],n[2],n[1])
        if o=='VPCMPUB': assert size(a[1])==512; return x('cmp',{5:'.geu',6:'.gtu'}[num(a[0])],n[-1],f'(some {n[3]})' if len(a)==5 else 'none',n[2],n[1])
        if o=='VPMOVB2M': return x('b2m',n[1],n[0])
        if o in('KANDNQ','KORQ','KXORQ'): return x(o[:-1].lower(),n[2],n[1],n[0])
        if o=='KNOTQ': return x('knot',n[1],n[0])
        if o=='KORTESTQ': return x('ktst',n[1],n[0])
        if o=='KMOVQ' and s.mem(a[0]): return x('kld',n[1],adr(a[0]))
        if o=='KMOVQ' and s.mem(a[1]): return x('kst',adr(a[1]),n[0])
        if o=='VMOVDQU8.Z' and size(a[2])==128: return x('ldkx',n[2],n[1],adr(a[0]))
        if op=='VMOVDQU8' and z(a[0]) and z(a[-1]) and len(a)==3: assert size(a[0])==size(a[2])==512 and k(a[1]); return f(f'(.movb {str(q=="Z").lower()})',n[2],n[0],k=n[1])
        if o=='VMOVDQU8': assert size(a[0])==512 and k(a[1]); return x('stk',adr(a[2]),n[1],n[0])
        if o=='VMOVDQU64' and t: assert size(a[1])==512; return x('ldgo',64,n[1],*t)
        if o=='VMOVDQA64' and s.mem(a[0]): assert size(a[1])==512; return x('ldal',n[1],adr(a[0]))
        if o in('VPBROADCASTD','VPBROADCASTQ') and t: assert size(a[1])==512; return x('bcgo',dict(D=4,Q=8)[o[-1]],n[1],*t)
        if o in('VPBROADCASTB','VPBROADCASTW','VPBROADCASTD','VPBROADCASTQ') and not s.mem(a[0]): assert size(a[1])==512; return x('bcast',dict(B=1,W=2,D=4,Q=8)[o[-1]],n[1],s.reg(a[0]))
        if o=='VPMOVZXBQ': assert size(a[1])==512; return x('zxq',n[1],adr(a[0]))
        if o=='NEGL': return x('negl',s.reg(a[0]))
        if any(z(y) or k(y) for y in a) or o in('VZEROUPPER','POPCNTQ','PDEPQ'): return super().ins(o,a)
        P=s.PLAIN; P.arg,P.saved,P.res,P.byte,P.slot,P.mem=s.arg,s.saved,s.res,s.byte,{},s.mem
        return P.ins(o,a)

class Arm64(Args):
    N=dict(zip([f'R{i}' for i in(0,1,2,3,5,6,7,8,9,10,11,12,13,14,15,16)],
      ['.'+r for r in('ax','cx','dx','bx','si','di','r8','r9','r10','r11','r12','r13','r14','r15','t1','t2')]))|dict(R19='.f2',R20='.f3',R21='.f0',R22='.f1',R23='.f4',R4='(.g 0)',R24='(.g 1)',R25='(.g 2)',R26='(.g 3)',R17='(.g 4)')
    N|={f'{t}{i}{e}':x for i,x in [(i,f'.x{i}') for i in range(6)]+[(i,f'(.v {k})') for k,i in enumerate((6,7,16,17,18,19,20,27,29,30,8,9,10,11,12,13,14,15,21,22,23,24,25,26,28,31))] for t,e in(('F',''),('V',''),('V','.B8'),('V','.B16'),('V','.H8'),('V','.S4'),('V','.D2'))}
    C=dict(BEQ='e',BNE='ne',BLO='b',BHS='ae',BHI='a',BLS='be',BLT='lt',BGE='ge',BGT='gt',BLE='le')
    reg=Amd64.reg; src=Amd64.src
    def adr(s,o):
        m=re.fullmatch(r'(-?\d+)?\((R\d+)\)(?:\((R\d+)(?:<<([123]))?\))?',o); assert m and not(m[1] and m[3]),o
        return f'⟨{s.reg(m[2])}, {"some "+s.reg(m[3]) if m[3] else "none"}, {disp(m[1])}, {scale(m[4] and 1<<int(m[4]))}⟩'
    def jcc(s,o,a):
        if o in('CBZ','CBNZ'): return f'(.{dict(CBZ="z",CBNZ="nz")[o]} {s.reg(a[0])})',a[1]
        if o in('TBZ','TBNZ'):
            k=num(a[0]); return (f'(.{dict(TBZ="even",TBNZ="odd")[o]} {s.reg(a[1])})' if k==0 else f'(.bit {dict(TBZ="false",TBNZ="true")[o]} {k} {s.reg(a[1])})'),a[2]
        return (f'.{s.C[o]}',a[0]) if o in s.C else None
    def ins(s,o,a):
        reg,src,adr,mem=s.reg,s.src,s.adr,s.mem
        if len(a)==2 and o in('ADD','SUB','SUBS','AND','EOR','ORR','LSR','LSL'): a=[a[0],a[1],a[1]]
        if o=='MOVD' and a[0] in s.arg: return f'.arg {reg(a[1])} {s.arg[a[0]]}'
        if o=='MOVBU' and a[0] in s.byte: return f'.argb {reg(a[1])} {s.byte[a[0]][0]} {s.byte[a[0]][1]}'
        if o=='MOVD' and a[0] in s.saved: return f'.saved {reg(a[1])}'
        if o=='MOVD' and a[0] in s.tab: return f'.glob {reg(a[1])} {s.tab[a[0]]}'
        if o=='MOVD' and re.fullmatch(r'\$\w+-\d+\(SP\)',a[0]): return f'.glob {reg(a[1])} {len(s.tabs)}'
        if o=='MOVD' and a[0]=='ZR': a=['$0',a[1]]
        if o=='MOVD' and a[0][:2]=='$-': a=[f'${num(a[0])%2**64}',a[1]]
        # What the Huffman decoder has besides.
        neon=lambda *x:f'.neon (.{" ".join(map(str,x))})'
        regs=lambda o:'['+', '.join(reg(x.strip()) for x in o.strip('[]').split(','))+']'
        post=lambda o:re.fullmatch(r'(\d+)?\((R\d+)\)(?:\((R\d+)\))?',o)
        kind=lambda o:o.strip('[]').rsplit('.',1)[-1]
        if o in('VTBL','VTBX') and kind(a[0])=='B16' and (o=='VTBX' or a[1].count('V')!=2 or 'neon' in s.opts): return neon('tbl',dict(VTBL='false',VTBX='true')[o],reg(a[2]),reg(a[0]),regs(a[1]))
        if o in('VLD1','VST1','VLD1.P','VST1.P') and 'neon' in s.opts:
            m,v=a if o[1]=='L' else a[::-1]; m=post(m); n=v.count('V'); assert all(x.strip(' []').endswith('.B16') for x in v.split(','))
            if m[3]: assert n==1 and o[-1]=='P'; return neon(dict(L='ldr',S='str')[o[1]],reg(v.strip('[]')),reg(m[2]),reg(m[3]))
            assert (o[-1]=='P')==(m[1] is not None) and int(m[1] or 16*n)==16*n; return neon(dict(L='ldm',S='stm')[o[1]],regs(v),reg(m[2]),m[1] or 0)
        if o=='VLD1R.P': m=post(a[0]); assert kind(a[1])=='H8' and m[1]=='2'; return neon('ldh',reg(a[1].strip('[]')),reg(m[2]),2)
        if o=='FMOVD.P': m=post(a[0]); return neon('ldd',reg(a[1]),reg(m[2]),m[1])
        if o in('MOVD.P','MOVW.P','MOVH.P','MOVB.P') and a[0][0]=='R': m=post(a[1]); return neon('st',dict(D=8,W=4,H=2,B=1)[o[3]],reg(a[0]),reg(m[2]),m[1])
        if o in('MOVWU.P','MOVHU.P'): m=post(a[0]); return f'.ldp {dict(W=4,H=2)[o[3]]} {reg(a[1])} {reg(m[2])} {m[1]}'
        if o=='VCNT': assert kind(a[0])==kind(a[1])=='B8'; return neon('cnt',reg(a[1]),reg(a[0]))
        if o=='VUADDLV' and kind(a[0])=='B8': return neon('sum8',reg(a[1]),reg(a[0]))
        if o=='VSLI': assert kind(a[1])==kind(a[2])=='B16'; return neon('sli',reg(a[2]),reg(a[1]),num(a[0]))
        V3=dict(VCMHI=('gtu','B16'),VADDP=('addp','B16'),VCMTST=('tst','B16'),VORR=('orr','B16'),VBSL=('sel','B16'),VUZP1=('uzp','B16'))
        if o in V3: assert all(kind(x)==V3[o][1] for x in a); return neon(V3[o][0],reg(a[2]),reg(a[1]),reg(a[0]))
        if o=='VUSHL': w=dict(B16=1,H8=2,S4=4,D2=8)[kind(a[0])]; assert len({kind(x) for x in a})==1; return neon('ushl',w,reg(a[2]),reg(a[1]),reg(a[0]))
        if o=='VADDV': assert kind(a[0])=='B8'; return neon('sumb',reg(a[1]),reg(a[0]))
        if o=='VEXT': assert all(kind(x)=='B16' for x in a[1:]); return neon('extr',reg(a[3]),reg(a[2]),reg(a[1]),num(a[0]))
        if o=='VMOV' and a[0].endswith('.B[0]'): return neon('getb',reg(a[1]),reg(a[0][:-5]))
        if o=='FMOVD' and a[0][0]=='F' and mem(a[1]): return neon('std',adr(a[1].removesuffix('(ZR)')),reg(a[0]))
        if o=='VMOV' and a[0].endswith('.B16') and a[1].endswith('.B16'): return neon('mov',reg(a[1]),reg(a[0]))
        if o=='VDUP' and a[0][0]=='R': return neon('dup',dict(B16=1,H8=2,D2=8)[kind(a[1])],reg(a[1]),reg(a[0]))
        if o=='VMOVQ': return neon('lit',reg(a[2]),num(a[0]),num(a[1]))
        if o=='FMOVS': return f'.movd {reg(a[1])} {reg(a[0])}' if a[0][0]=='R' else neon('low',reg(a[1]),reg(a[0]))
        c=lambda o:'.'+dict(EQ="e",NE="ne",HI="a",HS="ae",LO="b",LT="lt",GE="ge",LE="le",GT="gt")[o]
        if o=='CSINC': return neon('csinc',c(a[0]),reg(a[3]),reg(a[1]),reg(a[2]))
        if o=='CSEL' and a[1]=='ZR': return neon('czero',c(a[0]),reg(a[3]),reg(a[2]))
        if o=='MADD': return neon('madd',reg(a[3]),reg(a[2]),reg(a[0]),reg(a[1]))
        if o=='SUBS' and '<<' in a[0]: m,k=a[0].split('<<'); return neon('subsl',reg(a[2]),reg(a[1]),reg(m),k)
        if o=='SUBS' and a[0][0]=='$' and 'neon' in s.opts: return neon('subsi',reg(a[2]),reg(a[1]),num(a[0]))
        if o in('ADD','SUB') and a[0]=='ZR': return neon('add0',dict(ADD='false',SUB='true')[o],reg(a[2]),reg(a[1]))
        if o=='TST' and a[0][0]=='$': return f'.tsti {reg(a[1])} {num(a[0])}'
        if o in('MOVD.P','MOVBU.P'):
            w=dict(D=8,B=1)[o[3]]; m=re.fullmatch(r'(\d+)\((R\d+)\)',a[0]); return f'.ldp {w} {reg(a[1])} {reg(m[2])} {m[1]}'
        pair=lambda o:' '.join(reg(x.strip()) for x in o.strip('()').split(','))
        if o in('FLDPQ.P','FSTPQ.P'):
            m,p=a if o=='FLDPQ.P' else a[::-1]; m=re.fullmatch(r'(\d+)\((R\d+)\)',m)
            return f'.{dict(FLDPQ="ld2p",FSTPQ="st2p")[o[:5]]} {pair(p)} {reg(m[2])} {m[1]}'
        if o=='FLDPQ': return f'.ld2 {pair(a[1])} {adr(a[0])}'
        if o=='FSTPQ': return f'.st2 {adr(a[1])} {pair(a[0])}'
        if o=='FMOVD':
            if mem(a[0]): return f'.ldd {reg(a[1])} {adr(a[0])}'
            return f'.{"movxr" if a[0][0]=="R" else "movrx"} {reg(a[1])} {reg(a[0])}'
        if o=='VTBL':
            t=[reg(x.strip()) for x in a[1].strip('[]').split(',')]
            assert a[0].endswith('.B8')==a[2].endswith('.B8')==(len(t)==1)
            return f'.{"tbl8" if len(t)==1 else "tbl"} {reg(a[2])} {" ".join(t)} {reg(a[0])}'
        if o=='MOVB' and a[1] in s.res: k=s.res[a[1]]; return f'.resb {reg(a[0])}' if k<0 else f'.res 1 {k} {reg(a[0])}'
        if o=='MOVD' and a[1] in s.res: k=s.res[a[1]]; return f'.result {src(a[0])}' if k<0 else f'.res 8 {k} {reg(a[0])}'
        if o=='VLD1.P': m=re.fullmatch(r'16\((R\d+)\)',a[0]); return f'.ldxp {reg(a[1].strip("[]"))} {reg(m[1])} 16'
        if o=='VMOVI': assert a[1].endswith('.B16'); return f'.vimm {reg(a[1])} {num(a[0])}'
        V=dict(VEOR='eor',VAND='and',VSUB='sub',VCMEQ='eq',VUMIN='minu',VUMAX='maxu')
        if o in V: assert all(x.endswith('.B16') for x in a); return f'.vop .{V[o]} 16 {reg(a[2])} {reg(a[1])} {reg(a[0])}'
        if o in('VUADDW','VUADDW2'):
            assert a[0].endswith('.B8' if o=='VUADDW' else '.B16') and a[1].endswith('.H8') and a[2].endswith('.H8')
            return f'.vop .{dict(VUADDW="addwl",VUADDW2="addwh")[o]} 16 {reg(a[2])} {reg(a[1])} {reg(a[0])}'
        if o=='VUSHR': assert all(x.endswith('.B16') for x in a[1:]); return f'.vsr 1 {num(a[0])} {reg(a[2])} {reg(a[1])}'
        if o=='VUADDLV': return f'.addv {dict(B16=1,H8=2)[a[0].split(".")[1]]} {reg(a[1])} {reg(a[0])}'
        if o=='VMOV' and a[0][0]=='R': m=re.fullmatch(r'(V\d+)\.D\[([01])\]',a[1]); return f'.insd {m[2]} {reg(m[1])} {reg(a[0])}'
        if o=='NEG': return f'.neg {reg(a[1])} {reg(a[0])}'
        if o=='SUB' and '>>' in a[0]: m,k=a[0].split('>>'); return f'.subr {reg(a[2])} {reg(a[1])} {reg(m)} {k}'
        if o=='VMOV': m=re.fullmatch(r'(V\d+)\.([HSD])\[(\d)\]',a[0]); return f'.movl {dict(H=2,S=4,D=8)[m[2]]} {m[3]} {reg(a[1])} {reg(m[1])}'
        if o=='CMN': assert num(a[0])==1; return f'.cmp .q {reg(a[1])} (.i {2**64-1})'
        if o=='VADD': assert all(x.endswith('.B16') for x in a); return f'.vadd {reg(a[2])} {reg(a[1])} {reg(a[0])}'
        if o=='UBFX': return f'.bfx {reg(a[3])} {reg(a[1])} {num(a[0])} {num(a[2])}'
        if o=='BIC': return f'.bic {reg(a[2])} {reg(a[1])} {reg(a[0])}'
        if o=='ORR' and '>>' in a[0]: m,k=a[0].split('>>'); return neon('orsr',reg(a[2]),reg(a[1]),reg(m),k)
        if o=='ORR' and '<<' in a[0]: m,k=a[0].split('<<'); return f'.orl {reg(a[2])} {reg(a[1])} {reg(m)} {k}'
        if o in('ADD','ADDS') and '>>' in a[0]: m,k=a[0].split('>>'); return f'.{dict(ADD="addr",ADDS="addrs")[o]} {reg(a[2])} {reg(a[1])} {reg(m)} {k}'
        if o=='CMP' and '>>' in a[0]: m,k=a[0].split('>>'); return f'.cmpr {reg(a[1])} {reg(m)} {k}'
        if o=='CSET': return f'.cset .{dict(NE="ne",LO="b",EQ="e")[a[0]]} {reg(a[1])}'
        if o=='ORR': return f'.orq {reg(a[2])} {reg(a[1])} {src(a[0])}'
        if o=='NEGW': assert a[0]==a[-1]; return f'.avx (.negl {reg(a[-1])})'
        if o=='EORW' and a[0][0]=='$': assert a[1]==a[-1]; return f'.avx2 (.xorl {reg(a[-1])} {num(a[0])})'
        if o=='ORRW' and a[0][0]=='$': return f'.ori {reg(a[-1])} {reg(a[1])} {num(a[0])}'
        if o=='EOR' and a[0][0]=='$': return f'.xori {reg(a[2])} {reg(a[1])} {num(a[0])}'
        if o=='LSL' and a[0][0]!='$': return f'.shlv {reg(a[2])} {reg(a[1])} {reg(a[0])}'
        if o=='AND' and a[0][0]=='$' and num(a[0])&(num(a[0])+1): return f'.andi {reg(a[2])} {reg(a[1])} {num(a[0])}'
        if o=='CCMP': assert a[0]=='HS' and num(a[3])==0; return f'.ccmp {reg(a[1])} {reg(a[2])}'
        if o=='LSR' and a[0][0]!='$': return f'.shrv {reg(a[2])} {reg(a[1])} {reg(a[0])}'
        if o in('AND','ANDW') and a[0][0]!='$': return f'.and {".d" if o=="ANDW" else ".q"} {reg(a[2])} {reg(a[1])} {reg(a[0])}'
        if o=='MOVD' and a[1] in (*RET,*s.saved): return f'.result {src(a[0])}'
        if o=='MOVD' and not mem(a[0]) and not mem(a[1]): return f'.mov .q {reg(a[1])} {src(a[0])}'
        if o=='MOVW' and a[1] in s.slot: return f'.bfi 4 {reg(a[1])} {reg(a[0])}'   # the slot keeps its high half
        W=dict(MOVBU=1,MOVB=1,MOVHU=2,MOVH=2,MOVWU=4,MOVW=4,MOVD=8)
        if o in W:
            w=W[o]
            if mem(a[0]): assert o=='MOVD' or o[-1]=='U'; return f'.ld {w} {reg(a[1])} {adr(a[0])}'
            if mem(a[1]): assert o=='MOVD' or o[-1]!='U'; return f'.st {w} {adr(a[1])} {reg(a[0])}'
            assert o[-1]=='U'; return f'.mov .d {reg(a[1])} {src(a[0])}' if w==4 else f'.ext {reg(a[1])} {reg(a[0])} {8*w}'
        if o=='FMOVQ': return f'.ldx {reg(a[1])} {adr(a[0])}' if mem(a[0]) else f'.stx {adr(a[1])} {reg(a[0])}'
        z='.d' if o[-1]=='W' else '.q'
        if o=='ADD' and '<<' in a[0]: m,k=a[0].split('<<'); return f'.adds {reg(a[2])} {reg(a[1])} {reg(m)} {k}'
        if o in('SUBW','SUBSW'): return f'.{dict(SUBW="sub32",SUBSW="subs32")[o]} {reg(a[2])} {reg(a[1])} {src(a[0])}'
        if o=='MUL': return f'.mul {reg(a[2])} {reg(a[1])} {reg(a[0])}'
        if o=='EOR': return f'.xor {reg(a[2])} {reg(a[1])} {reg(a[0])}'
        if o in('LSL','LSLW'): return f'.shl {z} {reg(a[2])} {reg(a[1])} {num(a[0])}'
        if o=='ASR': return f'.sar {reg(a[2])} {reg(a[1])} {num(a[0])}'
        if o in('RBIT','CLZ'): return f'.{o.lower()} {reg(a[1])} {reg(a[0])}'
        if o in('ADD','ADDW'): return f'.add {z} {reg(a[2])} {reg(a[1])} {src(a[0])}'
        if o in('SUB','SUBS'): return f'.{o.lower()} {reg(a[2])} {reg(a[1])} {src(a[0])}'
        if o in('LSR','LSRW'): return f'.shr {z} {reg(a[2])} {reg(a[1])} {num(a[0])}'
        if o in('AND','ANDW'): return f'.low {z} {reg(a[2])} {reg(a[1])} {bits(a[0])}'
        if o=='ANDS': return f'.lows {z} {reg(a[2])} {reg(a[1])} {bits(a[0])}'
        if o in('CMP','CMPW'): return f'.cmp {z} {reg(a[1])} {src(a[0])}'
        if o=='TST' and a[0]!=a[1]: return f'.tsts {reg(a[1])} {reg(a[0])}'
        if o in('TST','TSTW'): assert a[0]==a[1]; return f'.tst {z} {reg(a[0])}'
        if o=='ORRW' and a[0][0]!='$': return f'.or {reg(a[2])} {reg(a[1])} {reg(a[0])}'
        if o in('CSEL','CSELW'): return f'.csel .{dict(EQ="e",NE="ne",HI="a",HS="ae",LO="b",LT="lt",GE="ge",LE="le",GT="gt")[a[0]]} {z} {reg(a[3])} {reg(a[1])} {reg(a[2])}'
        if o=='BFI': assert num(a[0])==0 and num(a[2]) in(8,16); return f'.bfi {num(a[2])//8} {reg(a[3])} {reg(a[1])}'
        assert 0,(o,a)

def lines(A,b):
    r=[]
    for j,(o,a) in enumerate(b):
        c=A.jcc(o,a)
        # An `add` of arm64 that comes between a compare and what reads its flags: the machine's `add` leaves them undefined, and `lea` keeps them.
        if isinstance(A,Arm64) and o=='ADD' and re.fullmatch(r'R\d+',a[0]) and b[j+1][0]=='CSEL': r.append(f'.i (.lea .q {A.reg(a[-1])} ⟨{A.reg(a[1])}, some {A.reg(a[0])}, 0, 0, .x1⟩)')
        elif isinstance(A,Kernel512) and o=='ORQ' and b[j+1][0] in('JZ','JEQ'): r.append(f'.i (.avx2 (.orz {A.reg(a[1])} {A.reg(a[0])}))')
        elif isinstance(A,Kernel512) and o=='ADDQ' and a[0][0]=='$' and b[j+1][0] in('JZ','JEQ'): r.append(f'.i (.avx2 (.addz {A.reg(a[1])} {num(a[0])}))')
        elif isinstance(A,Avx512) and o=='ANDQ' and a[0][0]!='$' and b[j+1][0] in('JNZ','JNE'): r.append(f'.i (.avx2 (.andz {A.reg(a[1])} {A.reg(a[0])}))')
        # A shift whose result a `JZ` asks for, with nothing but address computations between them.
        elif isinstance(A,Amd64) and o=='SHRQ' and a[0][0]=='$' and next((x for x,_ in b[j+1:] if x!='LEAQ'),'') in('JZ','JEQ'): r.append(f'.i (.avx2 (.shr {A.reg(a[1])} {num(a[0])}))')
        elif c: r.append(f'.jcc {c[0]} .{c[1]}')
        elif o=='JMP': r.append(f'.jmp .{a[0]}')
        elif o=='RET': r.append('.ret')
        else: r.append(f'.i ({A.ins(o,a)})')
    assert r and r[-1].split()[0] in('.jmp','.ret'),b
    return r
