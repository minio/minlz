"""Compares a proved listing with the machine code that Go linked. Both are walked together from the first instruction after the
prologue, and every instruction, branch condition, branch target and return has to agree. What is linked and not reached is an
error, but for a jump that Go has sent others around. A listing is printed by a Dump*.lean: "L" starts a label, "i" is an instruction, "t" one that GNU as assembles, "sym" puts the
address of a symbol in a register, "rip" is an instruction whose operand in memory is a symbol, or some bytes after it, where the text has RAX, and the rest are jumps. A symbol
"const.l.h" is a constant of 16 bytes that Go's linker placed: whatever its address is, those bytes have to be there.

It follows match.py of lz4's proofs (pierrec/lz4#353)."""
import collections,os,re,subprocess,tempfile

def listing(text):
    B={}
    for l in text.splitlines():
        k,_,r=l.strip().partition(' ')
        if k=='L': B[r]=cur=[]
        elif k: cur.append((k,r.strip()))
    return B
def assemble(gas,objdump,src):
    with tempfile.TemporaryDirectory() as d:
        s,o=os.path.join(d,'a.s'),os.path.join(d,'a.o'); open(s,'w').write(src)
        subprocess.run([gas,'-o',o,s],check=True)
        return subprocess.run([objdump,'-d','-z',o],capture_output=True,text=True,check=True).stdout
class Mismatch(Exception): pass

class Arm64:
    objdump='aarch64-linux-gnu-objdump'; gas='aarch64-linux-gnu-as'; NOP=0xd503201f
    RET=0xd65f03c0
    @staticmethod
    def words(t): return {int(m[1],16):int(m[2],16) for m in re.finditer(r'^ +([0-9a-f]+):\t([0-9a-f]{8})',t,re.M)}
    def __init__(s,B,code,frame):
        s.M=s.words(code); s.calls={int(a,16):f for a,f in re.findall(r'^ +([0-9a-f]+):\t[0-9a-f]{8} \tbl\t[0-9a-f]+ <(\S+)>$',code,re.M)}; s.frame=frame; s.first=min(s.M); s.nx=lambda a:a+4
        u=sorted({r for b in B.values() for k,r in b if k=='t'}); s.T={}
        if u:
            d=s.words(assemble(s.gas,s.objdump,''.join(x+'\n' for x in u))); assert len(d)==len(u)
            s.T={x:d[4*i] for i,x in enumerate(u)}
    def nop(s,a): return s.M.get(a)==s.NOP
    def seq(s,a,W,what):
        for w in W:
            if s.M.get(a)!=w: raise Mismatch(what,hex(a),hex(s.M.get(a,0)),hex(w))
            s.used.add(a); a+=4
        return a
    # What Go adds to a function with a frame, which here is one that calls none: `str x30, [sp, #-frame]!`, `stur x29, [sp, #-8]` and
    # `sub x29, sp, #8`; and at the end `add x29, sp, #frame-8` and `add sp, sp, #frame`. Nothing to one without.
    def grow(s,a):
        """What Go puts before the prologue of a function without NOSPLIT whose frame is over 128 bytes: `ldr x16, [x28, #16]`, `sub x17, sp, #frame-128`, `cmp x17, x16`
        and `b.ls`. If the stack has no room for the frame, `mov x3, x30` and a call make it larger, and the function starts again."""
        guard=0xf9400b90
        if s.M[a]!=guard: return a
        b=s.seq(a,[guard,0xd10003f1|(s.frame-128)<<10,0xeb10023f],'stack check'); e=s.jcc(b,'9'); c=s.seq(e,[0xaa1e03e3],'stack check')
        if s.calls.get(c)!='runtime.morestack_noctxt.abi0': raise Mismatch('stack check',hex(c),s.calls.get(c))
        s.used.add(c)
        if s.jmp(c+4)!=a: raise Mismatch('stack check',hex(c+4),hex(s.M[c+4]))
        return b+4
    def pro(s,a): a=s.grow(a); return s.seq(a,[0xf8000ffe|(-s.frame&0x1ff)<<12,0xf81f83fd,0xd10023fd] if s.frame else [],'prologue')
    def epi(s,a): return s.seq(a,[0x910003fd|(s.frame-8)<<10,0x910003ff|s.frame<<10,s.RET] if s.frame else [s.RET],'ret')
    def ins(s,a,k,r): return s.seq(a,[s.T[r]] if k=='t' else [int(x) for x in r.split()],r)
    @staticmethod
    def sx(v,b): return v-(1<<b) if v>>(b-1)&1 else v
    def jcc(s,a,c):
        w=s.M[a]; bad=Mismatch('branch',hex(a),hex(w),c)
        if c[0]=='c':   # CBZ and CBNZ of 64 bits
            op,r=c.split(',')
            if w&0xff00001f!=dict(cbz=0xb4000000,cbnz=0xb5000000)[op]|int(r): raise bad
            s.used.add(a); return a+4*s.sx(w>>5&0x7ffff,19)
        if c[0]=='t':   # TBZ and TBNZ, whose bit number is in b5:b40
            op,r,k=c.split(','); k=int(k)
            if w&0xfff8001f!=dict(tbz=0x36000000,tbnz=0x37000000)[op]|int(r)|(k>>5)<<31|(k&31)<<19: raise bad
            s.used.add(a); return a+4*s.sx(w>>5&0x3fff,14)
        if w>>24!=0x54 or w&31!=int(c): raise bad
        s.used.add(a); return a+4*s.sx(w>>5&0x7ffff,19)
    def sym(s,a,r,ok):   # adrp and add
        r=int(r); w=s.M.get(a,0); x=s.M.get(a+4,0)
        if w&0x9f00001f!=0x90000000|r or x&0xffc003ff!=0x91000000|r<<5|r or not ok((a>>12<<12)+(s.sx((w>>5&0x7ffff)<<2|w>>29&3,21)<<12)+(x>>10&0xfff)):
            raise Mismatch('address',hex(a),hex(w),hex(x))
        s.used|={a,a+4}; return a+8
    def jmp(s,a):
        w=s.M[a]
        if w>>26!=5: return a
        s.used.add(a); return a+4*s.sx(w&0x3ffffff,26)

class Amd64:
    """The listing is in Intel's syntax, so GNU as assembles that, objdump reads it and Go's code, and the texts are compared."""
    objdump='objdump'; gas='as'
    r64={**{f'r{i}':f'r{i}d' for i in range(8,16)},**{'r'+x:'e'+x for x in('ax','bx','cx','dx','si','di','bp')}}
    @staticmethod
    def dis(t): return re.findall(r'^ +([0-9a-f]+):\t(?:[0-9a-f]{2} )+ *(?:\t(.*))?$',t,re.M)
    clean=staticmethod(lambda t:re.sub(r'\s+',' ',re.sub(r'\s*(#|<).*','',t)).strip())
    def __init__(s,B,code,frame):
        raw=[(int(a,16),t) for a,t in s.dis(code) if t]; s.M=dict(raw); s.frame=frame; s.first=raw[0][0]
        n=dict(zip([a for a,_ in raw],[a for a,_ in raw[1:]]+[None])); s.nx=n.__getitem__; s.eqv=collections.Counter()
        u=sorted({r for b in B.values() for k,r in b if k=='i'}|{r.split(' ',1)[1] for b in B.values() for k,r in b if k=='rip'})
        d=[t for _,t in s.dis(assemble(s.gas,s.objdump,'.intel_syntax noprefix\n'+''.join(x+'\n' for x in u))) if t]; assert len(d)==len(u),(len(d),len(u))
        s.X=dict(zip(u,map(s.clean,d)))
    def nop(s,a): c=s.clean(s.M[a]) if a in s.M else ''; return bool(re.fullmatch(r'(data16 )*(cs )?nop[wl]?( [^ ]+)?|xchg %ax,%ax',c))
    def seq(s,a,W,what):
        for w in W:
            if s.clean(s.M[a])!=w: raise Mismatch(what,hex(a),s.M[a],w)
            s.used.add(a); a=s.nx(a)
        return a
    def grow(s,a):
        """What Go puts before the prologue of a function without NOSPLIT: if the stack has no room for the frame, it is made larger, and the function starts again."""
        tls='mov %fs:0xfffffffffffffff8,%r14'
        if s.clean(s.M[a])!=tls: return a
        b=s.seq(a,[tls,f'lea -{s.frame+8-128:#x}(%rsp),%r12','cmp 0x10(%r14),%r12'],'stack check'); e=s.jcc(b,'be')
        if not re.fullmatch(r'call +[0-9a-f]+ <runtime\.morestack_noctxt\.abi0>',s.M.get(e,'').strip()): raise Mismatch('stack check',hex(e),s.M.get(e))
        s.used.add(e); j=s.nx(e)
        if s.jmp(j)!=a: raise Mismatch('stack check',hex(j),s.M[j])
        return s.nx(b)
    def pro(s,a): a=s.grow(a); return s.seq(a,['push %rbp','mov %rsp,%rbp',f'sub ${s.frame:#x},%rsp'] if s.frame else [],'prologue')
    def epi(s,a): return s.seq(a,[f'add ${s.frame:#x},%rsp','pop %rbp','ret'] if s.frame else ['ret'],'ret')
    def same(s,p,g):
        """Whether the proved `p` and Go's `g` are the same instruction. The spellings that Go picks are counted."""
        if p==g: return True
        def ok(w): s.eqv[w]+=1; return True
        m=re.fullmatch(r'movz([bw])q (.*),%(\w+)',g)
        if m and p==f'movz{m[1]}l {m[2]},%{s.r64[m[3]]}': return ok('movzx to 64 or 32 bits')
        a,b=(re.fullmatch(r'mov(?:abs)? \$(0x[0-9a-f]+),%(\w+)',x) for x in(p,g))
        if a and b:
            v=int(b[1],16)
            if b[2]==s.r64.get(a[2]) and int(a[1],16)==v<2**32: return ok('mov imm to 32-bit register')
            if a[2]==b[2] and int(a[1],16)==v: return ok('mov imm, movabs')
        m=re.fullmatch(r'(.*\()(%\w+),(%\w+),1(\).*)',g)
        if m and p==f'{m[1]}{m[3]},{m[2]},1{m[4]}': return ok('base and index swapped, scale 1')
        m=re.fullmatch(r'(test\w* +)(%\w+),(%\w+)',g)
        if m and p==f'{m[1]}{m[3]},{m[2]}': return ok('test, operands swapped')
        # Without a mask, the size of the elements makes no difference to a move, and the upper half of a register need not be read.
        if '{' not in p and re.sub(r'^vmovdqu(32|64)? ','vmovdqu64 ',g)==p: return ok('vmovdqu, other sizes of elements')
        m=re.fullmatch(r'vextracti(?:128|32x4) \$0x1,%ymm(\d+),(%xmm\d+)',g)
        if m and p==f'vextracti32x4 $0x1,%zmm{m[1]},{m[2]}': return ok('vextracti128 or vextracti32x4 from ymm, vextracti32x4 from zmm')
        return False
    def text(s,a):
        """The instruction at `a`. The theorems don't say that BP is kept. Go saves and restores it in a function with a frame, so one without may not touch it."""
        if not s.frame and re.search(r'%[re]?bpl?\b|\bleave|\benter',s.M[a]): raise Mismatch('BP in a function without a frame',hex(a),s.M[a])
        return s.M[a]
    def ins(s,a,k,r):
        t=s.text(a)
        if k!='i' or not s.same(s.X[r],s.clean(t)): raise Mismatch(hex(a),t,r)
        s.used.add(a); return s.nx(a)
    def jcc(s,a,c):
        t=s.clean(s.M[a]).split()
        if t[0]!='j'+c: raise Mismatch('branch',hex(a),t,c)
        s.used.add(a); return int(t[1],16)
    def sym(s,a,r,ok):
        m=re.fullmatch(r'lea +-?0x[0-9a-f]+\(%rip\),%(\w+) +# ([0-9a-f]+) <.*',s.text(a))
        if not m or m[1]!=r or not ok(int(m[2],16)): raise Mismatch('address',hex(a),s.M[a],r)
        s.used.add(a); return s.nx(a)
    def rip(s,a,r,at):
        """The operand of `r` is `o` bytes after RAX, which stands for the symbol, so nothing else there may be RAX. Go's is relative to RIP."""
        p=re.split(r'(?:(0x[0-9a-f]+)|(?<![0-9a-fx]))\(%rax\)',s.X[r]); m=re.fullmatch(r'(.*?)(-?0x[0-9a-f]+)\(%rip\)(.*?) +# ([0-9a-f]+) <.*',s.text(a))
        if len(p)!=3 or re.search(r'%([re]?ax|a[lh])\b',p[0]+p[2]) or not m or int(m[4],16)!=at+int(p[1] or '0',16) or not s.same(p[0]+'(%rip)'+p[2],s.clean(f'{m[1]}(%rip){m[3]}')):
            raise Mismatch('table',hex(a),s.M[a],r,hex(at))
        s.used.add(a); return s.nx(a)
    def jmp(s,a):
        t=s.clean(s.M[a]).split()
        if t[0]!='jmp': return a
        s.used.add(a); return int(t[1],16)

def match(arch,B,code,frame,syms,data=None,entry='entry'):
    """`syms` has the addresses of the symbols, and `data` gives bytes of the program: `data(at, n)`. Returns the numbers of labels and of instructions that agree, or raises Mismatch."""
    A=arch(B,code,frame); A.used=set(); seen=set(); silent={}; work=[(entry,A.pro(A.first))]
    while work:
        l,a=work.pop()
        if (l,a) in seen: continue
        seen.add((l,a)); start=a
        for k,r in B[l]:
            while A.nop(a): A.used.add(a); a=A.nx(a)
            if a not in A.M: raise Mismatch(l,'past the end')
            if k=='jcc': c,t=r.split(); work.append((t,A.jcc(a,c))); a=A.nx(a)
            elif k=='jmp':
                b=A.jmp(a); work.append((r,b))
                if a==b==start: silent[l,a]=r   # Go left out the jump, and nothing is before it
                break
            elif k=='ret': A.epi(a); break
            elif k=='sym':
                r,n=r.split()
                if n.startswith('const.'): x,y=map(int,n.split('.')[1:]); a=A.sym(a,r,lambda at:bytes(data(at,16))==(x|y<<64).to_bytes(16,'little')); continue
                if n not in syms: raise Mismatch(l,'no symbol',n)
                a=A.sym(a,r,lambda at:at==syms[n])
            elif k=='rip':
                n,r=r.split(' ',1)
                if n not in syms: raise Mismatch(l,'no symbol',n)
                a=A.rip(a,r,syms[n])
            elif k in'it': a=A.ins(a,k,r)
            else: raise Mismatch(l,'the listing has',k,r)
        else: raise Mismatch(l,'the listing runs off its end')
    for l,a in silent:
        n=0
        while (l,a) in silent:
            l=silent[l,a]; n+=1
            if n>len(B): raise Mismatch(l,'the listing loops here, and the code does not')
    end=max(A.used); n=len(A.used)
    rest=[a for a in A.M if a not in A.used and not A.nop(a) and not (a>end and A.M[a]==0)]   # zeros up to the next function
    # Go sends a branch to a block that is only a jump on to where that jump goes. The jump itself can stay behind, where nothing reaches it.
    # avo can write the same jump twice in a row, and nothing reaches the second one.
    on={a for _,a in silent}; reached=set(A.used); jump=lambda a:A.jmp(a)!=a
    def again(a): b=max((x for x in A.M if x<a),default=a); return b in reached and jump(a) and jump(b) and A.jmp(a)==A.jmp(b)
    rest=[hex(a) for a in rest if A.jmp(a) not in on and not again(a)]
    if rest: raise Mismatch('linked but not proved',rest[:20])
    left={l for l in B if B[l]}-{l for l,_ in seen}
    if left: raise Mismatch('proved but not linked',sorted(left))
    return len({l for l,_ in seen}),n
