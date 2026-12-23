#!/usr/bin/env python3
"""Prints decodeBlockAsm from asm_amd64.s and asm_arm64.s as Lean data, in the terms of Minlz/Decode/Machine.lean: one step for
each instruction, and a jump where a block runs into the next. Refuses what it does not know. The theorems are about what is
printed, and check.py compares that with the machine code that Go links.

Usage: gen_decode.py asm_amd64.s asm_arm64.s"""
import re,sys
FN='decodeBlockAsm'

def parse(path):
    """The blocks of the function, by label, and the labels in order."""
    B,cur,order={},None,[]
    def start(n):
        nonlocal cur
        if cur is not None: B[cur].append(('JMP',[n]))
        assert n not in B,n
        cur=n; order.append(n); B[n]=[]
    on=False
    for l in open(path):
        l=l.split('//')[0].strip()
        if l.startswith('TEXT'):
            if on: break
            on=l.startswith(f'TEXT ·{FN}(SB)')
            if on: start('entry')
            continue
        if not on or not l or l.startswith('#') or l.startswith('PCALIGN'): continue
        if l.endswith(':'): start(re.sub(rf'^{FN}_','',l[:-1]))
        else:
            p=l.split(None,1); a=[o.strip() for o in re.split(r',(?![^(]*\))',p[1])] if len(p)>1 else []
            B[cur].append((p[0],[re.sub(rf'^{FN}_','',o) for o in a]))
    assert order,path
    for b in B.values():
        for k,(o,a) in enumerate(b):
            if o in('JMP','RET'): del b[k+1:]; break
    return B,order

def num(o): assert o[0]=='$',o; return int(o[1:],0)
def bits(o):
    """`k`, where the operand is 2^k-1."""
    n=num(o); k=n.bit_length(); assert k>0 and n==2**k-1,o; return k
ARG={'dst_base+0(FP)':'dstBase','dst_len+8(FP)':'dstLen','src_base+24(FP)':'srcBase','src_len+32(FP)':'srcLen'}
RET='ret+48(FP)'
def disp(d): d=int(d or 0); return f'{max(d,0)}, {max(-d,0)}'
mem=lambda o:'(' in o

class Amd64:
    N={r:'.'+r.lower() for r in('AX','BX','CX','DX','SI','DI','BP','R8','R9','R10','R11','R12','R13','R14','R15')}|{f'X{i}':f'.x{i}' for i in range(6)}
    N|={r+'L':'.'+r.lower()+'x' for r in 'ABCD'}   # Go's names of the low bytes
    C=dict(JE='e',JEQ='e',JZ='e',JNE='ne',JNZ='ne',JB='b',JC='b',JAE='ae',JNC='ae',JA='a',JBE='be',JNA='be')
    def reg(s,o): return s.N[o]
    def src(s,o): return f'(.i {num(o)})' if o[0]=='$' else f'(.r {s.reg(o)})'
    def adr(s,o):
        m=re.fullmatch(r'(-?\d+)?\((\w+)\)(?:\((\w+)\*1\))?',o); assert m,o
        return f'⟨{s.reg(m[2])}, {"some "+s.reg(m[3]) if m[3] else "none"}, {disp(m[1])}⟩'
    def jcc(s,o,a): return (f'.{s.C[o]}',a[0]) if o in s.C else None
    def ins(s,o,a):
        reg,src,adr=s.reg,s.src,s.adr
        if o=='MOVQ' and a[0] in ARG: return f'.arg {reg(a[1])} .{ARG[a[0]]}'
        if o=='MOVQ' and a[1]==RET: assert a[0][0]=='$'; return f'.result {src(a[0])}'
        if o in('MOVQ','MOVL'):
            w,z=dict(MOVQ=(8,'.q'),MOVL=(4,'.d'))[o]
            if mem(a[0]): return f'.ld {w} {reg(a[1])} {adr(a[0])}'
            if mem(a[1]): return f'.st {w} {adr(a[1])} {reg(a[0])}'
            return f'.mov {z} {reg(a[1])} {src(a[0])}'
        if o in('MOVB','MOVW'):
            w=dict(MOVB=1,MOVW=2)[o]
            if mem(a[0]): return f'.ldlo {w} {reg(a[1])} {adr(a[0])}'
            assert mem(a[1]); return f'.st {w} {adr(a[1])} {reg(a[0])}'
        if o in('MOVBQZX','MOVBLZX','MOVWQZX','MOVWLZX'):
            w=dict(B=1,W=2)[o[3]]
            return f'.ld {w} {reg(a[1])} {adr(a[0])}' if mem(a[0]) else f'.ext {reg(a[1])} {reg(a[0])} {8*w}'
        if o in('MOVOU','MOVOA'):
            if mem(a[0]): assert o=='MOVOU'; return f'.ldx {reg(a[1])} {adr(a[0])}'
            return f'.{dict(MOVOU="stx",MOVOA="stxa")[o]} {adr(a[1])} {reg(a[0])}'
        z={'Q':'.q','L':'.d'}.get(o[-1])
        if o in('LEAQ','LEAL'): return f'.lea {z} {reg(a[1])} {adr(a[0])}'
        if o in('ADDQ','ADDL'): return f'.add {z} {reg(a[1])} {reg(a[1])} {src(a[0])}'
        if o=='SUBQ': return f'.subs {reg(a[1])} {reg(a[1])} {src(a[0])}'
        if o in('INCQ','INCL'): return f'.inc {z} {reg(a[0])}'
        if o=='DECQ': return f'.dec {reg(a[0])}'
        if o in('SHRQ','SHRL'): return f'.shr {z} {reg(a[1])} {reg(a[1])} {num(a[0])}'
        if o in('ANDQ','ANDL'): assert bits(a[0])<=31; return f'.lows {z} {reg(a[1])} {reg(a[1])} {bits(a[0])}'
        if o in('CMPQ','CMPL'): return f'.cmp {z} {reg(a[0])} {src(a[1])}'
        if o in('TESTQ','TESTL'): assert a[0]==a[1]; return f'.tst {z} {reg(a[0])}'
        if o=='BTL': assert num(a[0])==0; return f'.bt {reg(a[1])}'
        if o=='XORQ': assert a[0]==a[1]; return f'.zero {reg(a[0])}'
        if o in('CMOVQEQ','CMOVLEQ'): z=dict(Q='.q',L='.d')[o[4]]; return f'.csel {z} {reg(a[1])} {reg(a[0])} {reg(a[1])}'
        assert 0,(o,a)

class Arm64:
    N=dict(zip([f'R{i}' for i in(0,1,2,3,5,6,7,8,9,10,11,12,13,14,15,16)],
      ['.'+r for r in('ax','cx','dx','bx','si','di','r8','r9','r10','r11','r12','r13','r14','r15','t1','t2')]))|{'F0':'.x0','F1':'.x1'}
    C=dict(BEQ='e',BNE='ne',BLO='b',BHS='ae',BHI='a',BLS='be')
    reg=Amd64.reg; src=Amd64.src
    def adr(s,o):
        m=re.fullmatch(r'(-?\d+)?\((R\d+)\)(?:\((R\d+)\))?',o); assert m and not(m[1] and m[3]),o
        return f'⟨{s.reg(m[2])}, {"some "+s.reg(m[3]) if m[3] else "none"}, {disp(m[1])}⟩'
    def jcc(s,o,a):
        if o in('TBZ','TBNZ'): assert num(a[0])==0; return f'(.{dict(TBZ="even",TBNZ="odd")[o]} {s.reg(a[1])})',a[2]
        return (f'.{s.C[o]}',a[0]) if o in s.C else None
    def ins(s,o,a):
        reg,src,adr=s.reg,s.src,s.adr
        if o=='MOVD' and a[0] in ARG: return f'.arg {reg(a[1])} .{ARG[a[0]]}'
        if o=='MOVD' and a[1]==RET: return f'.result {src(a[0])}'
        if o=='MOVD' and not mem(a[0]) and not mem(a[1]): return f'.mov .q {reg(a[1])} {src(a[0])}'
        W=dict(MOVBU=1,MOVB=1,MOVHU=2,MOVH=2,MOVWU=4,MOVW=4,MOVD=8)
        if o in W:
            w=W[o]
            if mem(a[0]): assert o=='MOVD' or o[-1]=='U'; return f'.ld {w} {reg(a[1])} {adr(a[0])}'
            if mem(a[1]): assert o=='MOVD' or o[-1]!='U'; return f'.st {w} {adr(a[1])} {reg(a[0])}'
            assert o[-1]=='U'; return f'.mov .d {reg(a[1])} {src(a[0])}' if w==4 else f'.ext {reg(a[1])} {reg(a[0])} {8*w}'
        if o=='FMOVQ': return f'.ldx {reg(a[1])} {adr(a[0])}' if mem(a[0]) else f'.stx {adr(a[1])} {reg(a[0])}'
        z='.d' if o[-1]=='W' else '.q'
        if o in('ADD','ADDW'): return f'.add {z} {reg(a[2])} {reg(a[1])} {src(a[0])}'
        if o in('SUB','SUBS'): return f'.{o.lower()} {reg(a[2])} {reg(a[1])} {src(a[0])}'
        if o in('LSR','LSRW'): return f'.shr {z} {reg(a[2])} {reg(a[1])} {num(a[0])}'
        if o in('AND','ANDW'): return f'.low {z} {reg(a[2])} {reg(a[1])} {bits(a[0])}'
        if o=='ANDS': return f'.lows {z} {reg(a[2])} {reg(a[1])} {bits(a[0])}'
        if o in('CMP','CMPW'): return f'.cmp {z} {reg(a[1])} {src(a[0])}'
        if o=='TSTW': assert a[0]==a[1]; return f'.tst {z} {reg(a[0])}'
        if o in('CSEL','CSELW'): assert a[0]=='EQ'; return f'.csel {z} {reg(a[3])} {reg(a[1])} {reg(a[2])}'
        if o=='BFI': assert num(a[0])==0 and num(a[2]) in(8,16); return f'.bfi {num(a[2])//8} {reg(a[3])} {reg(a[1])}'
        assert 0,(o,a)

def lines(A,b):
    r=[]
    for o,a in b:
        c=A.jcc(o,a)
        if c: r.append(f'.jcc {c[0]} .{c[1]}')
        elif o=='JMP': r.append(f'.jmp .{a[0]}')
        elif o=='RET': r.append('.ret')
        else: r.append(f'.i ({A.ins(o,a)})')
    assert r and r[-1].split()[0] in('.jmp','.ret'),b
    return r

def main():
    P={n:(A(),*parse(p)) for n,A,p in(('amd64',Amd64,sys.argv[1]),('arm64',Arm64,sys.argv[2]))}
    labs=list(P['amd64'][2]); labs+=[l for l in P['arm64'][2] if l not in labs]
    L={n:{l:lines(A,B[l]) for l in o} for n,(A,B,o) in P.items()}
    same=sum(L['amd64'].get(l)==L['arm64'].get(l) for l in labs)
    print(f"""import Minlz.Decode.Machine
/-! Generated by check/gen_decode.py from asm_amd64.s and asm_arm64.s: {FN}, one step for each instruction, and a jump where a
block runs into the next. {len(L['amd64'])} blocks and {sum(map(len,L['amd64'].values()))} lines on amd64, {len(L['arm64'])} and {sum(map(len,L['arm64'].values()))} on arm64; {same} blocks are the same. -/
namespace Minlz.Decode
inductive Lab""")
    print('  '+' '.join('| '+l for l in labs)); print('  deriving Repr\ndef Lab.all : List Lab := ['+', '.join('.'+l for l in labs)+']\nabbrev Code := List (Ln Lab)')
    for n in L:
        print(f'def {n} : Lab → Code')
        for l in P[n][2]: print(f'  | .{l} => [\n    '+',\n    '.join(L[n][l])+']')
        if set(L[n])!=set(labs): print('  | _ => []')
    print('def code : Arch → Lab → Code | .amd64 => amd64 | .arm64 => arm64\nend Minlz.Decode')
main()
