#!/usr/bin/env python3
"""Checks that MinLZ's block assembly is what the proofs in this directory are about, and that the proofs hold.

  0. Fetches Verified Garbage's instruction models, at the commit VG, into .lake/verified-garbage.
  1. Writes the listings, the files *Code.lean, from the assembly. Git does not keep them.
  2. Every assembly function in the module is proved, or named in check/unproved.txt.
  3. The theorems state what Statements.lean has in full. Lean accepts every proof, from Lean's three standard axioms alone,
     and so does leanchecker, which gives each one to Lean's kernel again.
  4. The proved listings are, instruction by instruction, the machine code that Go links.
  5. The tables that the code reads hold what the theorems assume.

Needs git, lake, go, and GNU binutils for x86-64 and for aarch64-linux-gnu. It follows check.py of lz4's proofs
(pierrec/lz4#353)."""
import concurrent.futures,json,os,re,shutil,subprocess,sys,tempfile
sys.dont_write_bytecode=True
D=os.path.dirname(os.path.abspath(__file__)); os.chdir(os.path.dirname(D)); sys.path.insert(0,D)
import match
def die(*a): print('FAIL:',*a); sys.exit(1)

# Git names a commit by a hash of its files, so this fixes what the models say.
VG='d18c1070fe73d2106cdf6316e5c309b1740e17ac'
def git(*a): return subprocess.run(['git','-C','.lake/verified-garbage',*a],check=True,capture_output=True,text=True).stdout.strip()
def have():
    try: return git('rev-parse','--show-prefix','HEAD').split()==[VG] and not git('status','--porcelain')
    except (OSError,subprocess.CalledProcessError): return False
if not have():
    shutil.rmtree('.lake/verified-garbage',ignore_errors=True); os.makedirs('.lake/verified-garbage')
    try:
        git('init','-q'); git('remote','add','origin','https://github.com/pyca/verified-garbage')
        git('sparse-checkout','set','--no-cone','/lean/VerifiedGarbage/TCB/','/LICENSE*')
        git('fetch','-q','--depth=1','--filter=blob:none','origin',VG); git('-c','advice.detachedHead=false','checkout','-q',VG)
    except subprocess.CalledProcessError as e: die('cannot fetch Verified Garbage:',e.stderr.strip())
    if not have(): die('.lake/verified-garbage is not Verified Garbage at',VG)
print('models: Verified Garbage at',VG[:12])

# Each listing, and what writes it from which files.
AMD,ARM='../asm_amd64.s','../asm_arm64.s'
LISTINGS=[('Decode/Code','gen_decode.py',AMD,ARM),('Encode/Routines','gen_encode.py',AMD,ARM,'routines'),('Encode/AMD64/HelperCode','gen_helpers.py',AMD),
    *((f'Encode/{l}/Code','gen_encode.py',AMD,ARM,l) for l in('Fast','Mid','Better','MidBook','BetterBook')),
    ('Simd/AMD64/Code','gen_simd.py','AVX2',AMD),('Simd/AVX512/Code','gen_simd.py','AVX512',AMD),('Simd/ARM64/Code','gen_simd.py','NEON','../decode-simd-batch_arm64.s','../decode-simd.go'),
    ('Simd/Count/AMD64/Code','gen_count.py','AVX2',AMD),('Simd/Count/AMD64/RecordCode','gen_count.py','AVX2',AMD,'../decode-simd.go'),('Simd/Count/AVX512/Code','gen_count.py','AVX512',AMD),('Simd/Count/AVX512/RecordCode','gen_count.py','AVX512',AMD,'../decode-simd.go'),('Simd/Count/ARM64/Code','gen_count.py','NEON','../decode-simd_arm64.s'),
    ('Simd/Count/ARM64/RecordCode','gen_count.py','NEON','../decode-simd-count_arm64.s','../decode-simd.go'),
    ('Simd/Encode/Routines','gen_simdenc.py',AMD,ARM,'routines'),('Simd/Encode/Code','gen_simdenc.py',AMD,ARM,'levels'),
    ('Huffman/ARM64/Code','gen_huffman.py','../internal/pivco/kernel/neon_arm64.s'),('Huffman/ARM64/EncodeCode','gen_huffman.py','../internal/pivco/kernel/neon_arm64.s','encode'),
    ('Huffman/AMD64/Code','gen_huffman.py','../internal/pivco/kernel/asm_amd64.s'),('Huffman/AMD64/EncodeCode','gen_huffman.py','../internal/pivco/kernel/asm_amd64.s','encode'),
    ('Huffman/AVX512/Code','gen_huffman.py','../internal/pivco/kernel/asm_amd64.s','512'),('Huffman/AVX512/EncodeCode','gen_huffman.py','../internal/pivco/kernel/asm_amd64.s','encode','512'),
    ('Huffman/AVX512/HistCode','gen_huffman.py','../internal/pivco/kernel/asm_amd64.s','hist','512'),
    ('Search/Code','gen_search.py','../search_asm_amd64.s','../search_asm_arm64.s')]
for out,gen,*a in LISTINGS:
    out=f'Minlz/{out}.lean'; src=[x[3:] for x in a if x.endswith('.s')]
    r=subprocess.run([sys.executable,'-I','check/'+gen,*a],capture_output=True,text=True)
    if r.returncode: die(f'{gen} does not know something in {" or ".join(src)}:',r.stderr.strip().split('\n')[-1])
    if os.path.exists(out) and r.stdout==open(out).read(): continue
    # Git has no directory for a listing that is alone in its own.
    os.makedirs(os.path.dirname(out),exist_ok=True)
    open(out,'w').write(r.stdout); print('wrote',out,'from',*src)
print('listings: up to date with the assembly')

# The proved functions, by the theorem or theorems in Statements.lean that are about them, with the size of the frame that Go adds.
def names(l,*ends): return [f'encode{x}Block{y}' for x in l for y in ends]
S3,S2=('Fast','','Better'),('','Better')
B=[f'Asm{n}' for n in('64K','16K','4K','1K')]; A=[f'Asm{n}' for n in('64K','512K','2MB','')]; S=['Asm','Asm64K']
ENCODERS=names(S3,*B,'Asm2MB','Asm512K','Asm'); DICTB=names(S3,*('DictB'+x for x in B)); DICTA5=names(S2,*('DictA5'+x for x in A)); DICTB5=names(S2,*('DictB5'+x for x in B))
SIMD=names(S3,*('SIMD'+x for x in S)); SIMDB=names(S2,*('SIMDDictB'+x for x in B)); SIMDP=names(S3,*('SIMDPhrases'+x for x in S)); SIMDBP=names(S2,*('SIMDDictBPhrases'+x for x in B))
STATS=[f'simd{s}Stats' for s in('Tok','LL','Off','Ent')]; COUNT=[f'simdCount{s}' for s in('Tok','LL','Offc','Esc')]
FD=[f+d for f in('','Flat') for d in('','Delta')]; K='internal/pivco/kernel.'
THEOREMS=dict(
  amd64=[('decodeBlock_vg',8,['decodeBlockAsm']),('decodeBlockDict_vg',8,['decodeBlockDictAsm']),('decodeBlockDictBook_vg',16,['decodeBlockDictBookAsm']),
    ('decodeBlockReloc_vg',24,['decodeBlockRelocAsm']),('decodeBlockRelocBook_vg',40,['decodeBlockRelocBookAsm']),
    ('encoders_vg dictEncoders_vg',40,ENCODERS),('dictOnly_vg',48,DICTB),('bookOnes_vg',144,DICTA5),('bookOnes_vg',152,DICTB5),*((f+'_vg',0,[f]) for f in('emitLiteral','emitRepeat','emitCopy','emitCopyLits2','emitCopyLits3','matchLen')),
    ('simdEncoders_vg',88,SIMD),('simdEncoders_vg',96,SIMDB),('simdEncoders_vg',192,SIMDP),('simdEncoders_vg',200,SIMDBP),
    ('simdExec_vg',8,[f'simdExec{x}AVX2{e}' for x in FD for e in('','NoEsc')]),*(('simdRun_vg',32 if 'Flat' in x else 8,[f'simdRun{x}AVX2{e}' for e in('','NoEsc')]) for x in FD),
    ('simdExecEnt_vg',8,[f'simdExecEnt{x}AVX2' for x in FD]),('simdExecEnt_vg',64,[f'simdExecReloc{x}AVX2' for x in FD]),
    *((f'{l}512_vg',n,[f'{l}{x}AVX512{e}' for x in FD for e in E]) for l,m in(('simdExec',(336,592)),('simdRun',(424,680))) for n,E in zip(m,(('','NoEsc'),('Esc',)))),
    ('simdExecEnt512_vg',1184,[f'simdExecEnt{x}AVX512' for x in FD]),
    *((t+v+'_vg',0,[f+x for f in l]) for t,l in(('simdStats',STATS),('simdCount',COUNT)) for v,x in(('','AVX2'),('AVX512','AVX512'))),
    ('execAVX2_vg',16,[K+'execAVX2Asm']),('execAVX512_vg',0,[K+'execAVX512Asm']),('gatherAVX2_vg',512,[K+'gatherAVX2Asm']),*((f+'AVX2_vg',0,[f'{K}{f}AVX2Asm']) for f in('partFull','partRight','partNone','pack')),
    *((f+'AVX512_vg',0,[f'{K}{f}Asm']) for f in('gather','partFull','partRight','partNone','pack')),('histAVX512_vg',584,[K+'histAsm']),*((f+'_vg',0,[f]) for f in('packBitsSSE2','packBitsAVX2'))],
  arm64=[('decodeBlock_vg',0,['decodeBlockAsm']),('decodeBlockDict_vg',0,['decodeBlockDictAsm']),('decodeBlockDictBook_vg',32,['decodeBlockDictBookAsm']),
    ('decodeBlockReloc_vg',48,['decodeBlockRelocAsm']),('decodeBlockRelocBook_vg',64,['decodeBlockRelocBookAsm']),
    ('encoders_vg dictEncoders_vg',64,ENCODERS),('dictOnly_vg',64,DICTB),('bookOnes_vg',160,DICTA5),('bookOnes_vg',176,DICTB5),('simdEncoders_vg',112,SIMD+SIMDB),('simdEncoders_vg',208,SIMDP),('simdEncoders_vg',224,SIMDBP),
    *((l+'_vg',0,[f'{l}{x}NEON' for x in FD]) for l in('simdExecBatch','simdRun','simdExecEnt')),('simdExecEnt_vg',80,[f'simdExecReloc{x}NEON' for x in FD]),
    ('simdStats_vg',0,[f+'NEON' for f in STATS]),('simdCount_vg',0,[f+'NEON' for f in COUNT]),*((f+'NEON_vg',0,[f'{K}{f}NEONAsm']) for f in('exec','gather','partFull','partRight','partNone','vertPack','natPack')),('packBitsNEON_vg',0,['packBitsNEON'])])
FUNCS=[(a,f,n) for a,l in THEOREMS.items() for _,n,fs in l for f in fs]
MOD='github.com/minio/minlz'
def go(arch,*a): return subprocess.run(['go',*a],cwd='..',env=dict(os.environ,GOARCH=arch,GOOS='linux',CGO_ENABLED='0'),check=True,stdout=subprocess.PIPE,text=True).stdout
asm=set()
for arch in('amd64','arm64'):
    for p in go(arch,'list','-f','{{if .SFiles}}{{.ImportPath}}{{end}}','./...').split():
        with tempfile.TemporaryDirectory() as T:
            go(arch,'build','-o',f'{T}/p.a',p)
            # What each object file in the package defines. Go code is in _go_.o. An archive cuts names to 16 characters.
            asm|={f'{arch} {n.removeprefix(MOD).lstrip("./")}' for n in re.findall(r'\((?!_go_\.o)[^()]*\):\s+[0-9a-f]+ [Tt] (\S+)$',go(arch,'tool','nm',f'{T}/p.a'),re.M)}
proved={f'{a} {f}' for a,f,_ in FUNCS}
others={l.strip() for l in open('check/unproved.txt') if l.strip() and l[0]!='#'}
def some(s): s=sorted(s); return ', '.join(s[:8])+(f' and {len(s)-8} more' if len(s)>8 else '')
if proved&others: die('proved, and in check/unproved.txt:',some(proved&others))
if asm-proved-others: die('assembly with no proof:',some(asm-proved-others),'- prove it, or list it in check/unproved.txt')
if (proved|others)-asm: die('assembly that is not in the module any more:',some((proved|others)-asm))
print(f'functions: {len(proved)} of {len(asm)} in assembly are proved, and check/unproved.txt names the rest')
# The four loops without a proof run only if this variable is false.
def bare(t): return re.sub(r'"(?:\\.|[^"\\\n])*"|`[^`]*`|\'(?:\\.|[^\'\\\n])+\'|//[^\n]*|/\*.*?\*/',lambda m:' ' if m[0][0]=='/' else '""',t,flags=re.S)   # without comments and strings
def writes(t): return [t[t.rfind('\n',0,m.start())+1:(t+'\n').index('\n',m.end())].strip() for m in re.finditer(r'\bsimdBatchNEON\b(?:,\s*\n|[^=\n])*(?<![=!<>])=(?!=)|(?<!&)&\s*simdBatchNEON\b',t)]
sets=[l for f in sorted(os.listdir('..')) if f.endswith('.go') and not f.endswith('_test.go') for l in writes(bare(open('../'+f).read()))]
if sets!=['var simdBatchNEON = true']: die('simdBatchNEON has to be true, or loops without a proof run:',sets)

for p,_,fs in os.walk('Minlz'):
    for f in fs:
        if f.endswith('.lean') and re.search(r'\b(sorry|admit|native_decide|axiom|unsafe|implemented_by|extern|skipKernelTC)\b',open(os.path.join(p,f)).read()): die('not allowed in a proof:',os.path.join(p,f))
r=subprocess.run(['lake','build','Minlz','VerifiedGarbage.TCB.X86_64.Print','VerifiedGarbage.TCB.AArch64.Encode'],capture_output=True,text=True); out=r.stdout+r.stderr
if r.returncode:
    # A signal, as when memory runs out, leaves no error to print.
    print('\n'.join(re.findall(r'^error: .*(?:\n(?!\S+ \[|\w+: ).*){0,20}',out,re.M))[:8000] or out[-2000:])
    die(f'lake build, exit status {r.returncode}. If the assembly has changed, the proofs about what changed need repair')
# Lean only warns about a gap in a proof, and Lake repeats the warnings of modules that it does not build again. No other check sees one in an `example`.
if gap:=re.search(r'.*declaration uses .?sorry.*',out): die('a proof has a gap:',gap.group())
r=subprocess.run(['lake','env','lean','check/Statements.lean'],capture_output=True,text=True)
if r.returncode: die('check/Statements.lean:','\n'.join(re.findall(r'^\S+ error.*(?:\n(?!\S+: ).*){0,20}',r.stdout,re.M))[:4000] or (r.stdout+r.stderr)[-4000:])
stated=re.findall(r'^proved: Minlz\.(\S+)$',r.stdout,re.M); about={f'{a.upper()}.{t}' for a,l in THEOREMS.items() for ts,_,_ in l for t in ts.split()}
if set(stated)!=about: die('Statements.lean and THEOREMS in check.py have different theorems:',some(set(stated)^about))
# The axioms of every other theorem in the compiled modules.
r=subprocess.run(['lake','env','lean','check/Axioms.lean'],capture_output=True,text=True)
if r.returncode: die('check/Axioms.lean:',(r.stdout+r.stderr)[:4000])
mods=sorted(os.path.join(p,f)[:-5].replace(os.sep,'.') for p,_,fs in os.walk('Minlz') for f in fs if f.endswith('.lean'))
# One process for each, as one for all of them needs several GB of memory.
with concurrent.futures.ThreadPoolExecutor(min(4,len(os.sched_getaffinity(0)))) as ex:
    for m,r in zip(mods,ex.map(lambda m:subprocess.run(['lake','env','leanchecker',m],capture_output=True,text=True),mods)):
        if r.returncode: ex.shutdown(cancel_futures=True); die('leanchecker:',m,(r.stdout+r.stderr)[-4000:])
print(f'proofs: the {len(stated)} theorems about these functions state what check/Statements.lean has, Lean accepts them, and leanchecker all {len(mods)} modules')

# Some of the tables are Go variables, which Go code fills in when a program starts. A test that is not kept prints them. It takes arm64's
# from the text of their definitions, so that any machine can run it. Nothing in the module writes to them later: that is not checked.
def tables(T):
    neon=re.search(r'^var simdOffTabNEON = (func\(\) .*?^\}\(\))$',open('../decode_arm64.go').read(),re.M|re.S)
    if not neon: die('no simdOffTabNEON in decode_arm64.go')
    huff=open('../internal/pivco/kernel/neon_tables_arm64.go').read(); names={'mergeTab':'mergeTabs','natUnpackTab':'natUnpackTabs','p16A, p16B':'p16Tabs','ctab':'ctabs','natPackTab':'natPackTabs'}
    funcs=[re.search(rf'^func {f}\(\) .*?^\}}$',huff,re.M|re.S) for f in names.values()]
    if None in funcs or any(not re.search(rf'^\t{v} = {f}\(\)$',huff,re.M) for v,f in names.items()): die('no',' or '.join(names),'in neon_tables_arm64.go')
    open(f'{T}/t.go','w').write('package minlz\nimport ("fmt";"testing")\n'+'\n'.join(m[0] for m in funcs)+'\nfunc TestProofTables(t *testing.T){\nneon := '+neon[1]+'\nfmt.Println("amd64",simdOffTab)\nfmt.Println("arm64",neon)\n'
        +''.join(f'{{ {v} := {f}(); '+'; '.join(f'fmt.Println("{x}",{x})' for x in v.split(', '))+' }\n' for v,f in names.items())+'}\n')
    json.dump({'Replace':{os.path.abspath('../zz_proof_tables_test.go'):f'{T}/t.go'}},open(f'{T}/o.json','w'))
    out=subprocess.run(['go','test','-count=1','-overlay',f'{T}/o.json','-run','^TestProofTables$','-v','.'],cwd='..',check=True,stdout=subprocess.PIPE,text=True).stdout
    return {a:[int(x) for x in re.findall(r'\d+',v)] for a,v in re.findall(r'^(\w+) (\[[\d \[\]]+\])$',out,re.M)}
def data(objdump,f,at,n):
    """The `n` bytes at `at` in the file."""
    out=subprocess.run([objdump,'-s',f'--start-address={at}',f'--stop-address={at+n}',f],check=True,capture_output=True,text=True).stdout
    b=bytes.fromhex(''.join(l[l.index(' ',1)+1:][:35].replace(' ','') for l in out.splitlines() if re.match(r' [0-9a-f]+ ',l)))
    if len(b)!=n: die('cannot read',hex(at),'of the program')
    return list(b)
with tempfile.TemporaryDirectory() as T: off=tables(T)
if {k:len(v) for k,v in off.items()}!={'amd64':256,'arm64':256,'mergeTab':8192,'natUnpackTab':512,'p16A':4096,'p16B':8192,'ctab':4096,'natPackTab':640}: die('the tables that Go fills in have other sizes')
def bytes_of(arch,T,syms,n,size): return data(dict(amd64=match.Amd64,arm64=match.Arm64)[arch].objdump,f'{T}/test',syms[n],size)
def words(b): return [int.from_bytes(bytes(b[i:i+4]),'little') for i in range(0,len(b),4)]
# What the theorems assume of the tables: a proposition for Lean to decide, and the numbers in it.
TABLES=dict(
  amd64=lambda b:[('TabOk (fun s => a0[s]!) (fun r j => a1[32 * r + j]!)',[off['amd64'],b('simdPatternTab',1056)]),
    ('TabOk512 (fun s => a0[s]!) (fun r j => a1[32 * r + j]!) (fun j => a2[j]!) (fun i => a3[i]!)',[off['amd64'],b('simdPermTab',1056),b('simdLowByteTab',16),words(b('simdIotaTab',64))]),
    ('HuffTabOk (fun i => .ofNat 8 a0[i]!)',[b('avx2DecTab',9568)]),
    ('HuffTabOk512 '+' '.join(f'(fun i => .ofNat 8 a{i}[i]!)' for i in range(4)),[b('decTernMask',24),b('decPeriodic',256),b('decNatShuf',384),b('decNatCtrl',48)]),
    ('PackTabOk512 fun k i => .ofNat 8 (match k with | 0 => a0[i]! | 1 => a1[i]! | 2 => a2[i]! | 3 => a3[i]! | _ => a4[i]!)',[b('packMasks',64),b('packShufD2',256),b('packShufD4',128),b('packCompact',256),b('packD3',64)]),
    ('HistTabOk (fun i => .ofNat 8 a0[i]!)',[b('histTranspose',64)]),('EntTabOk (fun i => a0[i]!)',[b('simdEntStatsTab',192)]),('EntTabOk512 (fun i => a0[i]!)',[b('simdEntTab',192)]),
    *((f'Huffman.AMD64.{x} (fun i => .ofNat 8 a0[i]!)',[b('avx2EncTab',54688)]) for x in('Partition.TabOk','Pack.PackOk'))],
  arm64=lambda b:[('TabOk (fun s => a0[s]!) (fun r j => a1[32 * r + j]!)',[off['arm64'],b('simdPermTabNEON',1056)]),
    ('HuffTabOk (fun i => .ofNat 8 a0[i]!) (fun i => .ofNat 8 a1[i]!)',[off['mergeTab'],off['natUnpackTab']]),
    ('Huffman.P16Ok (fun i => .ofNat 8 a0[i]!) (fun i => .ofNat 8 a1[i]!)',[off['p16A'],off['p16B']]),('Huffman.CtabOk (fun i => .ofNat 8 a0[i]!)',[off['ctab']]),('PackOk (fun i => .ofNat 8 a0[i]!)',[off['natPackTab']])])
IMPORTS=dict(amd64=('AMD64.Simd512','AMD64.Count','AMD64.Huffman','AMD64.HuffmanEncode'),arm64=('ARM64.Simd','ARM64.Huffman','ARM64.HuffmanEncode'))
for arch in('amd64','arm64'):
    r=subprocess.run(['lake','env','lean',f'check/Dump{arch.capitalize()}.lean'],capture_output=True,text=True)
    if r.returncode: die(f'Dump{arch.capitalize()}.lean',r.stdout[-2000:]+r.stderr[-2000:])
    dumps=dict(p.split('\n',1) for p in re.split(r'^== ',r.stdout,flags=re.M)[1:])
    here={f for a,f,_ in FUNCS if a==arch}
    if set(dumps)!=here: die(arch,'the theorems are about other functions than FUNCS:',some(set(dumps)^here))
    A=dict(amd64=match.Amd64,arm64=match.Arm64)[arch]
    with tempfile.TemporaryDirectory() as T:
        go(arch,'test','-c','-o',f'{T}/test','.')
        # A function's symbols are named without its package, and the tables in assembly files have none.
        linked=re.findall(r'^ *([0-9a-f]+) \w (\S+)$',go(arch,'tool','nm',f'{T}/test'),re.M)
        def symbols(pkg): return {n.removeprefix(pkg+'.'):int(a,16) for a,n in linked}
        syms=symbols(MOD)
        for ok,arrs in TABLES[arch](lambda n,size:bytes_of(arch,T,syms,n,size)):
            open(f'{T}/t.lean','w').write(''.join(f'import Minlz.{m}\n' for m in IMPORTS[arch])+''.join(f'def a{i} : Array Nat := (("{" ".join(map(str,a))}".splitOn " ").map (·.toNat!)).toArray\n' for i,a in enumerate(arrs))+f'open Minlz Minlz.{arch.upper()} in\n#eval decide ({ok})\n')
            r=subprocess.run(['lake','env','lean',f'{T}/t.lean'],capture_output=True,text=True)
            if r.returncode or r.stdout.strip()!='true': die(arch,'tables are not what the theorem assumes:',r.stdout[-2000:]+r.stderr[-2000:])
        print(f'tables: {arch} has what the theorems assume')
        for a,fn,frame in FUNCS:
            if a!=arch: continue
            full=MOD+('/' if '/' in fn else '.')+fn
            code=subprocess.run([A.objdump,'-d','-z',f'--disassemble={full}.abi0',f'{T}/test'],capture_output=True,text=True,check=True).stdout
            try: l,n=match.match(A,match.listing(dumps[fn]),code,frame,symbols(full.rpartition('.')[0]),lambda at,n:data(A.objdump,f'{T}/test',at,n))
            except match.Mismatch as e: die(arch,fn,'is not the proved listing:',*e.args)
            print(f'machine code: {arch} {fn}, {l} labels and {n} instructions, with padding, agree')
print('ok')
