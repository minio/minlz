#!/usr/bin/env python3
"""Checks that MinLZ's block assembly is what the proofs in this directory are about, and that the proofs hold.

  0. Fetches Verified Garbage's instruction models, at the commit VG, into .lake/verified-garbage.
  1. Writes the listings, the files *Code.lean, from the assembly. Git does not keep them.
  2. Every assembly function in the module is proved, or named in check/unproved.txt.
  3. Lean accepts every proof, from Lean's three standard axioms alone, and so does leanchecker, which gives each one to
     Lean's kernel again.
  4. The proved listings are, instruction by instruction, the machine code that Go links.

Needs git, lake, go, and GNU binutils for x86-64 and for aarch64-linux-gnu. It follows check.py of lz4's proofs
(pierrec/lz4#353)."""
import concurrent.futures,os,re,shutil,subprocess,sys,tempfile
sys.dont_write_bytecode=True
D=os.path.dirname(os.path.abspath(__file__)); os.chdir(os.path.dirname(D)); sys.path.insert(0,D)
import match
def die(*a): print('FAIL:',*a); sys.exit(1)

# Git names a commit by a hash of its files, so this fixes what the models say.
VG='a06f8c6bd6f1745f57401365ab24c9b88d92d794'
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
ASM=('asm_amd64.s','asm_arm64.s')
LISTINGS=[('Decode/Code','gen_decode.py'),('Encode/Routines','gen_encode.py','routines'),*((f'Encode/{l}/Code','gen_encode.py',l) for l in('Fast','Mid','Better'))]
for out,gen,*a in LISTINGS:
    out=f'Minlz/{out}.lean'
    r=subprocess.run([sys.executable,'-I','check/'+gen,*('../'+x for x in ASM),*a],capture_output=True,text=True)
    if r.returncode: die(f'{gen} does not know something in {" or ".join(ASM)}:',r.stderr.strip().split('\n')[-1])
    if os.path.exists(out) and r.stdout==open(out).read(): continue
    open(out,'w').write(r.stdout); print('wrote',out,'from',*ASM)
print('listings: up to date with the assembly')

# The proved functions: the architecture, the name, and the size of the frame that Go adds.
ENCODERS=[f'encode{l}BlockAsm{n}' for l in('Fast','','Better') for n in('64K','16K','4K','1K','2MB','512K','')]
FUNCS=[('amd64','decodeBlockAsm',8),*(('amd64',f,40) for f in ENCODERS),('arm64','decodeBlockAsm',0),*(('arm64',f,64) for f in ENCODERS)]
THEOREMS=[f'Minlz.{a}.{f}_vg' for a in('AMD64','ARM64') for f in['decodeBlock',*ENCODERS]]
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

for p,_,fs in os.walk('Minlz'):
    for f in fs:
        if f.endswith('.lean') and re.search(r'\b(sorry|admit|native_decide|axiom|unsafe|implemented_by|extern|skipKernelTC)\b',open(os.path.join(p,f)).read()): die('not allowed in a proof:',os.path.join(p,f))
r=subprocess.run(['lake','build','Minlz','VerifiedGarbage.TCB.X86_64.Print','VerifiedGarbage.TCB.AArch64.Encode'],capture_output=True,text=True); out=r.stdout+r.stderr
if r.returncode:
    # A signal, as when memory runs out, leaves no error to print.
    print('\n'.join(re.findall(r'^error: .*(?:\n(?!\S+ \[|\w+: ).*){0,20}',out,re.M))[:8000] or out[-2000:])
    die(f'lake build, exit status {r.returncode}. If the assembly has changed, the proofs about what changed need repair')
ax=dict(re.findall(r"'([\w.]+)' depends on axioms: \[([^\]]*)\]",out))
for t in THEOREMS:
    if t not in ax: die('no report of the axioms of',t)
    if set(re.split(r',\s*',ax[t]))-{'propext','Classical.choice','Quot.sound'}: die(t,'depends on',ax[t])
mods=sorted(os.path.join(p,f)[:-5].replace(os.sep,'.') for p,_,fs in os.walk('Minlz') for f in fs if f.endswith('.lean'))
# One process for each, as one for all of them needs several GB of memory.
with concurrent.futures.ThreadPoolExecutor(min(4,len(os.sched_getaffinity(0)))) as ex:
    for m,r in zip(mods,ex.map(lambda m:subprocess.run(['lake','env','leanchecker',m],capture_output=True,text=True),mods)):
        if r.returncode: ex.shutdown(cancel_futures=True); die('leanchecker:',m,(r.stdout+r.stderr)[-4000:])
print(f'proofs: Lean accepts all {len(THEOREMS)} theorems, and leanchecker all {len(mods)} modules')

for arch in('amd64','arm64'):
    r=subprocess.run(['lake','env','lean',f'check/Dump{arch.capitalize()}.lean'],capture_output=True,text=True)
    if r.returncode: die(f'Dump{arch.capitalize()}.lean',r.stdout[-2000:]+r.stderr[-2000:])
    dumps=dict(p.split('\n',1) for p in re.split(r'^== ',r.stdout,flags=re.M)[1:])
    A=dict(amd64=match.Amd64,arm64=match.Arm64)[arch]
    with tempfile.TemporaryDirectory() as T:
        go(arch,'test','-c','-o',f'{T}/test','.')
        for a,fn,frame in FUNCS:
            if a!=arch: continue
            code=subprocess.run([A.objdump,'-d','-z',f'--disassemble={MOD}.{fn}.abi0',f'{T}/test'],capture_output=True,text=True,check=True).stdout
            try: l,n=match.match(A,match.listing(dumps[fn]),code,frame)
            except match.Mismatch as e: die(arch,fn,'is not the proved listing:',*e.args)
            print(f'machine code: {arch} {fn}, {l} labels and {n} instructions, with padding, agree')
print('ok')
