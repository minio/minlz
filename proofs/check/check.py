#!/usr/bin/env python3
"""Checks that MinLZ's block assembly is what the proofs in this directory are about, and that the proofs hold.

  0. Fetches Verified Garbage's instruction models and go2lean, at the commits that REPOS names, into .lake.
  1. Writes the listings, the files *Code.lean, from the assembly, and has go2lean write a model in Lean of the Go code into
     .lake/model. Git keeps neither.
  2. Every assembly function in the module is proved, or named in check/unproved.txt.
  3. Lean's kernel takes the theorems as proofs of what Statements.lean has in full. Lean accepts every proof, from Lean's three standard axioms and,
     for Go code, the contracts of the functions marked //lean:trusted that it names, and so does leanchecker, which gives each one to Lean's kernel again.
     Each other contract that somebody wrote for a Go function has a theorem.
  4. The proved listings are, instruction by instruction, the machine code that Go links.
  5. The tables that the code reads hold what the theorems assume.

Needs git, lake, go, and GNU binutils for x86-64 and for aarch64-linux-gnu. It follows check.py of lz4's proofs
(pierrec/lz4#353)."""
import concurrent.futures,glob,hashlib,json,os,re,shutil,subprocess,sys,tempfile
sys.dont_write_bytecode=True
D=os.path.dirname(os.path.abspath(__file__)); os.chdir(os.path.dirname(D)); sys.path.insert(0,D)
import gocopy, match, pins
def die(*a): print('FAIL:',*a); sys.exit(1)

# The files that it uses of each repository. Git names a commit by a hash of its files, so this fixes what they say.
REPOS={'verified-garbage':('https://github.com/pyca/verified-garbage','c27439adfd47831b44c388377be316222779b1c4',['/lean/VerifiedGarbage/TCB/','/LICENSE*']),
  'go2lean':('https://github.com/lizthegrey/go2lean','80ba19adebcadcc60b0dd3884509de655043628e',['/lean/','/cmd/','/internal/','/std/','/go.*','/.gitignore','/LICENSE*'])}
for name,(url,commit,files) in REPOS.items():
    repo='.lake/'+name
    def git(*a): return subprocess.run(['git','-C',repo,*a],check=True,capture_output=True,text=True).stdout.strip()
    def have():
        try: return git('rev-parse','--show-prefix','HEAD').split()==[commit] and not git('status','--porcelain')
        except (OSError,subprocess.CalledProcessError): return False
    if not have():
        os.makedirs(repo,exist_ok=True)
        try:
            # This leaves what Lean has built, and Lake builds again only what is out of date.
            git('init','-q'); git('config','remote.origin.url',url); git('sparse-checkout','set','--no-cone',*files)
            git('fetch','-q','--depth=1','--filter=blob:none','origin',commit); git('-c','advice.detachedHead=false','checkout','-q','-f',commit); git('clean','-qfd')
        except subprocess.CalledProcessError as e: die('cannot fetch',name+':',e.stderr.strip())
        if not have(): die(repo,'is not',name,'at',commit)
    print('fetched:',name,'at',commit[:12])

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
CPUS=min(4,len(os.sched_getaffinity(0)))
with concurrent.futures.ThreadPoolExecutor(CPUS) as ex: made=list(ex.map(lambda l:subprocess.run([sys.executable,'-I','check/'+l[1],*l[2:]],capture_output=True,text=True),LISTINGS))
for (out,gen,*a),r in zip(LISTINGS,made):
    out=f'Minlz/{out}.lean'; src=[x[3:] for x in a if x.endswith('.s')]
    if r.returncode: die(f'{gen} does not know something in {" or ".join(src)}:',r.stderr.strip().split('\n')[-1])
    if os.path.exists(out) and r.stdout==open(out).read(): continue
    # Git has no directory for a listing that is alone in its own.
    os.makedirs(os.path.dirname(out),exist_ok=True)
    open(out,'w').write(r.stdout); print('wrote',out,'from',*src)
print('listings: up to date with the assembly')

# buildSearchTable has the statements that call packBits in it, because a call would make it slower. The function in contract_lean.go that go2lean reads has them again:
# they must be the same, but for the //lean: lines, and must be all that calls packBits.
def bare(t): return re.sub(r'"(?:\\.|[^"\\\n])*"|`[^`]*`|\'(?:\\.|[^\'\\\n])+\'|//[^\n]*|/\*.*?\*/',lambda m:' ' if m[0][0]=='/' else '""',t,flags=re.S)   # without comments and strings
def go_func(f,name):
    m=re.findall(rf'^(?:type {name} struct\{{[^\n]*|(?:func (?:\([^()]*\) )?{name}\(|type {name} struct |var {name} = func\().*?^)\}}(?:\(\))?\n',open(f).read(),re.M|re.S)
    if len(m)!=1: die('no function',name,'in',f)
    return m[0]
here,copy=go_func('../search_index.go','buildSearchTable'),go_func('../contract_lean.go','buildThroughBytes')
copy=re.sub(r'^\s*//lean:.*\n','',copy,flags=re.M).split('\n',1)[1].removesuffix('}\n')
first='\tnPositions := len(blockData)\n'; body=re.sub(r'^(?=.)','\t',copy.removeprefix(first),flags=re.M)
if not copy.startswith(first) or here.count(first)!=1 or len(re.findall(r'\bnPositions\b[^\n(]*=|&nPositions\b',here))!=1 or here.count(body)!=1: die('buildThroughBytes in contract_lean.go is not what buildSearchTable does')
calls=[f for p,ds,fs in os.walk('..') if not p.startswith('../proofs') for f in fs if f.endswith('.go') and not f.endswith('_test.go') and re.search(r'(?<!func )\bpackBits\(',open(os.path.join(p,f)).read())]
if sorted(calls)!=['contract_lean.go','search_index.go'] or len(re.findall(r'\bpackBits\(',here))!=1 or len(re.findall(r'\bpackBits\(',open('../search_index.go').read()))!=1: die('something else calls packBits:',*calls)

# opsCopy and the functions after it in contract_lean.go are made from (*simdDecoder).ops, insertBytes and those after it from functions in encode.go, parseCopy and sectionCopy from parseDict, and keyTabCopy from keyTab: see gocopy.py.
# The functions in internal/pivco/tree are made from (*Table).build, unusedRanks, and Encode and node in encode.go. The methods of asmEncoder in encode_asm_lean.go are made from those of simdEncoder. Its fields have the types that they have there, but for big, which is opts.bigChunks, and book, which is dict.phrases.
try: made=gocopy.everything(lambda f,name: go_func('../'+f,name))
except ValueError as e: die('gocopy.py:',e)
for f,l in made.items():
    for name,text in l.items():
        if re.sub(r'^\s*//lean:.*\n','',go_func('../'+f,name),flags=re.M)!=text: die(name,'in',f,'is not what gocopy.py makes from the code that Go runs')
# The copies for the Huffman encoder take this constant from pivco, too.
if re.findall(r'^(?:const|var) .*',bare(open('../internal/pivco/tree/build_lean.go').read()),re.M)!=['const MaxCodeLen = pivco.MaxCodeLen'] or re.search(r'^(?:const|var)\b',open('../internal/pivco/tree/walk_lean.go').read(),re.M): die('internal/pivco/tree may have no constant or variable but MaxCodeLen, which is that of pivco')
def fields(f,name): return {(x.strip(),l.split()[-1]) for l in bare(re.search(rf'^type {name} struct \{{\n(.*?)^\}}',open(f).read(),re.M|re.S)[1]).split('\n') if len(l.split())>1 for x in l.rsplit(None,1)[0].split(',')}
if other:=fields('../encode_asm_lean.go','asmEncoder')-fields('../encode-simd.go','simdEncoder')-{('big','bool'),('book','*dictPhrases')}: die('fields of asmEncoder that simdEncoder does not have:',*sorted(other))
# Only parseDict makes a Dict, and only it sets the content and the first repeat offset.
sets=[f+': '+l for f in sorted(os.listdir('..')) if f.endswith('.go') and not f.endswith('_test.go') for l in re.findall(r'.*(?:\bDict\{|\bnew\(Dict\)|\bvar \w+ Dict\b|\.repeat(?:, [^=\n]*)? =(?!=)|\bd\.content(?:, [^=\n]*)? =(?!=)|\.repeat *(?:\+\+|--|[-+*/%&|^<>]+=)|&\w+\.(?:repeat|content)\b).*',bare(open('../'+f).read()))]
if [l.split()[:2] for l in sets]!=[['dict.go:','d'],['dict.go:','if'],['dict.go:','d.repeat']]: die('only parseDict may set the content and the repeat offset of a dictionary:',*sets)
# Memory that two values share, and what has a contract but no proof, can only be checked by reading. See pins.py.
try: moved=pins.changed(pins.pins('..'),open('check/pins.txt').read())
except ValueError as e: die('pins.py:',e)
if moved: die('Go code has changed that a proof can be wrong about. Read these for what check/pins.py says, then write check/pins.txt again:',', '.join(moved))
# go2lean reads decode-simd-run_lean.go in place of the files with the tag !lean. Its functions must have the parameters and results of those that they stand for.
# If other code calls anything else in these files, go2lean stops, because it does not find it.
def head(f,name): return go_func(f,name).split('\n',1)[0].split(' {',1)[0].rstrip()
apart=[f for f in sorted(os.listdir('..')) if f.endswith('.go') and re.search(r'^//go:build .*!lean\b',open('../'+f).read(),re.M)]
if apart!=['decode-simd-ent.go','decode-simd-run_amd64.go','decode-simd-run_arm64.go']: die('files that go2lean does not read:',*apart)
for name in re.findall(r'^func (\w+)',open('../decode-simd-run_lean.go').read(),re.M):
    real=[f for f in apart if re.search(rf'^func {name}\(',open('../'+f).read(),re.M)]
    if real not in(apart[:1],apart[1:]): die(name,'in decode-simd-run_lean.go stands for what is in',*real)
    for f in real:
        if head('../'+f,name)!=head('../decode-simd-run_lean.go',name): die(name,'in decode-simd-run_lean.go has other parameters or results than in',f)

# The models of the Go code, and of the packages that it uses. That of amd64 is the one that the proofs about assembly use. The files that Go builds for arm64 are
# others, so its model is a Lake package of its own, in which Lean checks the proofs about Go code again.
MODELS=['minlz_gen.lean','internal/pivco/pivco_gen.lean','internal/pivco/kernel/kernel_gen.lean','internal/race/race_gen.lean','internal/pivco/tree/tree_gen.lean']
with tempfile.TemporaryDirectory() as T:
    subprocess.run(['go','build','-o',T+'/go2lean','./cmd/go2lean'],cwd='.lake/go2lean',check=True)
    def model(arch):
        # A copy, because go2lean writes its other files into the module.
        shutil.copytree('..',f'{T}/{arch}',ignore=lambda d,fs:[f for f in fs if f in('testdata','_gen','proofs','.lake') or f.startswith('.') or f.endswith('_test.go')])
        open(f'{T}/{arch}/lakefile.toml','w').write('[[lean_lib]]\nroots = [\n]\n')
        r=subprocess.run([T+'/go2lean','gen','.','./internal/pivco/tree'],cwd=f'{T}/{arch}',env=dict(os.environ,GOOS='linux',GOARCH=arch,CGO_ENABLED='0',GOFLAGS='-tags=lean'),capture_output=True,text=True)
        if r.returncode: die('go2lean:',(r.stdout+r.stderr)[-4000:])
        return [open(f'{T}/{arch}/{m}').read() for m in MODELS]
    with concurrent.futures.ThreadPoolExecutor(2) as ex: models=dict(zip(('amd64','arm64'),ex.map(model,('amd64','arm64'))))
for arch,to in dict(amd64='.lake/model/',arm64='.lake/arm64/').items():
    for m,x in zip(MODELS,models[arch]): os.makedirs(os.path.dirname(to+m),exist_ok=True); open(to+m,'w').write(x)
GO=['Minlz.Go.'+m for m in('Table','Book',*('Dict.'+x for x in('Tables','Prepare','Setup','Block','Repeat','KeyTab')),*('Simd.'+x for x in('Ints','OffBase','Off','Counts','Head','Split','Moves','Checked','Run','Ents','Advance','RunEnt','Ready','Parts','Runs','Chunk','Ops')),*('Enc.'+x for x in('Base','Parts','Chunk','Long','Tabs','EmitRepeat','EmitCopy','EmitEntry','Reset','Run','RunDict','ParseDict','ParsePhrases','Parse')),*('Huffman.'+x for x in('Place','Pop','Plan','Walk','Build','Node')))]
# The theorems in Statements.lean about Go code: what it and the assembly assume of each other, and what it does.
GO_ASM=['minlz.'+t for t in('packBits.contract','phrases.book','words',*(f+'.contract' for f in('simdCountTok','simdCountLL','simdCountOffc','simdCountEsc','simdRunChunk','simdExec','simdExecFlat','simdEntAsm','asmEncoder.callAsm','asmEncoder.callAsmB')))]; GO_DOES=[f'minlz.{f}.correct' for f in('SearchTableConfig.buildThroughBytes','autoTableSize','dictPhraseDir','newPhraseSlots',
  *('dictClass.'+x for x in('insertBytes','masterBytes','prepareBytes')),'dictBBits','dictBTable','parseCopy','dictPhrases.keyTabCopy',*('simdChunk.'+x for x in('run','runChecked','runEnt')),'opsCopy','asmEncoder.parse','asmEncoder.runAsmB')]+[f'internal.pivco.tree.{f}.correct' for f in('unusedCopy','Table.buildCopy','encodeCopy')]
# Those about the format, of which none is about code.
FORMAT=['Minlz.Fmt.'+t for t in('Body.unique','Block.unique','File.unique','decode_iff')]
roots=[m[:-5].replace('/','.') for m in MODELS]
shutil.copy('lean-toolchain','.lake/arm64/lean-toolchain')
open('.lake/arm64/lakefile.toml','w').write(f'''name = "arm64"
defaultTargets = ["Minlz"]
[[require]]
name = "go2lean"
path = "../go2lean/lean"
[[lean_lib]]
name = "Model"
roots = {json.dumps(roots)}
leanOptions = {{ autoImplicit = false, experimental.vcgen = true, experimental.intrinsic = true }}
[[lean_lib]]
name = "Minlz"
srcDir = "../.."
roots = {json.dumps(['Minlz.Quiet','Minlz.TCB.HuffmanTree','Minlz.Huffman.Tree','Minlz.Huffman.Split']+GO)}
leanOptions = {{ Elab.async = false }}
''')
print('models: up to date with the Go code')
# The lines for go2lean that the code has. go2lean takes a mistyped one, such as `// lean:requires`, for a comment and says nothing: then a contract that is trusted has a condition less.
# It also leaves out what is in a comment inside the line, but for a def, which is Lean, and what is on the next line. gofmt can move that one to the top of the comment.
# Those for concurrent programs, such as system and always, make no contract that proves_contracts would find.
KINDS='requires|ensures|on_panic|trusted|def|invariant|decreases|import|same_pointers'
MEANT=re.compile(rf'(?i)\blean\s*:|(?://|/\*)\W*(?:(?:l\w{{0,4}}\W*|\w+\s*:\s*)(?:{KINDS}|system|always)|(?:requires|ensures|on_panic))\b')
def contracts(arch):
    """The functions that have a contract in their comment, but for those whose contract is trusted. go2lean writes one for each other function too, which says only that it ends without a panic."""
    r=set()
    # What go2lean reads. A contract in another file says nothing, even if a function of that name has a theorem.
    read={os.path.realpath(x) for x in subprocess.run(['go','list','-tags=lean','-f','{{$d:=.Dir}}{{range .GoFiles}}{{$d}}/{{.}}\n{{end}}','./...'],cwd='..',env=dict(os.environ,GOOS='linux',GOARCH=arch,CGO_ENABLED='0'),check=True,stdout=subprocess.PIPE,text=True).stdout.split('\n') if x}
    for p,ds,fs in os.walk('..'):
        ds[:]=[d for d in ds if d not in('testdata','_generate','proofs') and d[0]!='.']
        for f in fs:
            if not f.endswith('.go') or f.endswith(('_test.go',f'_{dict(amd64="arm64",arm64="amd64")[arch]}.go')): continue
            t=open(os.path.join(p,f)).read(); lean=[l.strip() for l in t.split('\n') if MEANT.search(l)]; n=len(re.findall(r'^\s*//lean:(?:requires|ensures|on_panic)\b',t,re.M))
            for l in lean:
                if not re.match(rf'//lean:(?:{KINDS})\b',l) or not l.startswith('//lean:def') and re.search(r'//|/\*',l[2:]): die('go2lean may not read this line as it is meant, or check.py does not know its kind:',os.path.join(p,f),l)
            if x:=re.search(r'^\s*//lean:.*\n\s*(//(?!lean:)\s*\S.*)|^\s*(//\s*(?:&&|\|\||==>).*)',t,re.M): die('go2lean does not read this line as a part of a contract:',os.path.join(p,f),x[1] or x[2])
            if lean and os.path.realpath(os.path.join(p,f)) not in read: die('a line for go2lean in a file that it does not read:',os.path.join(p,f))
            for c,ty,name in re.findall(r'^((?://.*\n)+)func (?:\((?:\w+ +)?\*?(\w+)[^()]*\) *)?(\w+)',t,re.M):
                if k:=len(re.findall(r'^//lean:(?:requires|ensures|on_panic)\b',c,re.M)):
                    n-=k
                    if not re.search(r'^//lean:trusted\b',c,re.M): r.add('.'.join(x for x in(*(['minlz'] if p=='..' else p[3:].split(os.sep)),ty,name) if x))
            if n: die('a contract that is not in the comment of a function:',os.path.join(p,f))
    return sorted(r)
def proves_contracts(arch,mods,cwd='.'):
    """Every contract that somebody wrote has a theorem in these modules, or is marked as trusted."""
    names=contracts(arch); open(f'.lake/contracts-{arch}.txt','w').write(''.join(x+'\n' for x in names))
    r=subprocess.run(['lake','env','lean','--run',os.path.abspath('check/Contracts.lean'),os.path.abspath(f'.lake/contracts-{arch}.txt'),*roots,'--',*mods],cwd=cwd,capture_output=True,text=True)
    if r.returncode: die(f'contracts of Go code, for {arch}:',(r.stderr or r.stdout)[-4000:])
    print(f'contracts: {arch} has a theorem for each of the {len(names)} in Go code that are not trusted')

# Lake writes it, and it pins nothing here. Lake refuses one from before the proofs required go2lean.
if os.path.exists('lake-manifest.json'): os.remove('lake-manifest.json')
def build(*targets,cwd='.'):
    """Has Lake build these modules, or all of them. Returns what it prints."""
    r=subprocess.run(['lake','build',*targets],cwd=cwd,capture_output=True,text=True); out=r.stdout+r.stderr
    if r.returncode==0: return out
    # A signal, as when memory runs out, leaves no error to print.
    print('\n'.join(re.findall(r'^error: .*(?:\n(?!\S+ \[|\w+: ).*){0,20}',out,re.M))[:8000] or out[-2000:])
    die(f'lake build, exit status {r.returncode}. If the assembly has changed, the proofs about what changed need repair')
def modules(): return sorted(os.path.join(p,f)[:-5].replace(os.sep,'.') for p,_,fs in os.walk('Minlz') for f in fs if f.endswith('.lean'))
def compiled(m,cwd):
    """A hash of what Lean has compiled a module to."""
    fs=[f for d in PATHS[cwd] for f in sorted(glob.glob(f'{d}/{m.replace(".","/")}.olean*'))]
    if not fs: die('not compiled:',m)
    return hashlib.sha256(b''.join(hashlib.sha256(open(f,'rb').read()).digest() for f in fs)).hexdigest()
PATHS={}
def kernel(mods,cwd='.',part=None):
    """Has leanchecker give the proofs in these modules to Lean's kernel again. For a part, notes which files it has done. `check.py rest` leaves those out."""
    PATHS[cwd]=[os.path.join(cwd,d) for d in subprocess.run(['lake','env','printenv','LEAN_PATH'],cwd=cwd,capture_output=True,text=True,check=True).stdout.strip().split(':')]
    done={l.strip() for f in glob.glob('.lake/checked-*.txt') for l in open(f)} if REST else set()
    line={m:f'{cwd} {m} {compiled(m,cwd)}' for m in mods}; todo=[m for m in mods if line[m] not in done]
    # One process for each, as one for all of them needs several GB of memory.
    with concurrent.futures.ThreadPoolExecutor(CPUS) as ex:
        for m,r in zip(todo,ex.map(lambda m:subprocess.run(['lake','env','leanchecker',m],cwd=cwd,capture_output=True,text=True),todo)):
            if r.returncode: ex.shutdown(cancel_futures=True); die('leanchecker:' if cwd=='.' else 'leanchecker, for arm64:',m,(r.stdout+r.stderr)[-4000:])
    if part: open(f'.lake/checked-{part}.txt','w').write(''.join(line[m]+'\n' for m in mods))
    if REST: print(f'leanchecker: {len(mods)-len(todo)} of {len(mods)} modules were done with the parts, {len(todo)} now')
# `check.py build PART` only builds, and runs leanchecker. CI does that for all five parts at once, each on a machine of its own, and then runs `check.py rest` with what they
# have built, which does everything else: see .github/workflows/proofs.yml.
# A module is in the first part whose pattern it matches. One that no pattern matches is in `other`, but for Listing.lean, which needs those of the other parts. The part `arm64` is what Lean checks again for the Go code that arm64 has.
PARTS=dict(plain=r'Minlz\.(Encode\.|(AMD64|ARM64)\.Encode(Whole)?$)',simd=r'Minlz\.(Simd\.Encode\.|(AMD64|ARM64)\.SimdEncode(Whole)?$|Go\.Enc\.Calls$)',go=r'Minlz\.Go\.')
REST=sys.argv[1:]==['rest']
if sys.argv[1:] and not REST:
    part=sys.argv[2:]
    if sys.argv[1]!='build' or part not in([p] for p in(*PARTS,'other','arm64')): die('the only arguments are rest, or build and one of',*PARTS,'other arm64')
    if part==['arm64']: build(cwd='.lake/arm64'); kernel(GO+roots,'.lake/arm64','arm64')
    else:
        mods=[m for m in modules() if m!='Minlz.Listing' and part[0]==next((p for p,x in PARTS.items() if re.match(x,m)),'other')]
        build(*mods); kernel(mods+(roots if part==['go'] else []),part=part[0])
    print('built and checked with leanchecker:',*part); sys.exit()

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
def writes(v):
    """The lines that set the variable, or take its address."""
    code=[bare(open('../'+f).read()) for f in sorted(os.listdir('..')) if f.endswith('.go') and not f.endswith('_test.go')]
    return [t[t.rfind('\n',0,m.start())+1:(t+'\n').index('\n',m.end())].strip() for t in code for m in re.finditer(rf'\b{v}\b(?:,\s*\n|[^=\n])*(?<![=!<>])=(?!=)|(?<!&)&\s*{v}\b',t)]
if (sets:=writes('simdBatchNEON'))!=['var simdBatchNEON = true']: die('simdBatchNEON has to be true, or loops without a proof run:',sets)
# With the default, dictSetupFor gives the levels that use assembly only setups A and B, so none of them gets a table that restore has to put back. pins.txt has the text of dictSetupFor.
if (sets:=writes('dictSetup'))!=['var dictSetup = dictSetupDefault']: die('only tests may set dictSetup, or restore, which is not proved, decides what is in the tables of the assembly:',sets)

for p,_,fs in os.walk('Minlz'):
    for f in fs:
        if f.endswith('.lean') and re.search(r'\b(sorry|sorryAx|admit|native_decide|axiom|unsafe|implemented_by|extern|skipKernelTC)\b',open(os.path.join(p,f)).read()): die('not allowed in a proof:',os.path.join(p,f))
out=build('Minlz','VerifiedGarbage.TCB.X86_64.Print','VerifiedGarbage.TCB.AArch64.Encode')
# Lean only warns about a gap in a proof, and Lake repeats the warnings of modules that it does not build again. No other check sees one in an `example`.
if gap:=re.search(r'.*declaration uses .?sorry.*',out): die('a proof has a gap:',gap.group())
# What the proved listings say, for the comparison with the machine code at the end. It takes a minute or two, so it runs beside what comes before that.
def dump(arch): return subprocess.run(['lake','env','lean',f'check/Dump{arch.capitalize()}.lean'],capture_output=True,text=True)
beside=concurrent.futures.ThreadPoolExecutor(2); dumped={arch:beside.submit(dump,arch) for arch in('amd64','arm64')}
# What the statements speak of is in Minlz/TCB, or in the listings.
open('.lake/listings.txt','w').write('\n'.join('Minlz.'+l[0].replace('/','.') for l in LISTINGS)+'\n')
def prove(statements,mods,cwd='.'):
    """Compiles the statements without the proofs, and has Lean's kernel compare them with the theorems in these modules. Returns the names of those."""
    os.makedirs(cwd+'/.lake/build/lib/lean',exist_ok=True)
    r=subprocess.run(['lake','env','lean','--root='+os.path.dirname(os.path.abspath(cwd+'/'+statements)),'-o','.lake/build/lib/lean/Stated.olean',statements],cwd=cwd,capture_output=True,text=True)
    if r.returncode: die('check/Statements.lean:',(r.stdout+r.stderr)[:4000])
    r=subprocess.run(['lake','env','lean','--run',os.path.abspath('check/Proved.lean'),os.path.abspath('.lake/listings.txt'),*mods],cwd=cwd,capture_output=True,text=True)
    if r.returncode: die('check/Proved.lean:',(r.stderr or r.stdout)[-4000:])
    return proofs_of(r.stdout)
def proofs_of(out): return re.findall(r'^proved: ([^\s,]+)(?:, given .*)?$',out,re.M)
stated=prove('check/Statements.lean',modules()); about={f'Minlz.{a.upper()}.{t}' for a,l in THEOREMS.items() for ts,_,_ in l for t in ts.split()}|{*GO_ASM,*GO_DOES,*FORMAT}
if set(stated)!=about: die('Statements.lean and THEOREMS in check.py have different theorems:',some(set(stated)^about))
# The axioms of every other theorem in the compiled modules.
def axioms(cwd='.',**env):
    r=subprocess.run(['lake','env','lean',os.path.abspath('check/Axioms.lean')],cwd=cwd,env=dict(os.environ,**env),capture_output=True,text=True)
    if r.returncode: die('check/Axioms.lean:' if cwd=='.' else 'check/Axioms.lean, for arm64:',(r.stdout+r.stderr)[:4000])
axioms()
proves_contracts('amd64',GO)
# Every definition of ours that they are made of is in Minlz/TCB.
open('.lake/theorems.txt','w').write('\n'.join(sorted(about))+'\n')
r=subprocess.run(['lake','env','lean','check/Trusted.lean'],capture_output=True,text=True)
if r.returncode: die('check/Trusted.lean:',(r.stdout+r.stderr)[:4000])
mods=modules()+roots
kernel(mods)
print(f'proofs: the {len(stated)} theorems about these functions and the format state what check/Statements.lean has, Lean accepts them, and leanchecker all {len(mods)} modules')

# The same for the model of arm64: the statements in Statements.lean from "What it does" on.
r=subprocess.run(['lake','build'],cwd='.lake/arm64',capture_output=True,text=True); out=r.stdout+r.stderr
if r.returncode or 'declaration uses' in out: die('the proofs do not hold for the Go code that arm64 has:',out[-4000:])
text=open('check/Statements.lean').read(); syntax=text[text.index('/-- Says what a theorem states'):text.index('/-! ## AMD64')]; go_part=text[text.index('/-! ### What it does -/'):]
open('.lake/arm64/Statements.lean','w').write(''.join(f'import {m}\n' for m in roots)+syntax+go_part)
if set(prove('Statements.lean',GO,'.lake/arm64'))!=set(GO_DOES): die('check/Statements.lean, with the Go code that arm64 has, does not have the theorems in GO_DOES')
axioms('.lake/arm64',MODULES=' '.join(GO)); proves_contracts('arm64',GO,'.lake/arm64')
kernel(GO+roots,'.lake/arm64')
print(f"Go code: the {len(GO_DOES)} theorems about what it does also hold for the files that arm64 has")

# Some of the tables are Go variables, which Go code fills in when a program starts. A test that is not kept prints them. It takes arm64's
# from the text of their definitions, so that any machine can run it. Nothing in the module writes to them later: that is not checked.
def tables(T):
    # A variable with the same name takes the place of simdOffTabNEON in the function that fills it.
    arm=open('../decode_arm64.go').read(); neon=re.findall(r'^func init\(\) \{\n(.*?)^\}$',arm,re.M|re.S)
    if len(neon)!=1 or len(re.findall(r'^var simdOffTabNEON \[256\]uint64$',arm,re.M))!=1: die('no simdOffTabNEON in decode_arm64.go, or not one init function')
    huff=open('../internal/pivco/kernel/neon_tables_arm64.go').read(); names={'mergeTab':'mergeTabs','natUnpackTab':'natUnpackTabs','p16A, p16B':'p16Tabs','ctab':'ctabs','natPackTab':'natPackTabs'}
    funcs=[re.search(rf'^func {f}\(\) .*?^\}}$',huff,re.M|re.S) for f in names.values()]
    if None in funcs or any(not re.search(rf'^\t{v} = {f}\(\)$',huff,re.M) for v,f in names.items()): die('no',' or '.join(names),'in neon_tables_arm64.go')
    open(f'{T}/t.go','w').write('package minlz\nimport ("fmt";"testing")\n'+'\n'.join(m[0] for m in funcs)+'\nfunc TestProofTables(t *testing.T){\nneon := func() (simdOffTabNEON [256]uint64) {\n'+neon[0]+'return\n}()\nfmt.Println("amd64",simdOffTab)\nfmt.Println("arm64",neon)\n'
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
    ('Huffman.P16Ok (fun i => .ofNat 8 a0[i]!) (fun i => .ofNat 8 a1[i]!)',[off['p16A'],off['p16B']]),('Huffman.CtabOk (fun i => .ofNat 8 a0[i]!)',[off['ctab']]),('∀ e : Nat, e < 8 → 2 ≤ e → ∀ q : Nat, q < 5 → ∀ i : Nat, i < 16 → BitVec.ofNat 8 a0[80 * e + (16 * q + i)]! = Huffman.packTab e q i',[off['natPackTab']])])
IMPORTS=dict(amd64=('AMD64.Simd512','AMD64.Count','AMD64.Huffman','AMD64.HuffmanEncode'),arm64=('ARM64.Simd','ARM64.Huffman','ARM64.HuffmanEncode'))
for arch in('amd64','arm64'):
    r=dumped[arch].result()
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
