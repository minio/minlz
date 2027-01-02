#!/usr/bin/env python3
"""Go code that has to be read when it changes, because no proof can show what is wrong with it. check.py fails if its text is not what check/pins.txt has a hash of.

In go2lean's model each slice is memory of its own. If two share memory, a write through one of them changes the other in Go and not in the model. The streams of a chunk can all be
parts of the block, for example, so a byte that is written behind the end of one can be the first of another, and the proof about the function with that write still holds. So these are pinned:

  - every function marked //lean:trusted, with its contract, and the function that Go runs in its place
  - every function that gocopy.py makes a copy of. Some parts are not in the copy
  - every function that such a function calls and no copy does. The model has nothing of what it does. OTHERS names those that need no pin: the parsers in Go, which inGo stands for, and what only shares its name with a method that is called
  - every function that calls assembly or uses unsafe
  - every function that uses a simdDecoder, a chunk of a SIMD block, or a stream of an encoder
  - every function that uses the hash tables of a dictionary, a pool of tables for the assembly, or the phrase book, or more of the content than its length
  - what sees to the lengths and counts that the assembly of the Huffman coder assumes, in internal/pivco/kernel
  - every function that uses the tree or the ranks of a table of codes. Only build may set nsched to anything but 0, and only for lengths that it accepts
  - what gives the encoders of plain blocks their dst, down to the size of a Writer's buffers: it may be at most 3 bytes shorter than what they encode, and no assembly checks that
  - what gives a decoder its dst, which with a dictionary starts with the content
  - what else fills such a table, reads what is in it, or decides which of these runs, by name
  - the functions that get such a table or the content as an argument, by the types and helpers that they use
  - what says which instructions the processor has. The theorems are about one that has those of the function
  - the variables and constants that hold pools of such tables, or have functions of these kinds, and each one that a pinned function or a pinned variable or constant names: the class of a table, or the smallest
    block that an encoder gets, for example
  - the types that say which memory is whose

A new one of these kinds has no pin, so it fails too. What they call in other packages than internal/pivco/kernel and internal/cpu is not pinned, nor is what only the tag noasm or another architecture has.

A new helper that gets one of these slices as a plain argument has no pin either, but the function that calls it does: read what a pinned function newly calls. The same holds for a function that only chooses an encoder or a size, and for what is called by a function that no copy calls: those there are now have pins by name.

After a change, read each function that check.py names. Its contract has to be right, each stream and each table has to be memory of its own that nothing else writes, a table from a
pool has to be cleared or filled before it is used, and dst has to have the room that proofs/README.md names. Then write the new pins:

    python3 check/pins.py > check/pins.txt"""
import hashlib,os,re,sys
sys.dont_write_bytecode=True
import gocopy
# What the functions that go2lean cannot read have in their place: the files, and the type of the receiver there and in the code that Go runs. The last three stand for no function.
STAND={'decode-simd-run_lean.go':None,'encode_asm_lean.go':('asmEncoder.','simdEncoder.')}
NOBODY='simdEncoder.callAsm simdEncoder.callAsmB simdEncoder.inGo'.split()
USES=[r'\bsimd(?:Decoder|Chunk)\b',r'\bdictMaster\b|\.master\b|\bdictB?(?:Work|Run)\b|\bdictB(?:Content|Hasher|Class|Tables)\b|\.bTabs\b|\benc(?:Fast|Better)?Pools\b|\bsimdBetterTables64K\b',r'\bdictPhrases\b|\bphraseTab\b|\bkeyTab\b|\.phrases\b|\.dir\b',r'\.content\b|\bsimdWin\b|\bcopyFromContent\b',
 r'\.(?:nTok|nLL|nOffc|nEsc|nRaw|nLits|nacc|lits)\b|\bsimdStreams\b',r'\bobufLen\b|\bunsafe\.|\b(?:encodeBlock(?:Fast|Better)?|decode(?:SIMDChunkDict|SIMDDict|MinLZBlock))\(',
 r'\bdictBLimit\b|\bdict(?:BMax\w+|Pad) =|\bRankSlack\b|\bHistScratch\b',r'\.(?:nsched|nranks|sched|s2r)\b']
# The functions that call the assembly of the Huffman coder.
KERNEL='internal/pivco/kernel/'
HUFFMAN='internal/pivco/'
# What only go2lean reads: the copies of functions of the Huffman coder.
TREE='internal/pivco/tree/'
# What it has for each processor, and the variables that the rest of the package asks.
CPU='internal/cpu/'
# These uses change nothing.
READS=r'\blen\([\w.]+\.content\)|\.phrases [!=]= nil\b|![\w.]+\.phrases\b'
NAMED='Tier.Exec Tier.Histogram Tier.HistUsesScratch dictClassA5 hasAVX2 hasAVX512 hasHistAVX512 hasNEON MaxEncodedLen Dict.encodeMinLZ Dict.encodePhrases Reader.blockDst dictBlockFits VertSplit simdEncoder.put simdEncoder.expandTokTabs dictClass.restore dictRestore dictSetupFor dictBMaxFor dictSectionBlock parseDictPhrases newPhraseSlots rvarint SearchTableConfig.buildSearchTable'.split()
OTHERS='''simdEncoder.literalsOnly simdEncoder.encodeFastBlockGo simdEncoder.encodeFastBlockGo64K simdEncoder.encodeBlockGo simdEncoder.encodeBlockGo64K simdEncoder.encodeBlockBetterGo simdEncoder.encodeBlockBetterGo64K
 simdEncoder.encodeBlockBest simdEncoder.encodeBlockUltra Dict.encodeBlockUltra encodeBlockUltra dictInsert
 Writer.Write sidecarQueue.Write sidecarBufs.put ultraParser.insert Reader.setup Decoder.setup dictSink.reset Index.reset cstEncoder.reset'''.split()
TYPES='simdDecoder simdReader dictWork dictTabs dictEnc simdEncoder simdStreams dictBWork dictBTab dictPhrases phraseTab phraseKeyed'.split()
def assembly(texts):
    """What finds a function without a body. matchLen is also the name of a field."""
    return r'(?<![\w.])(?:'+'|'.join({m[1] for t in texts for m in re.finditer(r'^func (\w+)\([^{}\n]*$',t,re.M)})+r')\b(?!(?<=matchLen)[^(])'
def bare(t):
    """Without comments and layout."""
    return ' '.join(re.sub(r'"(?:\\.|[^"\\\n])*"|`[^`]*`|\'(?:\\.|[^\'\\\n])+\'|//[^\n]*|/\*.*?\*/',lambda m:' ' if m[0][0]=='/' else m[0],t,flags=re.S).split())
def calls(t):
    """What a function calls, with what is before the dot: a copy can call a method of another type that has the same name."""
    return set(re.findall(r'(?<![\w.])((?:\w+(?:\[[^\]]*\])?\.)*\w+)\(|(?<=[\])]\.)(\w+)\(',re.sub(r'^func (?:\([^)]*\) )?\w+','',bare(t))))
def functions(text):
    """Each function with a body: its name, with the type of its receiver, the lines with //lean: before it, and its text."""
    for m in re.finditer(r'^((?://[^\n]*\n)*)func (?:\((?:\w+ )?\*?(\w+)[^()]*\) )?(\w+)([^\n]*)\n',text,re.M):
        if m[4][-1] in '{(,': body=text[m.end(1):text.index('\n}\n',m.start(4))+3]
        elif m[4][-1]=='}': body=text[m.end(1):m.end()]
        else: continue
        yield (m[2]+'.' if m[2] else '')+m[3],''.join(re.findall(r'^//lean:[^\n]*\n',m[1],re.M)),body
def variables(text):
    """Each declaration of variables or constants: its names, and its text. Go code can't use what has the name _."""
    for m in re.finditer(r'^(var|const) (?:\((.*?)^\)\n|[^(\n].*?(?=^[^\s})]|\Z))',text,re.M|re.S):
        names=[n for l in re.findall(r'^\t(\w+(?:, \w+)*)',m[2],re.M) for n in l.split(', ')] if m[2] else re.match(r'\w+ (\w+(?:, \w+)*)',m[0])[1].split(', ')
        if names[0]!='_': yield m[1],names,m[0]
def pins(root):
    """What to pin, by its file and its name: the hash of its text."""
    texts={f:open(os.path.join(root,f)).read() for d in('',HUFFMAN,KERNEL,TREE,CPU) for f in(d+f for f in sorted(os.listdir(os.path.join(root,d)))) if f.endswith('.go') and not re.search(r'(?:_(?:test|other|none|disabled)|encode_generic)\.go$',f)}
    stand={(n.replace(*r) if r else n):c for f,r in STAND.items() for n,c,_ in functions(texts[f]) if '//lean:trusted\n' in c}; copied={}; found={}; words=set(); seen={*NOBODY}
    def source(f,name):
        # The copy of a type is the whole type, so it needs no pin.
        if m:=re.search(rf'^type {name} struct ?\{{(?:[^\n]*|.*?^)\}}\n',texts[f],re.M|re.S): return m[0]
        l=[(n,t) for n,_,t in functions(texts[f]) if n.rpartition('.')[2]==name]
        # A variable that a function gives its value is pinned if a pinned function names it.
        if not l: l=[(ns[0],t) for _,ns,t in variables(texts[f]) if ns==[name]]
        if len(l)!=1: raise ValueError(f'not one function {name} in {f}')
        copied[f,l[0][0]]=l[0][1]; return l[0][1]
    made=[calls(t) for l in gocopy.everything(source).values() for t in l.values()]
    left={(a or b).rpartition('.')[2] for a,b in set().union(*map(calls,copied.values()))-set().union(*made)}
    def add(f,name,text): found[f+' '+name]=hashlib.sha256(text.encode()).hexdigest()[:32]; seen.add(name); words.update(re.findall(r'\w+',text))
    use=[*USES,assembly(texts.values())]
    def uses(t): return any(re.search(r,re.sub(READS,'',bare(t))) for r in use)
    for f,t in texts.items():
        lean=f.endswith('_lean.go')
        for name,contract,body in functions(t):
            if not lean and not contract: contract=stand.get(name,'')
            if '//lean:trusted\n' in contract or not lean and (name in NAMED or (f,name) in copied or name.rpartition('.')[2] in left and name not in OTHERS or uses(body)): add(f,name,contract+bare(body))
        if lean: continue
        for name in TYPES:
            for m in re.finditer(rf'^type {name} struct \{{\n.*?^\}}\n',t,re.M|re.S): add(f,'type '+name,bare(m[0])); seen.add(name)
    known=[(f,*v) for f,t in texts.items() if not f.endswith('_lean.go') for v in variables(t)]
    while new:=[v for v in known if uses(v[3]) or words&{*v[2]}]:
        for f,kind,names,body in new: add(f,kind+' '+names[0],bare(body))
        known=[v for v in known if v not in new]
    names={n for f,t in texts.items() if not f.endswith('_lean.go') for n,_,_ in functions(t)}; seen|={n for n in OTHERS if n in names and n.rpartition('.')[2] in left}
    if lost:={*NAMED,*OTHERS,*TYPES,*stand}-seen: raise ValueError('not in the Go code any more: '+', '.join(sorted(lost)))
    return found
def write(found): return ''.join(f'{h} {n}\n' for n,h in sorted(found.items()))
def changed(found,text):
    """The names of what has another text than when the pins were written, or has none, or is gone."""
    old=dict(l.split(' ',1)[::-1] for l in text.splitlines()); return sorted(n for n in {*old,*found} if old.get(n)!=found.get(n))
if __name__=='__main__': sys.stdout.write(write(pins(os.path.join(os.path.dirname(os.path.abspath(__file__)),'..','..'))))
