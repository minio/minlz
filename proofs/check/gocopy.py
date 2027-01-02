"""Makes the functions in contract_lean.go that go2lean can read in place of those that Go runs: from (*simdDecoder).ops, opsCopy and six functions with parts of it,
from the functions in encode.go that fill the hash tables of a dictionary, those in TABLES, from parseDict, parseCopy and sectionCopy, and from keyTab, keyTabCopy.

check.py fails if contract_lean.go has something else, but for the //lean: lines. What a person has to check is that the changes below mean the same; the comments on opsCopy, insertBytes, parseCopy and keyTabCopy say why they do."""
import re
# Four parts become functions, so that each has a proof of its own: where a part begins, what comes after it, the call in its place, how the function begins, the changes in it, and what it returns.
CUTS=[
("\t\tcounts := s.ent == nil","\t\t// Only blocks with a dictionary may",
 "\t\tcounts, out, nLit, nOff, nEsc, nEnt, entBits, ok := tokensCopy(&c, ent)\n",
 "func tokensCopy(c *simdChunk, ent *dictPhrases) (counts bool, out, nLit, nOff, nEsc, nEnt, entBits int, ok bool) {",
 [("counts := ","counts = "),("\t\tvar out, nLit, nOff, nEsc, nEnt, entBits int\n",""),("s.ent","ent"),("&c","c")],"counts, out, nLit, nOff, nEsc, nEnt, entBits, ok"),
("\t\tvar sumLL, nLLEsc int\n","\t\tif !ok {","\t\tsumLL, nLLEsc, ok := lengthsCopy(&c, counts, nLit)\n",
 "func lengthsCopy(c *simdChunk, counts bool, nLit int) (sumLL, nLLEsc int, ok bool) {",[("\t\tvar sumLL, nLLEsc int\n",""),("&c","c")],"sumLL, nLLEsc, ok"),
("\t\tif counts {\n\t\t\tsimdCountOffc(&c)","\t\tif !ok {","\t\tok = symbolsCopy(&c, counts, nOff)\n",
 "func symbolsCopy(c *simdChunk, counts bool, nOff int) (ok bool) {",[("&c","c")],"ok"),
("\t\tvar sumEsc int\n","\t\tout += sumLL + sumEsc","\t\tsumEsc := escapesCopy(&c, counts, nEsc)\n",
 "func escapesCopy(c *simdChunk, counts bool, nEsc int) (sumEsc int) {",[("\t\tvar sumEsc int\n",""),("&c","c")],"sumEsc"),
]
# The changes in the rest.
SUBS=[
("func (s *simdDecoder) ops(dst, body []byte, end, limit, size int, st *[4]int, lr *simdReader, h *xxh3.Hasher) bool {",
 "func opsCopy(dst, body, cont []byte, ent *dictPhrases, dict bool, end, limit, size int, st *[4]int) bool {\n\tnLits := 0"),
("tok, nTok, _, ok := s.stream(&r, simdTok, 1, limit, s.tok[:])","r1, tok, nTok, _, ok := streamCopy(r, simdTok, 1, limit)\n\t\tr = r1\n\t\troom := len(tok)"),
("c.ll, c.nLL, _, ok = s.stream(&r, simdLL, nLit, nLit, s.ll[:])","r, c.ll, c.nLL, _, ok = streamCopy(r, simdLL, nLit, nLit)"),
("c.offc, c.nOff, _, ok = s.stream(&r, simdOffc, nOff, nOff, s.offc[:])","r, c.offc, c.nOff, _, ok = streamCopy(r, simdOffc, nOff, nOff)"),
("c.esc, c.nEsc, _, ok = s.stream(&r, simdEsc, nEsc, nEsc, s.esc[:])","r, c.esc, c.nEsc, _, ok = streamCopy(r, simdEsc, nEsc, nEsc)"),
("r := simdReader{recs: body[end-n-int(t) : end-n], body: body, end: end - n - int(t)}","r := readerCopy{recs: int(t), end: end - n - int(t), size: len(body)}"),
("len(r.recs) > 0; i++","r.recs > 0; i++"),
("flags := r.recs[0]\n\t\tr.recs = r.recs[1:]","flags := recCopy(i)\n\t\tr.recs--"),
("binary.Uvarint(r.recs)","uvarintCopy(r.recs)"),
("r.recs = r.recs[m:]","r.recs -= m"),
("c.raw = body[r.pos:]","c.raw = rawCopy(r.pos, len(body))"),
("rvarint(body[:end])","rvarintCopy(end)"),
("s.ent","ent"),
("s.cont","cont"),
("s.dict == nil","!dict"),
("if st[1]+need > len(s.lits) && !s.fill(lr, st[1], need, size) {\n\t\t\treturn false\n\t\t}",
 "if st[1]+need > nLits {\n\t\t\tif nLits, ok = fillCopy(nLits, size); !ok {\n\t\t\t\treturn false\n\t\t\t}\n\t\t}"),
("s.chunkLits(st[1], st[1]+need)","chunkLitsCopy(st[1], st[1]+need, size)\n\t\tloadable(room, nTok)"),
("len(s.lits)","nLits"),
("\t\tif h != nil {\n\t\t\t// The output before st[0] is final: the executors only write past it.\n\t\t\th.Write(dst[d-o : st[0]-o])\n\t\t}\n",
 "\t\thashed(dst[d-o : st[0]-o])\n"),
]
# Two parts of what is left then become functions too: one reads a chunk, and the other runs it.
OUTER=[
("\t\tflags := recCopy(i)","\t\t// Each literal escape adds",
 "\t\tvar c simdChunk\n\t\tr1, room, nTok, nEnt, out, sumLL, sumEsc, nLLEsc, exact, ok := chunkCopy(&c, r, i, ent, dict, limit, st[0], o+len(dst))\n\t\tr = r1\n\t\tif !ok {\n\t\t\treturn false\n\t\t}\n",
 "func chunkCopy(c *simdChunk, r readerCopy, i int, ent *dictPhrases, dict bool, limit, d, end int) (q readerCopy, has, n, ents, total, sum, extra, long int, first, good bool) {",
 [("return false","return r, 0, 0, 0, 0, 0, 0, 0, false, false"),("c := simdChunk{","*c = simdChunk{"),("&c","c"),("st[0]","d"),("o+len(dst)","end"),("len(body)","r.size")],"r, room, nTok, nEnt, out, sumLL, sumEsc, nLLEsc, exact, true"),
("\t\td := st[0]\n","\t}\n\treturn r.pos == r.end","\t\tif !runCopy(&c, dst, cont, lits, ent, exact, o, at, nLits, out, nEnt, st) {\n\t\t\treturn false\n\t\t}\n",
 "func runCopy(c *simdChunk, dst, cont, lits []byte, ent *dictPhrases, exact bool, o, at, nLits, out, nEnt int, st *[4]int) bool {",[("&c","c")],"true"),
]
def change(t,l):
    for a,b in l:
        if a not in t: raise ValueError('the function does not have: '+a)
        t=t.replace(a,b)
    return t
def copies(ops):
    """The text of the functions, from that of ops, by their names."""
    parts=[]
    def cut(t,cuts):
        for begin,after,call,head,changes,ret in cuts:
            i=t.index(begin); j=t.index(after,i); part=change(t[i:j],changes); t=t[:i]+call+t[j:]
            parts.append(head+'\n'+re.sub(r'(?m)^\t','',part)+'\treturn '+ret+'\n}\n')
        return t
    ops=cut(change(cut(ops,CUTS),SUBS),OUTER)
    if left:=[l for t in [ops]+parts for l in re.findall(r'.*\bs\..*',t)]: raise ValueError('a copy would use the decoder: '+left[0])
    # The streams of a chunk can be parts of body, which the copies don't know: they may only ask for its length.
    if left:=re.findall(r'.*\bbody\b.*','\n'.join(re.sub(r'len\(body\)','',t) for t in [ops.replace('dst, body, cont []byte','',1)]+parts)): raise ValueError('a copy would use body: '+left[0])
    return {re.match(r'func (\w+)',t)[1]:t for t in [ops]+parts}

# The functions in encode.go, and what is made from each: its name, and the changes.
CASES='\t\tcase dictU16:\n\t\t\tdictInsert(w.u16[i], buf, from, to, h)\n\t\tcase dictU32:\n\t\t\tdictInsert(w.u32[i], buf, from, to, h)\n\t\tcase dictU64:\n\t\t\tfor p, t64 := from, w.u64[i]; p < to; p++ {\n\t\t\t\tx := h.at(buf, p)\n\t\t\t\tt64[x] = uint64(p) | t64[x]<<32\n\t\t\t}\n'
RANGE=('\tfor i, t := range c.tabs {\n','\tfor i := range c.tabs {\n\t\tt := c.tabs[i]\n')
def put(n): return (f'binary.LittleEndian.PutUint{8*n}(tab[{n}*h.at(buf, p):], uint{8*n}(p))',f'x := off + {n}*h.at(buf, p)\n\t\t\t\tbinary.LittleEndian.PutUint{8*n}(tab[x:], uint{8*n}(p))')
TABLES=dict(
insert=('insertBytes',[('insert(w *dictWork, buf []byte,','insertBytes(tab, buf []byte,'),('\ttab := w.b\n','\toff := 0\n'),RANGE,('\t\tswitch c.kind {\n'+CASES+'\t\tcase dictB16:\n','\t\tif c.kind == dictB16 {\n'),('\t\tcase dictB32:\n','\t\t} else {\n'),
  put(2),put(4),('tab = tab[2<<t.bits:]','off += 2 << t.bits'),('tab = tab[4<<t.bits:]','off += 4 << t.bits')]),
alloc=('size',[('alloc() *dictWork','size() int'),('\t\t\tbreak\n','\t\t\treturn size\n'),('\tw := new(dictWork)\n',''),RANGE,('\t\tcase dictU16:\n\t\t\tw.u16[i] = make([]uint16, 1<<t.bits)\n\t\tcase dictU32:\n\t\t\tw.u32[i] = make([]uint32, 1<<t.bits)\n\t\tcase dictU64:\n\t\t\tw.u64[i] = make([]uint64, 1<<t.bits)\n',''),
  ('\tif size > 0 {\n\t\tw.b = make([]byte, size)\n\t}\n\treturn w\n','\treturn size\n')]),
dictMaster=('masterBytes',[('func (d *Dict) dictMaster(c int) *dictWork {\n\tt := &d.encoder().tabs[c]\n\tt.once.Do(func() {\n','func (c *dictClass) masterBytes(content []byte) []byte {\n'),('\t\tt.master = dictClasses[c].alloc()\n','\ttab := make([]byte, c.size())\n'),
  ('\t\tdictClasses[c].insert(t.master,','\tc.insertBytes(tab,'),('d.content','content'),('\t})\n\treturn t.master\n','\treturn tab\n')]),
dictPrepare=('prepareBytes',[('func (d *Dict) dictPrepare(c, setup int, w *dictWork, zero bool, buf []byte, s0 int) {\n\tcl := &dictClasses[c]\n','func (c *dictClass) prepareBytes(setup int, tab []byte, zero bool, master, buf []byte, s0 int) {\n'),
  ('w.clear()','clear(tab)'),('cl.insert(w,','c.insertBytes(tab,'),('w.load(d.dictMaster(c))','copy(tab, master)')]),
dictRun=('dictTable',[('func (d *Dict) dictRun(c, setup int, buf []byte, s0 int, enc func(w *dictWork) int) int {\n\tt, cl := &d.encoder().tabs[c], &dictClasses[c]\n\tpool := &t.work\n\tif setup == dictSetupF {\n\t\tpool = &t.clean\n\t}\n\tw, _ := pool.Get().(*dictWork)\n\tzero := w == nil\n',
    'func dictTable(c, setup int, buf []byte, s0 int, content []byte) []byte {\n\tcl := classOf(c)\n\tw, ok := pooled(cl)\n\tzero := !ok\n'),('cl.alloc()','make([]byte, cl.size())'),
  ('d.dictPrepare(c, setup, w, zero, buf, s0)\n\trace.WriteSlice(w.b)\n\tr := enc(w)\n','cl.prepareBytes(setup, w, zero, cl.masterBytes(content[:s0]), buf, s0)\n'),
  ('\tif setup == dictSetupF {\n\t\tif len(buf)-s0 <= cl.replayMax {\n\t\t\t// Blocks write positions up to 4 bytes before their end, hashed with loads of 8 bytes.\n\t\t\tcl.restore(w, d.dictMaster(c), buf[:len(buf)+8], max(0, s0-dictTail), len(buf)-3)\n\t\t} else {\n\t\t\tw.load(d.dictMaster(c))\n\t\t}\n\t}\n\tpool.Put(w)\n\treturn r\n','\treturn w\n')]),
dictBRun=('dictBWords',[('func dictBRun(l, c int, enc func(t []uint32) int) int {\n\tp := &dictBTables[l][c]\n\tw, _ := p.Get().(*dictBWork)\n\tif w == nil {\n','func dictBWords(l, c int) []uint32 {\n\tw, ok := pooledB(l, c)\n\tif !ok {\n'),('dictBClasses[l][c].bits','classB(l, c).bits'),
  ('&dictBWork{t: make([]uint32, n)}','make([]uint32, n)'),('clear(w.t)','clear(w)'),('\tr := enc(w.t)\n\tp.Put(w)\n\treturn r\n','\treturn w\n')]),
dictBContent=('dictBTable',[('func (d *Dict) dictBContent(hash uint8) []uint32 {\n\tt := &d.encoder().bTabs[hash/dictBLong]\n\tt.once.Do(func() {\n\t\tbits := dictBBits(len(d.content))\n','func dictBTable(content []byte, n int, hash, bits uint8) []uint32 {\n'),
  ('\t\tc := d.content[:len(d.content)+8]\n',''),('h.at(c, p)','h.at(content, p)'),('len(d.content)','n'),('\t\tt.t = tab\n\t})\n\treturn t.t\n','\t\treturn tab\n'),('\n\t\t','\n\t')]),
)
def tables(func):
    """The text of the functions for hash tables, by their names. func(name) is the text of a function in encode.go."""
    return {name:change(func(f),l) for f,(name,l) in TABLES.items()}

# parseDict has a function literal, which becomes a function, and ends with parts that do not change the content or the first repeat offset, which are left out.
SECTION=('\tsection := func() ([]byte, bool) {\n','\t}\n\td := Dict{')
PARSE=[('func parseDict(b []byte) (*Dict, error) {','func parseCopy(b []byte) (content []byte, repeat int, good bool) {'),
  ('\td := Dict{stored: b, bare: b, id: binary.LittleEndian.Uint64(b), repeat: 1}\n','\tbare, id := b, binary.LittleEndian.Uint64(b)\n\trepeat = 1\n'),
  ('d.tables, ok = section()','rest, ok = sectionCopy(rest)'),('binary.Uvarint(','uvarintOf('),('\tvar comment []byte\n',''),('comment, ok = section()','rest, ok = sectionCopy(rest)'),('\tvar phrases []byte\n',''),('phrases, ok = section()','rest, ok = sectionCopy(rest)'),('\tvar err error\n',''),
  ('d.bare','bare'),('d.id','id'),('xxh3.Hash(','hashCopy('),('d.content, err = dictSectionBlock(rest, MaxDictContentSize); err != nil','content, ok = blockCopy(rest, MaxDictContentSize); !ok'),
  ('d.content','content'),('d.repeat','repeat'),('return nil, ErrCorrupt','return nil, 0, false'),('return nil, ErrUnsupported','return nil, 0, false'),('return nil, err\n','return nil, 0, false\n')]
def parse(text):
    """The text of parseCopy and sectionCopy, by their names, from that of parseDict."""
    a,b=SECTION; i=text.index(a); j=text.index(b,i)
    section=change(text[i:j],[(a,'\tfunc sectionCopy(rest []byte) (left []byte, ok bool) {\n'),('binary.Uvarint(','uvarintOf('),('\t\ts := ','\t\t_ = '),('\t\trest = rest[n+int(v):]\n\t\treturn s, true','\t\treturn slices.Clone(rest[n+int(v):]), true')])
    text=text[:i]+text[j+len('\t}\n'):]
    end='\tif d.tables != nil {\n'; k=text.index(end); rest=text[k:]
    if re.search(r'd\.(content|repeat)\b|Dict\{',rest) or not rest.endswith('\treturn &d, nil\n}\n'): raise ValueError('the end of parseDict does something with the content')
    return dict(sectionCopy=re.sub(r'(?m)^\t','',section)+'}\n',parseCopy=change(text[:k],PARSE)+'\treturn content, repeat, true\n}\n')

# keyTab makes a table the first time. go2lean does not read a function literal that sets something outside it.
KEYTAB=[('keyTab(hash, bits uint8) *phraseTab {','keyTabCopy(hash, bits uint8) int {'),('\tk := &p.keyed[hash-4][bits-8]\n',''),('\tk.once.Do(func() { ','\tif unmade(&k) {\n\t\t'),(', dir: p.dir, buf: p.buf} })\n','}\n\t}\n\tk.once.Do(func() {})\n'),
  ('return &k.t\n','return len(k.t.t)\n'),('&k)','&p.keyed[hash-4][bits-8])'),('k.t','p.keyed[hash-4][bits-8].t'),('k.once','p.keyed[hash-4][bits-8].once')]
def keytab(text): return dict(keyTabCopy=change(text,KEYTAB))

# (*simdEncoder).parseAsm and what it calls, for a block without entries of a phrase book. go2lean cannot read simdEncoder, so these are methods of asmEncoder, which has the fields
# that they use. The comment on asmEncoder says what is left out.
def drop(a,b=None):
    """Takes out the text from a up to b, or a itself."""
    def f(t):
        if t.count(a)!=1: raise ValueError('not once in the encoder: '+a)
        i=t.index(a); j=len(a)+i if b is None else t.index(b,i)
        return t[:i]+t[j:]
    return f
def swap(a,c,b=None):
    """Puts c in place of what drop takes out."""
    def f(t): s=drop(a,b)(t); i=t.index(a); return s[:i]+c+s[i:]
    return f
def close(a,c):
    """Puts c in place of a and of all that comes after it."""
    def f(t):
        if t.count(a)!=1: raise ValueError('not once in the encoder: '+a)
        return t[:t.index(a)]+c
    return f
CALL=('\t\tswitch k {\n\t\tcase simdAsmFast:','\t\tif simdAsmHook != nil {')
def gone(rx,new):
    """Puts new in place of each match of rx."""
    return lambda t: re.sub(rx,lambda m:new,t)
def call(t):
    """The function that calls the assembly, from the text of runAsm: its switch."""
    t=t[t.index(CALL[0]):t.index(CALL[1])]
    if t.count('\t\t\t\tr = encode')!=12: raise ValueError('the switch of runAsm has another form')
    return 'func (e *asmEncoder) callAsm(src []byte, k int, tab []byte, maxOff [2]int, pb, pbs *phraseTab) (r int) {\n'+re.sub(r'(?m)^\t','',t)+'\treturn r\n}\n'
CALLB=('\t\tswitch {\n\t\tcase k == simdAsmBlock && pb != nil','\t\tif simdAsmHook != nil {')
def callb(t):
    """The same from the text of runAsmB."""
    t=t[t.index(CALLB[0]):t.index(CALLB[1])]
    if t.count('\t\t\tr = encode')!=16: raise ValueError('the switch of runAsmB has another form')
    return 'func (e *asmEncoder) callAsmB(src []byte, k, c int, t, dt, dts []uint32, maxOff [2]int, pb, pbs *phraseTab) (r int) {\n'+re.sub(r'(?m)^\t','',t)+'\treturn r\n}\n'
# The tables of phrases: tabFor stands for keyTab, and classB for a pointer into dictBClasses.
BOOK=[drop('\t\tasmPhrases(pb, pbs)\n'),lambda t:re.sub(r'&dictBClasses\[(\w+)\]\[c\]',r'classB(\1, c)',t.replace('e.dict.phrases\n','e.book\n').replace('p.keyTab(','p.tabFor('))]
# The same change everywhere: go2lean does not know these forms.
FORMS=[(r'e\.putBits\(e\.putOffset\((.*?)\)\)\n',r'e.putOff(\1)\n'),
    (r'e\.nLits \+= copy\(e\.lits\[e\.nLits:\], lits\)',r'c := copy(e.lits[e.nLits:], lits)\n\te.nLits += c')]
def forms(t):
    for a,b in FORMS: t=re.sub(r'(?m)^(\t+)'+a,lambda m:m[1]+m.expand(re.sub(r'\\(\d)',lambda x:f'\\{int(x[1])+1}',b)).replace('\n\t','\n'+m[1]),t)
    return t
LONG='\t\tlits = e.longLits(lits)\n'
# What parseDict and parsePhrases do with the tables that dictRun makes.
TABLE='\tif asm {\n\t\tt := dictTable(c, %s, src, e.pos, content)\n\t\te.runAsm(src, k, t)\n\t} else {\n\t\te.inGo()\n\t}\n}\n'
def part(m):
    """A part of an array, as its bounds."""
    return re.sub(r'(e\.\w+)\[(.*?):(.*?)\]',lambda x:f'\tinside({x[2] or 0}, {x[3]}, len({x[1]}))\n',m).replace('\n, \t','\n\t')
ENCODER=dict(parseAsm=[],oneLen=[],emitCopyLits=[drop('\te.copied(e.pos+len(lits), offset, length, false)\n')],emitRepeatLits=[drop('\te.copied(e.pos+len(lits), e.rep, length, true)\n')],
    emitLong=[],putOffset=[],putBits=[swap('\tbinary.LittleEndian.PutUint32(e.raw[e.nRaw&(simdRawSize-1):], uint32(acc))\n',
        '\ti := e.nRaw & (simdRawSize - 1)\n\te.raw[i], e.raw[i+1], e.raw[i+2], e.raw[i+3] = byte(acc), byte(acc>>8), byte(acc>>16), byte(acc>>24)\n')],
    # parse for a block that takes an assembly parser. The options and what it reads of the dictionary and the sink are arguments. The Go parsers are calls of inGo, and after them the end is left out.
    parse=[swap('(src []byte, level int)','(src []byte, level int, s0, rep int, keys uint8, sink bool, o encodeOpts, content []byte)'),lambda t:re.sub(r'(e\.parse(?:Dict|Phrases)\(.*, asm)\)',r'\1, content)',t),drop('\t// The block size sets','\t// The assembly parsers don'),swap('e.sink == nil','!sink'),drop('\te.copies = ','\t// The assembly parsers don\'t split'),
        swap('\t// Smallest and Ultra try','\te.keys = keys\n','\tif o.litOnly {'),drop('\t\te.literalsOnly(src, level, n)\n'),
        gone(r'(?m)^\t\te\.fastCode, .*\n',''),gone(r'e\.reset\(src, delta, n>>\d\)','e.reset(src, delta, s0, rep, o)'),gone(r'e\.encode\w*Go\w*\(.*\)\n','e.inGo()\n'),
        swap('\tcase LevelUltraSIMD:\n','\tdefault:\n\t\treturn\n','\t}\n\tif e.nTok'),swap('if e.nTok > e.tok0 {','if asm && e.nTok > e.tok0 {'),drop('\tif debugEncode && e.pos != len(e.src) {\n\t\tpanic("operations do not cover the block")\n\t}\n')],
    # reset for a block without delta literals. What the dictionary says, and the options, are arguments. e.lits is a part of e.buf, which the proofs know no contents of.
    reset=[swap('(src []byte, deltaDiv, save int)','(src []byte, deltaDiv, s0, rep int, o encodeOpts)'),drop('\ts0, rep, typ := ','\tn := len(src)'),swap('\tsize := n\n','\te.lits = make([]byte, n)\n','\te.tokStart = 0\n'),
        lambda t:t.replace('e.opts.','o.'),drop('\t\te.out[len(e.out)-1] = simdBigChunkLimit\n'),swap('e.out[len(e.out)-1], e.tokStart = simdSmallChunkLimit, simdChunkOps-simdSmallChunkOps\n','e.tokStart = simdChunkOps - simdSmallChunkOps\n'),drop('\t// Operations are fewer than','\te.nTok, e.tok0'),
        swap('e.nLits, e.chunks, e.ents = e.tokStart, e.tokStart, 0, ','e.nLits, e.ents = e.tokStart, e.tokStart, '),drop('\te.opLits, e.chunkLits = 0, 0\n'),swap('e.src, e.tail, e.pos, e.rep, e.deltaDiv, e.limit = src, nil, s0, rep, deltaDiv, ','e.pos, e.rep, e.deltaDiv = s0, rep, deltaDiv\n','\te.have = '),
        drop('\te.have = ','\te.splitLen, '),swap('e.splitLen, e.ent, e.backRef, e.minMatch = simdSplit[o.splitLong], ','e.splitLen = simdSplit[o.splitLong]\n','\te.minRep = '),drop('\te.minRep = ','\te.minNear = '),drop('\te.parseOpts = ','\te.maxOp = '),drop('\te.fastOK = ','\te.splitBelow = ')],
    # The tables come from dictTable and dictBWords. e.pos is the length of the content, as reset sets it.
    parseDict=[swap('(src []byte, level, k int, asm bool)','(src []byte, level, k int, asm bool, content []byte)'),swap('e.parseDictB(src, k, asm)','e.parseDictB(src, k, asm, content)'),
        close('\te.dict.dictRun(c, dictSetupFor(level, len(src)-e.pos), src, e.pos, func(w *dictWork) int {\n\t\tswitch {\n\t\tcase asm:\n\t\t\te.runAsm(src, k, w.b)\n',
            TABLE%'dictSetupFor(level, len(src)-e.pos)')],
    parseDictB=[swap('(src []byte, k int, asm bool)','(src []byte, k int, asm bool, content []byte)'),lambda t:re.sub(r'e\.dict\.dictBContent\((\w+)\)',r'dictBTable(content, e.pos, \1, dictBBits(e.pos))',t),
        close('\tdictBRun(l, c, func(t []uint32) int {\n\t\tcl := &dictBClasses[l][c]\n\t\tn := 1 << cl.bits[0]\n\t\tswitch {\n\t\tcase asm:\n\t\t\te.runAsmB(src, k, c, t, dt, dts)\n',
            '\tif asm {\n\t\tt := dictBWords(l, c)\n\t\te.runAsmB(src, k, c, t, dt, dts)\n\t} else {\n\t\te.inGo()\n\t}\n}\n')],
    betterMaxOff=[],emitLiterals=[drop('\te.tail = lits\n')],
    runAsm=[drop('\trace.ReadSlice(src)\n\trace.WriteSlice(tab)\n'),*BOOK,swap(CALL[0],'\t\tr = e.callAsm(src, k, tab, maxOff, pb, pbs)\n',CALL[1]),
        drop(CALL[1]+'\n\t\t\tsimdAsmHook(e, r)\n\t\t}\n')],
    runAsmB=[drop('\trace.ReadSlice(src)\n','\te.asmSite = 0\n'),*BOOK,swap(CALLB[0],'\t\tr = e.callAsmB(src, k, c, t, dt, dts, maxOff, pb, pbs)\n',CALLB[1]),
        drop(CALLB[1]+'\n\t\t\tsimdAsmHook(e, r)\n\t\t}\n')],
    putEntry=[drop('\te.sink.entry(idx)\n')],emitEntryLits=[],putLL=[],
    parsePhrases=[swap('(src []byte, level, k int, asm bool)','(src []byte, level, k int, asm bool, content []byte)'),swap('e.parseDictB(src, k, asm)','e.parseDictB(src, k, asm, content)'),
        close('\te.dict.dictRun(c, setup, src, e.pos, func(w *dictWork) int {\n\t\tif asm {\n\t\t\te.runAsm(src, k, w.b)\n',TABLE%'setup')],
    endChunk=[swap('e.opts.bigChunks','e.big'),swap('e.nTok == simdChunkOps {\n\t\ts := e.spill\n','e.nTok == simdChunkOps {\n','\t\te.nTok, e.tok0, e.nLL'),
        drop('\ttok, ll, offc, esc, raw := '),swap('e.raw[:e.nRaw]\n\tif e.tok0 < 0 {','e.raw[:e.nRaw]\n','\te.nTok, e.tok0, e.nLL'),lambda t:re.sub(r'(?m)^e\.tok\[.*\n',lambda m:part(m[0]).replace('))\n\t','))\n\t').rstrip('\n')+'\n',t)])
# Parts of these become methods, so that each has a proof of its own: where a part begins, what comes after it, the call in its place, and how the method begins and ends.
SHORT='\tif e.nTok == simdChunkOps {\n'
def level(name,k,after): return ('\t\tswitch {\n\t\tcase e.keys != 0:\n\t\t\te.parsePhrases(src, level, '+k+',',after,'\t\te.'+name+'(src, level, asm, content)\n',name+'(src []byte, level int, asm bool, content []byte)','')
PARTS=dict(parse=[level('superFast','simdAsmFast','\tcase LevelFastestSIMD:'),level('fastest','simdAsmBlock','\tcase LevelBalancedSIMD:'),level('balanced','simdAsmBetter','\tdefault:\n\t\treturn\n')],
    emitCopyLits=[('\tvar t byte\n',SHORT,'\te.shortCopy(lits, prev, offset, length)\n','shortCopy(lits []byte, prev, offset, length int)','')],
    emitRepeatLits=[('\tt := byte(1)\n',SHORT,'\te.shortRepeat(lits, length)\n','shortRepeat(lits []byte, length int)','')],
    runAsm=[('\tvar pb, pbs *phraseTab\n','\tmaxOff := ','\tpb, pbs := e.tabsFor(k)\n','tabsFor(k int) (*phraseTab, *phraseTab)','\treturn pb, pbs\n')],
    runAsmB=[('\tvar pb, pbs *phraseTab\n','\tmaxOff := ','\tpb, pbs := e.tabsForB(k, c)\n','tabsForB(k, c int) (*phraseTab, *phraseTab)','\treturn pb, pbs\n')],
    emitEntryLits=[('\tvar t byte\n','\tif e.putEntry(','\tt := e.entryLits(lits)\n','entryLits(lits []byte) byte','\treturn t\n')],
    emitLong=[('\tif n := len(lits); n > 0 {\n','\tstep, split, offset := ','\tt = e.longStart(lits, prev, t)\n','longStart(lits []byte, prev int, t byte) byte','\treturn t\n'),
    ('\tstep, split, offset := ','\tcost := ','\tstep, split, offset := e.longStep(length)\n','longStep(length int) (step int, split bool, offset int)','\treturn step, split, offset\n'),
    ('\t\tn := min(length, step, e.maxOp)\n','\t\tif n > simdMaxLen {\n','\t\tn := e.longSize(length, step)\n','longSize(length, step int) int','\treturn n\n'),
    ('\t\tn := e.longSize(length, step)\n','\t\tlength -= n\n','\t\tn := e.longPart(t, length, step)\n','longPart(t byte, length, step int) int','\treturn n\n'),
    ('\t\t\tif split {\n','\t\t\treturn\n','\t\t\te.longEnd(split, offset, cost)\n','longEnd(split bool, offset, cost int)',''),
    ('\t\tt = 1\n\t\tswitch {\n','\t}\n}\n','\t\tt, step, split, cost = e.longNext(length, n, step, split, cost)\n','longNext(length, n, step int, split bool, cost int) (byte, int, bool, int)','\treturn t, step, split, cost\n')])
# Where the methods are, if not in encode-simd.go.
FILES={'parseAsm':'encode_asm.go','runAsm':'encode_asm.go','runAsmB':'encode_asm.go','betterMaxOff':'encode_l2.go','parsePhrases':'encode_phrase.go'}
def encoder(func):
    """The text of the functions, by their names. func gives that of a method of simdEncoder."""
    made={}
    for name,changes in ENCODER.items():
        t=func(name)
        if name=='runAsm': made['callAsm']=call(t)
        if name=='runAsmB': made['callAsmB']=callb(t)
        for c in changes: t=c(t)
        for begin,after,here,head,end in PARTS.get(name,[]):
            i=t.index(begin); j=t.index(after,i); part=re.sub(r'(?m)^'+'\t'*(len(begin)-len(begin.lstrip('\t'))-1),'',t[i:j]); t=t[:i]+here+t[j:]
            # What the part declares: its results have names, or a type.
            part=part.replace('step, split, offset :=','step, split, offset =').replace('\tt = 1\n\tswitch','\tt := byte(1)\n\tswitch')
            made[head.split('(')[0]]=forms(f'func (e *asmEncoder) {head} {{\n{part}{end}}}\n')
        if LONG in t:
            # longLits gives back a part of its argument, so its loop goes here.
            loop=re.search(r'(?s)\n(.*)\treturn lits\n\}\n',func('longLits'))[1]
            # Its condition is the result of oneLen, which a proof only knows after the loop if it is not a call.
            loop=loop.replace('!e.oneLen(len(lits))','!('+re.sub(r'\bn\b','len(lits)',re.search(r'\treturn (.*)\n',func('oneLen'))[1])+')')
            t=t.replace(LONG,re.sub(r'(?m)^(?=.)','\t',loop))
        t=forms(t)
        made[name]=t.replace('(e *simdEncoder)','(e *asmEncoder)')
    made['putOff']='func (e *asmEncoder) putOff(offset int) {\n\tv, b := e.putOffset(offset)\n\te.putBits(v, b)\n}\n'
    return made
# (*Table).build in internal/pivco/table.go, cut into functions: what makes the chunks, and what makes the tree of them. Left out is what no contract says anything about: how the symbols get into items,
# which is an argument, and r2s, from which nothing here reads. What is an array in Go is a value, so a function that changes one returns it.
def piece(t,a,b,changes=[],tabs=0):
    """The part of t from a to b, and t with it cut out, where the mark @ is."""
    if t.count(a)!=1: raise ValueError('build does not have once: '+a)
    i=t.index(a); j=t.index(b,i)
    return change(re.sub(r'(?m)^'+'\t'*tabs,'',t[i:j]),changes),t[:i]+'@'+t[j:]
def once(t,a,b):
    if t.count(a)!=1: raise ValueError('build does not have once: '+a)
    return t.replace(a,b)
def tree(func):
    """The text of the functions, by their names. func gives that of a function in table.go."""
    t=func('build'); made={n:func(n) for n in('Table','chunk')}
    def put(name,head,body,end): made[name]=f'func {head} {{\n{body}\t{end}\n}}\n'
    count,t=piece(t,'\tn, kraft := 0, 0\n','\tzeros := ',[('\tn, kraft := 0, 0\n',''),('\t\tbase[ln] = uint8(n)\n','')])
    put('countCopy','countCopy(h *[8][16]uint8) (count [MaxCodeLen + 1]uint16, n, kraft int)',count,'return count, n, kraft')
    t=once(t,'@','\tcount, n, kraft := countCopy(h)\n')
    split,t=piece(t,'\tnc, idx := 0, 0\n','\t// Stable sort',[('nc, idx := 0, 0','idx := 0')])
    put('splitCopy','splitCopy(count [MaxCodeLen + 1]uint16) (chunks [MaxCodeLen * 8]chunk, nc int)',split,'return chunks, nc')
    t=once(t,'\tvar chunks [MaxCodeLen * 8]chunk\n@','\tchunks, nc := splitCopy(count)\n')
    sort,t=piece(t,'\tfor i := 1; i < nc; i++ {\n','\n\t// C dc_gen')
    put('sortCopy','sortCopy(chunks [MaxCodeLen * 8]chunk, nc int) (sorted [MaxCodeLen * 8]chunk)',sort,'return chunks')
    t=once(t,'@','\tchunks = sortCopy(chunks, nc)\n')
    typ,t=piece(t,'\ttype open struct {\n','\tvar stack ',tabs=1); made['open']=typ; t=once(t,'@','')
    walk,t=piece(t,'\tvar stack ','\tclear(t.r2s[rank:])\n'); t=once(t,'@','')
    push,walk=piece(walk,'\t\tfor ; depth < c.depth; depth++ {\n','\t\tif c.bit == 0 {\n',tabs=1)
    put('pushCopy','pushCopy(t Table, stack [MaxCodeLen]open, sp, nrec, rank int, depth uint8, chunks [MaxCodeLen * 8]chunk, nc, j int) (st [MaxCodeLen]open, q, m int, d uint8)','\tc := chunks[j]\n'+push,'return stack, sp, nrec, depth')
    walk=once(walk,'@','\t\tstack, sp, nrec, depth = pushCopy(*t, stack, sp, nrec, rank, depth, chunks, nc, j)\n')
    place,walk=piece(walk,'\t\tif c.bit == 0 {\n','\t\tfor sp > 0 {\n',[('t.r2s[rank], t.s2r[s] = s, uint8(rank)','t.s2r[s] = uint8(rank)'),('syms := items[c.idx:][:1<<c.bit]\n\t\tcopy(t.r2s[rank:], syms)\n','n := 1 << c.bit\n'),('rank += len(syms)','rank += n')],tabs=1)
    ranks,place=piece(place,'\t\tfor i, s := range syms {\n','\t\trank += n\n',[('for i, s := range syms {\n','for i := 0; i < n; i++ {\n\t\ts := items[idx+i]\n')],tabs=1)
    made['rankCopy']='func rankCopy(t *Table, items [256]uint8, idx, n, rank int) {\n'+ranks+'}\n'
    put('placeCopy','placeCopy(t *Table, stack [MaxCodeLen]open, sp, nrec, rank int, depth uint8, chunks [MaxCodeLen * 8]chunk, nc, j int, items [256]uint8) (m, k int)','\tc := chunks[j]\n'+once(place,'@','\t\trankCopy(t, items, int(c.idx), n, rank)\n'),'return nrec, rank')
    walk=once(walk,'@','\t\tnrec, rank = placeCopy(t, stack, sp, nrec, rank, depth, chunks, nc, j, items)\n')
    # f points to the last node on the stack, which only the first assignment changes.
    pop,walk=piece(walk,'\t\tfor sp > 0 {\n','\t\t}\n\t}\n',[('f := &stack[sp-1]','f := stack[sp-1]'),('f.right, f.rrec, f.rrank = true','stack[sp-1].right, stack[sp-1].rrec, stack[sp-1].rrank = true'),('\t\t\tbreak\n','\t\t\treturn stack, sp, depth\n')],tabs=1)
    put('popCopy','popCopy(t *Table, stack [MaxCodeLen]open, sp, nrec, rank int, depth uint8, chunks [MaxCodeLen * 8]chunk, nc, j int) (st [MaxCodeLen]open, q int, d uint8)',pop+'\t}\n','return stack, sp, depth')
    walk=once(walk,'@\t\t}\n','\t\tstack, sp, depth = popCopy(t, stack, sp, nrec, rank, depth, chunks, nc, j)\n')
    made['walkCopy']='func walkCopy(t *Table, chunks [MaxCodeLen * 8]chunk, nc int, items [256]uint8) {\n'+once(walk,'for _, c := range chunks[:nc] {','for j := 0; j < nc; j++ {')+'\tt.nranks, t.nsched = uint16(rank), uint16(nrec)\n}\n'
    # What is left is buildCopy: it begins after h is filled, and leaves out what fills items.
    _,t=piece(t,'\t// Symbols are counted','\tcount, n, kraft'); _,t=piece(t,'\t// Cursors into items','\tt.s2r = unusedRanks\n')
    made['buildCopy']=change(t.replace('@',''),[('build() error','buildCopy(h *[8][16]uint8, items [256]uint8) (good bool)'),('unusedRanks','unusedCopy()'),('\t\tt.r2s = [kernel.R2SLen]uint8{0: s, 1: s}\n',''),('return nil','return true'),
        ('return errCodeLen','return false'),('return errNoSymbols','return false'),('return errKraft','return false'),('\tclear(t.r2s[rank:])\n\tt.nranks, t.nsched = uint16(rank), uint16(nrec)\n','\twalkCopy(t, chunks, nc, items)\n')])
    made['unusedCopy']=change(func('unusedRanks'),[('var unusedRanks = func()','func unusedCopy()'),('for i := range r {','for i := 0; i < 256; i++ {'),('}()\n','}\n')])
    return made
# (*encWalk).node and (*Encoder).Encode in internal/pivco/encode.go: only what decides which ranks each kernel gets is left.
WALK=dict(
node=('nodeCopy',[('func (w *encWalk) node(rec int, ranks []byte, n int, tmp []byte, depth int) {','func nodeCopy(t *Table, rec int, ranks []byte, n int) {'),('\te, r := w.e, w.t.sched[rec]\n','\tr := t.sched[rec]\n'),
  ('\t\ttb := (n*int(d) + 7) >> 3\n\t\te.tier.Pack(w.out[w.pos:w.pos+tb], ranks, n, d, r.Param)\n\t\tw.pos += tb\n','\t\tpackCopy(ranks, n, d, r.Param)\n'),
  ('\tbm := e.stage[depth]\n\tvar nr int\n\tswitch kind {\n\tcase kernel.KindBoth:\n\t\tnr = e.tier.PartNone(ranks, n, bm, r.Param)\n\tcase kernel.KindLeafLeft:\n\t\tnr = e.tier.PartRight(ranks, n, tmp, bm, r.Param)\n\tdefault:\n\t\tnr = e.tier.PartFull(ranks, n, tmp, bm, r.Param)\n\t}\n\tnl := n - nr\n',''),
  ('\t\tw.out[w.pos], w.out[w.pos+1] = byte(nr), byte(nr>>8)\n\t\tw.pos += 2\n\t\tsub, right := tmp[nr:], rec+int(r.Right)\n','\t\tleft, tmp, nr := partCopy(ranks, n, r.Param)\n\t\tnl, right := n-nr, rec+int(r.Right)\n'),
  ('w.node(rec+1, tmp, nr, sub, depth+1)','nodeCopy(t, rec+1, tmp, nr)'),('w.node(right, tmp, nr, sub, depth+1)','nodeCopy(t, right, tmp, nr)'),('w.node(rec+1, ranks, nl, sub, depth+1)','nodeCopy(t, rec+1, left, nl)'),
  ('\tnb := (n + 7) >> 3\n\tw.pos += copy(w.out[w.pos:w.pos+nb], bm[:nb])\n','')]),
Encode=('encodeCopy',[('func (e *Encoder) Encode(dst, src []byte, t *Table) error {','func encodeCopy(src []byte, t *Table) (good bool) {'),
  ('\tn := len(src)\n\tif n == 0 || n > MaxBlockSize {\n\t\treturn ErrBlockSize\n\t}\n\tif !t.valid() {\n\t\treturn ErrInvalidTable\n\t}\n\te.setup()\n','\tranks, mx := gatherCopy(src, t.s2r)\n'),
  ('e.tier.Gather(e.ranks, src, &t.s2r) == 0xFF','mx == 0xFF'),('return ErrSymbolNotInTable','return false'),
  ('\tw := encWalk{e: e, t: t, out: dst}\n\tw.node(0, e.ranks, n, e.tmp, 0)\n\tif w.pos != len(dst) {\n\t\tpanic("pivco: dst is not the block size")\n\t}\n\treturn nil\n','\tnodeCopy(t, 0, ranks, len(src))\n\treturn true\n')]))
def everything(func):
    """The text of all the functions, by the file that has them and by their names. func(file, name) is the text of a function that Go runs."""
    return {'contract_lean.go':copies(func('decode-simd.go','ops'))|tables(lambda n:func('encode.go',n))|parse(func('dict.go','parseDict'))|keytab(func('dict.go','keyTab')),
        'encode_asm_lean.go':encoder(lambda n:func(FILES.get(n,'encode-simd.go'),n)),
        'internal/pivco/tree/build_lean.go':tree(lambda n:func('internal/pivco/table.go',n)),
        'internal/pivco/tree/walk_lean.go':{name:change(func('internal/pivco/encode.go',f),l) for f,(name,l) in WALK.items()}}
