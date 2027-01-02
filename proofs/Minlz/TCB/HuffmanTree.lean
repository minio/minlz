/-! What the contracts of the Go code that makes the tree of a table of codes speak of: the tree, the stack on which it is made, and the chunks of a complete code. -/
namespace Minlz.Huffman.Build
/-- A record of the schedule: `kernel.Rec` in Go. -/
structure Node where
  op : Nat
  param : Nat
  right : Nat
/-- The records from `r` to `e` code the ranks from `lo` to `hi`. -/
inductive Tree (s : Nat → Node) : Nat → Nat → Nat → Nat → Prop
  | flat {r lo d : Nat} (k : (s r).op = 1 + 4 * d) (p : (s r).param = lo) (h : 2 ≤ d) : Tree s r lo (lo + 2 ^ d) (r + 1)
  | both {r lo : Nat} (k : (s r).op = 2) (p : (s r).param = lo) : Tree s r lo (lo + 2) (r + 1)
  | leafLeft {r lo hi e : Nat} (k : (s r).op = 3) (p : (s r).param = lo) (t : Tree s (r + 1) (lo + 1) hi e) : Tree s r lo hi e
  | full {r lo mid hi q e : Nat} (k : (s r).op = 0) (p : (s r).param + 1 = mid) (o : r + (s r).right = q) (t : Tree s (r + 1) lo mid q) (u : Tree s q mid hi e) : Tree s r lo hi e
/-- A child of a node: a leaf, which has no record, or a tree. -/
def Child (s : Nat → Node) (r lo hi e : Nat) : Prop := hi = lo + 1 ∧ e = r ∨ Tree s r lo hi e
/-- An open node on the stack of `build`. -/
structure Frame where
  self : Nat
  lrank : Nat
  rrec : Nat
  rrank : Nat
  right : Bool
/-- The nodes on the stack, the last one first, if the next node has record `r` and begins at rank `k`. -/
def Chain (s : Nat → Node) : List Frame → Nat → Nat → Prop
  | [], r, k => r = 0 ∧ k = 0
  | f :: fs, r, k => (if f.right then Child s (f.self + 1) f.lrank f.rrank f.rrec ∧ r = f.rrec ∧ k = f.rrank else r = f.self + 1 ∧ k = f.lrank) ∧ Chain s fs f.self f.lrank
/-- What is before the next node, if all ranks are 2^11: the nodes whose left child is done have half of theirs. -/
def before : List Frame → Nat
  | [] => 0
  | f :: fs => (if f.right then 2 ^ (10 - fs.length) else 0) + before fs
/-- A chunk of 2^bit ranks, whose tree has its root at a depth. -/
structure Chunk where
  depth : Nat
  bit : Nat
def Chunk.weight (c : Chunk) : Nat := 2 ^ (11 - c.depth)
def weights (l : List Chunk) : Nat := (l.map (·.weight)).sum
def ranks (l : List Chunk) : Nat := (l.map (2 ^ ·.bit)).sum
/-- The order of the chunks: by depth, and of those with the same depth only the first can be a leaf. -/
def Ordered (l : List Chunk) : Prop := l.Pairwise fun a b => a.depth ≤ b.depth ∧ (a.depth = b.depth → b.bit ≠ 0)
/-- The state in which `build` looks for what it can close: a node or a leaf is done that began where the next node was, and the records from there end at `r`, and its ranks at `k`. -/
structure Closing (s : Nat → Node) (l : List Frame) (r k : Nat) (done : List Chunk) : Prop where
  child : ∃ r₀ k₀, Chain s l r₀ k₀ ∧ Child s r₀ k₀ k r ∧ (Tree s r₀ k₀ k r ∨ ∀ f fs, l = f :: fs → f.right = false)
  short : l.length ≤ 11
  sum : before l + 2 ^ (11 - l.length) = weights done
/-- The state before the next chunk. -/
structure Open (s : Nat → Node) (l : List Frame) (r k : Nat) (done : List Chunk) : Prop where
  chain : Chain s l r k
  short : l.length ≤ 11
  sum : before l = weights done
def upTo (f : Nat → Nat) : Nat → Nat
  | 0 => 0
  | n + 1 => upTo f n + f n
/-- `c l` codes have length `l`: the sum of 2^(11-l) over the codes, and how many there are. -/
def kraft (c : Nat → Nat) : Nat := upTo (fun i => c (i + 1) * 2 ^ (10 - i)) 11
def codes (c : Nat → Nat) : Nat := upTo (fun i => c (i + 1)) 11
/-- The first `n` of the chunks `c`. -/
def first (c : Nat → Chunk) (n : Nat) : List Chunk := (List.range n).map c
/-- The `n` chunks `c` of a complete code, in order. The ranks of chunk `i` begin at `x i` of the items. -/
structure Planned (c : Nat → Chunk) (x : Nat → Nat) (n : Nat) : Prop where
  whole : weights (first c n) = 2 ^ 11
  order : Ordered (first c n)
  few : ranks (first c n) ≤ 256
  each : ∀ i, i < n → (c i).depth ≤ 11 ∧ (c i).bit ≤ 8 ∧ 1 ≤ (c i).depth + (c i).bit ∧ x i + 2 ^ (c i).bit ≤ 256
/-- The first `n` of the frames `F`, the last one first. -/
def frames (F : Nat → Frame) : Nat → List Frame
  | 0 => []
  | n + 1 => F n :: frames F n
/-- Before chunk `j`: `sp` nodes are on the stack, and `d` is the depth of the next one. `D i` is the depth in frame `i`. -/
structure Ready (s : Nat → Node) (F : Nat → Frame) (D : Nat → Nat) (sp r k d : Nat) (c : Nat → Chunk) (j : Nat) : Prop where
  now : Open s (frames F sp) r k (first c j)
  rank : k = ranks (first c j)
  same : d = sp
  depths : ∀ i, i < sp → D i = i
/-- Chunk `j` is done, and what it completes has to come off the stack. -/
structure Placed (s : Nat → Node) (F : Nat → Frame) (D : Nat → Nat) (sp r k : Nat) (c : Nat → Chunk) (j : Nat) : Prop where
  now : Closing s (frames F sp) r k (first c (j + 1))
  rank : k = ranks (first c (j + 1))
  le : sp ≤ (c j).depth
  depths : ∀ i, i < sp → D i = i
/-- `walkCopy` is before chunk `j`, or has done all `n`. -/
structure Walking (s : Nat → Node) (F : Nat → Frame) (D : Nat → Nat) (sp r k d : Nat) (c : Nat → Chunk) (n j : Nat) : Prop where
  le : j ≤ n
  now : j < n → Ready s F D sp r k d c j ∧ ∀ i, j ≤ i → i < n → sp ≤ (c i).depth
  last : j = n → Tree s 0 0 k r ∧ k ≤ 256
end Minlz.Huffman.Build

namespace Minlz.Huffman.Build
/-- A leaf comes before all other chunks of the same depth. -/
def Stable (l : List Chunk) : Prop := l.Pairwise fun a b => a.depth = b.depth → b.bit ≠ 0
def Sorted (l : List Chunk) : Prop := l.Pairwise fun a b => a.depth ≤ b.depth
/-- The first `n` chunks have all codes shorter than `l`, and those of length `l` but the last `r`. The next code is number `t`. -/
structure Splitting (k : Nat → Nat) (c : Nat → Chunk) (x : Nat → Nat) (n t l r : Nat) : Prop where
  weight : weights (first c n) + r * 2 ^ (11 - l) = upTo (fun i => k (i + 1) * 2 ^ (10 - i)) l
  rank : ranks (first c n) = t
  count : t + r = upTo (fun i => k (i + 1)) l
  room : (r = 256 ∧ n + 1 ≤ 8 * l) ∨ ∃ b, r < 2 ^ b ∧ n + b ≤ 8 * l
  each : ∀ i, i < n → 1 ≤ (c i).depth + (c i).bit ∧ (c i).depth + (c i).bit ≤ l ∧ ((c i).depth + (c i).bit = l → r < 2 ^ (c i).bit) ∧ (c i).bit ≤ 8 ∧ x i + 2 ^ (c i).bit ≤ 256
  stable : Stable (first c n)
/-- The `n` chunks of a complete code, of which the first `i` are in order. -/
structure Sorting (c : Nat → Chunk) (x : Nat → Nat) (n i : Nat) : Prop where
  whole : weights (first c n) = 2 ^ 11
  few : ranks (first c n) ≤ 256
  each : ∀ i, i < n → (c i).depth ≤ 11 ∧ (c i).bit ≤ 8 ∧ 1 ≤ (c i).depth + (c i).bit ∧ x i + 2 ^ (c i).bit ≤ 256
  stable : Stable (first c n)
  sorted : Sorted (first c i)
  le : i ≤ n
end Minlz.Huffman.Build
