import Minlz.Go.Simd.Ready
import Minlz.Go.Simd.Run
import Minlz.Go.Simd.RunEnt
/-! # `runCopy`, which runs a chunk -/
open Go2Lean Std.WP
namespace minlz
theorem hashed.correct : hashed.spec := by
  intro b
  go_verify [hashed]
go_spec hashed.correct
/-- What a new value of `st[1]` leaves. -/
theorem set_one {a b : Slice Int64} {x : Int64} (z : a.data.size = b.data.size) (h : ∀ k : Nat, (a.data[k]!).toInt = (if k = 1 then x else b.data[k]!).toInt) :
    (a.data[0]!).toInt = (b.data[0]!).toInt ∧ (a.data[1]!).toInt = x.toInt ∧ (a.data[3]!).toInt = (b.data[3]!).toInt ∧ (lastOk (some b) → lastOk (some a)) := by
  refine ⟨h 0, h 1, h 3, fun ⟨_, e, l1, l2, l3⟩ => ?_⟩
  cases e; have := h 2; exact ⟨_, rfl, by omega, by rw [this]; exact l2, by rw [this]; exact l3⟩
theorem set_rest {a b : Slice Int64} {x : Int64} (h : ∀ k : Nat, (a.data[k]!).toInt = (if k = 1 then x else b.data[k]!).toInt) : (a.data[0]!).toInt = (b.data[0]!).toInt ∧ (a.data[3]!).toInt = (b.data[3]!).toInt := ⟨h 0, h 3⟩
theorem set_sub {a b : Slice Int64} {x : Int64} (z : a.data.size = b.data.size) (h : ∀ k : Nat, (a.data[k]!).toInt = (if k = 1 then b.data[1]! - x else b.data[k]!).toInt) (h0 : 0 ≤ x.toInt) (h1 : x.toInt ≤ (b.data[1]!).toInt) :
    (a.data[0]!).toInt = (b.data[0]!).toInt ∧ (a.data[1]!).toInt = (b.data[1]!).toInt - x.toInt ∧ (a.data[3]!).toInt = (b.data[3]!).toInt ∧ (lastOk (some b) → lastOk (some a)) := by
  obtain ⟨a0, a1, a3, l⟩ := set_one z h; have := Int64.toInt_lt (b.data[1]!); have := Int64.toInt_lt x
  rw [Int64.toInt_sub, bm (by omega) (by omega)] at a1; exact ⟨a0, a1, a3, l⟩
theorem set_add {a b : Slice Int64} {x : Int64} (z : a.data.size = b.data.size) (h : ∀ k : Nat, (a.data[k]!).toInt = (if k = 1 then b.data[1]! + x else b.data[k]!).toInt) (h0 : 0 ≤ x.toInt) (h1 : x.toInt ≤ 1099511627776) (h2 : 0 ≤ (b.data[1]!).toInt)
    (h3 : (b.data[1]!).toInt ≤ 2199023255552) :
    (a.data[0]!).toInt = (b.data[0]!).toInt ∧ (a.data[1]!).toInt = (b.data[1]!).toInt + x.toInt ∧ (a.data[3]!).toInt = (b.data[3]!).toInt ∧ (lastOk (some b) → lastOk (some a)) := by
  obtain ⟨a0, a1, a3, l⟩ := set_one z h
  rw [Int64.toInt_add, bm (by omega) (by omega)] at a1; exact ⟨a0, a1, a3, l⟩
theorem booked.of {b : Option dictPhrases} {c : simdChunk} (v : valid (some c)) (o : bookOk b) (h : b = none → entsAll (some c) = 0) : booked b (some c) := by
  cases b with
  | none => exact plain.of v (h rfl)
  | some b => exact o
/-- What each of the three ways to run all operations says of the positions. -/
theorem movedAll.facts {s s0 : Slice Int64} {c : Option simdChunk} (h : movedAll (some s) (some s0) c) : (s.data[0]!).toInt = (s0.data[0]!).toInt + lenAll c ∧ (s.data[1]!).toInt = (s0.data[1]!).toInt + readAll c := by
  obtain ⟨_, _, e, e', h⟩ := h; cases e; cases e'; exact h
theorem movedEntAll.facts {s s0 : Slice Int64} {c : Option simdChunk} (h : movedEntAll (some s) (some s0) c) : (s0.data[0]!).toInt + lenAll c ≤ (s.data[0]!).toInt ∧ (s.data[1]!).toInt = (s0.data[1]!).toInt + readAll c := by
  obtain ⟨_, _, e, e', h, -, h'⟩ := h; cases e; cases e'; exact ⟨h, h'⟩
theorem moved.allFacts {s s0 : Slice Int64} {c : simdChunk} (h : moved (some s) (some s0) (some c) 0 c.tok.len) : (s.data[0]!).toInt = (s0.data[0]!).toInt + lenAll (some c) ∧ (s.data[1]!).toInt = (s0.data[1]!).toInt + readAll (some c) := by
  obtain ⟨_, _, e, e', h1, h2⟩ := h; cases e; cases e'; have z := to_zero (some c); rw [len_all.1] at h1; rw [len_all.2] at h2; omega
set_option maxHeartbeats 8000000 in
theorem runCopy.correct : runCopy.spec := by
  intro c dst cont lits ent exact' o a nLits out nEnt st
  vcgen [runCopy]
  each_goal
    chunk_goals
    all_goals try exact rfl
    all_goals try exact lastOk.some (by with_reducible assumption)
    all_goals (try ((with_reducible rename Option simdChunk => c); obtain _ | c := c; · exact absurd rfl (by assumption)))
    all_goals (simp only [Option.getD_some, show Int.toNat 0 = 0 from rfl, show Int.toNat 1 = 1 from rfl, show Int.toNat 3 = 3 from rfl] at *)
    all_goals try with_reducible assumption
    all_goals (repeat ((with_reducible rename lastOk (some _) => L); have := lastOk.size L; revert L))
    all_goals intros
    all_goals try omega
    all_goals (try ((with_reducible rename four (some _) => F); have := four.size F))
    all_goals (try ((with_reducible rename simdChunk => c); have := all_le c))
    all_goals (try ((with_reducible rename recut _ _ => R); obtain ⟨-, -, -, -, -, -, -, -, r1, -, r2, r3⟩ := recut.same R; clear R; replace r1 := congrArg (fun t : Slice UInt8 => (t.data.size : Int)) r1; simp only [Option.getD_some] at r1))
    all_goals (try ((with_reducible rename ∀ k : Nat, _ = Int64.toInt (@ite Int64 (k = _) _ (_ - _) _) => S); replace S := set_sub (by assumption) S (by omega) (by omega); obtain ⟨_, _, _, _⟩ := S))
    all_goals (try ((with_reducible rename movedAll _ _ _ => M); replace M := M.facts; obtain ⟨_, _⟩ := M))
    all_goals (try ((with_reducible rename ∀ k : Nat, _ = Int64.toInt (@ite Int64 (k = _) _ (_ + _) _) => S); have S3 := set_rest S; revert S; intro S))
    all_goals (try ((with_reducible rename _ → (_ ∧ movedEntAll _ _ _) ∧ _ => M); replace M := M (by omega); obtain ⟨⟨_, M⟩, _⟩ := M; replace M := M.facts; obtain ⟨_, _⟩ := M))
    all_goals (try ((with_reducible rename moved _ _ _ _ _ => M); replace M := M.allFacts; obtain ⟨_, _⟩ := M))
    all_goals (try ((with_reducible rename ∀ k : Nat, _ = Int64.toInt (@ite Int64 (k = _) _ (_ + _) _) => S); replace S := set_add (by assumption) S (by omega) (by omega) (by omega) (by omega); obtain ⟨_, _, _, _⟩ := S))
    all_goals (try simp (disch := omega) only [bm] at *)
    all_goals try omega
    all_goals try exact plain.of (by with_reducible assumption) (by omega)
    all_goals try exact booked.of (by with_reducible assumption) (by with_reducible assumption) (fun h => by have := (by assumption : _ = none → _) h; omega)
    all_goals try exact (by assumption : lastOk _ → lastOk _) (by with_reducible assumption)
    all_goals try exact (by assumption : _ → tallied _) (by assumption)
    all_goals try exact (by assumption : _ ∧ _ → litsTo _ 1 = 1) ⟨by assumption, by omega⟩
    all_goals try exact four.some (by with_reducible assumption)
    all_goals try exact recut.some (by with_reducible assumption)
    all_goals (try (have TZ := to_zero (some c); have LA := @len_all c; omega))
go_spec runCopy.correct
end minlz
