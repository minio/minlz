import Minlz.Go.Enc.Parts
import Minlz.Go.Enc.Chunk
/-! # Long operations -/
open Go2Lean Std.WP
namespace minlz
set_option maxHeartbeats 4000000 in
theorem asmEncoder.longEnd.correct : asmEncoder.longEnd.spec := by
  intro e split offset cost
  rcases e with _ | d
  · enc_nil [asmEncoder.longEnd]
  simp only [asmEncoder.longEnd, modify_eq, get_some, bind_assoc, pure_bind]
  vcgen
  each_goal
    enc_clean
    all_goals have P := counts.at (by assumption : counts d.simdStreams 0)
    all_goals enc_close
go_spec asmEncoder.longEnd.correct
set_option maxHeartbeats 8000000 in
theorem asmEncoder.emitLong.correct : asmEncoder.emitLong.spec := by
  intro e lits prev t length
  rcases e with _ | d
  · enc_nil [asmEncoder.emitLong]
  simp only [asmEncoder.emitLong, modify_eq, get_some, bind_assoc, pure_bind]
  vcgen
  each_goal
    enc_clean
    all_goals enc_close
    all_goals try simp (disch := omega) only [minus] at *
    all_goals first
      | omega
      | grind
      | skip
go_spec asmEncoder.emitLong.correct
end minlz
