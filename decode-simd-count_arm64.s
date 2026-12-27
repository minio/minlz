//go:build arm64 && !appengine && !noasm && gc && !purego

#include "go_asm.h"
#include "textflag.h"

// These functions count what the streams of a chunk use, for the loops of decode-simd-batch_arm64.s, which check it
// against the room there is. They take whole streams: the bytes after the last 16 are counted first, in a row that is
// filled up with bytes that count for nothing or are taken off again.
// V7 keeps the largest byte, or byte - 1. Blocks have up to 2016 bytes, and the first one a row more: halfword lanes
// then hold up to 127*510, and byte lanes, which count at most 2 a row, up to 254.

// TAIL_1, TAIL_4 and TAIL_8 load the R4 bytes at R3 to R10 and R11, with zeros above, for R4 from 1 to 3, 4 to 7 and
// 8 to 15. FILL_LOW and FILL_HIGH then put the byte 1 in the other places of the row, for R4 below 8 and from 8.
#define TAIL_1 \
	MOVBU (R3), R10      \
	LSR   $1, R4, R12    \
	MOVBU (R3)(R12), R13 \
	LSL   $3, R12, R12   \
	LSL   R12, R13, R13  \
	ORR   R13, R10       \
	SUB   $1, R4, R12    \
	MOVBU (R3)(R12), R13 \
	LSL   $3, R12, R12   \
	LSL   R12, R13, R13  \
	ORR   R13, R10       \
	MOVD  ZR, R11

#define TAIL_4 \
	MOVWU (R3), R10      \
	SUB   $4, R4, R12    \
	MOVWU (R3)(R12), R13 \
	LSL   $3, R12, R12   \
	LSL   R12, R13, R13  \
	ORR   R13, R10       \
	MOVD  ZR, R11

#define TAIL_8 \
	MOVD (R3), R10      \
	SUB  $8, R4, R12    \
	MOVD (R3)(R12), R11 \
	MOVD $7, R13        \
	SUB  R12, R13       \
	LSL  $3, R13        \
	LSR  R13, R11, R11  \
	LSR  $8, R11

#define FILL_LOW \
	MOVD $0x0101010101010101, R11 \
	LSL  $3, R4, R12              \
	LSL  R12, R11, R12            \
	ORR  R12, R10

#define FILL_HIGH \
	MOVD $0x0101010101010101, R13 \
	LSL  $3, R4, R12              \
	LSL  R12, R13, R12            \
	ORR  R12, R11

#define ZERO_LANES \
	VEOR V16.B16, V16.B16, V16.B16 \
	VEOR V17.B16, V17.B16, V17.B16 \
	VEOR V18.B16, V18.B16, V18.B16 \
	VEOR V19.B16, V19.B16, V19.B16

// NEXT_BLOCK sets R3 to the bytes of the next block, and takes them from R1.
#define NEXT_BLOCK \
	MOVD $2016, R3      \
	CMP  R3, R1         \
	CSEL LO, R1, R3, R3 \
	SUB  R3, R1

#define SUMH(v, r) \
	VUADDLV v.H8, V20    \
	VMOV    V20.S[0], R9 \
	ADD     R9, r

#define SUMB(v, r) \
	VUADDLV v.B16, V20   \
	VMOV    V20.H[0], R9 \
	ADD     R9, r

// BELOW sets R2 to bit if no byte of V7 is above lim, else 0.
#define BELOW(lim, bit) \
	VMOVI lim, V6.B16            \
	VUMIN V6.B16, V7.B16, V6.B16 \
	VCMEQ V6.B16, V7.B16, V6.B16 \
	VMOV  V6.D[0], R2            \
	VMOV  V6.D[1], R3            \
	AND   R3, R2                 \
	MOVD  bit, R3                \
	MOVD  ZR, R4                 \
	CMN   $1, R2                 \
	CSEL  EQ, R3, R4, R2

#define TOKROW \
	VUMAX   V0.B16, V7.B16, V7.B16   \
	VUSHR   $2, V0.B16, V1.B16       \
	VUADDW  V1.B8, V16.H8, V16.H8    \
	VUADDW2 V1.B16, V16.H8, V16.H8   \
	VCMEQ   V27.B16, V1.B16, V2.B16  \
	VSUB    V2.B16, V19.B16, V19.B16 \
	VAND    V30.B16, V0.B16, V3.B16  \
	VADD    V3.B16, V17.B16, V17.B16 \
	VAND    V29.B16, V0.B16, V4.B16  \
	VADD    V4.B16, V18.B16, V18.B16

// func simdCountTokNEON(c *simdChunk)
TEXT ·simdCountTokNEON(SB), NOSPLIT, $0-8
	MOVD  c+0(FP), R19
	MOVD  ZR, R14
	MOVD  R14, simdChunk_counted(R19)
	MOVD  (simdChunk_tok+0)(R19), R0
	MOVD  (simdChunk_tok+8)(R19), R1
	MOVD  R1, R26
	VEOR  V7.B16, V7.B16, V7.B16
	VMOVI $1, V29.B16
	VMOVI $2, V30.B16
	VMOVI $33, V27.B16
	MOVD  ZR, R5
	MOVD  ZR, R6
	MOVD  ZR, R7
	MOVD  ZR, R8
	ZERO_LANES
	ANDS  $15, R1, R4
	BEQ   blocks
	SUB   R4, R1
	ADD   R0, R1, R3
	TBNZ  $3, R4, tail8
	TBNZ  $2, R4, tail4
	TAIL_1
	B     tail

tail4:
	TAIL_4
	B tail

tail8:
	TAIL_8

tail:
	VMOV R10, V0.D[0]
	VMOV R11, V0.D[1]
	TOKROW
	CBZ  R1, sums

blocks:
	CBZ R1, sums
	NEXT_BLOCK

loop:
	VLD1.P 16(R0), [V0.B16]
	TOKROW
	SUBS   $16, R3
	BNE    loop

sums:
	SUMH(V16, R5)
	SUMB(V17, R6)
	SUMB(V18, R7)
	SUMB(V19, R8)
	CBZ R1, end
	ZERO_LANES
	B   blocks

end:
	MOVD R5, simdChunk_cOut(R19)
	LSR  $1, R6
	MOVD R6, simdChunk_cLit(R19)
	SUB  R7, R26
	MOVD R26, simdChunk_cOff(R19)
	MOVD R8, simdChunk_cEsc(R19)
	BELOW($135, $1)
	MOVD R2, simdChunk_counted(R19)
	RET

#define LLROW \
	VSUB    V29.B16, V0.B16, V1.B16  \
	VUMAX   V1.B16, V7.B16, V7.B16   \
	VCMEQ   V30.B16, V0.B16, V2.B16  \
	VSUB    V2.B16, V17.B16, V17.B16 \
	VUADDW  V0.B8, V16.H8, V16.H8    \
	VUADDW2 V0.B16, V16.H8, V16.H8

// func simdCountLLNEON(c *simdChunk)
TEXT ·simdCountLLNEON(SB), NOSPLIT, $0-8
	MOVD  c+0(FP), R19
	MOVD  simdChunk_counted(R19), R14
	CMP   $1, R14
	BNE   bad
	MOVD  (simdChunk_ll+0)(R19), R0
	MOVD  (simdChunk_ll+8)(R19), R14
	MOVD  simdChunk_cLit(R19), R1
	CMP   R14, R1
	BHI   bad
	VEOR  V7.B16, V7.B16, V7.B16
	VMOVI $1, V29.B16
	VMOVI $33, V30.B16
	MOVD  ZR, R5
	MOVD  ZR, R6
	ZERO_LANES
	ANDS  $15, R1, R4
	BEQ   blocks
	SUB   R4, R1
	ADD   R0, R1, R3
	SUB   $16, R4, R5
	TBNZ  $3, R4, tail8
	TBNZ  $2, R4, tail4
	TAIL_1
	FILL_LOW
	B     tail

tail4:
	TAIL_4
	FILL_LOW
	B tail

tail8:
	TAIL_8
	FILL_HIGH

tail:
	VMOV R10, V0.D[0]
	VMOV R11, V0.D[1]
	LLROW
	CBZ  R1, sums

blocks:
	CBZ R1, sums
	NEXT_BLOCK

loop:
	VLD1.P 16(R0), [V0.B16]
	LLROW
	SUBS   $16, R3
	BNE    loop

sums:
	SUMH(V16, R5)
	SUMB(V17, R6)
	CBZ R1, end
	ZERO_LANES
	B   blocks

end:
	MOVD R5, simdChunk_cSumLL(R19)
	MOVD R6, simdChunk_cLLEsc(R19)
	MOVD simdChunk_cEsc(R19), R14
	ADD  R6, R14
	MOVD R14, simdChunk_cEsc(R19)
	BELOW($32, $3)
	MOVD R2, simdChunk_counted(R19)
	RET

bad:
	MOVD ZR, R14
	MOVD R14, simdChunk_counted(R19)
	RET

// The raw bits of symbol s are max(s>>3, 1) - 1.
#define OFFROW \
	VSUB    V29.B16, V0.B16, V1.B16 \
	VUMAX   V1.B16, V7.B16, V7.B16  \
	VUSHR   $3, V0.B16, V2.B16      \
	VUMAX   V29.B16, V2.B16, V2.B16 \
	VUADDW  V2.B8, V16.H8, V16.H8   \
	VUADDW2 V2.B16, V16.H8, V16.H8

// func simdCountOffcNEON(c *simdChunk)
TEXT ·simdCountOffcNEON(SB), NOSPLIT, $0-8
	MOVD  c+0(FP), R19
	MOVD  simdChunk_counted(R19), R14
	CMP   $3, R14
	BNE   bad
	MOVD  (simdChunk_offc+0)(R19), R0
	MOVD  (simdChunk_offc+8)(R19), R14
	MOVD  simdChunk_cOff(R19), R1
	CMP   R14, R1
	BHI   bad
	VEOR  V7.B16, V7.B16, V7.B16
	VMOVI $1, V29.B16

	// Every row counts 16 too many.
	ADD  $15, R1, R5
	AND  $~15, R5
	NEG  R5, R5
	ZERO_LANES
	ANDS $15, R1, R4
	BEQ  blocks
	SUB  R4, R1
	ADD  R0, R1, R3
	TBNZ $3, R4, tail8
	TBNZ $2, R4, tail4
	TAIL_1
	FILL_LOW
	B    tail

tail4:
	TAIL_4
	FILL_LOW
	B tail

tail8:
	TAIL_8
	FILL_HIGH

tail:
	VMOV R10, V0.D[0]
	VMOV R11, V0.D[1]
	OFFROW
	CBZ  R1, sums

blocks:
	CBZ R1, sums
	NEXT_BLOCK

loop:
	VLD1.P 16(R0), [V0.B16]
	OFFROW
	SUBS   $16, R3
	BNE    loop

sums:
	SUMH(V16, R5)
	CBZ R1, end
	ZERO_LANES
	B   blocks

end:
	MOVD R5, simdChunk_cBits(R19)
	BELOW($174, $7)
	MOVD R2, simdChunk_counted(R19)
	RET

bad:
	MOVD ZR, R14
	MOVD R14, simdChunk_counted(R19)
	RET

// func simdCountEscNEON(c *simdChunk)
// Escapes may be any bytes.
TEXT ·simdCountEscNEON(SB), NOSPLIT, $0-8
	MOVD c+0(FP), R19
	MOVD simdChunk_counted(R19), R14
	CMP  $7, R14
	BNE  bad
	MOVD (simdChunk_esc+0)(R19), R0
	MOVD (simdChunk_esc+8)(R19), R14
	MOVD simdChunk_cEsc(R19), R1
	CMP  R14, R1
	BHI  bad
	MOVD ZR, R5
	CBZ  R1, end
	ZERO_LANES
	ANDS $15, R1, R4
	BEQ  blocks
	SUB  R4, R1
	ADD  R0, R1, R3
	TBNZ $3, R4, tail8
	TBNZ $2, R4, tail4
	TAIL_1
	B    tail

tail4:
	TAIL_4
	B tail

tail8:
	TAIL_8

tail:
	VMOV    R10, V0.D[0]
	VMOV    R11, V0.D[1]
	VUADDW  V0.B8, V16.H8, V16.H8
	VUADDW2 V0.B16, V16.H8, V16.H8
	CBZ     R1, sums

blocks:
	CBZ R1, sums
	NEXT_BLOCK

loop:
	VLD1.P  16(R0), [V0.B16]
	VUADDW  V0.B8, V16.H8, V16.H8
	VUADDW2 V0.B16, V16.H8, V16.H8
	SUBS    $16, R3
	BNE     loop

sums:
	SUMH(V16, R5)
	CBZ R1, end
	ZERO_LANES
	B   blocks

end:
	MOVD R5, simdChunk_cSumEsc(R19)
	MOVD $15, R2
	MOVD R2, simdChunk_counted(R19)
	RET

bad:
	MOVD ZR, R14
	MOVD R14, simdChunk_counted(R19)
	RET
