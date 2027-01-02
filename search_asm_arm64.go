//go:build arm64 && !appengine && !noasm && gc && !purego

package minlz

//go:noescape
func packBitsNEON(dst []byte, src []byte)

// packBits converts a table with a byte for each entry, 0x00 or 0xFF, into one with a bit for each.
//
//lean:trusted
//lean:requires marks(src) && len(src)%256 == 0 && len(src) == 8*len(dst) && len(src) <= 1<<23
//lean:ensures len(dst) == len(old(dst)) && same(src, old(src)) && packed(dst, src)
func packBits(dst, src []byte) {
	packBitsNEON(dst, src)
}
