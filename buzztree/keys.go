package buzztree

import (
	"math/bits"
	"strings"
)

// headSize is the number of key bytes in a head.
const headSize = 8

// head returns the first 8 bytes of suffix as a big-endian integer, padded with zeros. Comparing
// two heads gives the order of their suffixes, except that different suffixes can have equal heads.
func head(suffix string) uint64 {
	if len(suffix) >= headSize {
		return firstWord(suffix)
	}

	var result uint64
	for i := range len(suffix) {
		result |= uint64(suffix[i]) << (64 - 8*(i+1))
	}
	return result
}

// firstWord returns the first 8 bytes of text as a big-endian integer. The text must have at
// least 8 bytes. The compiler turns this form into one load.
func firstWord(text string) uint64 {
	_ = text[headSize-1]
	return uint64(text[7]) |
		uint64(text[6])<<8 |
		uint64(text[5])<<16 |
		uint64(text[4])<<24 |
		uint64(text[3])<<32 |
		uint64(text[2])<<40 |
		uint64(text[1])<<48 |
		uint64(text[0])<<56
}

func commonPrefixLength(first, second string) int {
	limit := min(len(first), len(second))
	length := 0
	for length+headSize <= limit {
		difference := firstWord(first[length:]) ^ firstWord(second[length:])
		if difference != 0 {
			return length + bits.LeadingZeros64(difference)/8
		}
		length += headSize
	}

	for length < limit && first[length] == second[length] {
		length++
	}
	return length
}

// shortestSeparator returns the shortest prefix of right that is greater than left. It requires
// left < right. The result has its own memory, so it does not keep the buffer of a leaf alive.
func shortestSeparator(left, right string) string {
	return strings.Clone(right[:commonPrefixLength(left, right)+1])
}

// lowerBound returns the first index whose head is at least target, or len(heads).
func lowerBound(heads []uint64, target uint64) int {
	low, high := 0, len(heads)
	for low < high {
		middle := int(uint(low+high) >> 1)
		if heads[middle] < target {
			low = middle + 1
		} else {
			high = middle
		}
	}
	return low
}

// equalRun returns the range of indexes whose head equals target. If there are none, both ends
// are the index where target belongs. It does not search for target+1, which can wrap to 0.
func equalRun(heads []uint64, target uint64) (start, end int) {
	start = lowerBound(heads, target)
	end = start
	for end < len(heads) && heads[end] == target {
		end++
	}
	return start, end
}
