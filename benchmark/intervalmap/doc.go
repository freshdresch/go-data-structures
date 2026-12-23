// Package intervalmap compares the intervalmap package with other Go interval trees:
// gaissmai/interval, rdleal/intervalst, zyedidia/generic, and the adt package of etcd. It is a
// separate module, so the root module gains no dependency on them.
//
// A benchmark row is named by its parts: keys is the key type, shape is how the ranges are laid
// out (even, mixed, or equallows), n is the number of ranges in the map, order is how a map was
// filled before its memory was measured, and impl is the library.
package intervalmap
