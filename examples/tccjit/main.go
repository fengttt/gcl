// Example: compile a tiny C function in memory with libtcc and call it,
// using cgo to drive the libtcc API directly. The libtcc counterpart of
// examples/llvmjit.
//
// Requires libtcc-dev (static libtcc.a and libtcc.h):
//
//	go run ./examples/tccjit
package main

/*
#cgo LDFLAGS: -ltcc -ldl -lm
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <libtcc.h>

static void tcc_error_cb(void *opaque, const char *msg) {
	fprintf(stderr, "tcc: %s\n", msg);
}

static void set_error_handler(TCCState *s) {
	tcc_set_error_func(s, NULL, tcc_error_cb);
}

// TCC_RELOCATE_AUTO is a pointer-cast macro, which cgo cannot reference.
static int relocate_auto(TCCState *s) {
	return tcc_relocate(s, TCC_RELOCATE_AUTO);
}

typedef int32_t (*add_fn)(int32_t, int32_t);
static int32_t call_add(void *f, int32_t a, int32_t b) { return ((add_fn)f)(a, b); }
*/
import "C"

import (
	"fmt"
	"unsafe"
)

// Source for: int32 add(int32 a, int32 b)
const src = `int add(int a, int b)
{
    int sum = a + b;
    return sum;
}
`

func main() {
	// Create a new TCC compilation state
	s := C.tcc_new()
	if s == nil {
		panic("tcc_new failed")
	}
	defer C.tcc_delete(s)
	C.set_error_handler(s)

	// No libc or libtcc1 runtime needed for this function
	opts := C.CString("-nostdlib")
	defer C.free(unsafe.Pointer(opts))
	C.tcc_set_options(s, opts)

	// Compile straight into memory
	C.tcc_set_output_type(s, C.TCC_OUTPUT_MEMORY)

	fmt.Println("Generated C source:")
	fmt.Print(src + "\n")

	csrc := C.CString(src)
	defer C.free(unsafe.Pointer(csrc))
	if C.tcc_compile_string(s, csrc) < 0 {
		panic("tcc_compile_string failed")
	}

	// Link and relocate into executable memory owned by the TCC state
	if C.relocate_auto(s) < 0 {
		panic("tcc_relocate failed")
	}

	name := C.CString("add")
	defer C.free(unsafe.Pointer(name))
	fn := C.tcc_get_symbol(s, name)
	if fn == nil {
		panic("symbol add not found")
	}

	res := C.call_add(fn, 17, 25)
	fmt.Printf("JIT Execution Result (17 + 25): %d\n", int32(res))
}
