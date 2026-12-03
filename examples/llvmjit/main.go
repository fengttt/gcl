// Example: build a tiny LLVM IR function with go-llvm and JIT-execute it via MCJIT.
//
// Build against the system LLVM 21 install:
//
//	go run -tags llvm21 ./examples/llvmjit
package main

/*
#include <stdint.h>
typedef int32_t (*add_fn)(int32_t, int32_t);
static int32_t call_add(void *f, int32_t a, int32_t b) { return ((add_fn)f)(a, b); }
*/
import "C"

import (
	"fmt"
	"tinygo.org/x/go-llvm"
)

func main() {
	llvm.InitializeNativeTarget()
	llvm.InitializeNativeAsmPrinter()

	ctx := llvm.NewContext()
	defer ctx.Dispose()

	mod := ctx.NewModule("example_module")
	builder := ctx.NewBuilder()
	defer builder.Dispose()

	i32 := ctx.Int32Type()
	fnType := llvm.FunctionType(i32, []llvm.Type{i32, i32}, false)
	fn := llvm.AddFunction(mod, "add", fnType)

	entry := ctx.AddBasicBlock(fn, "entry")
	builder.SetInsertPointAtEnd(entry)

	a := fn.Param(0)
	b := fn.Param(1)
	sum := builder.CreateAdd(a, b, "sum")
	builder.CreateRet(sum)

	if err := llvm.VerifyModule(mod, llvm.ReturnStatusAction); err != nil {
		panic(err)
	}
	fmt.Println("Generated LLVM IR:")
	fmt.Println(mod.String())

	engine, err := llvm.NewExecutionEngine(mod)
	if err != nil {
		panic(err)
	}
	defer engine.Dispose()

	// MCJIT's RunFunction can't pass (i32, i32); call the native code directly.
	addr := engine.PointerToGlobal(fn)
	res := C.call_add(addr, 17, 25)
	fmt.Printf("JIT Execution Result (17 + 25): %d\n", int32(res))
}
