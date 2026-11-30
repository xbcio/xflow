package native

import (
	"bytes"
	"context"
	"crypto/sha256"
	"debug/elf"
	"encoding/binary"
	"encoding/hex"
	"io"
	"sync"
	"testing"

	"github.com/xbcio/xflow/ext/native/sandbox"
	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/types"
)

// buildELF hand-assembles a minimal 64-bit little-endian ELF image. With a
// non-empty interp it adds PT_INTERP and a dynamic section listing needed.
func buildELF(machine elf.Machine, typ elf.Type, interp string, needed ...string) []byte {
	le := binary.LittleEndian
	dynamic := interp != "" || len(needed) > 0

	var dynstr bytes.Buffer
	dynstr.WriteByte(0)
	var neededOff []uint64
	for _, n := range needed {
		neededOff = append(neededOff, uint64(dynstr.Len()))
		dynstr.WriteString(n)
		dynstr.WriteByte(0)
	}
	var dyn bytes.Buffer
	for _, off := range neededOff {
		_ = binary.Write(&dyn, le, [2]uint64{uint64(elf.DT_NEEDED), off})
	}
	_ = binary.Write(&dyn, le, [2]uint64{uint64(elf.DT_NULL), 0})

	nph := 1
	if dynamic {
		nph = 2
	}
	const ehsize, phsize, shsize = 64, 56, 64
	off := ehsize + nph*phsize
	interpBytes := []byte(interp + "\x00")
	interpOff := off
	if dynamic {
		off += len(interpBytes)
	}
	dynstrOff := off
	off += dynstr.Len()
	dynOff := off
	off += dyn.Len()
	shoff := (off + 7) &^ 7
	nsh := 1
	if dynamic {
		nsh = 3
	}

	var b bytes.Buffer
	ident := [16]byte{0x7f, 'E', 'L', 'F', byte(elf.ELFCLASS64), byte(elf.ELFDATA2LSB), byte(elf.EV_CURRENT), byte(elf.ELFOSABI_NONE)}
	b.Write(ident[:])
	_ = binary.Write(&b, le, uint16(typ))
	_ = binary.Write(&b, le, uint16(machine))
	_ = binary.Write(&b, le, uint32(1))
	_ = binary.Write(&b, le, uint64(0x400000))
	_ = binary.Write(&b, le, uint64(ehsize))
	_ = binary.Write(&b, le, uint64(shoff))
	_ = binary.Write(&b, le, uint32(0))
	_ = binary.Write(&b, le, uint16(ehsize))
	_ = binary.Write(&b, le, uint16(phsize))
	_ = binary.Write(&b, le, uint16(nph))
	_ = binary.Write(&b, le, uint16(shsize))
	_ = binary.Write(&b, le, uint16(nsh))
	_ = binary.Write(&b, le, uint16(0))

	ph := func(t elf.ProgType, offset, size, align uint64) {
		_ = binary.Write(&b, le, uint32(t))
		_ = binary.Write(&b, le, uint32(elf.PF_R))
		_ = binary.Write(&b, le, offset)
		_ = binary.Write(&b, le, uint64(0x400000)+offset)
		_ = binary.Write(&b, le, uint64(0x400000)+offset)
		_ = binary.Write(&b, le, size)
		_ = binary.Write(&b, le, size)
		_ = binary.Write(&b, le, align)
	}
	ph(elf.PT_LOAD, 0, uint64(off), 0x1000)
	if dynamic {
		ph(elf.PT_INTERP, uint64(interpOff), uint64(len(interpBytes)), 1)
		b.Write(interpBytes)
	}
	b.Write(dynstr.Bytes())
	b.Write(dyn.Bytes())
	for b.Len() < shoff {
		b.WriteByte(0)
	}
	sh := func(typ elf.SectionType, offset, size uint64, link uint32, entsize uint64) {
		_ = binary.Write(&b, le, uint32(0))
		_ = binary.Write(&b, le, uint32(typ))
		_ = binary.Write(&b, le, uint64(elf.SHF_ALLOC))
		_ = binary.Write(&b, le, uint64(0x400000)+offset)
		_ = binary.Write(&b, le, offset)
		_ = binary.Write(&b, le, size)
		_ = binary.Write(&b, le, link)
		_ = binary.Write(&b, le, uint32(0))
		_ = binary.Write(&b, le, uint64(1))
		_ = binary.Write(&b, le, entsize)
	}
	b.Write(make([]byte, shsize)) // null section
	if dynamic {
		sh(elf.SHT_STRTAB, uint64(dynstrOff), uint64(dynstr.Len()), 0, 0)
		sh(elf.SHT_DYNAMIC, uint64(dynOff), uint64(dyn.Len()), 1, 16)
	}
	return b.Bytes()
}

func digestOf(b []byte) string {
	sum := sha256.Sum256(b)
	return "sha256:" + hex.EncodeToString(sum[:])
}

// fakeSandbox implements sandbox.Sandbox with a caller-supplied function.
type fakeSandbox struct {
	mu    sync.Mutex
	fn    func(ctx context.Context, spec sandbox.Spec, stdin []byte) (sandbox.Result, error)
	calls int
	spec  sandbox.Spec
	stdin []byte
}

func (f *fakeSandbox) Run(ctx context.Context, spec sandbox.Spec) (sandbox.Result, error) {
	var in []byte
	if spec.Stdin != nil {
		in, _ = io.ReadAll(spec.Stdin)
	}
	f.mu.Lock()
	f.calls++
	f.spec = spec
	f.stdin = in
	fn := f.fn
	f.mu.Unlock()
	return fn(ctx, spec, in)
}

// reply returns a fake that writes the given frame body to stdout and exits 0.
func reply(t testing.TB, v any) func(context.Context, sandbox.Spec, []byte) (sandbox.Result, error) {
	t.Helper()
	frame, err := encodeFrame(v)
	if err != nil {
		t.Fatal(err)
	}
	return func(_ context.Context, spec sandbox.Spec, _ []byte) (sandbox.Result, error) {
		_, _ = spec.Stdout.Write(frame)
		return sandbox.Result{}, nil
	}
}

type harness struct {
	node *NativeNode
	fake *fakeSandbox
	bin  []byte
	dir  string
}

func newHarness(t *testing.T, bin []byte, ceil Ceilings, fn func(context.Context, sandbox.Spec, []byte) (sandbox.Result, error)) *harness {
	t.Helper()
	fake := &fakeSandbox{fn: fn}
	node := newHandler(Options{Sandbox: fake, CacheDir: t.TempDir(), Ceilings: ceil})
	node.goarch = "amd64"
	return &harness{node: node, fake: fake, bin: bin}
}

func (h *harness) input(params map[string]any) *types.Input {
	p := map[string]any{"artifact_digest": digestOf(h.bin), "mode": "command"}
	for k, v := range params {
		p[k] = v
	}
	in := &types.Input{Params: p, Data: map[string]any{"x": 1}, NodeName: "n1"}
	in.SetArtifactCodeResolver(func(context.Context, string) ([]byte, error) { return h.bin, nil })
	return in
}

func staticAMD64() []byte { return buildELF(elf.EM_X86_64, elf.ET_EXEC, "") }

type namespaceT = namespace.Namespace
