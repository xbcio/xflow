package native

import (
	"bytes"
	"debug/elf"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// ELFInfo is what ValidateELF learns about a binary.
type ELFInfo struct {
	// Arch is the GOARCH-style architecture: "amd64" or "arm64".
	Arch string
	// Interp is the PT_INTERP dynamic loader path; empty for static binaries.
	Interp string
	// Needed lists DT_NEEDED shared libraries.
	Needed []string
}

// ErrInvalidELF is wrapped by every ValidateELF failure.
var ErrInvalidELF = errors.New("native: invalid ELF binary")

// ValidateELF checks that b is a little-endian 64-bit Linux ELF executable
// (ET_EXEC or ET_DYN) for x86-64 or AArch64, and records its loader and
// library dependencies. Dynamic linking is allowed: the dependencies are
// reported, never used to reject.
func ValidateELF(b []byte) (ELFInfo, error) {
	return ValidateELFAt(bytes.NewReader(b))
}

// ValidateELFHeader is the upload-time check: it looks only at the leading
// bytes of a file (the 20-byte e_ident/e_type/e_machine prefix of the ELF
// header, so any head of at least that length works) and applies the same
// class, byte order, OS ABI, type and machine rules as ValidateELF. It cannot
// read PT_INTERP or DT_NEEDED, which live elsewhere in the file; those are
// diagnostics only and the runner records them when it installs the binary.
//
// A server that must not buffer a 512 MiB upload calls this on the first
// 64 KiB; the runner still runs the full ValidateELFAt on the whole file.
func ValidateELFHeader(head []byte) error {
	if len(head) < 4 || !bytes.Equal(head[:4], []byte(elf.ELFMAG)) {
		return fmt.Errorf("%w: missing ELF magic", ErrInvalidELF)
	}
	if len(head) < 20 {
		return fmt.Errorf("%w: truncated ELF header", ErrInvalidELF)
	}
	if elf.Class(head[elf.EI_CLASS]) != elf.ELFCLASS64 || elf.Data(head[elf.EI_DATA]) != elf.ELFDATA2LSB {
		return fmt.Errorf("%w: only 64-bit little-endian binaries are supported", ErrInvalidELF)
	}
	if osabi := elf.OSABI(head[elf.EI_OSABI]); osabi != elf.ELFOSABI_NONE && osabi != elf.ELFOSABI_LINUX {
		return fmt.Errorf("%w: unsupported OS ABI %v", ErrInvalidELF, osabi)
	}
	typ := elf.Type(binary.LittleEndian.Uint16(head[16:18]))
	if typ != elf.ET_EXEC && typ != elf.ET_DYN {
		return fmt.Errorf("%w: unsupported type %v (want ET_EXEC or ET_DYN)", ErrInvalidELF, typ)
	}
	switch m := elf.Machine(binary.LittleEndian.Uint16(head[18:20])); m {
	case elf.EM_X86_64, elf.EM_AARCH64:
	default:
		return fmt.Errorf("%w: unsupported machine %v", ErrInvalidELF, m)
	}
	return nil
}

// ValidateELFAt is ValidateELF over a random-access reader, so a binary on disk
// is validated without reading it into memory.
func ValidateELFAt(r io.ReaderAt) (ELFInfo, error) {
	var magic [4]byte
	if n, _ := r.ReadAt(magic[:], 0); n < 4 || !bytes.Equal(magic[:], []byte(elf.ELFMAG)) {
		return ELFInfo{}, fmt.Errorf("%w: missing ELF magic", ErrInvalidELF)
	}
	f, err := elf.NewFile(r)
	if err != nil {
		return ELFInfo{}, fmt.Errorf("%w: %v", ErrInvalidELF, err)
	}
	defer f.Close()

	if f.Class != elf.ELFCLASS64 || f.Data != elf.ELFDATA2LSB {
		return ELFInfo{}, fmt.Errorf("%w: only 64-bit little-endian binaries are supported", ErrInvalidELF)
	}
	if f.OSABI != elf.ELFOSABI_NONE && f.OSABI != elf.ELFOSABI_LINUX {
		return ELFInfo{}, fmt.Errorf("%w: unsupported OS ABI %v", ErrInvalidELF, f.OSABI)
	}
	if f.Type != elf.ET_EXEC && f.Type != elf.ET_DYN {
		return ELFInfo{}, fmt.Errorf("%w: unsupported type %v (want ET_EXEC or ET_DYN)", ErrInvalidELF, f.Type)
	}
	info := ELFInfo{}
	switch f.Machine {
	case elf.EM_X86_64:
		info.Arch = "amd64"
	case elf.EM_AARCH64:
		info.Arch = "arm64"
	default:
		return ELFInfo{}, fmt.Errorf("%w: unsupported machine %v", ErrInvalidELF, f.Machine)
	}
	for _, p := range f.Progs {
		if p.Type != elf.PT_INTERP {
			continue
		}
		if p.Filesz == 0 || p.Filesz > 4096 {
			return ELFInfo{}, fmt.Errorf("%w: implausible PT_INTERP size %d", ErrInvalidELF, p.Filesz)
		}
		buf := make([]byte, p.Filesz)
		if _, err := p.ReadAt(buf, 0); err != nil {
			return ELFInfo{}, fmt.Errorf("%w: read PT_INTERP: %v", ErrInvalidELF, err)
		}
		info.Interp = string(bytes.TrimRight(buf, "\x00"))
		break
	}
	// A static binary has no dynamic section; ImportedLibraries then returns
	// nothing without an error. A malformed one is reported as invalid.
	libs, err := f.ImportedLibraries()
	if err != nil {
		return ELFInfo{}, fmt.Errorf("%w: read DT_NEEDED: %v", ErrInvalidELF, err)
	}
	info.Needed = libs
	return info, nil
}
