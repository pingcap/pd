// Copyright 2026 TiKV Project Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package playgroundprobe

import (
	"context"
	"debug/elf"
	"debug/macho"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// Check reports whether binPath is a non-empty regular executable file with an
// intact ELF or Mach-O binary layout (when applicable) that responds cleanly to
// `--version` before ctx expires. It returns an error if the file exists but
// cannot be inspected, in which case nothing is known about its content.
func Check(ctx context.Context, binPath string, env []string) (bool, error) {
	if binPath == "" {
		return false, nil
	}
	// Keep a bare name from being executed from PATH instead of the inspected file.
	// Pass other paths unchanged: cleaning them could make an invalid path valid.
	if !strings.ContainsRune(binPath, os.PathSeparator) {
		binPath = "." + string(os.PathSeparator) + binPath
	}
	complete, err := inspect(binPath)
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) {
		// Also reached if a concurrent installer removes the file during the inspection.
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("cannot inspect playground binary: %w", err)
	}
	return complete && RunVersionCheck(ctx, binPath, env) == nil, nil
}

func inspect(binPath string) (bool, error) {
	info, err := os.Stat(binPath) //nolint:gosec
	if err != nil {
		return false, err
	}
	if !info.Mode().IsRegular() || info.Size() == 0 {
		return false, nil
	}
	// Read the file before checking its mode, so that an unreadable file is an
	// error even if it is not executable either.
	if complete, err := HasCompleteBinaryLayout(binPath, info.Size()); err != nil || !complete {
		return false, err
	}
	return isExecutable(binPath)
}

// openFile and lookPath are overridable in tests.
var (
	openFile = os.Open
	lookPath = exec.LookPath
)

// isExecutable reports whether path, which must contain a separator, points to
// a file executable by the current user.
func isExecutable(path string) (bool, error) {
	_, err := lookPath(path)
	if errors.Is(err, os.ErrPermission) {
		return false, nil
	}
	return err == nil, err
}

// RunVersionCheck executes `binPath --version` in its own process group and
// terminates the entire process group if ctx is canceled or times out.
func RunVersionCheck(ctx context.Context, binPath string, env []string) error {
	cmd := exec.Command(binPath, "--version") //nolint:gosec
	if len(env) > 0 {
		cmd.Env = env
	}
	cmd.WaitDelay = 200 * time.Millisecond
	return RunGroup(ctx, cmd)
}

// RunGroup runs cmd as the leader of a new process group and waits for it. If
// ctx is done before the leader exits, the entire process group is killed. Like
// exec.CommandContext, it returns ctx's error if ctx is done before cmd starts,
// or if the group is killed and cmd still reports success.
func RunGroup(ctx context.Context, cmd *exec.Cmd) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	g, err := startGroup(cmd)
	if err != nil {
		return err
	}
	select {
	case <-g.exited:
		return g.wait()
	case <-ctx.Done():
		g.kill()
		if err := g.wait(); err != nil {
			return err
		}
		return ctx.Err()
	}
}

// WaitGroupGone waits until no process remains in the process group pgid, whose
// leader has been reaped, and reports whether that happened within timeout. An
// unreaped zombie, for example under a PID 1 that does not reap, counts as remaining.
func WaitGroupGone(pgid int, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for syscall.Kill(-pgid, 0) == nil {
		if !time.Now().Before(deadline) {
			return false
		}
		time.Sleep(10 * time.Millisecond)
	}
	return true
}

// processGroup is a process group led by a started command. Where waitExited
// is supported, the leader stays unreaped until wait, so its PID, and therefore
// the PGID, cannot be reused and kill reaches only processes that remain in
// this group. Callers must not call kill after wait.
type processGroup struct {
	cmd *exec.Cmd
	// exited is closed once the leader has exited.
	exited chan struct{}
	// reaped and waitErr record the result if the leader was already reaped
	// because waitExited is not supported.
	reaped  bool
	waitErr error
}

func startGroup(cmd *exec.Cmd) (*processGroup, error) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	g := &processGroup{cmd: cmd, exited: make(chan struct{})}
	go func() {
		defer close(g.exited)
		if !waitExited(cmd.Process.Pid) {
			// Without a non-reaping wait, the leader is reaped as soon as it
			// exits, and a later kill can in an extremely unlikely case reach a
			// process group that reused its PID (see golang/go#13987).
			g.waitErr = cmd.Wait()
			g.reaped = true
		}
	}()
	return g, nil
}

func (g *processGroup) kill() {
	_ = syscall.Kill(-g.cmd.Process.Pid, syscall.SIGKILL)
}

// wait waits for the leader to exit, reaps it, and returns its exit error.
func (g *processGroup) wait() error {
	<-g.exited
	if g.reaped {
		return g.waitErr
	}
	return g.cmd.Wait()
}

// LookupBinary executes `tiupBin --binary playground` in its own process group
// and returns the reported playground binary path. TiUP must both exit and close
// its output before ctx is done; otherwise the entire process group is killed,
// any output is discarded, and an error wrapping ctx's error is returned. A
// normal non-zero TiUP exit means that playground is not installed and returns
// an empty path; termination by a signal and any other execution or I/O failure
// return an error.
func LookupBinary(ctx context.Context, tiupBin string, env []string) (string, error) {
	r, w, err := os.Pipe()
	if err != nil {
		return "", err
	}
	defer func() { _ = r.Close() }()
	cmd := exec.Command(tiupBin, "--binary", "playground") //nolint:gosec
	if len(env) > 0 {
		cmd.Env = env
	}
	// Give the child the write end directly so that exec does not copy output
	// with its own wait semantics; ctx alone bounds both the exit and the output.
	cmd.Stdout = w
	g, err := startGroup(cmd)
	_ = w.Close()
	if err != nil {
		return "", err
	}

	type readResult struct {
		out []byte
		err error
	}
	readDone := make(chan readResult, 1)
	go func() {
		out, err := io.ReadAll(r)
		readDone <- readResult{out: out, err: err}
	}()

	var read readResult
	exited := g.exited
	timedOut := func() (string, error) {
		// Kill before wait reaps the leader so that the PGID still identifies
		// this lookup. Killing the group also reaches children that outlived
		// the leader and still hold the output pipe.
		g.kill()
		_ = g.wait()
		_ = r.Close()
		if readDone != nil {
			<-readDone
		}
		cause := ctx.Err()
		if cause == nil {
			cause = context.DeadlineExceeded
		}
		return "", fmt.Errorf("%s --binary playground did not finish: %w", tiupBin, cause)
	}
	for readDone != nil || exited != nil {
		select {
		case read = <-readDone:
			readDone = nil
		case <-exited:
			exited = nil
		case <-ctx.Done():
			return timedOut()
		}
	}
	// select chooses randomly among ready cases, and ctx's deadline timer may
	// not have fired yet, so both results may have been received after the
	// deadline passed. Compare against the deadline directly as well.
	if deadline, ok := ctx.Deadline(); ctx.Err() != nil || (ok && !time.Now().Before(deadline)) {
		return timedOut()
	}
	waitErr := g.wait()
	if read.err != nil {
		return "", fmt.Errorf("read %s --binary playground output: %w", tiupBin, read.err)
	}
	if waitErr != nil {
		// Only a normal non-zero exit means TiUP reported a missing component;
		// termination by a signal is a lookup failure.
		if exitErr, ok := errors.AsType[*exec.ExitError](waitErr); ok && exitErr.Exited() {
			return "", nil
		}
		return "", fmt.Errorf("%s --binary playground: %w", tiupBin, waitErr)
	}
	return strings.TrimSpace(string(read.out)), nil
}

// ParseTimeout parses a probe timeout given either as a Go duration (e.g. "30s",
// "300ms") or as a positive number of seconds (e.g. "30", "0.3"). An empty value
// returns defaultTimeout.
func ParseTimeout(raw string, defaultTimeout time.Duration) (time.Duration, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return defaultTimeout, nil
	}
	if secs, err := strconv.ParseFloat(trimmed, 64); err == nil {
		if math.IsNaN(secs) || math.IsInf(secs, 0) || secs <= 0 {
			return 0, fmt.Errorf("timeout %q must be a positive duration or number of seconds", raw)
		}
		d := time.Duration(secs * float64(time.Second))
		if d <= 0 {
			return 0, fmt.Errorf("timeout %q is too small", raw)
		}
		return d, nil
	}
	d, err := time.ParseDuration(trimmed)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("invalid timeout %q: must be a positive duration or number of seconds", raw)
	}
	return d, nil
}

// HasCompleteBinaryLayout verifies that an ELF, Mach-O, or Fat Mach-O binary's
// headers, loadable segments, and on-disk sections fit within fileSize. Non-binary
// executables (such as shell scripts) return true so execution validation decides.
// Content that ends early or cannot be parsed is an incomplete layout; failing to
// open or read the file is an error.
func HasCompleteBinaryLayout(path string, fileSize int64) (bool, error) {
	f, err := openFile(path)
	if err != nil {
		return false, err
	}
	defer func() { _ = f.Close() }()
	return hasCompleteLayout(f, fileSize)
}

// readErrRecorder keeps the first read failure other than io.EOF, because
// debug/elf and debug/macho do not always wrap it in the errors they return.
type readErrRecorder struct {
	r   io.ReaderAt
	err error
}

// ReadAt implements io.ReaderAt.
func (r *readErrRecorder) ReadAt(p []byte, off int64) (int, error) {
	n, err := r.r.ReadAt(p, off)
	if err != nil && !errors.Is(err, io.EOF) && r.err == nil {
		r.err = err
	}
	return n, err
}

func hasCompleteLayout(r io.ReaderAt, fileSize int64) (bool, error) {
	rec := &readErrRecorder{r: r}
	// Offsets in a corrupt header may lie beyond fileSize; the section reader
	// turns those reads into io.EOF without reaching the file.
	complete := parseLayout(io.NewSectionReader(rec, 0, fileSize), uint64(fileSize))
	if rec.err != nil {
		return false, rec.err
	}
	return complete, nil
}

func parseLayout(r io.ReaderAt, fileSize uint64) bool {
	var magic [4]byte
	if n, _ := r.ReadAt(magic[:], 0); n < len(magic) {
		return n > 0
	}

	switch {
	case magic == [4]byte{0x7f, 'E', 'L', 'F'}:
		ef, err := elf.NewFile(r)
		return err == nil && hasCompleteELFLayout(ef, fileSize)
	case isMachOMagic(magic):
		mf, err := macho.NewFile(r)
		return err == nil && hasCompleteMachOLayout(mf, fileSize)
	case isMachOFatMagic(magic):
		ff, err := macho.NewFatFile(r)
		if err != nil {
			return false
		}
		for _, arch := range ff.Arches {
			if !fitsInSize(uint64(arch.Offset), uint64(arch.Size), fileSize) || !hasCompleteMachOLayout(arch.File, uint64(arch.Size)) {
				return false
			}
		}
		return true
	default:
		return true
	}
}

func hasCompleteELFLayout(ef *elf.File, fileSize uint64) bool {
	for _, p := range ef.Progs {
		if p.Filesz > 0 && !fitsInSize(p.Off, p.Filesz, fileSize) {
			return false
		}
	}
	for _, s := range ef.Sections {
		// Use FileSize (on-disk byte length) rather than Size, because Size is
		// the uncompressed length for SHF_COMPRESSED sections (e.g. Go DWARF debug info).
		if s.Type != elf.SHT_NOBITS && s.FileSize > 0 && !fitsInSize(s.Offset, s.FileSize, fileSize) {
			return false
		}
	}
	return true
}

func hasCompleteMachOLayout(mf *macho.File, fileSize uint64) bool {
	const (
		machoSectionTypeMask   = 0xff
		machoSectionZeroFill   = 0x1
		machoSectionGBZeroFill = 0xc
		machoSectionThreadZero = 0x12
	)
	for _, load := range mf.Loads {
		seg, ok := load.(*macho.Segment)
		if !ok || seg.Filesz == 0 {
			continue
		}
		if !fitsInSize(seg.Offset, seg.Filesz, fileSize) {
			return false
		}
	}
	for _, sec := range mf.Sections {
		secType := sec.Flags & machoSectionTypeMask
		if sec.Size == 0 || secType == machoSectionZeroFill || secType == machoSectionGBZeroFill || secType == machoSectionThreadZero {
			continue
		}
		if !fitsInSize(uint64(sec.Offset), sec.Size, fileSize) {
			return false
		}
	}
	return true
}

func fitsInSize(offset, length, total uint64) bool {
	return offset <= total && length <= total-offset
}

func isMachOMagic(magic [4]byte) bool {
	be := binary.BigEndian.Uint32(magic[:])
	le := binary.LittleEndian.Uint32(magic[:])
	return be == macho.Magic32 || be == macho.Magic64 || le == macho.Magic32 || le == macho.Magic64
}

func isMachOFatMagic(magic [4]byte) bool {
	return binary.BigEndian.Uint32(magic[:]) == macho.MagicFat
}
