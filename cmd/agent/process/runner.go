package process

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"syscall"
	"time"
	"uuid"

	"github.com/microsonde/microsonde/internal/logging"
)

type OutputTailMode string

const (
	OutputTailOnFailure OutputTailMode = "on-failure"
	OutputTailAlways    OutputTailMode = "always"
	OutputTailNever     OutputTailMode = "never"
)

type (
	Config struct {
		AgentID        uuid.UUID
		ReportTimeout  time.Duration
		WaitDelay      time.Duration
		CommandTimeout time.Duration
		OutputTail     OutputTailMode
		MaxOutputBytes int
	}

	ExitError struct {
		Code int
		Err  error
	}

	Runner struct {
		reporter EventReporter
		config   Config
		logger   *slog.Logger
		stdin    io.Reader
		stdout   io.Writer
		stderr   io.Writer
	}

	RunnerBuilder func(EventReporter, Config, *slog.Logger) *Runner
)

func (e *ExitError) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("command exited with code %d: %v", e.Code, e.Err)
	}

	return fmt.Sprintf("command exited with code %d", e.Code)
}

func (e *ExitError) Unwrap() error {
	return e.Err
}

func NewRunner(reporter EventReporter, config Config, logger *slog.Logger) *Runner {
	if config.ReportTimeout <= 0 {
		config.ReportTimeout = 10 * time.Second
	}
	if config.MaxOutputBytes <= 0 {
		config.MaxOutputBytes = DefaultMaxOutputBytes
	}
	if config.OutputTail == "" {
		config.OutputTail = OutputTailOnFailure
	}

	return &Runner{
		reporter: reporter,
		config:   config,
		logger:   logger,
		stdin:    os.Stdin,
		stdout:   os.Stdout,
		stderr:   os.Stderr,
	}
}

func (r *Runner) Run(ctx context.Context, name string, args ...string) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	runID := uuid.New()

	sCtx, sCancel := context.WithTimeout(ctx, r.config.ReportTimeout)
	if err := r.reporter.ReportEvent(sCtx, Event{
		AgentID: r.config.AgentID,
		RunID:   runID,
		Status:  StatusStarted,
	}); err != nil {
		if ctx.Err() != nil {
			sCancel()
			return ctx.Err()
		}
		r.logger.WarnContext(ctx, "failed to report started event, continuing execution", logging.Error(err))
	}
	sCancel()

	childCtx := ctx
	cancelChild := func() {}
	if r.config.CommandTimeout > 0 {
		childCtx, cancelChild = context.WithTimeout(ctx, r.config.CommandTimeout)
	}
	defer cancelChild()

	cmd := exec.CommandContext(childCtx, name, args...)
	cmd.Stdin = r.stdin
	cmd.WaitDelay = r.config.WaitDelay
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if cmd.Process == nil {
			return nil
		}

		if err := syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM); errors.Is(err, syscall.ESRCH) {
			return os.ErrProcessDone
		} else {
			return err
		}
	}

	var tail *TailBuffer
	if r.config.OutputTail != OutputTailNever {
		tail = NewTailBuffer(r.config.MaxOutputBytes)
		cmd.Stdout = io.MultiWriter(r.stdout, tail)
		cmd.Stderr = io.MultiWriter(r.stderr, tail)
	} else {
		cmd.Stdout = r.stdout
		cmd.Stderr = r.stderr
	}

	start := time.Now()
	runErr := cmd.Run()
	durationMS := time.Since(start).Milliseconds()
	exitCode := exitCodeFromError(runErr)

	var outputTail *string
	if r.shouldSendOutput(exitCode) {
		var text string
		if tail != nil {
			text = tail.String()
		}
		if text == "" && runErr != nil {
			var ee *exec.ExitError
			if !errors.As(runErr, &ee) {
				tb := NewTailBuffer(r.config.MaxOutputBytes)
				_, _ = tb.Write([]byte(runErr.Error()))
				text = tb.String()
			}
		}
		if text != "" {
			outputTail = &text
		}
	}

	fCtx, fCancel := context.WithTimeout(context.WithoutCancel(ctx), r.config.ReportTimeout)
	defer fCancel()

	ec := int32(exitCode)
	if err := r.reporter.ReportEvent(fCtx, Event{
		AgentID:    r.config.AgentID,
		RunID:      runID,
		Status:     StatusFinished,
		ExitCode:   &ec,
		DurationMS: &durationMS,
		OutputTail: outputTail,
	}); err != nil {
		r.logger.ErrorContext(fCtx, "failed to report finished event", logging.Error(err), "exit_code", exitCode)
	}

	if exitCode != 0 {
		return &ExitError{Code: exitCode, Err: runErr}
	}

	return nil
}

func (r *Runner) shouldSendOutput(exitCode int) bool {
	switch r.config.OutputTail {
	case OutputTailAlways:
		return true
	case OutputTailOnFailure:
		return exitCode != 0
	default:
		return false
	}
}

func exitCodeFromError(err error) int {
	if err == nil {
		return 0
	}

	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		if code := exitErr.ExitCode(); code >= 0 {
			return code
		}
		if ws, ok := exitErr.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
			return 128 + int(ws.Signal())
		}
		return 1
	}

	if errors.Is(err, exec.ErrNotFound) {
		return 127
	}
	if errors.Is(err, os.ErrPermission) || errors.Is(err, syscall.EACCES) {
		return 126
	}

	return 1
}
