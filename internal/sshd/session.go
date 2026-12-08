// Package sshd provides functionality for handling SSH sessions
package sshd

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"reflect"
	"sync/atomic"
	"time"

	"gitlab.com/gitlab-org/labkit/v2/fields"
	"gitlab.com/gitlab-org/labkit/v2/log"
	"golang.org/x/crypto/ssh"
	grpccodes "google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	shellCmd "gitlab.com/gitlab-org/gitlab-shell/v14/cmd/gitlab-shell/command"
	"gitlab.com/gitlab-org/gitlab-shell/v14/internal/command"
	"gitlab.com/gitlab-org/gitlab-shell/v14/internal/command/commandargs"
	"gitlab.com/gitlab-org/gitlab-shell/v14/internal/command/readwriter"
	"gitlab.com/gitlab-org/gitlab-shell/v14/internal/command/shared/disallowedcommand"
	"gitlab.com/gitlab-org/gitlab-shell/v14/internal/config"
	"gitlab.com/gitlab-org/gitlab-shell/v14/internal/console"
	"gitlab.com/gitlab-org/gitlab-shell/v14/internal/metrics"
	"gitlab.com/gitlab-org/gitlab-shell/v14/internal/sshenv"
)

type session struct {
	// State set up by the connection
	cfg                 *config.Config
	channel             ssh.Channel
	conn                io.Closer
	gitlabKeyID         string
	gitlabKrb5Principal string
	gitlabUsername      string
	namespace           string
	certificate         *commandargs.CertificateMetadata
	remoteAddr          string

	// State managed by the session
	execCmd            string
	gitProtocolVersion string
	started            time.Time

	// commandFactory overrides command construction in tests.
	commandFactory func(sshenv.Env, *readwriter.ReadWriter) (command.Command, error)

	// writeStallConnCloseGrace overrides defaultWriteStallConnCloseGrace in tests.
	writeStallConnCloseGrace time.Duration
}

type execRequest struct {
	Command string
}

type envRequest struct {
	Name  string
	Value string
}

type exitStatusReq struct {
	ExitStatus uint32
}

func (s *session) handle(ctx context.Context, requests <-chan *ssh.Request) (context.Context, error) {
	ctxWithLogData := ctx

	slog.DebugContext(ctx, "session: handle: entering request loop")

	var err error
	for req := range requests {
		ctx = log.AppendFields(ctx,
			slog.Int("bytesize", len(req.Payload)),
			slog.String("type", req.Type),
			slog.Bool("want_reply", req.WantReply),
		)

		log.FromContext(ctx).DebugContext(ctx, "session: handle: request received")

		var shouldContinue bool
		switch req.Type {
		case "env":
			shouldContinue, err = s.handleEnv(ctx, req)
		case "exec":
			// The command has been executed as `ssh user@host command` or `exec` channel has been used
			// in the app implementation
			shouldContinue = false
			ctxWithLogData, err = s.handleExec(ctx, req)
		case "shell":
			// The command has been entered into the shell or `shell` channel has been used
			// in the app implementation
			shouldContinue = false
			var status uint32
			ctxWithLogData, status, err = s.handleShell(ctx, req)
			s.exit(ctx, status)
		default:
			// Ignore unknown requests but don't terminate the session
			shouldContinue = true

			if req.WantReply {
				if err = req.Reply(false, []byte{}); err != nil {
					log.FromContext(ctx).DebugContext(ctx, "session: handle: Failed to reply", log.ErrorMessage(err.Error()))
				}
			}
		}

		log.FromContext(ctx).DebugContext(ctx, "session: handle: request processed", slog.Bool("should_continue", shouldContinue))

		if !shouldContinue {
			_ = s.channel.Close()
			break
		}
	}

	log.FromContext(ctx).DebugContext(ctx, "session: handle: exiting request loop")

	return ctxWithLogData, err
}

func (s *session) handleEnv(ctx context.Context, req *ssh.Request) (bool, error) {
	var accepted bool
	var envReq envRequest

	if err := ssh.Unmarshal(req.Payload, &envReq); err != nil {
		log.FromContext(ctx).ErrorContext(ctx, "session: handleEnv: failed to unmarshal request", log.ErrorMessage(err.Error()))
		return false, err
	}

	switch envReq.Name {
	case sshenv.GitProtocolEnv:
		s.gitProtocolVersion = envReq.Value
		accepted = true
	default:
		// Client requested a forbidden envvar, nothing to do
	}

	if req.WantReply {
		if err := req.Reply(accepted, []byte{}); err != nil {
			log.FromContext(ctx).DebugContext(ctx, "session: handleEnv: Failed to reply", log.ErrorMessage(err.Error()))
		}
	}

	log.FromContext(ctx).DebugContext(ctx, "session: handleEnv: processed",
		slog.Bool("accepted", accepted),
		slog.String("env_request", fmt.Sprintf("%+v", envReq)),
	)

	return true, nil
}

func (s *session) handleExec(ctx context.Context, req *ssh.Request) (context.Context, error) {
	var execReq execRequest

	if err := ssh.Unmarshal(req.Payload, &execReq); err != nil {
		return ctx, err
	}

	s.execCmd = execReq.Command

	ctxWithLogData, status, err := s.handleShell(ctx, req)
	s.exit(ctxWithLogData, status)

	return ctxWithLogData, err
}

func (s *session) handleShell(ctx context.Context, req *ssh.Request) (context.Context, uint32, error) {
	if req.WantReply {
		if err := req.Reply(true, []byte{}); err != nil {
			slog.DebugContext(ctx, "session: handleShell: Failed to reply", log.ErrorMessage(err.Error()))
		}
	}

	env := sshenv.Env{
		IsSSHConnection:    true,
		OriginalCommand:    s.execCmd,
		GitProtocolVersion: s.gitProtocolVersion,
		RemoteAddr:         s.remoteAddr,
		NamespacePath:      s.namespace,
	}

	cmdCtx, cmdCancel := context.WithCancel(ctx)
	defer cmdCancel()

	var cmdName atomic.Value
	out, errOut, monitor := s.wrapOutputWriters(ctx, &cmdName, cmdCancel)
	if monitor != nil {
		defer monitor.close()
	}

	countingWriter := &readwriter.CountingWriter{W: out}

	rw := &readwriter.ReadWriter{
		Out:    countingWriter,
		In:     s.channel,
		ErrOut: errOut,
	}

	cmd, err := s.getCommand(env, rw)

	if err != nil {
		return s.handleCommandError(ctx, err)
	}

	name := reflect.TypeOf(cmd).String()
	cmdName.Store(name)

	establishSessionDuration := time.Since(s.started).Seconds()
	log.FromContext(ctx).InfoContext(ctx, "session: handleShell: executing command",
		slog.Any("env", env),
		slog.String("command", name),
		slog.Float64("established_session_duration_s", establishSessionDuration),
	)
	metrics.SshdSessionEstablishedDuration.Observe(establishSessionDuration)

	ctxWithLogData, err := cmd.Execute(cmdCtx)

	logData := extractLogDataFromContext(ctxWithLogData)
	logData.WrittenBytes = countingWriter.N

	return s.finalizeCommand(ctx, logData, err, errOut, monitor)
}

func (s *session) wrapOutputWriters(
	ctx context.Context,
	cmdName *atomic.Value,
	cmdCancel context.CancelFunc,
) (io.Writer, io.Writer, *writeProgressMonitor) {
	var out io.Writer = s.channel
	var errOut io.Writer = s.channel.Stderr()

	if s.cfg == nil || s.cfg.Server.WriteProgressTimeout <= 0 {
		return out, errOut, nil
	}

	timeout := time.Duration(s.cfg.Server.WriteProgressTimeout)
	var monitor *writeProgressMonitor
	monitor = newWriteProgressMonitor(timeout, func() {
		name, _ := cmdName.Load().(string)
		s.onWriteStall(ctx, name, timeout, cmdCancel, monitor)
	})

	return monitor.wrap(out), monitor.wrap(errOut), monitor
}

func (s *session) connCloseGrace() time.Duration {
	if s.writeStallConnCloseGrace > 0 {
		return s.writeStallConnCloseGrace
	}

	return defaultWriteStallConnCloseGrace
}

func (s *session) onWriteStall(
	ctx context.Context,
	cmdName string,
	timeout time.Duration,
	cmdCancel context.CancelFunc,
	monitor *writeProgressMonitor,
) {
	metrics.SshdWriteStallSessionsTotal.Inc()
	log.FromContext(ctx).WarnContext(ctx, "session: onWriteStall: write progress timeout exceeded, terminating session",
		slog.String("command", cmdName),
		slog.String(fields.ErrorType, writeStallErrorType),
		slog.Float64("write_progress_timeout_s", timeout.Seconds()),
	)

	cmdCancel()
	if ch := s.channel; ch != nil {
		go func() { _ = ch.Close() }()
		if s.conn != nil && monitor != nil && monitor.waitForDrain(s.connCloseGrace()) {
			return
		}
	}
	if s.conn != nil {
		_ = s.conn.Close()
	}
}

func (s *session) finalizeCommand(
	ctx context.Context,
	logData command.LogData,
	err error,
	errOut io.Writer,
	monitor *writeProgressMonitor,
) (context.Context, uint32, error) {
	ctxWithLogData := context.WithValue(ctx, command.LogDataKey, logData)

	if monitor != nil && monitor.stalled() {
		return ctxWithLogData, 1, wrapWriteStallError(err)
	}

	if err != nil {
		grpcStatus := grpcstatus.Convert(err)
		if grpcStatus.Code() != grpccodes.Internal {
			s.writeToStderr(ctx, errOut, "ERROR: %v\n", grpcStatus.Message())
		}

		// Reachable if writing the ERROR: message to stderr stalls on its own.
		if monitor != nil && monitor.stalled() {
			return ctxWithLogData, 1, wrapWriteStallError(err)
		}

		return ctxWithLogData, 1, err
	}

	log.FromContext(ctx).InfoContext(ctx, "session: handleShell: command executed successfully")

	return ctxWithLogData, 0, nil
}

func wrapWriteStallError(err error) error {
	if err == nil {
		return errWriteStall
	}
	if errors.Is(err, errWriteStall) {
		return err
	}

	return fmt.Errorf("%w: %w", errWriteStall, err)
}

func (s *session) handleCommandError(ctx context.Context, err error) (context.Context, uint32, error) {
	if errors.Is(err, disallowedcommand.Error) {
		s.toStderr(ctx, "ERROR: Unknown command: %v\n", s.execCmd)
	} else {
		s.toStderr(ctx, "ERROR: Failed to parse command: %v\n", err.Error())
	}

	return ctx, 128, err
}

func (s *session) getCommand(env sshenv.Env, rw *readwriter.ReadWriter) (command.Command, error) {
	if s.commandFactory != nil {
		return s.commandFactory(env, rw)
	}

	var cmd command.Command
	var err error

	switch {
	case s.gitlabKrb5Principal != "":
		cmd, err = shellCmd.NewWithKrb5Principal(s.gitlabKrb5Principal, env, s.cfg, rw)
	case s.gitlabUsername != "":
		cmd, err = shellCmd.NewWithUsername(s.gitlabUsername, s.certificate, env, s.cfg, rw)
	default:
		cmd, err = shellCmd.NewWithKey(s.gitlabKeyID, env, s.cfg, rw)
	}
	return cmd, err
}

func (s *session) toStderr(ctx context.Context, format string, args ...interface{}) {
	s.writeToStderr(ctx, s.channel.Stderr(), format, args...)
}

func (s *session) writeToStderr(ctx context.Context, w io.Writer, format string, args ...interface{}) {
	out := fmt.Sprintf(format, args...)
	log.FromContext(ctx).DebugContext(ctx, "session: toStderr: output", slog.String("stderr", out))
	console.DisplayWarningMessage(out, w)
}

func (s *session) exit(ctx context.Context, status uint32) {
	log.FromContext(ctx).InfoContext(ctx, "session: exit: exiting", slog.Int("exit_status", int(status)))

	req := exitStatusReq{ExitStatus: status}

	_ = s.channel.CloseWrite()
	_, _ = s.channel.SendRequest("exit-status", false, ssh.Marshal(req))
}
