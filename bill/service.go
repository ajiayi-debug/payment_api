package bill

import (
	"context"
	"fmt"
	"os"

	"encore.dev/rlog"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
)

// Service is the Encore service. Encore constructs it once at startup via
// initService and injects it into every API handler.
//
// Encore owns the process: it serves the REST surface, provisions and migrates
// Postgres, and hosts the Temporal client and worker. Temporal owns correctness
// over time: durable state, timers, retries, and exactly-once update handling.
//
//encore:service
type Service struct {
	temporal client.Client
	worker   worker.Worker
}

// temporalHostPort resolves the Temporal frontend address. Defaults to the
// local dev server started by `temporal server start-dev`.
func temporalHostPort() string {
	if v := os.Getenv("TEMPORAL_HOSTPORT"); v != "" {
		return v
	}
	return client.DefaultHostPort
}

// temporalNamespace resolves the Temporal namespace.
func temporalNamespace() string {
	if v := os.Getenv("TEMPORAL_NAMESPACE"); v != "" {
		return v
	}
	return client.DefaultNamespace
}

// initService dials Temporal and starts the worker that hosts the bill
// workflow and its activities.
//
// The worker runs in-process with the API. For this submission that keeps the
// whole thing to one binary; in production the worker would typically be
// deployed separately so that API traffic and workflow execution scale — and
// fail — independently.
func initService() (*Service, error) {
	c, err := client.Dial(client.Options{
		HostPort:  temporalHostPort(),
		Namespace: temporalNamespace(),
		Logger:    temporalLogger{},
	})
	if err != nil {
		return nil, fmt.Errorf("dial temporal at %s: %w", temporalHostPort(), err)
	}

	w := worker.New(c, TaskQueue, worker.Options{})
	w.RegisterWorkflow(BillWorkflow)
	w.RegisterActivityWithOptions(ConvertCurrency, activity.RegisterOptions{Name: activityConvertCurrency})
	w.RegisterActivityWithOptions(ApplyRemainder, activity.RegisterOptions{Name: activityApplyRemainder})
	w.RegisterActivityWithOptions(ArchiveBill, activity.RegisterOptions{Name: activityArchiveBill})

	if err := w.Start(); err != nil {
		c.Close()
		return nil, fmt.Errorf("start temporal worker on queue %s: %w", TaskQueue, err)
	}

	rlog.Info("temporal worker started", "host_port", temporalHostPort(),
		"namespace", temporalNamespace(), "task_queue", TaskQueue)

	return &Service{temporal: c, worker: w}, nil
}

// Shutdown stops the worker and closes the Temporal connection when Encore
// shuts the service down.
//
// Stopping the worker does not abandon in-flight bills — their state is in
// Temporal, and any worker (this one after restart, or another replica) picks
// them back up exactly where they were.
func (s *Service) Shutdown(force context.Context) {
	s.worker.Stop()
	s.temporal.Close()
}

// temporalLogger bridges the Temporal SDK's logger onto Encore's structured
// request logger, so workflow and worker logs land in `encore run`'s output and
// the local dev dashboard alongside API logs.
type temporalLogger struct{}

func (temporalLogger) Debug(msg string, kv ...any) { rlog.Debug(msg, toPairs(kv)...) }
func (temporalLogger) Info(msg string, kv ...any)  { rlog.Info(msg, toPairs(kv)...) }
func (temporalLogger) Warn(msg string, kv ...any)  { rlog.Warn(msg, toPairs(kv)...) }
func (temporalLogger) Error(msg string, kv ...any) { rlog.Error(msg, toPairs(kv)...) }

// toPairs normalizes Temporal's loose key/value varargs into the alternating
// string-key form rlog expects, dropping a trailing odd value rather than
// panicking on it.
func toPairs(kv []any) []any {
	if len(kv)%2 != 0 {
		kv = kv[:len(kv)-1]
	}
	out := make([]any, 0, len(kv))
	for i := 0; i < len(kv); i += 2 {
		out = append(out, fmt.Sprint(kv[i]), kv[i+1])
	}
	return out
}
