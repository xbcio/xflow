package apiserver

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/xbcio/xflow/observability/tracing"
	"github.com/xbcio/xflow/service/control"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

// HTTPTimeouts bounds the HTTP server's resource hold per request and the
// graceful-shutdown window. ReadHeaderTimeout defends against Slowloris-style
// slow-header attacks; the full Read/Write/Idle bounds cap a single request
// so a misbehaving client cannot exhaust server goroutines.
type HTTPTimeouts struct {
	ReadHeader time.Duration
	Read       time.Duration
	Write      time.Duration
	Idle       time.Duration
	Shutdown   time.Duration
}

func defaultHTTPTimeouts() HTTPTimeouts {
	return HTTPTimeouts{
		ReadHeader: 10 * time.Second,
		Read:       30 * time.Second,
		Write:      30 * time.Second,
		Idle:       120 * time.Second,
		Shutdown:   15 * time.Second,
	}
}

// grpcGracefulStopTimeout bounds the gRPC graceful-drain phase. GracefulStop
// blocks until every in-flight RPC returns, and the Runner Connect stream is
// long-lived by design, so one stuck stream could otherwise hold shutdown open
// forever. On expiry the server is stopped forcibly (which cancels the
// remaining RPCs and unblocks GracefulStop).
const grpcGracefulStopTimeout = 5 * time.Second

// stopGRPC drains s gracefully, falling back to a forced Stop when the drain
// exceeds grace. Stop also unblocks a concurrent GracefulStop, so the
// goroutine spawned here always exits before stopGRPC returns.
func stopGRPC(s *grpc.Server, grace time.Duration) {
	if s == nil {
		return
	}
	drained := make(chan struct{})
	go func() {
		s.GracefulStop()
		close(drained)
	}()
	timer := time.NewTimer(grace)
	defer timer.Stop()
	select {
	case <-drained:
	case <-timer.C:
		log.Printf("apiserver: gRPC graceful drain exceeded %s; forcing stop", grace)
		s.Stop()
		<-drained
	}
}

// WithHTTPTimeouts overrides the HTTP server's timeouts. Defaults are sane for
// the control-plane workload; only override if a deployment needs different
// bounds.
func WithHTTPTimeouts(t HTTPTimeouts) Option {
	return func(s *APIServer) { s.timeouts = t }
}

// loadTLS resolves the server TLS config from cfg.TLS. Returns (nil, nil, nil)
// when no cert was configured (plaintext, dev default). When a client CA is
// supplied without a server cert, the server still requires clients to present
// a cert signed by that CA — but a server cert is required to terminate TLS,
// so this combination is rejected.
//
// The returned *tls.Config reads certificate and (for mTLS) client-CA material
// through the returned *TLSReloader on every handshake via GetCertificate and
// GetConfigForClient, rather than the static Certificates/ClientCAs fields —
// this is what lets TLSReloader.Reload take effect without restarting the
// listener. MinVersion and the other static settings are unaffected by a
// reload; only the reloader's own fields ever change.
func (s *APIServer) loadTLS() (*tls.Config, *TLSReloader, error) {
	t := s.cfg.TLS
	if t == nil {
		return nil, nil, nil
	}
	switch {
	case t.Cert == "" && t.Key == "" && t.ClientCA == "":
		return nil, nil, nil
	case t.Cert == "" || t.Key == "":
		return nil, nil, fmt.Errorf("--tls-cert and --tls-key must be provided together")
	}
	reloader, err := newTLSReloader(t.Cert, t.Key, t.ClientCA)
	if err != nil {
		return nil, nil, err
	}
	tlsCfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
		// NextProtos must be set here, on the base config GetConfigForClient
		// closes over, rather than left for net/http or grpc-go to inject: both
		// http.Server.ServeTLS and grpc/credentials.NewTLS only add "h2" (and,
		// for net/http, "http/1.1") to a *clone* of this config made at listener
		// construction time, not to this pointer itself. Once GetConfigForClient
		// is non-nil, crypto/tls replaces the live connection's config wholesale
		// with whatever it returns (see tls.Conn.readClientHello) — so a clone
		// derived from this pointer without NextProtos already set would negotiate
		// no ALPN protocol at all, breaking HTTP/2 and gRPC (which requires "h2")
		// silently. Listing both here keeps plain HTTP/1.1 clients working too.
		NextProtos: []string{"h2", "http/1.1"},
		// GetCertificate/GetConfigForClient always read the reloader's live
		// snapshot; Certificates/ClientCAs are deliberately left unset so a
		// stale copy can never win a handshake decided by them instead.
		GetCertificate: reloader.GetCertificate,
	}
	tlsCfg.GetConfigForClient = reloader.GetConfigForClient(tlsCfg)
	if reloader.clientAuthType() == tls.RequireAndVerifyClientCert {
		// ClientAuth on the base config only affects the initial handshake
		// negotiation before GetConfigForClient's returned config takes over;
		// setting it here keeps tlsCfg.ClientAuth truthful for any caller (e.g.
		// the mTLS log line below) that reads it directly rather than through a
		// live handshake.
		tlsCfg.ClientAuth = tls.RequireAndVerifyClientCert
	}
	return tlsCfg, reloader, nil
}

// Run starts the APIServer's transports (gRPC, metrics, HTTP) and blocks until
// ctx is cancelled or a listener fails. On exit it first stops advertising
// readiness, then drains in-flight requests in the order: HTTP server, gRPC
// server, metrics server, and finally the underlying control plane. Each step
// runs even if an earlier step errored.
func (s *APIServer) Run(ctx context.Context) error {
	if err := s.Start(ctx); err != nil {
		return err
	}

	tlsCfg, tlsReloader, err := s.loadTLS()
	if err != nil {
		_ = s.Shutdown(ctx)
		return err
	}
	s.tlsReloader.Store(tlsReloader)

	// gRPC Runner Protocol listener.
	var grpcServer *grpc.Server
	if s.cfg.GRPCAddr != "" {
		lis, err := net.Listen("tcp", s.cfg.GRPCAddr)
		if err != nil {
			_ = s.Shutdown(ctx)
			return fmt.Errorf("grpc listen: %w", err)
		}
		var opts []grpc.ServerOption
		// Send and receive limits matching the HTTP register cap; server-wide,
		// see control.RunnerGRPCServerOptions.
		opts = append(opts, control.RunnerGRPCServerOptions()...)
		if tlsCfg != nil {
			opts = append(opts, grpc.Creds(credentials.NewTLS(tlsCfg)))
			log.Printf("apiserver: gRPC listening on %s (mTLS=%v)", s.cfg.GRPCAddr, tlsCfg.ClientAuth == tls.RequireAndVerifyClientCert)
		} else {
			log.Printf("apiserver: gRPC listening on %s", s.cfg.GRPCAddr)
		}
		// B1: extract W3C tracecontext from gRPC metadata and start a server
		// span for each unary AND stream RPC, mirroring the HTTP tracing
		// middleware so the runner-protocol RPCs (Register/Heartbeat/PollTask/
		// ReportResult and the Connect bidi stream) inherit a remote parent and
		// the dispatch/commit spans they start are not root spans. Pass-through
		// when no Tracer is configured.
		if s.cfg.Tracer != nil {
			opts = append(opts,
				grpc.UnaryInterceptor(tracing.GRPCUnaryServerInterceptor(s.cfg.Tracer)),
				grpc.StreamInterceptor(tracing.GRPCStreamServerInterceptor(s.cfg.Tracer)),
			)
		}
		grpcServer = grpc.NewServer(opts...)
		s.RegisterGRPC(grpcServer)
		go func() {
			if serveErr := grpcServer.Serve(lis); serveErr != nil && !errors.Is(serveErr, grpc.ErrServerStopped) {
				log.Printf("apiserver: gRPC server stopped: %v", serveErr)
			}
		}()
	}

	// Metrics listener. Independent from the main HTTP server so scraping
	// traffic does not compete with API traffic for a slot in the same mux.
	var metricsStop func()
	if s.cfg.MetricsAddr != "" {
		if s.cfg.Metrics == nil {
			log.Printf("apiserver: metrics-addr %q set but Metrics is nil; skipping metrics server", s.cfg.MetricsAddr)
		} else {
			stop, err := s.serveMetrics()
			if err != nil {
				stopGRPC(grpcServer, grpcGracefulStopTimeout)
				_ = s.Shutdown(ctx)
				return fmt.Errorf("metrics listen: %w", err)
			}
			metricsStop = stop
		}
	}

	// Main HTTP server.
	httpSrv := &http.Server{
		Addr:              s.cfg.HTTPAddr,
		Handler:           s.Handler(),
		TLSConfig:         tlsCfg,
		ReadHeaderTimeout: s.timeouts.ReadHeader,
		ReadTimeout:       s.timeouts.Read,
		WriteTimeout:      s.timeouts.Write,
		IdleTimeout:       s.timeouts.Idle,
	}

	listenErr := make(chan error, 1)
	go func() {
		if tlsCfg == nil {
			log.Printf("apiserver: HTTP listening on %s", s.cfg.HTTPAddr)
			listenErr <- httpSrv.ListenAndServe()
		} else {
			log.Printf("apiserver: HTTPS listening on %s (mTLS=%v)", s.cfg.HTTPAddr, tlsCfg.ClientAuth == tls.RequireAndVerifyClientCert)
			listenErr <- httpSrv.ListenAndServeTLS("", "")
		}
	}()

	select {
	case <-ctx.Done():
		log.Println("apiserver: shutdown signal received, draining...")
	case err := <-listenErr:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			stopGRPC(grpcServer, grpcGracefulStopTimeout)
			if metricsStop != nil {
				metricsStop()
			}
			earlyShutdownCtx, earlyCancel := context.WithTimeout(context.Background(), s.timeouts.Shutdown)
			_ = s.Shutdown(earlyShutdownCtx)
			earlyCancel()
			return err
		}
	}

	// Stop advertising readiness before the HTTP listener begins draining, but
	// keep the control plane alive until all transport drains have completed.
	// Calling s.Shutdown here would tear down the control plane too early.
	if s.readiness != nil {
		s.readiness.markShuttingDown()
	}

	// Wake every open SSE stream BEFORE httpSrv.Shutdown. A healthy keepalive
	// connection is otherwise indistinguishable from an idle in-flight request,
	// and the graceful drain would wait out its whole shutdown budget for it.
	s.broadcastShutdown()

	// Graceful shutdown: each step runs regardless of earlier errors.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), s.timeouts.Shutdown)
	defer cancel()

	var errs []error
	if err := httpSrv.Shutdown(shutdownCtx); err != nil {
		log.Printf("apiserver: http shutdown error: %v", err)
		errs = append(errs, err)
	}
	stopGRPC(grpcServer, grpcGracefulStopTimeout)
	if metricsStop != nil {
		metricsStop()
	}
	if err := s.Shutdown(shutdownCtx); err != nil {
		log.Printf("apiserver: control plane shutdown error: %v", err)
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// MetricsHandler returns the Prometheus exposition handler for this server: its
// own registry merged with every metrics snapshot runners have reported.
//
// It is the same handler the independent metrics listener (Config.MetricsAddr)
// serves, exposed so a host that already owns an authenticated HTTP surface can
// mount it behind its own access control instead of opening another port. It
// does no authentication of its own, exactly like net/http/pprof's handlers:
// the caller decides the path and who may read it.
//
// Runner snapshots appear only when Config.EnableRunnerMetricsProxy is set;
// without it the handler serves the server's own metrics alone.
func (s *APIServer) MetricsHandler() http.Handler {
	// Merge the proxied runner metrics into this server's own scrape endpoint so
	// Prometheus keeps scraping exactly one target with no configuration change.
	// The inbox intercepts help/type conflicts itself; if it ever returned a
	// conflicting family, promhttp's default error handling would 500 the WHOLE
	// endpoint, taking the server's own metrics down with it.
	if inbox := metricsInboxFor(s.cp); inbox != nil {
		// A collector constructed over a host registration-only adapter has no
		// gatherer; merging a nil one would make prometheus.Gatherers panic at
		// scrape time, so only the inbox is served in that case.
		gatherers := prometheus.Gatherers{inbox}
		if self := s.cfg.Metrics.Gatherer(); self != nil {
			gatherers = prometheus.Gatherers{self, inbox}
		}
		return promhttp.HandlerFor(gatherers, promhttp.HandlerOpts{})
	}
	return s.cfg.Metrics.Handler()
}

// RunnerMetricsHandler returns the exposition handler for runner-reported
// metrics only, without the server's own series. It answers 503 when the runner
// proxy is not enabled (Config.EnableRunnerMetricsProxy), so a caller can tell
// "nothing reported" from "reporting is switched off".
func (s *APIServer) RunnerMetricsHandler() http.Handler {
	inbox := metricsInboxFor(s.cp)
	if inbox == nil {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "runner metrics proxy is not enabled", http.StatusServiceUnavailable)
		})
	}
	return promhttp.HandlerFor(inbox, promhttp.HandlerOpts{})
}

// serveMetrics starts an independent HTTP server that exposes the Prometheus
// scrape endpoint. The returned func stops the server.
func (s *APIServer) serveMetrics() (func(), error) {
	path := s.cfg.MetricsPath
	if path == "" {
		path = "/metrics"
	}
	mux := http.NewServeMux()
	mux.Handle(path, s.MetricsHandler())
	srv := &http.Server{
		Addr:              s.cfg.MetricsAddr,
		Handler:           mux,
		ReadHeaderTimeout: s.timeouts.ReadHeader,
	}
	ln, err := net.Listen("tcp", s.cfg.MetricsAddr)
	if err != nil {
		return nil, err
	}
	log.Printf("apiserver: metrics listening on %s", ln.Addr().String())
	go func() {
		if serveErr := srv.Serve(ln); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			log.Printf("apiserver: metrics server stopped: %v", serveErr)
		}
	}()
	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}, nil
}
