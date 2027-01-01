package main

import (
	"crypto/tls"
	"net"
	"net/http"
	"syscall"
	"time"

	log "github.com/sirupsen/logrus"
	"github.com/urfave/cli"
	cs "github.com/webtor-io/common-services"
	s "github.com/webtor-io/s3-cache/services"
)

func configure(app *cli.App) {
	app.Flags = []cli.Flag{}
	app.Flags = cs.RegisterProbeFlags(app.Flags)
	app.Flags = cs.RegisterPromFlags(app.Flags)
	app.Flags = cs.RegisterPprofFlags(app.Flags)
	app.Flags = cs.RegisterS3ClientFlags(app.Flags)
	app.Flags = s.RegisterWebFlags(app.Flags)
	app.Flags = s.RegisterFetcherFlags(app.Flags)
	app.Flags = s.RegisterCacheFlags(app.Flags)
	app.Flags = s.RegisterReadaheadFlags(app.Flags)
	app.Flags = s.RegisterEvictionFlags(app.Flags)
	app.Action = run
}

func run(c *cli.Context) error {
	var servers []cs.Servable

	probe := cs.NewProbe(c)
	if probe != nil {
		servers = append(servers, probe)
		defer probe.Close()
	}

	prom := cs.NewProm(c)
	if prom != nil {
		servers = append(servers, prom)
		defer prom.Close()
	}

	pprof := cs.NewPprof(c)
	if pprof != nil {
		servers = append(servers, pprof)
		defer pprof.Close()
	}

	httpCl := &http.Client{
		Timeout: 0, // no overall deadline; body reads can be long
		Transport: &http.Transport{
			MaxIdleConns:        200,
			MaxIdleConnsPerHost: 64,
			IdleConnTimeout:     90 * time.Second,
			// Force HTTP/1.1 only — under HTTP/2 all chunk streams share one TCP
			// connection, so a per-host slowdown stalls every parallel worker at
			// once and ResponseHeaderTimeout doesn't apply to H2 streams.
			// One TCP per chunk gives independent congestion control + fresh dice
			// odds against any per-connection rate variance.
			ForceAttemptHTTP2: false,
			TLSNextProto:      map[string]func(string, *tls.Conn) http.RoundTripper{},
			// Bound TTFB: if S3 doesn't return response headers in 3s, fail fast.
			ResponseHeaderTimeout: 3 * time.Second,
			// Bound TCP+TLS handshake similarly.
			DialContext: (&net.Dialer{
				Timeout:   3 * time.Second,
				KeepAlive: 30 * time.Second,
				Control:   reserveSocketMemory,
			}).DialContext,
			TLSHandshakeTimeout: 3 * time.Second,
		},
	}

	s3cl := cs.NewS3Client(c, httpCl)
	if s3cl == nil {
		log.Fatal("S3 client not configured — set AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY/AWS_ENDPOINT/AWS_REGION")
	}

	cache := s.NewDiskCache(c)
	readahead := s.NewReadahead(c)
	fetcher := s.NewFetcher(c, s3cl, cache, readahead)

	if evictor := s.NewEvictor(c, cache); evictor != nil {
		servers = append(servers, evictor)
		defer evictor.Close()
	}

	web := s.NewWeb(c, fetcher)
	// The last defer, so it runs first: in-flight responses drain while the
	// evictor, the S3 client and the probes are still up.
	defer web.Close()
	servers = append(servers, web)

	serve := cs.NewServe(servers...)
	if err := serve.Serve(); err != nil {
		log.WithError(err).Error("got server error")
		return err
	}
	return nil
}

const (
	// soReserveMem is SO_RESERVE_MEM (Linux 5.17+). The syscall package lacks it.
	soReserveMem = 73
	// upstreamSocketReserve holds a receive window of about 1 MiB: a 4 MiB
	// chunk then needs ~4 round trips even under memory pressure.
	upstreamSocketReserve = 2 << 20
)

// reserveSocketMemory keeps the receive window of upstream connections open
// while the cgroup is under memory pressure. The page cache of served chunks
// fills the cgroup up to its limit, so reclaim is the normal state here, and
// whenever it is inefficient the kernel cuts the window of every socket of the
// cgroup to 4 segments: below 1 MB/s per connection, 7 s per chunk. Reserved
// memory is exempt from that cut.
//
// Best effort: an old kernel, a process outside a memory cgroup or a full
// cgroup refuses the option, and the connection works as it did without it.
func reserveSocketMemory(_, _ string, c syscall.RawConn) error {
	return c.Control(func(fd uintptr) {
		_ = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, soReserveMem, upstreamSocketReserve)
	})
}
