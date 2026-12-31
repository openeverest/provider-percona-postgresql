// package main implements the provider-percona-postgresql provider.
package main

import (
	"flag"
	"os"

	ctrl "sigs.k8s.io/controller-runtime"

	"github.com/openeverest/openeverest/provider-runtime/v2/reconciler"

	"github.com/openeverest/provider-percona-postgresql/internal/provider"
)

// main is the entry point for the provider.
func main() {
	var admission bool
	flag.BoolVar(&admission, "admission", true, "Serve the Instance admission webhook, with the serving certificate the chart mounts.")
	flag.Parse()

	l := ctrl.Log.WithName("setup")
	ctx := ctrl.SetupSignalHandler()

	p := provider.New()

	opts := []reconciler.ReconcilerOption{
		// Serve the health and readiness probes.
		reconciler.WithServer(reconciler.ServerConfig{Port: 8082}),
	}
	if admission {
		opts = append(opts, reconciler.WithAdmission())
	}

	r, err := reconciler.New(ctx, p, opts...)
	if err != nil {
		l.Error(err, "unable to create reconciler")
		os.Exit(1)
	}

	// Inject the manager's client so backup imports can read the
	// BackupStorage credentials.
	// TODO: change the way manager is configured so injection is not necessary.
	p.SetClient(r.GetManager().GetClient())
	// And its uncached reader, so a backup is never given up on a stale
	// cache read.
	p.SetAPIReader(r.GetManager().GetAPIReader())

	if err := r.Start(ctx); err != nil {
		l.Error(err, "unable to start reconciler")
		os.Exit(1)
	}
}
