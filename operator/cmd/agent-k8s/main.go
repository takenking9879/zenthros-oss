// SPDX-License-Identifier: Apache-2.0

// Command agent-k8s is the cluster agent: the Zenthros gateway in a pod of a
// Kubernetes cluster, its jobs the cluster's own objects (a Job, a RayJob,
// a Deployment...). The agent chart runs it from the image zenthros/agent:
// the agent (ZENTHROS_AGENT_MODE k8s), its enrollment Job (enroll) and the
// node log readers (node-log-reader). A machine's agent is cmd/agent; what
// both run is agent/daemon.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/takenking9879/zenthros-oss/operator/agent"
	"github.com/takenking9879/zenthros-oss/operator/agent/agepayload"
	"github.com/takenking9879/zenthros-oss/operator/agent/daemon"
	"github.com/takenking9879/zenthros-oss/operator/agent/k8sagent"
	"github.com/takenking9879/zenthros-oss/operator/agent/reportkey"
	"github.com/takenking9879/zenthros-oss/operator/internal/envconf"
	agentpb "github.com/takenking9879/zenthros-oss/operator/internal/grpc/gen"
	externalgrpcpb "github.com/takenking9879/zenthros-oss/operator/internal/grpc/gen/externalgrpc"
	frameworkall "github.com/takenking9879/zenthros-oss/operator/pkg/framework/all"
	"github.com/takenking9879/zenthros-oss/operator/pkg/jobcli"
	"github.com/takenking9879/zenthros-oss/operator/pkg/podsecurity"
)

// defaults are a cluster agent's places and limits. It runs no count of
// jobs (the cluster's scheduler fits them), serves reports on a port of
// its Service, and keeps its spool and queues on its volume. A node's
// notice is the node's, not the agent's; a Manifest's endpoints are read
// from its object; its pods get their code inline: no preempt, service or
// code directory.
var defaults = daemon.Defaults{
	ReportListen:   ":9445",
	ReportEndpoint: "http://zenthros-agent.zenthros-system.svc.cluster.local:9445",
	ReportSpool:    "/var/lib/zenthros/reports.sqlite",
	LogQueueDir:    "/var/lib/zenthros/log-queue",
	OutputStateDir: "/var/lib/zenthros/outputs",
}

func main() {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		// `zenthros-agent job ...` runs inside a job, not as the daemon: the
		// report, checkpoint and notice protocol for programs in any language.
		case "job":
			os.Exit((&jobcli.CLI{}).Run(context.Background(), os.Args[2:]))
		// The agent chart's DaemonSet: a node's log reader, serving the log
		// files of the pods on its node to the cluster's agent.
		case "node-log-reader":
			os.Exit(runNodeLogReader())
		// The agent chart's enrollment Job on a cluster that reaches the hub
		// over its tailnet (enroll.go).
		case "enroll":
			os.Exit(runEnroll())
		}
	}
	log := daemon.NewLog()
	ctrl.SetLogger(log.Logger)
	agent.SetHostLog(log.Logger)
	logger := log.WithName("agent-main")
	if err := clusterMode(); err != nil {
		log.Fatal(err, "invalid agent configuration")
	}
	cfg, err := daemon.Config(daemon.ModeK8s, defaults, os.Args[1:])
	if err != nil {
		log.Fatal(err, "invalid agent configuration")
	}
	node, err := joinTailnet(context.Background(), &cfg, daemon.Up, logger)
	if err != nil {
		log.Fatal(err, "the agent cannot reach its controller")
	}
	defer func() { _ = node.Close() }()
	if err := cfg.ValidateForRun(); err != nil {
		log.Fatal(err, "invalid agent configuration")
	}
	daemon.Exit(log, run(cfg, logger))
}

// clusterMode refuses a mode that is not a cluster's: a machine's or a
// container's agent is another program, with the machine's executors.
func clusterMode() error {
	if mode := envconf.Or(daemon.EnvMode, daemon.ModeK8s); mode != daemon.ModeK8s {
		return fmt.Errorf("%s=%s is the machine agent's (zenthros-agent-linux-*): this agent runs a cluster's jobs", daemon.EnvMode, mode)
	}
	return nil
}

func runEnroll() int {
	log := daemon.NewLog()
	ctrl.SetLogger(log.Logger)
	c, _, err := kubeClient()
	if err == nil {
		err = enrollCluster(context.Background(), daemon.Up, c, log.WithName("enroll"))
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "zenthros-agent enroll: %v\n", err)
		return 1
	}
	return 0
}

func run(cfg agent.Config, logger logr.Logger) error {
	executor, bundle, err := newExecutor(logger)
	if err != nil {
		return err
	}
	if cfg.TLS.CertFile != "" {
		// The certificate files are the agent's Secret, mounted read-only.
		cfg.SaveCertificate = k8sagent.CertificateSecret(executor.Client(), envconf.Or("POD_NAMESPACE", "zenthros-system"),
			envconf.Or("ZENTHROS_TLS_SECRET", "zenthros-agent-tls"), filepath.Base(cfg.TLS.KeyFile), filepath.Base(cfg.TLS.CertFile))
	}
	if cfg.ReportSpoolPath != "" {
		// The key report tokens are derived from, in a Secret of the agent's
		// namespace.
		key, err := loadReportKeySecret(context.Background(), executor.Client(), envconf.Or("POD_NAMESPACE", "zenthros-system"),
			envconf.Or("ZENTHROS_REPORT_KEY_SECRET", reportkey.DefaultSecretName))
		if err != nil {
			return err
		}
		cfg.ReportTokenKey = key
	}
	a := daemon.New(cfg, daemon.ModeK8s, executor, bundle, logger)
	ctx := daemon.SignalContext()
	if os.Getenv("ZENTHROS_NODE_SUPPLY") == "true" {
		// Reconciles the Nodes Zenthros supplies this cluster with their
		// slots on the hub (docs/design/K8S_NODE_SUPPLY.md).
		conn, err := a.DialGateway()
		if err != nil {
			return fmt.Errorf("node supply: %w", err)
		}
		defer conn.Close()
		nodes := &k8sagent.NodeReconciler{Client: executor.Client(), Hub: agentpb.NewNodeSupplyClient(conn),
			Logger: logger.WithName("node-supply")}
		if serverURL := os.Getenv("ZENTHROS_NODE_SUPPLY_SERVER_URL"); serverURL != "" {
			// New machines get a node credential issued here, never a
			// long-lived cluster token (docs/design/K8S_NODE_SUPPLY.md).
			if nodes.Join, err = executor.JoinIssuer(serverURL); err != nil {
				return fmt.Errorf("node supply: %w", err)
			}
			// The hub creates machines only while the cluster can
			// take them as nodes: the agent checks and reports it.
			var clusterDNS []string
			for _, ip := range strings.Split(os.Getenv("ZENTHROS_NODE_SUPPLY_CLUSTER_DNS"), ",") {
				if ip = strings.TrimSpace(ip); ip != "" {
					clusterDNS = append(clusterDNS, ip)
				}
			}
			nodes.Cluster = executor.ClusterChecker(clusterDNS, os.Getenv("ZENTHROS_NODE_SUPPLY_CLUSTER_DOMAIN"))
		}
		go nodes.Run(ctx, 5*time.Second)
		// Cluster Autoscaler's cloud provider, served in the cluster and
		// forwarded on this agent's connection (the chart's
		// clusterAutoscaler.enabled): CA never holds the agent's
		// certificate.
		if listen := os.Getenv("ZENTHROS_CA_PROXY_LISTEN"); listen != "" {
			dir := envconf.Or("ZENTHROS_CA_PROXY_TLS_DIR", "/etc/zenthros/ca-proxy")
			tlsCfg, err := k8sagent.CAProxyTLS(filepath.Join(dir, "server.crt"), filepath.Join(dir, "server.key"), filepath.Join(dir, "ca.crt"))
			if err != nil {
				return err
			}
			go func() {
				if err := k8sagent.ServeCAProxy(ctx, listen, tlsCfg, externalgrpcpb.NewCloudProviderClient(conn), logger.WithName("ca-proxy")); err != nil {
					logger.Error(err, "Cluster Autoscaler's cloud provider stopped")
				}
			}()
		}
	}
	return a.Run(ctx)
}

// newExecutor is the cluster's executor and the age bundle its payloads
// open with, kept in a Secret of the agent's namespace.
func newExecutor(logger logr.Logger) (*k8sagent.Executor, agepayload.Bundle, error) {
	c, restCfg, err := kubeClient()
	if err != nil {
		return nil, agepayload.Bundle{}, err
	}
	profiles, err := frameworkall.Load()
	if err != nil {
		return nil, agepayload.Bundle{}, fmt.Errorf("load the framework profiles: %w", err)
	}
	executor, err := k8sagent.New(c, restCfg, profiles, logger)
	if err != nil {
		return nil, agepayload.Bundle{}, err
	}
	// Status polls read the agent's own objects and pods from a watch, not
	// the apiserver. Without it they read the apiserver.
	if statusCache, err := k8sagent.StartStatusCache(context.Background(), restCfg, c.Scheme(), profiles.GroupKinds()); err != nil {
		logger.Error(err, "status cache unavailable; status reads go to the apiserver")
	} else {
		executor.UseStatusCache(statusCache)
	}
	namespace := envconf.Or("POD_NAMESPACE", "zenthros-system")
	executor.Namespace = namespace
	// The PSA level the agent enforces on the Workspace namespaces it
	// creates; the hub's controller takes the same setting.
	executor.PodSecurity = envconf.Or("ZENTHROS_WORKSPACE_POD_SECURITY", podsecurity.Default)
	// The chart names the role the agent binds in each Workspace
	// namespace so its jobs read their Secrets.
	role := os.Getenv("ZENTHROS_JOB_SECRETS_CLUSTER_ROLE")
	if role == "" {
		return nil, agepayload.Bundle{}, errors.New("ZENTHROS_JOB_SECRETS_CLUSTER_ROLE is not set: install the agent with its chart")
	}
	executor.SecretAccess = k8sagent.SecretAccess{
		ClusterRole:    role,
		ServiceAccount: envconf.Or("ZENTHROS_SERVICE_ACCOUNT", "zenthros-agent"),
		Namespace:      namespace,
	}
	// The chart's node log readers, when it installs them
	// (logs.nodeReader): else every pod's log is read through the API.
	if dir := os.Getenv("ZENTHROS_NODE_LOGS_TLS_DIR"); dir != "" {
		readers, err := k8sagent.NewNodeLogReaders(os.Getenv("ZENTHROS_NODE_LOGS_NAMESPACE"),
			envconf.Int("ZENTHROS_NODE_LOGS_PORT", k8sagent.NodeLogPort), dir)
		if err != nil {
			return nil, agepayload.Bundle{}, err
		}
		executor.NodeLogs = readers
	}
	bundle, err := loadAgeSecret(context.Background(), executor.Client(), namespace, envconf.Or("ZENTHROS_AGE_IDENTITY_SECRET", agepayload.DefaultSecretName))
	if err != nil {
		return nil, agepayload.Bundle{}, err
	}
	executor.Decryptor = bundle
	return executor, bundle, nil
}

// kubeClient is the cluster's client, in-cluster or from KUBECONFIG.
func kubeClient() (client.Client, *rest.Config, error) {
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		return nil, nil, fmt.Errorf("add core scheme: %w", err)
	}
	restCfg, err := ctrl.GetConfig()
	if err != nil {
		return nil, nil, fmt.Errorf("resolve kubeconfig (in-cluster or KUBECONFIG): %w", err)
	}
	c, err := client.New(restCfg, client.Options{Scheme: scheme})
	if err != nil {
		return nil, nil, fmt.Errorf("build kubernetes client: %w", err)
	}
	return c, restCfg, nil
}

// The executor resolves a job's log credentials for the agent.
var _ agent.LogCredentialer = (*k8sagent.Executor)(nil)
