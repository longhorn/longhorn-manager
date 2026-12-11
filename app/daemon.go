package app

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"time"

	_ "net/http/pprof" // for runtime profiling

	"github.com/cockroachdb/errors"
	"github.com/gorilla/handlers"
	"github.com/rancher/wrangler/v3/pkg/signals"
	"github.com/sirupsen/logrus"
	"github.com/urfave/cli/v3"

	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clientset "k8s.io/client-go/kubernetes"

	"github.com/longhorn/go-iscsi-helper/iscsi"

	iscsiutil "github.com/longhorn/go-iscsi-helper/util"

	lhns "github.com/longhorn/go-common-libs/ns"
	lhtypes "github.com/longhorn/go-common-libs/types"

	"github.com/longhorn/longhorn-manager/api"
	"github.com/longhorn/longhorn-manager/controller"
	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/manager"
	"github.com/longhorn/longhorn-manager/meta"
	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/upgrade"
	"github.com/longhorn/longhorn-manager/util"
	"github.com/longhorn/longhorn-manager/util/client"
	"github.com/longhorn/longhorn-manager/webhook"

	metricscollector "github.com/longhorn/longhorn-manager/metrics_collector"
	recoverybackend "github.com/longhorn/longhorn-manager/recovery_backend"
	webhookcert "github.com/longhorn/longhorn-manager/webhook/cert"
)

const (
	FlagEngineImage               = "engine-image"
	FlagInstanceManagerImage      = "instance-manager-image"
	FlagShareManagerImage         = "share-manager-image"
	FlagBackingImageManagerImage  = "backing-image-manager-image"
	FlagManagerImage              = "manager-image"
	FlagSupportBundleManagerImage = "support-bundle-manager-image"
	FlagServiceAccount            = "service-account"
	FlagKubeConfig                = "kube-config"
	FlagUpgradeVersionCheck       = "upgrade-version-check"
	FlagAPIAuthMode               = "api-auth-mode"
)

const (
	LeaseLockNameWebhook = "longhorn-manager-webhook-lock"
)

const (
	enableConversionWebhook = false
)

func DaemonCmd() *cli.Command {
	return &cli.Command{
		Name: "daemon",
		Flags: []cli.Flag{
			&cli.StringFlag{
				Name:  FlagEngineImage,
				Usage: "Specify Longhorn engine image",
			},
			&cli.StringFlag{
				Name:  FlagInstanceManagerImage,
				Usage: "Specify Longhorn instance manager image",
			},
			&cli.StringFlag{
				Name:  FlagShareManagerImage,
				Usage: "Specify Longhorn share manager image",
			},
			&cli.StringFlag{
				Name:  FlagBackingImageManagerImage,
				Usage: "Specify Longhorn backing image manager image",
			},
			&cli.StringFlag{
				Name:  FlagSupportBundleManagerImage,
				Usage: "Specify Longhorn support bundle manager image",
			},
			&cli.StringFlag{
				Name:  FlagManagerImage,
				Usage: "Specify Longhorn manager image",
			},
			&cli.StringFlag{
				Name:  FlagServiceAccount,
				Usage: "Specify service account for manager",
			},
			&cli.StringFlag{
				Name:  FlagKubeConfig,
				Usage: "Specify path to kube config (optional)",
			},
			&cli.BoolFlag{
				Name:  FlagUpgradeVersionCheck,
				Usage: "Enforce version checking for upgrades. If disabled, there will be no requirement for the necessary upgrade source version",
			},
			&cli.StringFlag{
				Name:  FlagAPIAuthMode,
				Value: string(api.AuthModeDisabled),
				Usage: "Specify how the REST API treats the caller's Kubernetes bearer token: disabled (no check), audit (check and log, never block), or enforced (reject callers without the permission a route requires)",
			},
		},
		Action: func(ctx context.Context, cmd *cli.Command) error {
			if err := startManager(cmd); err != nil {
				logrus.Fatalf("Error starting manager: %v", err)
			}
			return nil
		},
	}
}

// startWebhooksByLeaderElection starts the webhooks by using Kubernetes leader
// election. It ensures that only one webhook server is initializing at a time in
// the cluster.
//
// https://github.com/longhorn/longhorn/issues/10054
//
// It returns the clients built for the admission webhook so the caller reuses
// them instead of constructing a second set of informer caches.
//
// Parameters:
// - ctx: The context used to manage the webhook servers lifecycle.
// - kubeconfigPath: The path to the kubeconfig file.
// - currentNodeID: The ID of the current node attempting to acquire the leadership.
func startWebhooksByLeaderElection(ctx context.Context, kubeconfigPath, currentNodeID string) (*client.Clients, error) {
	config, err := rest.InClusterConfig()
	if err != nil {
		return nil, errors.Wrap(err, "failed to get client config")
	}

	kubeClient, err := clientset.NewForConfig(config)
	if err != nil {
		return nil, errors.Wrap(err, "failed to get k8s client")
	}

	podName, err := util.GetRequiredEnv(types.EnvPodName)
	if err != nil {
		return nil, fmt.Errorf("failed to detect the manager pod name")
	}

	podNamespace, err := util.GetRequiredEnv(types.EnvPodNamespace)
	if err != nil {
		return nil, fmt.Errorf("failed to detect the manager pod namespace")
	}

	lock := &resourcelock.LeaseLock{
		LeaseMeta: metav1.ObjectMeta{
			Name:      LeaseLockNameWebhook,
			Namespace: podNamespace,
		},
		Client: kubeClient.CoordinationV1(),
		LockConfig: resourcelock.ResourceLockConfig{
			Identity: currentNodeID,
		},
	}

	var clients *client.Clients
	webhookStarted := make(chan struct{})

	fnStartWebhook := func(ctx context.Context) error {
		if enableConversionWebhook {
			// Conversion webhook needs to be started first since we use its port 9501 as readiness port.
			// longhorn-manager pod becomes ready only when conversion webhook is running.
			// The services in the longhorn-manager can then start to receive the requests.
			// Conversion webhook does not use datastore, since it is a prerequisite for
			// datastore operation.
			clientsWithoutDatastore, err := client.NewClients(kubeconfigPath, false, ctx.Done())
			if err != nil {
				return err
			}
			if err := webhook.StartWebhook(ctx, types.WebhookTypeConversion, clientsWithoutDatastore); err != nil {
				return err
			}

			// This adds the label for the conversion webhook's selector.  We do it the hard way without datastore to avoid chicken-and-egg.
			pod, err := clientsWithoutDatastore.Clients.K8s.CoreV1().Pods(podNamespace).Get(context.Background(), podName, metav1.GetOptions{})
			if err != nil {
				return err
			}
			labels := types.GetConversionWebhookLabel()
			for key, value := range labels {
				pod.Labels[key] = value
			}
			_, err = clientsWithoutDatastore.Clients.K8s.CoreV1().Pods(podNamespace).Update(context.Background(), pod, metav1.UpdateOptions{})
			if err != nil {
				return err
			}
			if err := webhook.CheckWebhookServiceAvailability(types.WebhookTypeConversion, clientsWithoutDatastore); err != nil {
				return err
			}
		}

		var err error
		// Neither the admission webhook (longhorn-system Pods only, AWS-IAM secret path) nor the
		// node-local controllers read workload Pods, so this process stays off a cluster-wide Pod watch.
		clients, err = client.NewClientsForNodeLocal(kubeconfigPath, ctx.Done())
		if err != nil {
			return err
		}

		// Pre-create webhook secrets with the static annotation so dynamiclistener
		// starts in read-only mode. See webhook/cert.
		if err := webhookcert.EnsureWebhookSecrets(ctx, clients.K8s, clients.Namespace); err != nil {
			return errors.Wrap(err, "failed to bootstrap webhook secrets")
		}

		if err := webhook.StartWebhook(ctx, types.WebhookTypeAdmission, clients); err != nil {
			return err
		}

		if err := clients.Datastore.AddLabelToManagerPod(currentNodeID, types.GetAdmissionWebhookLabel()); err != nil {
			return err
		}

		if err := webhook.CheckWebhookServiceAvailability(types.WebhookTypeAdmission, clients); err != nil {
			return err
		}

		return nil
	}

	leaderCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	leaderelection.RunOrDie(leaderCtx, leaderelection.LeaderElectionConfig{
		Lock:            lock,
		ReleaseOnCancel: true,
		LeaseDuration:   20 * time.Second,
		RenewDeadline:   10 * time.Second,
		RetryPeriod:     2 * time.Second,
		Callbacks: leaderelection.LeaderCallbacks{
			OnStartedLeading: func(leaderCtx context.Context) {
				if err := fnStartWebhook(ctx); err != nil {
					logrus.Fatalf("Error starting webhooks: %v", err)
				}

				close(webhookStarted)
				cancel()
			},
			OnStoppedLeading: func() {
				logrus.Infof("Webhook leader lost: %s", currentNodeID)
			},
			OnNewLeader: func(identity string) {
				if identity == currentNodeID {
					return
				}
				logrus.Infof("Webhook leader elected: %s", identity)
			},
		},
	})

	// OnStartedLeading runs on its own goroutine, so RunOrDie may return while
	// fnStartWebhook is still in flight; read clients only after the completion signal.
	select {
	case <-webhookStarted:
		return clients, nil
	default:
		return nil, fmt.Errorf("terminated before the admission webhook startup completed")
	}
}

func startManager(cmd *cli.Command) error {
	var (
		err error
	)

	engineImage := cmd.String(FlagEngineImage)
	if engineImage == "" {
		return fmt.Errorf("require %v", FlagEngineImage)
	}
	instanceManagerImage := cmd.String(FlagInstanceManagerImage)
	if instanceManagerImage == "" {
		return fmt.Errorf("require %v", FlagInstanceManagerImage)
	}
	shareManagerImage := cmd.String(FlagShareManagerImage)
	if shareManagerImage == "" {
		return fmt.Errorf("require %v", FlagShareManagerImage)
	}
	backingImageManagerImage := cmd.String(FlagBackingImageManagerImage)
	if backingImageManagerImage == "" {
		return fmt.Errorf("require %v", FlagBackingImageManagerImage)
	}
	supportBundleManagerImage := cmd.String(FlagSupportBundleManagerImage)
	if supportBundleManagerImage == "" {
		return fmt.Errorf("require %v", FlagSupportBundleManagerImage)
	}
	managerImage := cmd.String(FlagManagerImage)
	if managerImage == "" {
		return fmt.Errorf("require %v", FlagManagerImage)
	}
	serviceAccount := cmd.String(FlagServiceAccount)
	if serviceAccount == "" {
		return fmt.Errorf("require %v", FlagServiceAccount)
	}
	kubeconfigPath := cmd.String(FlagKubeConfig)
	apiAuthMode, err := api.ParseAuthMode(cmd.String(FlagAPIAuthMode))
	if err != nil {
		return err
	}

	if err := environmentCheck(); err != nil {
		return errors.Wrap(err, "failed to check environment, please make sure you have iscsiadm/open-iscsi installed on the host")
	}

	currentNodeID, err := util.GetRequiredEnv(types.EnvNodeName)
	if err != nil {
		return fmt.Errorf("failed to detect the node name")
	}

	currentIP, err := util.GetRequiredEnv(types.EnvPodIP)
	if err != nil {
		return fmt.Errorf("failed to detect the node IP")
	}

	ctx := signals.SetupSignalContext()

	logger := logrus.StandardLogger().WithField("node", currentNodeID)

	clients, err := startWebhooksByLeaderElection(ctx, kubeconfigPath, currentNodeID)
	if err != nil {
		return err
	}

	// Leader-elected periodic webhook cert rotation; only the leader writes.
	go webhookcert.RotateLoop(ctx, clients.K8s, clients.Namespace, currentNodeID)

	if err := recoverybackend.StartRecoveryBackend(clients); err != nil {
		return err
	}

	if err := clients.Datastore.AddLabelToManagerPod(currentNodeID, types.GetRecoveryBackendLabel()); err != nil {
		return err
	}

	if err := upgrade.Upgrade(kubeconfigPath, currentNodeID, managerImage, cmd.Bool(FlagUpgradeVersionCheck)); err != nil {
		return err
	}

	proxyConnCounter := util.NewAtomicCounter()

	snapshotConcurrentLimiter := controller.NewSnapshotConcurrentLimiter()

	wsc, err := controller.StartNodeLocalControllers(logger, clients,
		currentNodeID, serviceAccount, managerImage, backingImageManagerImage, shareManagerImage, instanceManagerImage,
		kubeconfigPath, meta.Version, proxyConnCounter, snapshotConcurrentLimiter)
	if err != nil {
		return err
	}

	go monitorGlobalManagerLease(ctx, logger, clients.Datastore)

	m := manager.NewVolumeManager(currentNodeID, clients.Datastore, proxyConnCounter, snapshotConcurrentLimiter)

	metricscollector.InitMetricsCollectorSystem(logger, currentNodeID, clients.Datastore, kubeconfigPath, proxyConnCounter)

	defaultImageSettings := map[types.SettingName]string{
		types.SettingNameDefaultEngineImage:              engineImage,
		types.SettingNameDefaultInstanceManagerImage:     instanceManagerImage,
		types.SettingNameDefaultBackingImageManagerImage: backingImageManagerImage,
		types.SettingNameSupportBundleManagerImage:       supportBundleManagerImage,
	}
	if err := clients.Datastore.UpdateCustomizedSettings(defaultImageSettings); err != nil {
		return err
	}

	if err := clients.Datastore.CreateOrUpdateDefaultBackupTarget(); err != nil {
		return err
	}

	if err := updateRegistrySecretName(m); err != nil {
		return err
	}

	if err := initDaemonNode(clients.Datastore, currentNodeID); err != nil {
		return err
	}

	if err := m.DeployEngineImage(engineImage); err != nil {
		return err
	}

	apiAuth, err := api.NewKubeAuth(apiAuthMode, clients.Namespace, clients.RESTConfig, logger)
	if err != nil {
		return err
	}
	logger.Infof("REST API auth mode is %v", apiAuthMode)
	apiAuth.DelegateForwarding(serviceAccount, types.LonghornAPITokenFile)

	server := api.NewServer(m, wsc, apiAuth)
	router := http.Handler(api.NewRouter(server))
	router = util.FilteredLoggingHandler(os.Stdout, router)
	router = handlers.ProxyHeaders(router)
	// Outside of ProxyHeaders, which replaces the remote address of a request
	// with the X-Forwarded-For value the client sends.
	router = api.WithPeerAddress(router)

	listen := types.GetAPIServerAddressFromIP(currentIP)
	logger.Infof("Listening on %s", listen)

	go func() {
		if err := http.ListenAndServe(listen, router); err != nil {
			logrus.Fatalf("Error longhorn backend server failed: %v", err)
		}
	}()

	go func() {
		debugAddress := "127.0.0.1:6060"
		debugHandler := http.DefaultServeMux
		logger.Infof("Debug Server listening on %s", debugAddress)
		if err := http.ListenAndServe(debugAddress, debugHandler); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.WithError(err).Error("Failed to start debug server")
		}
	}()

	go apiAuth.RunDecisionSummaries(ctx)

	<-ctx.Done()
	apiAuth.FlushDecisionSummaries()
	return nil
}

func environmentCheck() error {
	// Here we only check if the necessary tool the iscsiadm is installed when Longhorn starts up.
	// Others tools and settings like kernel versions, multipathd, nfs client, etc. are checked in the node controller (every 30 sec).
	namespaces := []lhtypes.Namespace{lhtypes.NamespaceMnt, lhtypes.NamespaceNet}
	nsexec, err := lhns.NewNamespaceExecutor(iscsiutil.ISCSIdProcess, lhtypes.HostProcDirectory, namespaces)
	if err != nil {
		return err
	}

	return iscsi.CheckForInitiatorExistence(nsexec)
}

func updateRegistrySecretName(m *manager.VolumeManager) error {
	settingRegistrySecret, err := m.GetSetting(types.SettingNameRegistrySecret)
	if err != nil {
		return err
	}
	managerDaemonSet, err := m.GetDaemonSetRO(types.LonghornManagerDaemonSetName)
	if err != nil {
		return err
	}
	registrySecretName := ""
	if len(managerDaemonSet.Spec.Template.Spec.ImagePullSecrets) > 0 {
		registrySecretName = managerDaemonSet.Spec.Template.Spec.ImagePullSecrets[0].Name
	}
	if settingRegistrySecret.Value != registrySecretName {
		settingRegistrySecret.Value = registrySecretName
		if _, err := m.CreateOrUpdateSetting(settingRegistrySecret); err != nil {
			return err
		}
	}
	return nil
}

func initDaemonNode(ds *datastore.DataStore, nodeName string) error {
	if _, err := ds.GetNode(nodeName); err != nil {
		// init default disk on node when starting longhorn-manager
		if datastore.ErrorIsNotFound(err) {
			if _, err = ds.CreateDefaultNode(nodeName); err != nil {
				return err
			}
		}
		return err
	}
	return nil
}

const (
	globalManagerLeaseCheckInterval  = 30 * time.Second
	globalManagerLeaseStaleThreshold = time.Minute
	globalManagerLeaseAbsenceGrace   = 10 * time.Minute
	globalManagerLeaseWarnInterval   = 5 * time.Minute
)

// monitorGlobalManagerLease warns when the longhorn-global-manager Lease is
// missing, released without a successor, or no longer changing — the
// controllers it hosts are then paused cluster-wide, which nothing else
// surfaces in the manager logs. Staleness is judged by locally-observed
// record changes rather than by comparing the leader-written RenewTime with
// this node's clock (clock skew); a released Lease also carries a fresh
// RenewTime, so an empty holder is tracked separately. The absence grace
// keeps install and upgrade windows quiet, and the staleness threshold stays
// well above the lease duration so normal failovers do not warn. Reads only
// the informer cache.
func monitorGlobalManagerLease(ctx context.Context, logger logrus.FieldLogger, ds *datastore.DataStore) {
	log := logger.WithField("monitor", "globalManagerLease")
	startTime := time.Now()

	var lastWarnedAt time.Time
	warn := func(reason string) {
		if time.Since(lastWarnedAt) < globalManagerLeaseWarnInterval {
			return
		}
		lastWarnedAt = time.Now()
		log.Warnf("Lease %v %v; volume KubernetesStatus sync and remount-triggered pod deletion are paused cluster-wide while volume I/O keeps working; check the %v Deployment",
			types.LonghornGlobalManagerName, reason, types.LonghornGlobalManagerName)
	}

	// Lease state as observed by this node, with local observation times.
	var (
		observed         bool
		lastHolder       string
		lastRenewTime    time.Time
		lastChangeSeenAt time.Time
		emptyHolderSince time.Time
	)

	check := func() string {
		lease, err := ds.GetLeaseRO(types.LonghornGlobalManagerName)
		if datastore.ErrorIsNotFound(err) {
			observed = false
			emptyHolderSince = time.Time{}
			if time.Since(startTime) > globalManagerLeaseAbsenceGrace {
				return "is not found"
			}
			return ""
		}
		if err != nil {
			log.WithError(err).Debug("Failed to check the global-manager lease")
			return ""
		}
		if lease.Spec.RenewTime == nil {
			if time.Since(startTime) > globalManagerLeaseAbsenceGrace {
				return "has never been acquired"
			}
			return ""
		}

		holder := ""
		if lease.Spec.HolderIdentity != nil {
			holder = *lease.Spec.HolderIdentity
		}
		if !observed || holder != lastHolder || !lease.Spec.RenewTime.Time.Equal(lastRenewTime) {
			observed = true
			lastHolder = holder
			lastRenewTime = lease.Spec.RenewTime.Time
			lastChangeSeenAt = time.Now()
		}

		if holder == "" {
			if emptyHolderSince.IsZero() {
				emptyHolderSince = time.Now()
			}
			if time.Since(emptyHolderSince) > globalManagerLeaseStaleThreshold {
				return fmt.Sprintf("has been released and not re-acquired for at least %v",
					time.Since(emptyHolderSince).Truncate(time.Second))
			}
			return ""
		}
		emptyHolderSince = time.Time{}

		if time.Since(lastChangeSeenAt) > globalManagerLeaseStaleThreshold {
			return fmt.Sprintf("has not been renewed for at least %v (holder %q)",
				time.Since(lastChangeSeenAt).Truncate(time.Second), holder)
		}
		return ""
	}

	ticker := time.NewTicker(globalManagerLeaseCheckInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if reason := check(); reason != "" {
			warn(reason)
		}
	}
}
