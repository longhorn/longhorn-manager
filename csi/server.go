/*
This file is copied then modified from
    https://github.com/kubernetes-csi/csi-driver-host-path/blob/master/pkg/hostpath/server.go
*/

/*
Copyright 2019 The Kubernetes Authors.
Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at
    http://www.apache.org/licenses/LICENSE-2.0
Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package csi

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"strings"
	"sync"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/kubernetes-csi/csi-lib-utils/protosanitizer"
	"github.com/sirupsen/logrus"
	"google.golang.org/grpc"
)

type ServerOption func(*NonBlockingGRPCServer)

// WithSocketGroup gives group gid read-write access to the server's unix
// socket. Without it, the socket keeps the owner and mode it is created with.
func WithSocketGroup(gid int) ServerOption {
	return func(s *NonBlockingGRPCServer) {
		s.socketGroupID = &gid
	}
}

// NewNonBlockingGRPCServer creates the gRPC server up front, so Stop and
// ForceStop are safe to call from another goroutine once it returns.
func NewNonBlockingGRPCServer(opts ...ServerOption) *NonBlockingGRPCServer {
	s := &NonBlockingGRPCServer{
		server: grpc.NewServer(grpc.UnaryInterceptor(logGRPC)),
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

type NonBlockingGRPCServer struct {
	wg            sync.WaitGroup
	server        *grpc.Server
	socketGroupID *int
}

func (s *NonBlockingGRPCServer) Start(endpoint string, ids csi.IdentityServer, cs csi.ControllerServer, ns csi.NodeServer, gcs *GroupControllerServer) {

	s.wg.Add(1)

	go s.serve(endpoint, ids, cs, ns, gcs)

}

func (s *NonBlockingGRPCServer) Wait() {
	s.wg.Wait()
}

func (s *NonBlockingGRPCServer) Stop() {
	s.server.GracefulStop()
}

func (s *NonBlockingGRPCServer) ForceStop() {
	s.server.Stop()
}

func (s *NonBlockingGRPCServer) serve(endpoint string, ids csi.IdentityServer, cs csi.ControllerServer, ns csi.NodeServer, gcs *GroupControllerServer) {
	defer s.wg.Done()

	proto, addr, err := parseEndpoint(endpoint)
	if err != nil {
		logrus.Fatal(err.Error())
	}

	if proto == "unix" {
		addr = "/" + addr
		if err := os.Remove(addr); err != nil && !os.IsNotExist(err) {
			logrus.Fatalf("Failed to remove %s, error: %s", addr, err.Error())
		}
	}

	listener, err := net.Listen(proto, addr)
	if err != nil {
		logrus.Fatalf("Failed to listen: %v", err)
	}

	if proto == "unix" && s.socketGroupID != nil {
		if err := grantSocketAccess(addr, *s.socketGroupID); err != nil {
			logrus.WithError(err).Fatalf("Failed to grant group %v access to %s", *s.socketGroupID, addr)
		}
	}

	server := s.server

	if ids != nil {
		csi.RegisterIdentityServer(server, ids)
	}
	if cs != nil {
		csi.RegisterControllerServer(server, cs)
	}
	if ns != nil {
		csi.RegisterNodeServer(server, ns)
	}
	if gcs != nil {
		csi.RegisterGroupControllerServer(server, gcs)
	}

	logrus.Infof("Listening for connections on address: %#v", listener.Addr())

	err = server.Serve(listener)
	if err != nil {
		log.Println(err)
	}

}

// grantSocketAccess limits the socket to read-write for its owner and group
// gid. Connecting to a unix socket needs write permission. Changing the group
// first means the creator's group never has write access.
func grantSocketAccess(path string, gid int) error {
	if err := os.Chown(path, -1, gid); err != nil {
		return err
	}
	return os.Chmod(path, 0660)
}

func parseEndpoint(ep string) (string, string, error) {
	if strings.HasPrefix(strings.ToLower(ep), "unix://") || strings.HasPrefix(strings.ToLower(ep), "tcp://") {
		s := strings.SplitN(ep, "://", 2)
		if s[1] != "" {
			return s[0], s[1], nil
		}
	}
	return "", "", fmt.Errorf("invalid endpoint: %v", ep)
}

func logGRPC(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
	log := logrus.StandardLogger()

	cut := strings.LastIndex(info.FullMethod, "/") + 1
	method := info.FullMethod[cut:]
	logLevel := logrus.InfoLevel
	switch method {
	case "NodeGetCapabilities", "NodeGetVolumeStats", "Probe":
		logLevel = logrus.TraceLevel
	}

	log.Logf(logLevel, "%s: req: %+v", method, protosanitizer.StripSecrets(req))
	resp, err := handler(ctx, req)
	if err != nil {
		if logLevel == logrus.TraceLevel {
			log.Errorf("%s: req: %+v err: %v", method, protosanitizer.StripSecrets(req), err)
		} else {
			log.Errorf("%s: err: %v", method, err)
		}
	} else {
		log.Logf(logLevel, "%s: rsp: %+v", method, protosanitizer.StripSecrets(resp))
	}
	return resp, err
}
