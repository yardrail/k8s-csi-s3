/*
Copyright 2017 The Kubernetes Authors.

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

package main

import (
	"flag"
	"log"
	"os"

	"github.com/golang/glog"

	"github.com/yandex-cloud/k8s-csi-s3/pkg/driver"
	"github.com/yandex-cloud/k8s-csi-s3/pkg/metrics"
	"github.com/yandex-cloud/k8s-csi-s3/pkg/mounter"
)

func init() {
	flag.Set("logtostderr", "true")
}

var (
	endpoint = flag.String("endpoint", "unix://tmp/csi.sock", "CSI endpoint")
	nodeID   = flag.String("nodeid", "", "node id")
	// metricsAddress is off by default: an empty address serves no metrics.
	metricsAddress = flag.String("metrics-address", os.Getenv("METRICS_ADDRESS"),
		"address (e.g. :9810) to serve Prometheus metrics on at /metrics; empty disables (env METRICS_ADDRESS)")
	unitWaitSignals = flag.Bool("unit-wait-signals", true,
		"learn that a mounter unit stopped from systemd signals (default, recommended); false is a fallback that lists the units every 500 ms")
)

func main() {
	flag.Parse()
	mounter.SetUnitWaitSignals(*unitWaitSignals)

	if *metricsAddress != "" {
		go func() {
			if err := metrics.Serve(*metricsAddress); err != nil {
				glog.Errorf("Metrics server on %s stopped: %v", *metricsAddress, err)
			}
		}()
	}

	// Recorded whether or not they are served, like the other metrics.
	mounter.SetSystemdObserver(metrics.Default)

	driver, err := driver.New(*nodeID, *endpoint)
	if err != nil {
		log.Fatal(err)
	}
	driver.Run()
	os.Exit(0)
}
