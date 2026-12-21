/*
Copyright 2025 The Kubernetes Authors.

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

package servicegateway

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clientset "k8s.io/client-go/kubernetes"

	"sigs.k8s.io/cloud-provider-azure/pkg/consts"
	"sigs.k8s.io/cloud-provider-azure/tests/e2e/utils"
)

func scaledEgressNATsReady(identities []string, want6 int) error {
	url := armURL(fmt.Sprintf("/subscriptions/%s/resourceGroups/%s/providers/Microsoft.Network/natGateways", subscriptionID, resourceGroupName))
	states := make(map[string]egressIdleGatewayState, len(identities))
	for url != "" {
		out, err := runAz("rest", "--method", "get", "--url", url, "--query", "{Next:nextLink,Items:value[]."+egressGatewayQuery+"}", "-o", "json")
		if err != nil {
			return fmt.Errorf("listing managed NAT Gateways: %w", err)
		}
		var page struct {
			Next  string
			Items []egressIdleGatewayState
		}
		if err := json.Unmarshal(out, &page); err != nil {
			return err
		}
		for _, state := range page.Items {
			state.IPv4 = canonicalEgressPublicIPIDs(state.IPv4)
			state.IPv6 = canonicalEgressPublicIPIDs(state.IPv6)
			states[strings.ToLower(state.ID)] = state
		}
		url = page.Next
	}
	for _, identity := range identities {
		id := byoNATGatewayARMID(resourceGroupName, outboundServiceName(identity))
		state, found := states[strings.ToLower(id)]
		if !found || !strings.EqualFold(state.State, "Succeeded") || state.ETag == "" {
			return fmt.Errorf("NAT Gateway %s is not ready", id)
		}
		if err := managedCountStateErr(state, managedEgressPIPID(identity), 3, want6, 12); err != nil {
			return err
		}
	}
	return nil
}

var _ = Describe("Container Load Balancer Outbound Performance Test", Label(slbTestLabel, "outbound-performance"), func() {
	basename := "slb-outbound-perf"

	var (
		cs clientset.Interface
		ns *v1.Namespace
	)

	BeforeEach(func() {
		var err error
		cs, err = utils.CreateKubeClientSet()
		Expect(err).NotTo(HaveOccurred())

		ns, err = utils.CreateTestingNamespace(basename, cs)
		Expect(err).NotTo(HaveOccurred())
	})

	// Cleanup must run here rather than at the end of the It body: these specs create up to 50 NAT
	// gateways / 100 egress pods in the one ServiceGateway resource that every spec in the suite
	// shares, so a failure part way through would otherwise leave them registered and turn the
	// next spec's cleanup assertion (which requires only the default outbound service to remain)
	// red as well.
	AfterEach(func() {
		if cs != nil && ns != nil {
			By("Deleting the test namespace")
			if err := utils.DeleteNamespace(cs, ns.Name); err != nil {
				// Egress pods are finalizer-gated on NAT Gateway teardown, so at this scale the
				// namespace regularly outlives its client-side timeout; the Azure-side wait below
				// is the real assertion.
				utils.Logf("WARNING: namespace deletion did not complete in time: %v", err)
			}

			By("Waiting for Azure cleanup")
			eventuallyAzureCleanup(15 * time.Minute)
		}
		cs = nil
		ns = nil
	})

	// Test 1: Scale test for multiple egress services (NAT Gateways)
	// Creates N egress services (1 pod each with unique egress label)
	// Each egress service creates a separate NAT Gateway in Azure
	It("should create and delete 50 egress services (NAT Gateways) at scale", NodeTimeout(2*time.Hour), Label("egress-scale"), func(ctx SpecContext) {
		const (
			numEgressServices = 50
			targetPort        = 8080
		)

		utils.Logf("\n" + strings.Repeat("=", 80))
		utils.Logf("OUTBOUND PERFORMANCE TEST: %d EGRESS SERVICES (NAT GATEWAYS)", numEgressServices)
		utils.Logf(strings.Repeat("=", 80))
		utils.Logf("Test started at: %s", time.Now().Format(time.RFC3339))

		// Track egress services
		egressNames := make([]string, numEgressServices)
		for i := 0; i < numEgressServices; i++ {
			egressNames[i] = fmt.Sprintf("egress-%d", i)
		}

		// ============================================
		// PHASE 1: CREATE ALL PODS WITH EGRESS LABELS IN PARALLEL
		// ============================================
		utils.Logf("\n--- PHASE 1: Creating %d pods with unique egress labels ---", numEgressServices)
		createStart := time.Now()

		var wg sync.WaitGroup
		var createErrors int32
		var createMutex sync.Mutex

		for i := 0; i < numEgressServices; i++ {
			wg.Add(1)
			go func(index int) {
				defer wg.Done()

				egressName := egressNames[index]
				podName := fmt.Sprintf("egress-pod-%d", index)

				pod := &v1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:        podName,
						Namespace:   ns.Name,
						Annotations: map[string]string{consts.PodAnnotationServiceEgressGatewayPublicIPCount: "3", egressIdleTimeoutAnnotation: "12"},
						Labels: map[string]string{
							egressLabel: egressName,
						},
					},
					Spec: v1.PodSpec{
						Containers: []v1.Container{
							{
								Name:            "test-app",
								Image:           utils.AgnhostImage,
								ImagePullPolicy: v1.PullIfNotPresent,
								Args:            []string{"netexec", fmt.Sprintf("--http-port=%d", targetPort)},
							},
						},
					},
				}

				_, err := cs.CoreV1().Pods(ns.Name).Create(context.TODO(), pod, metav1.CreateOptions{})
				if err != nil {
					createMutex.Lock()
					createErrors++
					createMutex.Unlock()
					utils.Logf("ERROR creating pod-%d: %v", index, err)
				}
			}(i)
		}
		wg.Wait()

		k8sCreateDuration := time.Since(createStart)
		utils.Logf("✓ K8s API calls completed in %v (%d pods created, %d errors)",
			k8sCreateDuration, numEgressServices-int(createErrors), createErrors)

		// Wait for pods to be ready
		utils.Logf("  Waiting for pods to be ready...")
		err := utils.WaitPodsToBeReady(cs, ns.Name)
		Expect(err).NotTo(HaveOccurred())
		utils.Logf("✓ All pods are ready")

		// ============================================
		// PHASE 2: WAIT FOR ALL NAT GATEWAYS TO BE PROVISIONED
		// ============================================
		utils.Logf("\n--- PHASE 2: Waiting for %d NAT Gateways in Azure ---", numEgressServices)
		provisionStart := time.Now()

		want6 := 0
		if clusterHasIPv6Node(cs) {
			want6 = 1
		}
		Eventually(func() error {
			sg, err := queryServiceGatewayServices()
			if err != nil {
				return err
			}
			registered := make(map[string]string)
			for _, svc := range sg.Value {
				if svc.Properties.ServiceType == "Outbound" {
					registered[svc.Name] = svc.Properties.PublicNatGatewayID
				}
			}
			for _, name := range egressNames {
				service := outboundServiceName(name)
				if !strings.EqualFold(registered[service], byoNATGatewayARMID(resourceGroupName, service)) {
					return fmt.Errorf("waiting for managed registration of %s", service)
				}
			}
			pods, err := cs.CoreV1().Pods(ns.Name).List(ctx, metav1.ListOptions{LabelSelector: egressLabel})
			if err != nil {
				return err
			}
			if len(pods.Items) != numEgressServices {
				return fmt.Errorf("got %d pods, want %d", len(pods.Items), numEgressServices)
			}
			locations, err := queryServiceGatewayAddressLocations()
			if err != nil {
				return err
			}
			seen := make(map[string]bool, numEgressServices)
			for _, pod := range pods.Items {
				name := outboundServiceName(pod.Labels[egressLabel])
				if seen[name] || registered[name] == "" || pod.DeletionTimestamp != nil ||
					(pod.Status.Phase != v1.PodRunning && pod.Status.Phase != v1.PodPending) {
					return fmt.Errorf("expected one active pod for %s", name)
				}
				seen[name] = true
				want, err := egressPodIPSet([]v1.Pod{pod})
				if err != nil {
					return fmt.Errorf("reading addresses for %s: %w", name, err)
				}
				if len(want) == 0 {
					return fmt.Errorf("no eligible addresses for %s", name)
				}
				got, err := registeredAddressesIn(locations.Value, name)
				if err != nil {
					return err
				}
				if err := registeredAddressSetsMatchErr(name, got, want); err != nil {
					return err
				}
			}
			return scaledEgressNATsReady(egressNames, want6)
		}, 30*time.Minute, 10*time.Second).Should(Succeed(),
			"all NAT Gateways should be provisioned in Azure")

		totalCreateDuration := time.Since(createStart)
		azureProvisionDuration := time.Since(provisionStart)
		utils.Logf("✓ ALL %d NAT GATEWAYS PROVISIONED", numEgressServices)
		utils.Logf("  Total creation time: %v", totalCreateDuration)
		utils.Logf("  Azure provisioning time: %v", azureProvisionDuration)

		// ============================================
		// PHASE 3: VERIFY ALL PODS HAVE FINALIZERS
		// ============================================
		utils.Logf("\n--- PHASE 3: Verifying pod finalizers ---")

		podsWithFinalizer := 0
		for i := 0; i < numEgressServices; i++ {
			pod, err := cs.CoreV1().Pods(ns.Name).Get(context.TODO(), fmt.Sprintf("egress-pod-%d", i), metav1.GetOptions{})
			if err != nil {
				continue
			}
			for _, f := range pod.Finalizers {
				if f == serviceGatewayPodFinalizer {
					podsWithFinalizer++
					break
				}
			}
		}
		utils.Logf("✓ %d/%d pods have ServiceGateway finalizer", podsWithFinalizer, numEgressServices)

		// ============================================
		// PHASE 4: DELETE ALL PODS IN PARALLEL
		// ============================================
		utils.Logf("\n--- PHASE 4: Deleting %d pods ---", numEgressServices)
		deleteStart := time.Now()

		var deleteWg sync.WaitGroup
		for i := 0; i < numEgressServices; i++ {
			deleteWg.Add(1)
			go func(index int) {
				defer deleteWg.Done()
				cs.CoreV1().Pods(ns.Name).Delete(context.TODO(), fmt.Sprintf("egress-pod-%d", index), metav1.DeleteOptions{})
			}(i)
		}
		deleteWg.Wait()

		k8sDeleteDuration := time.Since(deleteStart)
		utils.Logf("✓ K8s delete calls completed in %v", k8sDeleteDuration)

		// ============================================
		// PHASE 5: WAIT FOR ALL PODS TO BE GONE
		// ============================================
		utils.Logf("\n--- PHASE 5: Waiting for pods to disappear from K8s ---")

		Eventually(func() error {
			remaining := 0
			for i := 0; i < numEgressServices; i++ {
				_, err := cs.CoreV1().Pods(ns.Name).Get(context.TODO(), fmt.Sprintf("egress-pod-%d", i), metav1.GetOptions{})
				if !errors.IsNotFound(err) {
					remaining++
				}
			}

			if remaining > 0 && remaining <= 10 {
				utils.Logf("  Remaining pods: %d (last pods waiting for NAT Gateway cleanup)", remaining)
			} else {
				utils.Logf("  Remaining pods: %d", remaining)
			}

			if remaining == 0 {
				return nil
			}
			return fmt.Errorf("%d pod(s) still exist", remaining)
		}, 20*time.Minute, 10*time.Second).Should(Succeed(),
			"all egress pods should be deleted from K8s")

		utils.Logf("✓ ALL %d PODS DELETED", numEgressServices)

		// ============================================
		// PHASE 6: VERIFY NAT GATEWAYS ARE CLEANED UP
		// ============================================
		utils.Logf("\n--- PHASE 6: Verifying NAT Gateway cleanup ---")

		Eventually(func() error {
			return natGatewayCleanupErr(egressNames)
		}, 25*time.Minute, 10*time.Second).Should(Succeed(),
			"all NAT Gateways should be cleaned up")

		azureCleanupDuration := time.Since(deleteStart)
		utils.Logf("✓ All NAT Gateways cleaned up")

		// ============================================
		// FINAL SUMMARY
		// ============================================
		utils.Logf("\n" + strings.Repeat("=", 80))
		utils.Logf("OUTBOUND PERFORMANCE TEST RESULTS - %d EGRESS SERVICES", numEgressServices)
		utils.Logf(strings.Repeat("=", 80))
		utils.Logf("")
		utils.Logf("CREATION:")
		utils.Logf("  Total (K8s create → NAT Gateway ready):  %v", totalCreateDuration)
		utils.Logf("  Azure provisioning only:                  %v", azureProvisionDuration)
		utils.Logf("  Creation rate: %.2f NAT Gateways/second", float64(numEgressServices)/totalCreateDuration.Seconds())
		utils.Logf("")
		utils.Logf("DELETION:")
		utils.Logf("  Total (K8s delete → NAT Gateway gone):   %v", azureCleanupDuration)
		utils.Logf("  Deletion rate: %.2f NAT Gateways/second", float64(numEgressServices)/azureCleanupDuration.Seconds())
		utils.Logf(strings.Repeat("=", 80))

		// Cleanup namespace
		utils.DeleteNamespace(cs, ns.Name)

		Expect(totalCreateDuration).To(BeNumerically("<", 30*time.Minute), "NAT Gateway creation should complete within 30 minutes")
		Expect(azureCleanupDuration).To(BeNumerically("<", 25*time.Minute), "NAT Gateway deletion should complete within 25 minutes")
	})

	// Test 2: Pod scale test within a single egress service
	// Creates 1 egress service with N pods to test address location registration
	It("should handle 100 pods in a single egress service", NodeTimeout(1*time.Hour), Label("pod-scale"), func(ctx SpecContext) {
		const (
			numPods    = 100
			targetPort = 8080
		)

		// Use namespace name as egress name to avoid conflicts
		egressName := ns.Name

		utils.Logf("\n" + strings.Repeat("=", 80))
		utils.Logf("OUTBOUND POD SCALE TEST: %d PODS IN SINGLE EGRESS", numPods)
		utils.Logf(strings.Repeat("=", 80))
		utils.Logf("Test started at: %s", time.Now().Format(time.RFC3339))
		utils.Logf("Egress name: %s", egressName)

		// ============================================
		// PHASE 1: CREATE ALL PODS IN PARALLEL
		// ============================================
		utils.Logf("\n--- PHASE 1: Creating %d pods with egress label '%s' ---", numPods, egressName)
		createStart := time.Now()

		var wg sync.WaitGroup
		var createErrors int32
		var createMutex sync.Mutex

		for i := 0; i < numPods; i++ {
			wg.Add(1)
			go func(index int) {
				defer wg.Done()

				podName := fmt.Sprintf("scale-pod-%d", index)

				pod := &v1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:        podName,
						Namespace:   ns.Name,
						Annotations: map[string]string{consts.PodAnnotationServiceEgressGatewayPublicIPCount: "3", egressIdleTimeoutAnnotation: "12"},
						Labels: map[string]string{
							egressLabel: egressName,
						},
					},
					Spec: v1.PodSpec{
						Containers: []v1.Container{
							{
								Name:            "test-app",
								Image:           utils.AgnhostImage,
								ImagePullPolicy: v1.PullIfNotPresent,
								Args:            []string{"netexec", fmt.Sprintf("--http-port=%d", targetPort)},
							},
						},
					},
				}

				_, err := cs.CoreV1().Pods(ns.Name).Create(context.TODO(), pod, metav1.CreateOptions{})
				if err != nil {
					createMutex.Lock()
					createErrors++
					createMutex.Unlock()
					utils.Logf("ERROR creating pod-%d: %v", index, err)
				}
			}(i)
		}
		wg.Wait()

		k8sCreateDuration := time.Since(createStart)
		utils.Logf("✓ K8s API calls completed in %v (%d pods created, %d errors)",
			k8sCreateDuration, numPods-int(createErrors), createErrors)

		// Wait for pods to be ready
		utils.Logf("  Waiting for pods to be ready...")
		err := utils.WaitPodsToBeReady(cs, ns.Name)
		Expect(err).NotTo(HaveOccurred())
		podsReadyDuration := time.Since(createStart)
		utils.Logf("✓ All pods are ready in %v", podsReadyDuration)

		// ============================================
		// PHASE 2: WAIT FOR NAT GATEWAY AND ADDRESS LOCATIONS
		// ============================================
		utils.Logf("\n--- PHASE 2: Waiting for NAT Gateway and address registration ---")
		provisionStart := time.Now()

		want6 := 0
		if clusterHasIPv6Node(cs) {
			want6 = 1
		}
		var addressCount int
		Eventually(func() error {
			if err := egressPodsRegisteredErr(cs, ns.Name, egressName, numPods); err != nil {
				return err
			}
			id := byoNATGatewayARMID(resourceGroupName, outboundServiceName(egressName))
			state, err := readRegisteredEgressGateway(cs, ns.Name, egressName, id)
			if err != nil {
				return err
			}
			if err := managedCountStateErr(state, managedEgressPIPID(egressName), 3, want6, 12); err != nil {
				return err
			}
			addressCount, err = countRegisteredEndpoints(outboundServiceName(egressName))
			return err
		}, 10*time.Minute, 10*time.Second).Should(Succeed(),
			"NAT Gateway and pod addresses should be registered")

		totalCreateDuration := time.Since(createStart)
		azureProvisionDuration := time.Since(provisionStart)
		utils.Logf("✓ NAT Gateway ready, %d addresses registered", addressCount)
		utils.Logf("  Total setup time: %v", totalCreateDuration)
		utils.Logf("  Azure registration time: %v", azureProvisionDuration)

		// ============================================
		// PHASE 3: VERIFY ALL PODS HAVE FINALIZERS
		// ============================================
		utils.Logf("\n--- PHASE 3: Verifying pod finalizers ---")

		podsWithFinalizer := 0
		for i := 0; i < numPods; i++ {
			pod, err := cs.CoreV1().Pods(ns.Name).Get(context.TODO(), fmt.Sprintf("scale-pod-%d", i), metav1.GetOptions{})
			if err != nil {
				continue
			}
			for _, f := range pod.Finalizers {
				if f == serviceGatewayPodFinalizer {
					podsWithFinalizer++
					break
				}
			}
		}
		utils.Logf("✓ %d/%d pods have ServiceGateway finalizer", podsWithFinalizer, numPods)

		// ============================================
		// PHASE 4: DELETE ALL PODS IN PARALLEL
		// ============================================
		utils.Logf("\n--- PHASE 4: Deleting %d pods ---", numPods)
		deleteStart := time.Now()

		var deleteWg sync.WaitGroup
		for i := 0; i < numPods; i++ {
			deleteWg.Add(1)
			go func(index int) {
				defer deleteWg.Done()
				cs.CoreV1().Pods(ns.Name).Delete(context.TODO(), fmt.Sprintf("scale-pod-%d", index), metav1.DeleteOptions{})
			}(i)
		}
		deleteWg.Wait()

		k8sDeleteDuration := time.Since(deleteStart)
		utils.Logf("✓ K8s delete calls completed in %v", k8sDeleteDuration)

		// ============================================
		// PHASE 5: WAIT FOR ALL PODS TO BE GONE
		// ============================================
		utils.Logf("\n--- PHASE 5: Waiting for pods to disappear ---")

		Eventually(func() error {
			remaining := 0
			for i := 0; i < numPods; i++ {
				_, err := cs.CoreV1().Pods(ns.Name).Get(context.TODO(), fmt.Sprintf("scale-pod-%d", i), metav1.GetOptions{})
				if !errors.IsNotFound(err) {
					remaining++
				}
			}

			if remaining > 0 && remaining <= 5 {
				utils.Logf("  Remaining pods: %d (last pods waiting for NAT Gateway cleanup)", remaining)
			} else if remaining > 0 {
				utils.Logf("  Remaining pods: %d", remaining)
			}

			if remaining == 0 {
				return nil
			}
			return fmt.Errorf("%d pod(s) still exist", remaining)
		}, 15*time.Minute, 10*time.Second).Should(Succeed(),
			"all scale pods should be deleted from K8s")

		totalDeleteDuration := time.Since(deleteStart)
		utils.Logf("✓ ALL %d PODS DELETED IN: %v", numPods, totalDeleteDuration)

		// ============================================
		// PHASE 6: VERIFY NAT GATEWAY IS CLEANED UP
		// ============================================
		utils.Logf("\n--- PHASE 6: Verifying NAT Gateway cleanup ---")

		Eventually(func() error {
			if err := natGatewayCleanupErr([]string{egressName}); err != nil {
				utils.Logf("  NAT Gateway '%s' still exists, waiting...", egressName)
				return err
			}
			utils.Logf("✓ NAT Gateway '%s' cleaned up", egressName)
			return nil
		}, 20*time.Minute, 10*time.Second).Should(Succeed(),
			"NAT Gateway should be cleaned up")

		azureCleanupDuration := time.Since(deleteStart)

		// ============================================
		// FINAL SUMMARY
		// ============================================
		utils.Logf("\n" + strings.Repeat("=", 80))
		utils.Logf("OUTBOUND POD SCALE TEST RESULTS - %d PODS", numPods)
		utils.Logf(strings.Repeat("=", 80))
		utils.Logf("")
		utils.Logf("CREATION:")
		utils.Logf("  Total (K8s create → All registered):     %v", totalCreateDuration)
		utils.Logf("  Pods ready time:                          %v", podsReadyDuration)
		utils.Logf("  Address registration rate: %.2f pods/second", float64(numPods)/totalCreateDuration.Seconds())
		utils.Logf("")
		utils.Logf("DELETION:")
		utils.Logf("  Total (K8s delete → NAT Gateway gone):   %v", azureCleanupDuration)
		utils.Logf("  Pod deletion rate: %.2f pods/second", float64(numPods)/totalDeleteDuration.Seconds())
		utils.Logf(strings.Repeat("=", 80))

		// Cleanup namespace
		utils.DeleteNamespace(cs, ns.Name)

		Expect(totalCreateDuration).To(BeNumerically("<", 15*time.Minute), "Pod registration should complete within 15 minutes")
		Expect(azureCleanupDuration).To(BeNumerically("<", 20*time.Minute), "Cleanup should complete within 20 minutes")
	})
})
