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
	"errors"
	"fmt"
	"maps"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	autoscalingv1 "k8s.io/api/autoscaling/v1"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/wait"
	clientset "k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"sigs.k8s.io/cloud-provider-azure/pkg/consts"
	"sigs.k8s.io/cloud-provider-azure/tests/e2e/utils"
)

const (
	// egressLabel is the label key used to designate pods for outbound NAT gateway
	egressLabel = "kubernetes.azure.com/service-egress-gateway"

	byoNATGatewayResourceGroupAnnotation = "kubernetes.azure.com/service-egress-gateway-resource-group"
	egressIdleTimeoutAnnotation          = "kubernetes.azure.com/service-egress-gateway-idle-timeout"
)

var _ = Describe("Container Load Balancer Outbound (NAT Gateway)", Label(slbTestLabel), func() {
	basename := "slb-outbound-test"

	var (
		cs      clientset.Interface
		ns      *v1.Namespace
		restart outboundCCMRestart
	)

	BeforeEach(func() {
		restart = outboundCCMRestart{}
		var err error
		cs, err = utils.CreateKubeClientSet()
		Expect(err).NotTo(HaveOccurred())

		ns, err = utils.CreateTestingNamespace(basename, cs)
		Expect(err).NotTo(HaveOccurred())
	})

	AfterEach(func() {
		// DeferCleanup runs too late: namespace deletion needs a running CCM.
		restoreErr := restart.restore(context.Background())
		if cs != nil && ns != nil {
			err := utils.DeleteNamespace(cs, ns.Name)
			Expect(errors.Join(restoreErr, err)).NotTo(HaveOccurred())

			By("Waiting for Azure cleanup to complete (egress gateway cleanup is slower)")
			eventuallyAzureCleanup(6 * time.Minute)

			By("Verifying Service Gateway cleanup")
			verifyServiceGatewayCleanup()

			By("Verifying Address Locations cleanup")
			verifyAddressLocationsCleanup()

			// Note: NAT Gateway cleanup verification is done per-test since egress names vary
		}

		cs = nil
		ns = nil
	})

	Context("idle-timeout configuration by pod consensus", Label("SLB-EgressIdleTimeout"), func() {
		waitForManaged := func(identity, natID string) {
			eventuallyManagedRegistered(cs, ns.Name, identity, natID)
			Eventually(func() string {
				return strings.ToLower(byoNATGatewayLink(natID))
			}, time.Minute, defaultPollInterval).Should(Equal(strings.ToLower(serviceGatewayResourceID())))
		}
		startManagedWithUIDs := func(identity string, count int, annotations map[string]string, wanted int32) (string, egressIdleGatewayState, []types.UID) {
			natID := byoNATGatewayARMID(resourceGroupName, outboundServiceName(identity))
			pipID := fmt.Sprintf("/subscriptions/%s/resourceGroups/%s/providers/Microsoft.Network/publicIPAddresses/%s",
				subscriptionID, resourceGroupName, PublicIPNameForEgress(identity))
			resources := []string{natID, pipID, pipID + "-v6"}
			DeferCleanup(func() { eventuallyResourcesDeleted(resources...) })
			uids := createEgressPodsWith(cs, ns.Name, identity, 0, count, annotations)
			Expect(utils.WaitPodsToBeReady(cs, ns.Name)).To(Succeed())
			waitForManaged(identity, natID)
			baseline := eventuallyEgressIdleTimeout(natID, wanted)
			Expect(managedEgressAttachmentsErr(baseline, pipID, clusterHasIPv6Node(cs))).To(Succeed())
			return natID, baseline, uids
		}
		startManaged := func(identity string, count int, annotations map[string]string, wanted int32) (string, egressIdleGatewayState) {
			natID, baseline, _ := startManagedWithUIDs(identity, count, annotations, wanted)
			return natID, baseline
		}

		It("should create with defaults and normalize equivalent votes including the timeout boundaries", func() {
			identity := "idle-default-" + ns.Name[len(ns.Name)-5:]
			natID, baseline := startManaged(identity, 3, nil, 4)
			for i, value := range []string{"4", "04", " 4 "} {
				patchEgressIdleTimeout(cs, ns.Name, egressPodName(identity, i), &value)
			}
			Consistently(func() (egressIdleGatewayState, error) {
				return readEgressIdleGateway(natID)
			}, 30*time.Second, defaultPollInterval).Should(Equal(baseline), "equivalent default votes must not rewrite the NAT Gateway")
			Expect(namespaceEventAbsentErr(cs, ns.Name, "InvalidEgressConfig")).To(Succeed())
			Expect(namespaceEventAbsentErr(cs, ns.Name, "EgressConfigConflict")).To(Succeed())

			for i, value := range []string{"120", "0120", " 120 "} {
				patchEgressIdleTimeout(cs, ns.Name, egressPodName(identity, i), &value)
			}
			expectEgressIdleAddressesUnchanged(baseline, eventuallyEgressIdleTimeout(natID, 120))
			for i := 0; i < 3; i++ {
				patchEgressIdleTimeout(cs, ns.Name, egressPodName(identity, i), nil)
			}
			expectEgressIdleAddressesUnchanged(baseline, eventuallyEgressIdleTimeout(natID, 4))
		})

		It("should reject majority agreement and apply a rollout only once every pod agrees", func() {
			identity := "idle-votes-" + ns.Name[len(ns.Name)-5:]
			natID, baseline, uids := startManagedWithUIDs(identity, 3, map[string]string{egressIdleTimeoutAnnotation: "12"}, 12)
			checkVoters := func(votes ...string) error {
				pods, err := cs.CoreV1().Pods(ns.Name).List(context.TODO(), metav1.ListOptions{LabelSelector: egressLabel + "=" + identity})
				if err != nil {
					return err
				}
				ips, err := rolloutVoterIPs(pods.Items, identity, uids, votes)
				if err != nil {
					return err
				}
				return registeredEgressAddressesErr(identity, natID, ips)
			}
			expectUnchanged := func(before egressIdleGatewayState, votes ...string) {
				Consistently(func() (egressIdleGatewayState, error) {
					state, err := readEgressIdleGateway(natID)
					if err != nil {
						return state, err
					}
					return state, checkVoters(votes...)
				}, 30*time.Second, defaultPollInterval).Should(Equal(before), "rollout must preserve voter registrations, the NAT Gateway and its ETag")
			}

			Expect(checkVoters("12", "12", "12")).To(Succeed())
			twenty := "20"
			patchEgressIdleTimeout(cs, ns.Name, egressPodName(identity, 0), &twenty)
			eventuallyNamespaceEvent(cs, ns.Name, "EgressConfigConflict", time.Minute)
			expectUnchanged(baseline, "20", "12", "12")
			patchEgressIdleTimeout(cs, ns.Name, egressPodName(identity, 1), &twenty)
			expectUnchanged(baseline, "20", "20", "12")
			patchEgressIdleTimeout(cs, ns.Name, egressPodName(identity, 2), &twenty)
			applied := eventuallyEgressIdleTimeout(natID, 20)
			Expect(checkVoters("20", "20", "20")).To(Succeed())
			expectEgressIdleAddressesUnchanged(baseline, applied)

			By("Adding an agreeing member without another NAT rewrite")
			uids = append(uids, createEgressPodsWith(cs, ns.Name, identity, 3, 1, map[string]string{egressIdleTimeoutAnnotation: twenty})...)
			Expect(utils.WaitPodsToBeReady(cs, ns.Name)).To(Succeed())
			waitForManaged(identity, natID)
			expectUnchanged(applied, "20", "20", "20", "20")
		})

		It("should keep invalid members in the denominator and recover after correction or removal", func() {
			identity := "idle-invalid-" + ns.Name[len(ns.Name)-5:]
			natID, baseline := startManaged(identity, 3, map[string]string{egressIdleTimeoutAnnotation: "12"}, 12)
			invalid, twenty, thirty := "invalid", "20", "30"
			patchEgressIdleTimeout(cs, ns.Name, egressPodName(identity, 0), &invalid)
			eventuallyNamespaceEvent(cs, ns.Name, "InvalidEgressConfig", time.Minute)
			for i := 1; i < 3; i++ {
				patchEgressIdleTimeout(cs, ns.Name, egressPodName(identity, i), &twenty)
			}
			consistentlyBlockedEgress(cs, ns.Name, identity, baseline)
			patchEgressIdleTimeout(cs, ns.Name, egressPodName(identity, 0), &twenty)
			applied := eventuallyEgressIdleTimeout(natID, 20)
			expectEgressIdleAddressesUnchanged(baseline, applied)

			invalid = "121"
			patchEgressIdleTimeout(cs, ns.Name, egressPodName(identity, 0), &invalid)
			for i := 1; i < 3; i++ {
				patchEgressIdleTimeout(cs, ns.Name, egressPodName(identity, i), &thirty)
			}
			consistentlyBlockedEgress(cs, ns.Name, identity, applied)
			Expect(cs.CoreV1().Pods(ns.Name).Delete(context.TODO(), egressPodName(identity, 0), metav1.DeleteOptions{})).To(Succeed())
			expectEgressIdleAddressesUnchanged(baseline, eventuallyEgressIdleTimeout(natID, 30))
			waitForManaged(identity, natID)
		})

		It("should transfer a relabelled pod's vote between identities without retaining or dropping it", func() {
			suffix := ns.Name[len(ns.Name)-5:]
			source, destination := "idle-from-"+suffix, "idle-to-"+suffix
			sourceID, sourceBefore := startManaged(source, 2, map[string]string{egressIdleTimeoutAnnotation: "12"}, 12)
			destinationID, destinationBefore := startManaged(destination, 2, map[string]string{egressIdleTimeoutAnnotation: "20"}, 20)
			moving := egressPodName(source, 0)
			thirty, forty, fifty := "30", "40", "50"
			patchEgressIdleTimeout(cs, ns.Name, moving, &thirty)
			eventuallyNamespaceEvent(cs, ns.Name, "EgressConfigConflict", time.Minute)
			consistentlyBlockedEgress(cs, ns.Name, source, sourceBefore)
			relabelEgressPod(cs, ns.Name, moving, destination, "")
			waitForManaged(source, sourceID)
			waitForManaged(destination, destinationID)

			patchEgressIdleTimeout(cs, ns.Name, egressPodName(source, 1), &fifty)
			expectEgressIdleAddressesUnchanged(sourceBefore, eventuallyEgressIdleTimeout(sourceID, 50))
			for i := 0; i < 2; i++ {
				patchEgressIdleTimeout(cs, ns.Name, egressPodName(destination, i), &forty)
			}
			consistentlyBlockedEgress(cs, ns.Name, destination, destinationBefore)
			patchEgressIdleTimeout(cs, ns.Name, moving, &forty)
			expectEgressIdleAddressesUnchanged(destinationBefore, eventuallyEgressIdleTimeout(destinationID, 40))
		})

		It("should count a same-name replacement pod once and discard the deleted UID's vote", func() {
			identity := "idle-uid-" + ns.Name[len(ns.Name)-5:]
			natID, baseline := startManaged(identity, 2, map[string]string{egressIdleTimeoutAnnotation: "12"}, 12)
			name := egressPodName(identity, 0)
			old, err := cs.CoreV1().Pods(ns.Name).Get(context.TODO(), name, metav1.GetOptions{})
			Expect(err).NotTo(HaveOccurred())
			twenty, forty := "20", "40"
			patchEgressIdleTimeout(cs, ns.Name, egressPodName(identity, 1), &twenty)
			eventuallyNamespaceEvent(cs, ns.Name, "EgressConfigConflict", time.Minute)
			consistentlyBlockedEgress(cs, ns.Name, identity, baseline)
			Expect(cs.CoreV1().Pods(ns.Name).Delete(context.TODO(), name, metav1.DeleteOptions{})).To(Succeed())
			Eventually(func() (bool, error) {
				_, getErr := cs.CoreV1().Pods(ns.Name).Get(context.TODO(), name, metav1.GetOptions{})
				if apierrors.IsNotFound(getErr) {
					return true, nil
				}
				return false, getErr
			}, 4*time.Minute, defaultPollInterval).Should(BeTrue())
			applied := eventuallyEgressIdleTimeout(natID, 20)
			expectEgressIdleAddressesUnchanged(baseline, applied)

			createEgressPodsWith(cs, ns.Name, identity, 0, 1, map[string]string{egressIdleTimeoutAnnotation: "30"})
			Expect(utils.WaitPodsToBeReady(cs, ns.Name)).To(Succeed())
			replacement, err := cs.CoreV1().Pods(ns.Name).Get(context.TODO(), name, metav1.GetOptions{})
			Expect(err).NotTo(HaveOccurred())
			Expect(replacement.UID).NotTo(Equal(old.UID))
			waitForManaged(identity, natID)
			patchEgressIdleTimeout(cs, ns.Name, egressPodName(identity, 1), &forty)
			consistentlyBlockedEgress(cs, ns.Name, identity, applied)
			patchEgressIdleTimeout(cs, ns.Name, name, &forty)
			expectEgressIdleAddressesUnchanged(baseline, eventuallyEgressIdleTimeout(natID, 40))
		})

		It("should keep the RG selector separate from voting and never configure a BYO gateway", func() {
			suffix := ns.Name[len(ns.Name)-5:]
			rg := byoResourceGroup(suffix)
			identity := "idle-byo-" + suffix
			addresses := createBYOAddresses(cs, rg, identity)
			natID := createBYONATGateway(rg, identity, addresses)
			createBYOEgressPods(cs, ns.Name, identity, rg, 2)
			Expect(utils.WaitPodsToBeReady(cs, ns.Name)).To(Succeed())
			eventuallyBYORegistered(cs, ns.Name, rg, identity, natID, 4*time.Minute)
			baseline := eventuallyEgressIdleTimeout(natID, 4)
			Consistently(func() error {
				return namespaceEventAbsentErr(cs, ns.Name, "InvalidEgressConfig")
			}, 20*time.Second, defaultPollInterval).Should(Succeed(), "the RG annotation is not a configuration vote")

			requested := "4"
			for i := 0; i < 2; i++ {
				patchEgressIdleTimeout(cs, ns.Name, egressPodName(identity, i), &requested)
			}
			eventuallyNamespaceEvent(cs, ns.Name, "InvalidEgressConfig", time.Minute)
			requested = "12"
			for i := 0; i < 2; i++ {
				patchEgressIdleTimeout(cs, ns.Name, egressPodName(identity, i), &requested)
			}
			consistentlyBlockedEgress(cs, ns.Name, identity, baseline)
			expectNoManagedNATGateway(identity)
			deleteEgressPods(cs, ns.Name, identity)
			eventuallyBYOUnlinked(identity, natID)
			expectBYOResourcesExist(natID, addresses)
		})

		It("should rebuild unchanged votes after restart without rewriting the NAT Gateway", func() {
			if !IsCCMClusterConfigured() {
				Skip("CCM cluster access is required for restart validation")
			}
			identity := "idle-restart-" + ns.Name[len(ns.Name)-5:]
			natID, baseline := startManaged(identity, 2, map[string]string{egressIdleTimeoutAnnotation: "12"}, 12)
			ccm, err := NewCCMClusterClient()
			Expect(err).NotTo(HaveOccurred())
			message := fmt.Sprintf("Egress identity %q has idle timeout 12 minutes", identity)
			Eventually(func() bool {
				return namespaceHasEventContaining(cs, ns.Name, "EgressConfigApplied", message)
			}, 4*time.Minute, defaultPollInterval).Should(BeTrue())
			Expect(restart.stop(context.TODO(), ccm)).To(Succeed())
			Expect(cs.CoreV1().Events(ns.Name).DeleteCollection(context.TODO(), metav1.DeleteOptions{},
				metav1.ListOptions{FieldSelector: "reason=EgressConfigApplied"})).To(Succeed())
			Expect(namespaceEventAbsentErr(cs, ns.Name, "EgressConfigApplied")).To(Succeed())
			Expect(restart.restore(context.TODO())).To(Succeed())
			Eventually(func() bool {
				return namespaceHasEventContaining(cs, ns.Name, "EgressConfigApplied", message)
			}, 4*time.Minute, defaultPollInterval).Should(BeTrue(), "the restarted controller must reconcile before checking for no rewrite")
			Consistently(func() (egressIdleGatewayState, error) {
				return readEgressIdleGateway(natID)
			}, 30*time.Second, defaultPollInterval).Should(Equal(baseline), "restart must not rewrite an already satisfied timeout")
			waitForManaged(identity, natID)
		})

		It("should reject conflicting or invalid startup votes and apply unanimous changes made during downtime", func() {
			if !IsCCMClusterConfigured() {
				Skip("CCM cluster access is required for restart validation")
			}
			identity := "idle-down-" + ns.Name[len(ns.Name)-5:]
			natID, baseline := startManaged(identity, 3, map[string]string{egressIdleTimeoutAnnotation: "12"}, 12)
			ccm, err := NewCCMClusterClient()
			Expect(err).NotTo(HaveOccurred())
			changeWhileDown := func(change func()) {
				Expect(restart.stop(context.TODO(), ccm)).To(Succeed())
				change()
				Expect(restart.restore(context.TODO())).To(Succeed())
			}
			twenty, invalid := "20", "invalid"
			changeWhileDown(func() {
				patchEgressIdleTimeout(cs, ns.Name, egressPodName(identity, 0), &twenty)
			})
			eventuallyNamespaceEvent(cs, ns.Name, "EgressConfigConflict", time.Minute)
			consistentlyBlockedEgress(cs, ns.Name, identity, baseline)

			changeWhileDown(func() {
				patchEgressIdleTimeout(cs, ns.Name, egressPodName(identity, 1), &invalid)
				patchEgressIdleTimeout(cs, ns.Name, egressPodName(identity, 2), &twenty)
			})
			eventuallyNamespaceEvent(cs, ns.Name, "InvalidEgressConfig", time.Minute)
			consistentlyBlockedEgress(cs, ns.Name, identity, baseline)

			changeWhileDown(func() {
				patchEgressIdleTimeout(cs, ns.Name, egressPodName(identity, 1), &twenty)
			})
			expectEgressIdleAddressesUnchanged(baseline, eventuallyEgressIdleTimeout(natID, 20))
			changeWhileDown(func() {
				for i := 0; i < 3; i++ {
					patchEgressIdleTimeout(cs, ns.Name, egressPodName(identity, i), nil)
				}
			})
			expectEgressIdleAddressesUnchanged(baseline, eventuallyEgressIdleTimeout(natID, 4))
			waitForManaged(identity, natID)
		})
	})

	Context("managed public IP counts by pod consensus", Label("SLB-EgressPublicIPCount"), func() {
		const v4 = consts.PodAnnotationServiceEgressGatewayPublicIPCount
		const v6 = consts.PodAnnotationServiceEgressGatewayPublicIPCountIPv6

		It("should resize only on a complete vote, keep the first addresses and release extras", func() {
			identity := "counts-" + ns.Name[len(ns.Name)-5:]
			dual := clusterHasIPv6Node(cs)
			natID := byoNATGatewayARMID(resourceGroupName, outboundServiceName(identity))
			defaultID := defaultOutboundNATGatewayID()
			Expect(defaultID).NotTo(BeEmpty())
			base := managedEgressPIPID(identity)
			all := []string{natID, base, base + "-2", base + "-3"}
			if dual {
				all = append(all, base+"-v6", base+"-v6-2")
			}
			DeferCleanup(func() { eventuallyResourcesDeleted(all...) })
			uids := createEgressPodsWith(cs, ns.Name, identity, 0, 3, map[string]string{v4: "2", egressIdleTimeoutAnnotation: "12"})
			Expect(utils.WaitPodsToBeReady(cs, ns.Name)).To(Succeed())
			check := func(count, count6 int, minutes int32) egressIdleGatewayState {
				var state egressIdleGatewayState
				Eventually(func() error {
					var err error
					state, err = readRegisteredEgressGateway(cs, ns.Name, identity, natID)
					if err != nil {
						return err
					}
					if !dual {
						count6 = 0
					}
					return managedCountStateErr(state, base, count, count6, minutes)
				}, 6*time.Minute, defaultPollInterval).Should(Succeed())
				Expect(egressPodsRegisteredErr(cs, ns.Name, identity, len(uids))).To(Succeed())
				return state
			}
			first := check(2, 1, 12)
			original := checkedEgressAddresses(first)
			patch := func(i int, changes map[string]any) {
				patchEgressAnnotations(cs, ns.Name, egressPodName(identity, i), changes)
			}
			change := map[string]any{v4: "3", egressIdleTimeoutAnnotation: "20"}
			if dual {
				change[v6] = "2"
			}
			for i := 0; i < 2; i++ {
				patch(i, change)
			}
			eventuallyNamespaceEvent(cs, ns.Name, consts.ServiceEgressGatewayReasonConfigConflict, time.Minute)
			Consistently(func() (egressIdleGatewayState, error) {
				pods, err := cs.CoreV1().Pods(ns.Name).List(context.TODO(), metav1.ListOptions{LabelSelector: egressLabel + "=" + identity})
				if err != nil {
					return egressIdleGatewayState{}, err
				}
				addresses, err := rolloutVoterIPs(pods.Items, identity, uids, []string{"20", "20", "12"})
				if err != nil {
					return egressIdleGatewayState{}, err
				}
				for i := range pods.Items {
					pod := &pods.Items[i]
					want := "3"
					if pod.UID == uids[2] {
						want = "2"
					}
					if pod.Annotations[v4] != want {
						return egressIdleGatewayState{}, fmt.Errorf("wrong count vote on %s", pod.Name)
					}
				}
				if err := registeredEgressAddressesErr(identity, natID, addresses); err != nil {
					return egressIdleGatewayState{}, err
				}
				return readEgressIdleGateway(natID)
			}, 30*time.Second, defaultPollInterval).Should(Equal(first))

			patch(2, map[string]any{v4: "17", egressIdleTimeoutAnnotation: "20"})
			eventuallyNamespaceEvent(cs, ns.Name, consts.ServiceEgressGatewayReasonInvalidConfig, time.Minute)
			consistentlyBlockedEgress(cs, ns.Name, identity, first)
			patch(2, change)
			grown := check(3, 2, 20)
			grownAddresses := checkedEgressAddresses(grown)
			for id, ip := range original {
				Expect(grownAddresses[id]).To(Equal(ip))
			}
			Expect(expectEgressThroughNATGateway(cs, ns.Name, egressPodName(identity, 0), natID)).To(BeTrue(), "no observable egress through the managed gateway")
			patch(0, map[string]any{v4: " 03 "})
			consistentlyBlockedEgress(cs, ns.Name, identity, grown)
			for i := range uids {
				patch(i, map[string]any{v4: nil, v6: nil, egressIdleTimeoutAnnotation: nil})
			}
			final := check(1, 1, 4)
			for id, ip := range checkedEgressAddresses(final) {
				Expect(ip).To(Equal(original[id]))
			}
			extra := []string{base + "-2", base + "-3"}
			if dual {
				extra = append(extra, base+"-v6-2")
			}
			eventuallyResourcesDeleted(extra...)
			Eventually(func() bool {
				return namespaceHasEventContaining(cs, ns.Name, consts.ServiceEgressGatewayReasonConfigApplied, "idle timeout 4 minutes", "1 IPv4")
			}, time.Minute, defaultPollInterval).Should(BeTrue())
			Expect(expectEgressThroughNATGateway(cs, ns.Name, egressPodName(identity, 0), natID)).To(BeTrue())
			Expect(defaultOutboundNATGatewayID()).To(Equal(defaultID))
		})

		It("should wait on conflicting first votes across restart and create the agreed gateway", func() {
			if !IsCCMClusterConfigured() {
				Skip("CCM cluster access is required for restart validation")
			}
			identity := "counts-start-" + ns.Name[len(ns.Name)-5:]
			natID := byoNATGatewayARMID(resourceGroupName, outboundServiceName(identity))
			base := managedEgressPIPID(identity)
			DeferCleanup(func() { eventuallyResourcesDeleted(natID, base, base+"-2", base+"-3", base+"-v6") })
			ccm, err := NewCCMClusterClient()
			Expect(err).NotTo(HaveOccurred())
			Expect(restart.stop(context.TODO(), ccm)).To(Succeed())
			createEgressPodsWith(cs, ns.Name, identity, 0, 2, map[string]string{v4: "3"})
			createEgressPodsWith(cs, ns.Name, identity, 2, 1, map[string]string{v4: "2"})
			Expect(utils.WaitPodsToBeReady(cs, ns.Name)).To(Succeed())
			Expect(restart.restore(context.TODO())).To(Succeed())
			eventuallyNamespaceEvent(cs, ns.Name, consts.ServiceEgressGatewayReasonConfigConflict, 2*time.Minute)
			Consistently(func() error {
				if err := outboundServiceGoneErr(identity); err != nil {
					return err
				}
				return azureEgressResourcesAbsentErr(identity)
			}, 30*time.Second, defaultPollInterval).Should(Succeed())
			patchEgressAnnotations(cs, ns.Name, egressPodName(identity, 2), map[string]any{v4: "3"})
			want6 := 0
			if clusterHasIPv6Node(cs) {
				want6 = 1
			}
			Eventually(func() error {
				state, err := readRegisteredEgressGateway(cs, ns.Name, identity, natID)
				if err != nil {
					return err
				}
				return managedCountStateErr(state, base, 3, want6, 4)
			}, 6*time.Minute, defaultPollInterval).Should(Succeed())
			Expect(egressPodsRegisteredErr(cs, ns.Name, identity, 3)).To(Succeed())
			if want6 == 0 {
				before, err := readEgressIdleGateway(natID)
				Expect(err).NotTo(HaveOccurred())
				patchEgressAnnotations(cs, ns.Name, egressPodName(identity, 0), map[string]any{v6: "1", v4: "1"})
				eventuallyNamespaceEvent(cs, ns.Name, consts.ServiceEgressGatewayReasonInvalidConfig, time.Minute)
				consistentlyBlockedEgress(cs, ns.Name, identity, before)
			}
		})
	})

	It("should create NAT gateway and PIP for pods with egress label", func() {
		const (
			numPods    = 10
			egressName = "test-egress-gateway"
			waitTime   = 90 * time.Second
			targetPort = 8080
		)

		By(fmt.Sprintf("Creating %d pods with egress label '%s=%s'", numPods, egressLabel, egressName))

		for i := 0; i < numPods; i++ {
			pod := &v1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      fmt.Sprintf("egress-pod-%d", i),
					Namespace: ns.Name,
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
			Expect(err).NotTo(HaveOccurred())
		}

		By("Waiting for all pods to be ready")
		err := utils.WaitPodsToBeReady(cs, ns.Name)
		Expect(err).NotTo(HaveOccurred())
		utils.Logf("All %d egress pods are ready", numPods)

		By("Waiting for Azure to provision NAT Gateway and PIP")
		Eventually(func() error {
			want, podCount, err := livePodIPsWithLabel(cs, ns.Name, egressLabel, egressName)
			if err != nil {
				return err
			}
			if podCount != numPods {
				return fmt.Errorf("expected %d active egress pods, got %d", numPods, podCount)
			}
			return egressRegisteredMatchErr(egressName, want)
		}, waitTime, 10*time.Second).Should(Succeed(),
			"egress service should be registered with NAT Gateway and pod IPs")

		By("Querying Service Gateway for outbound service")
		sgResponse, err := queryServiceGatewayServices()
		Expect(err).NotTo(HaveOccurred())

		var outboundServiceFound bool
		var natGatewayID string

		for _, svc := range sgResponse.Value {
			if svc.Properties.ServiceType == "Outbound" && svc.Name == outboundServiceName(egressName) {
				outboundServiceFound = true
				natGatewayID = svc.Properties.PublicNatGatewayID
				utils.Logf("Found outbound service '%s' in Service Gateway", egressName)
				utils.Logf("  NAT Gateway ID: %s", natGatewayID)
				break
			}
		}

		Expect(outboundServiceFound).To(BeTrue(), fmt.Sprintf("Outbound service '%s' should exist in Service Gateway", egressName))
		Expect(natGatewayID).NotTo(BeEmpty(), "NAT Gateway ID should not be empty")

		By("Verifying NAT Gateway exists in Azure")
		// Extract NAT Gateway name from the resource ID
		// Format: /subscriptions/.../resourceGroups/.../providers/Microsoft.Network/natGateways/<name>
		parts := strings.Split(natGatewayID, "/")
		natGatewayName := parts[len(parts)-1]
		Expect(natGatewayName).To(Equal(outboundServiceName(egressName)))

		// Fetch with `az rest` at the ServiceGateway API version. `az network nat gateway show`
		// deserializes an NRP-managed NAT gateway's properties as EMPTY, so every assertion below
		// used to sit behind a type-assertion that silently failed: the live ss10 run logged
		// "NAT Gateway verified:" but never once logged the SKU, proving the whole block was
		// skipped and this step asserted nothing beyond the CLI call succeeding.
		natGwOutput, err := runAz("rest", "--method", "get",
			"--url", fmt.Sprintf("https://management.azure.com%s?api-version=%s", natGatewayID, apiVersion))
		Expect(err).NotTo(HaveOccurred(), fmt.Sprintf("NAT Gateway %s should exist in Azure", natGatewayName))

		// `sku` is a top-level field on the ARM NAT Gateway resource, a sibling of `properties` -
		// not nested inside it. Decoding it under `properties` yields an empty string, which is
		// what the first live run of this (previously skipped) assertion reported.
		var natGateway struct {
			Tags map[string]string `json:"tags"`
			SKU  struct {
				Name string `json:"name"`
			} `json:"sku"`
			Properties struct {
				PublicIPAddresses []struct {
					ID string `json:"id"`
				} `json:"publicIpAddresses"`
				ServiceGateway struct {
					ID string `json:"id"`
				} `json:"serviceGateway"`
			} `json:"properties"`
		}
		Expect(json.Unmarshal(natGwOutput, &natGateway)).To(Succeed())

		utils.Logf("NAT Gateway verified:")
		props := natGateway.Properties

		utils.Logf("  SKU: %s", natGateway.SKU.Name)
		Expect(natGateway.SKU.Name).To(Equal("StandardV2"), "NAT Gateway SKU should be StandardV2")

		utils.Logf("  Public IPs: %d", len(props.PublicIPAddresses))
		Expect(props.PublicIPAddresses).NotTo(BeEmpty(), "NAT Gateway should have at least one Public IP")
		utils.Logf("  Public IP ID: %s", props.PublicIPAddresses[0].ID)
		Expect(resourceNameFromID(props.PublicIPAddresses[0].ID)).To(Equal(PublicIPNameForEgress(egressName)))
		pipOutput, err := runAz("rest", "--method", "get", "--url", armURL(props.PublicIPAddresses[0].ID), "--query", "tags", "-o", "json")
		Expect(err).NotTo(HaveOccurred())
		var pipTags map[string]string
		Expect(json.Unmarshal(pipOutput, &pipTags)).To(Succeed())
		Expect(pipTags).To(HaveKeyWithValue(consts.ServiceGatewayManagedTagKey, consts.ServiceGatewayManagedTagValue))

		Expect(natGateway.Tags).To(HaveKeyWithValue(consts.ServiceGatewayManagedTagKey, consts.ServiceGatewayManagedTagValue),
			"a managed NAT Gateway must carry the CCM managed marker used by orphan cleanup")

		utils.Logf("  Service Gateway: %s", props.ServiceGateway.ID)
		Expect(props.ServiceGateway.ID).To(ContainSubstring(serviceGatewayName),
			"NAT Gateway should be associated with the Service Gateway")

		By("Verifying pod IPs registered in Address Locations")
		Expect(egressPodsRegisteredErr(cs, ns.Name, egressName, numPods)).To(Succeed())

		utils.Logf("\n✓ Outbound NAT Gateway test passed: %d pods", numPods)
	})

	It("should handle multiple egress gateways with different labels", func() {
		const (
			podsPerGateway = 8
			waitTime       = 90 * time.Second
			targetPort     = 8080
		)

		egressGateways := []string{"egress-alpha", "egress-beta-natgw", "egress-gamma-lb"}
		totalPods := len(egressGateways) * podsPerGateway

		By(fmt.Sprintf("Creating %d egress gateways with %d pods each (%d total)", len(egressGateways), podsPerGateway, totalPods))

		for _, egressName := range egressGateways {
			for i := 0; i < podsPerGateway; i++ {
				pod := &v1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      fmt.Sprintf("%s-pod-%d", egressName, i),
						Namespace: ns.Name,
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
				Expect(err).NotTo(HaveOccurred())
			}
		}

		By("Waiting for all pods to be ready")
		err := utils.WaitPodsToBeReady(cs, ns.Name)
		Expect(err).NotTo(HaveOccurred())
		utils.Logf("All %d egress pods are ready", totalPods)

		By("Waiting for Azure to provision all NAT Gateways")
		Eventually(func() error {
			for _, egressName := range egressGateways {
				want, podCount, err := livePodIPsWithLabel(cs, ns.Name, egressLabel, egressName)
				if err != nil {
					return err
				}
				if podCount != podsPerGateway {
					return fmt.Errorf("egress %s: expected %d active pods, got %d", egressName, podsPerGateway, podCount)
				}
				if err := egressRegisteredMatchErr(egressName, want); err != nil {
					return err
				}
			}
			return nil
		}, waitTime, 10*time.Second).Should(Succeed(),
			"all egress gateways should be registered with NAT Gateways and pod IPs")

		By("Verifying all egress gateways in Service Gateway")
		sgResponse, err := queryServiceGatewayServices()
		Expect(err).NotTo(HaveOccurred())

		foundGateways := make(map[string]string)
		for _, svc := range sgResponse.Value {
			if svc.Properties.ServiceType == "Outbound" {
				for _, expectedGateway := range egressGateways {
					if svc.Name == outboundServiceName(expectedGateway) {
						foundGateways[expectedGateway] = svc.Properties.PublicNatGatewayID
						utils.Logf("Found egress gateway '%s' with NAT Gateway: %s", expectedGateway, svc.Properties.PublicNatGatewayID)
						break
					}
				}
			}
		}

		Expect(len(foundGateways)).To(Equal(len(egressGateways)), fmt.Sprintf("Expected %d egress gateways, found %d", len(egressGateways), len(foundGateways)))

		By("Verifying pod IPs for each egress gateway")
		for _, gateway := range egressGateways {
			Expect(egressPodsRegisteredErr(cs, ns.Name, gateway, podsPerGateway)).To(Succeed())
		}

		utils.Logf("\n✓ Multiple egress gateways test passed: %d gateways, %d total pods", len(egressGateways), totalPods)
	})

	It("should handle scaling egress pods from 10 to 30", func() {
		const (
			initialPods = 10
			finalPods   = 30
			egressName  = "scaling-egress"
			waitTime    = 60 * time.Second
			targetPort  = 8080
		)

		By(fmt.Sprintf("Creating %d initial egress pods", initialPods))

		for i := 0; i < initialPods; i++ {
			pod := &v1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      fmt.Sprintf("egress-pod-%d", i),
					Namespace: ns.Name,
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
			Expect(err).NotTo(HaveOccurred())
		}

		By("Waiting for initial pods to be ready")
		err := utils.WaitPodsToBeReady(cs, ns.Name)
		Expect(err).NotTo(HaveOccurred())

		By("Waiting for NAT Gateway provisioning")
		Eventually(func() error {
			want, podCount, err := livePodIPsWithLabel(cs, ns.Name, egressLabel, egressName)
			if err != nil {
				return err
			}
			if podCount != initialPods {
				return fmt.Errorf("expected %d active egress pods, got %d", initialPods, podCount)
			}
			return egressRegisteredMatchErr(egressName, want)
		}, waitTime, 10*time.Second).Should(Succeed(),
			"egress service should be registered with initial pod IPs")

		By("Verifying initial state")
		Expect(egressPodsRegisteredErr(cs, ns.Name, egressName, initialPods)).To(Succeed())

		By(fmt.Sprintf("Scaling up: creating %d additional pods", finalPods-initialPods))

		for i := initialPods; i < finalPods; i++ {
			pod := &v1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      fmt.Sprintf("egress-pod-%d", i),
					Namespace: ns.Name,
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
			Expect(err).NotTo(HaveOccurred())
		}

		By("Waiting for all pods to be ready after scaling")
		err = utils.WaitPodsToBeReady(cs, ns.Name)
		Expect(err).NotTo(HaveOccurred())

		By("Waiting for Address Locations update")
		Eventually(func() error {
			want, podCount, err := livePodIPsWithLabel(cs, ns.Name, egressLabel, egressName)
			if err != nil {
				return err
			}
			if podCount != finalPods {
				return fmt.Errorf("expected %d active egress pods, got %d", finalPods, podCount)
			}
			return egressRegisteredMatchErr(egressName, want)
		}, waitTime, 10*time.Second).Should(Succeed(),
			"egress service should be updated with scaled pod IPs")

		By("Verifying scaled state")
		Expect(egressPodsRegisteredErr(cs, ns.Name, egressName, finalPods)).To(Succeed())

		utils.Logf("\n✓ Egress scaling test passed: %d → %d pods", initialPods, finalPods)
	})

	It("should handle egress pod deletion and cleanup", func() {
		const (
			initialPods = 20
			remainPods  = 5
			egressName  = "deletion-egress"
			waitTime    = 60 * time.Second
			targetPort  = 8080
		)

		By(fmt.Sprintf("Creating %d egress pods", initialPods))

		for i := 0; i < initialPods; i++ {
			pod := &v1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      fmt.Sprintf("egress-pod-%d", i),
					Namespace: ns.Name,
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
			Expect(err).NotTo(HaveOccurred())
		}

		By("Waiting for all pods to be ready")
		err := utils.WaitPodsToBeReady(cs, ns.Name)
		Expect(err).NotTo(HaveOccurred())

		By("Waiting for NAT Gateway provisioning")
		Eventually(func() error {
			want, podCount, err := livePodIPsWithLabel(cs, ns.Name, egressLabel, egressName)
			if err != nil {
				return err
			}
			if podCount != initialPods {
				return fmt.Errorf("expected %d active egress pods, got %d", initialPods, podCount)
			}
			return egressRegisteredMatchErr(egressName, want)
		}, waitTime, 10*time.Second).Should(Succeed(),
			"egress service should be registered with initial pod IPs")

		By("Verifying initial state")
		Expect(egressPodsRegisteredErr(cs, ns.Name, egressName, initialPods)).To(Succeed())

		By(fmt.Sprintf("Deleting %d pods (keeping %d)", initialPods-remainPods, remainPods))

		for i := remainPods; i < initialPods; i++ {
			podName := fmt.Sprintf("egress-pod-%d", i)
			err := cs.CoreV1().Pods(ns.Name).Delete(context.TODO(), podName, metav1.DeleteOptions{})
			Expect(err).NotTo(HaveOccurred())
		}

		By("Waiting for pod deletions to complete")
		time.Sleep(30 * time.Second)

		By("Waiting for the deleted pods' addresses to drain, leaving exactly the survivors")
		// Assert the exact surviving set. A count cannot tell a correct drain from an inverted one:
		// draining the survivors and leaving the deleted pods registered yields the same number
		// while blackholing every live pod's egress traffic.
		Eventually(func() error {
			want, podCount, err := livePodIPsWithLabel(cs, ns.Name, egressLabel, egressName)
			if err != nil {
				return err
			}
			if podCount != remainPods {
				return fmt.Errorf("expected %d surviving egress pods, got %d", remainPods, podCount)
			}
			return egressRegisteredMatchErr(egressName, want)
		}, waitTime, 10*time.Second).Should(Succeed(),
			"exactly the surviving egress pods' IPs must remain registered after deletion")

		By("Verifying cleanup")
		Expect(egressPodsRegisteredErr(cs, ns.Name, egressName, remainPods)).To(Succeed())

		utils.Logf("\n✓ Egress deletion test passed: %d → %d pods", initialPods, remainPods)
	})

	It("should handle mixed inbound and outbound services together", func() {
		const (
			egressPods  = 15
			inboundPods = 15
			egressName  = "mixed-egress"
			serviceName = "mixed-inbound-svc"
			servicePort = int32(8080)
			targetPort  = 8080
			waitTime    = 60 * time.Second
		)

		By("Creating egress pods")
		for i := 0; i < egressPods; i++ {
			pod := &v1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      fmt.Sprintf("egress-pod-%d", i),
					Namespace: ns.Name,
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
			Expect(err).NotTo(HaveOccurred())
		}

		By("Creating inbound service and pods")
		serviceLabels := map[string]string{
			"app": serviceName,
		}

		service := &v1.Service{
			ObjectMeta: metav1.ObjectMeta{
				Name:      serviceName,
				Namespace: ns.Name,
			},
			Spec: v1.ServiceSpec{
				Type:                  v1.ServiceTypeLoadBalancer,
				ExternalTrafficPolicy: v1.ServiceExternalTrafficPolicyTypeLocal,
				Selector:              serviceLabels,
				Ports: []v1.ServicePort{
					{
						Port:       servicePort,
						TargetPort: intstr.FromInt(targetPort),
						Protocol:   v1.ProtocolTCP,
					},
				},
			},
		}

		createdService, err := cs.CoreV1().Services(ns.Name).Create(context.TODO(), service, metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())
		serviceUID := string(createdService.UID)

		for i := 0; i < inboundPods; i++ {
			pod := &v1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      fmt.Sprintf("inbound-pod-%d", i),
					Namespace: ns.Name,
					Labels:    serviceLabels,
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
			Expect(err).NotTo(HaveOccurred())
		}

		By("Waiting for all pods to be ready")
		err = utils.WaitPodsToBeReady(cs, ns.Name)
		Expect(err).NotTo(HaveOccurred())
		utils.Logf("All %d pods ready (%d egress + %d inbound)", egressPods+inboundPods, egressPods, inboundPods)

		By("Waiting for Azure provisioning")
		Eventually(func() error {
			want, podCount, err := livePodIPsWithLabel(cs, ns.Name, egressLabel, egressName)
			if err != nil {
				return err
			}
			if podCount != egressPods {
				return fmt.Errorf("egress %s: expected %d active pods, got %d", egressName, egressPods, podCount)
			}
			if err := egressRegisteredMatchErr(egressName, want); err != nil {
				return err
			}
			if err := servicePodsReconciledErr(cs, ns.Name, serviceUID, inboundPods); err != nil {
				return err
			}
			return nil
		}, waitTime, 10*time.Second).Should(Succeed(),
			"inbound service and egress service should be registered with pod IPs")

		By("Verifying Service Gateway has both service types")
		sgResponse, err := queryServiceGatewayServices()
		Expect(err).NotTo(HaveOccurred())

		foundOutbound := false
		foundInbound := false

		for _, svc := range sgResponse.Value {
			if svc.Properties.ServiceType == "Outbound" && svc.Name == outboundServiceName(egressName) {
				foundOutbound = true
				utils.Logf("Found outbound service: %s", egressName)
			}
			if svc.Properties.ServiceType == "Inbound" && svc.Name == inboundServiceName(serviceUID) {
				foundInbound = true
				utils.Logf("Found inbound service: %s", serviceUID)
			}
		}

		Expect(foundOutbound).To(BeTrue(), "Outbound service should exist")
		Expect(foundInbound).To(BeTrue(), "Inbound service should exist")

		By("Verifying Address Locations for both services")
		Expect(egressPodsRegisteredErr(cs, ns.Name, egressName, egressPods)).To(Succeed())
		Expect(servicePodsReconciledErr(cs, ns.Name, serviceUID, inboundPods)).To(Succeed())

		utils.Logf("\n✓ Mixed inbound+outbound test passed: %d egress + %d inbound = %d total pods", egressPods, inboundPods, egressPods+inboundPods)
	})

	It("should handle pods with both inbound LB and outbound NAT Gateway", func() {
		const (
			dualPods    = 10
			egressName  = "dual-egress"
			serviceName = "dual-inbound-svc"
			servicePort = int32(8080)
			targetPort  = 8080
			waitTime    = 60 * time.Second
		)

		By("Creating LoadBalancer Service for inbound traffic")
		serviceLabels := map[string]string{
			"app": "dual-traffic-pod",
		}

		service := &v1.Service{
			ObjectMeta: metav1.ObjectMeta{
				Name:      serviceName,
				Namespace: ns.Name,
			},
			Spec: v1.ServiceSpec{
				Type:                  v1.ServiceTypeLoadBalancer,
				ExternalTrafficPolicy: v1.ServiceExternalTrafficPolicyTypeLocal,
				Selector:              serviceLabels,
				Ports: []v1.ServicePort{
					{
						Port:       servicePort,
						TargetPort: intstr.FromInt(targetPort),
						Protocol:   v1.ProtocolTCP,
					},
				},
			},
		}

		createdService, err := cs.CoreV1().Services(ns.Name).Create(context.TODO(), service, metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())
		serviceUID := string(createdService.UID)
		utils.Logf("Created LoadBalancer service: %s (UID: %s)", serviceName, serviceUID)

		By("Creating pods with BOTH inbound (LB selector) AND outbound (egress label)")
		for i := 0; i < dualPods; i++ {
			pod := &v1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      fmt.Sprintf("dual-pod-%d", i),
					Namespace: ns.Name,
					Labels: map[string]string{
						// Label for LB Service selector (inbound)
						"app": "dual-traffic-pod",
						// Label for egress NAT Gateway (outbound)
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
			Expect(err).NotTo(HaveOccurred())
		}

		By("Waiting for all pods to be ready")
		err = utils.WaitPodsToBeReady(cs, ns.Name)
		Expect(err).NotTo(HaveOccurred())
		utils.Logf("All %d dual-traffic pods ready", dualPods)

		outbound, inbound := outboundServiceName(egressName), inboundServiceName(serviceUID)
		checkAddresses := func(svc *v1.Service, wantPods int) error {
			wantEgress, active, err := livePodIPsWithLabel(cs, ns.Name, egressLabel, egressName)
			if err != nil {
				return err
			}
			wantInbound, ready, err := livePodIPsForSelector(cs, ns.Name, svc.Spec.Selector, svc.Spec.IPFamilies)
			if err != nil {
				return err
			}
			if active != wantPods || ready != wantPods {
				return fmt.Errorf("dual-traffic pods: %d active for egress, %d Ready for inbound, want %d", active, ready, wantPods)
			}
			locations, err := queryServiceGatewayAddressLocations()
			if err != nil {
				return err
			}
			return dualTrafficAddressesMatchErr(locations.Value, outbound, inbound, wantEgress, wantInbound, wantPods < dualPods)
		}
		checkReconciled := func(wantPods int) error {
			svc, err := cs.CoreV1().Services(ns.Name).Get(context.TODO(), serviceName, metav1.GetOptions{})
			if err != nil {
				return err
			}
			if svc.UID != createdService.UID {
				return fmt.Errorf("service %s UID changed from %s to %s", serviceName, serviceUID, svc.UID)
			}
			if err := egressRegisteredErr(egressName, -1); err != nil {
				return err
			}
			if err := serviceReconciledErr(serviceUID, -1); err != nil {
				return err
			}
			return checkAddresses(svc, wantPods)
		}

		By("Waiting for Azure provisioning")
		Eventually(func() error {
			return checkReconciled(dualPods)
		}, waitTime, 10*time.Second).Should(Succeed(),
			"inbound service and egress service should both include all dual-traffic pods")

		By("Verifying Service Gateway has both inbound and outbound services")
		sgResponse, err := queryServiceGatewayServices()
		Expect(err).NotTo(HaveOccurred())

		foundOutbound := false
		foundInbound := false

		for _, svc := range sgResponse.Value {
			if svc.Properties.ServiceType == "Outbound" && svc.Name == outbound {
				foundOutbound = true
				utils.Logf("Found outbound service (NAT Gateway): %s", egressName)
			}
			if svc.Properties.ServiceType == "Inbound" && svc.Name == inbound {
				foundInbound = true
				utils.Logf("Found inbound service (LB): %s", serviceUID)
			}
		}

		Expect(foundOutbound).To(BeTrue(), "Outbound NAT Gateway service should exist")
		Expect(foundInbound).To(BeTrue(), "Inbound LB service should exist")

		By("Verifying each pod is registered in BOTH inbound and outbound services")
		Expect(checkAddresses(createdService, dualPods)).To(Succeed())

		By("Deleting half of the dual-traffic pods")
		podsToDelete := dualPods / 2
		for i := 0; i < podsToDelete; i++ {
			err := cs.CoreV1().Pods(ns.Name).Delete(context.TODO(), fmt.Sprintf("dual-pod-%d", i), metav1.DeleteOptions{})
			Expect(err).NotTo(HaveOccurred())
		}

		By("Waiting for deletion to propagate")
		expectedRemaining := dualPods - podsToDelete
		Eventually(func() error {
			return checkAddresses(createdService, expectedRemaining)
		}, waitTime, 10*time.Second).Should(Succeed(),
			"remaining dual-traffic pods should stay registered in both services after deletion")

		By("Verifying remaining pods are still in both services")
		Expect(checkReconciled(expectedRemaining)).To(Succeed())

		utils.Logf("\n✓ Dual inbound+outbound pod test passed: %d pods with both LB and NAT Gateway", dualPods)
	})

	It("should require the same-named BYO NAT Gateway in the annotated resource group and only unlink it on deletion", func() {
		suffix := ns.Name[len(ns.Name)-5:]
		byoRG := byoResourceGroup(suffix)
		egressName := "byo-egress-" + suffix + "-natgw"
		otherGateway := createBYONATGateway(byoRG, "other-"+suffix, byoAddresses{})
		By("Rejecting the missing same-named gateway rather than using another gateway or creating one")
		createBYOEgressPods(cs, ns.Name, egressName, byoRG, 2)
		Expect(utils.WaitPodsToBeReady(cs, ns.Name)).To(Succeed())
		eventuallyRejected(cs, ns.Name, byoRG, fmt.Sprintf("NAT Gateway %q not found", egressName))
		Expect(outboundServiceGoneErr(egressName)).To(Succeed())
		Expect(byoNATGatewayLink(otherGateway)).To(BeEmpty())
		expectNoManagedNATGateway(egressName)
		missing, missingErr := runAz("rest", "--method", "get", "--url", armURL(byoNATGatewayARMID(byoRG, egressName)))
		Expect(missingErr).To(HaveOccurred(), "CCM must not create the missing BYO gateway")
		Expect(string(missing)).To(ContainSubstring("ResourceNotFound"))

		By("Creating the same-named gateway so the existing pods' retry can use it")
		addresses := createBYOAddresses(cs, byoRG, egressName)
		natGatewayID := createBYONATGateway(byoRG, egressName, addresses)
		By("Waiting for the identity to be registered with the BYO NAT Gateway")
		eventuallyBYORegistered(cs, ns.Name, byoRG, egressName, natGatewayID, 3*time.Minute)
		Expect(strings.ToLower(byoNATGatewayLink(natGatewayID))).To(Equal(strings.ToLower(serviceGatewayResourceID())), "the BYO NAT Gateway must be linked to the Service Gateway")
		eventuallyNamespaceEvent(cs, ns.Name, "ServiceGatewayEgressNATGatewayLinked", time.Minute)
		out, err := runAz("network", "nat", "gateway", "show", "-g", resourceGroupName, "-n", outboundServiceName(egressName))
		Expect(err).To(HaveOccurred(), "no managed NAT Gateway may be created for an identity served by a BYO NAT Gateway")
		Expect(string(out)).To(ContainSubstring("ResourceNotFound"))

		By("Checking egress leaves through the BYO NAT Gateway's Public IP when the environment carries egress traffic")
		carriesEgress := expectEgressThroughNATGateway(cs, ns.Name, egressPodName(egressName, 0), natGatewayID)

		By("Deleting the egress pods and checking the BYO resources are only unlinked")
		deleteEgressPods(cs, ns.Name, egressName)
		eventuallyBYOUnlinked(egressName, natGatewayID)
		expectBYOResourcesExist(natGatewayID, addresses)

		By("Creating the pods again: the same BYO NAT Gateway must be linked again")
		// Wait for old finalizers before reusing pod names.
		Eventually(func() (int, error) { return livePodCount(cs, ns.Name, egressName) }, 2*time.Minute, defaultPollInterval).Should(BeZero())
		createBYOEgressPods(cs, ns.Name, egressName, byoRG, 2)
		Expect(utils.WaitPodsToBeReady(cs, ns.Name)).To(Succeed())
		eventuallyBYORegistered(cs, ns.Name, byoRG, egressName, natGatewayID, 3*time.Minute)
		deleteEgressPods(cs, ns.Name, egressName)
		eventuallyBYOUnlinked(egressName, natGatewayID)
		expectBYOResourcesExist(natGatewayID, addresses)

		if !carriesEgress {
			Skip("control plane verified; no egress could be observed on this cluster (no pod showed an outbound address), so SNAT through the BYO NAT Gateway was not checked")
		}
	})

	It("should link a BYO NAT Gateway without a Public IP, and egress through it once one is attached", func() {
		suffix := ns.Name[len(ns.Name)-5:]
		byoRG := byoResourceGroup(suffix)
		egressName := "byo-fix-" + suffix

		By("Creating a BYO NAT Gateway without a Public IP")
		addresses := createBYOAddresses(cs, byoRG, egressName)
		natGatewayID := createBYONATGateway(byoRG, egressName, byoAddresses{})

		By("Creating egress pods that name it: the identity is registered on it although it has no address")
		createBYOEgressPods(cs, ns.Name, egressName, byoRG, 1)
		Expect(utils.WaitPodsToBeReady(cs, ns.Name)).To(Succeed())
		eventuallyBYORegistered(cs, ns.Name, byoRG, egressName, natGatewayID, 3*time.Minute)
		events, err := cs.CoreV1().Events(ns.Name).List(context.TODO(), metav1.ListOptions{})
		Expect(err).NotTo(HaveOccurred())
		for _, e := range events.Items {
			if e.Reason != "ServiceGatewayEgressNATGatewayRejected" {
				continue
			}
			if byoGrantedResourceGroups[byoRG] && strings.Contains(e.Message, "access denied") {
				continue
			}
			Fail("a NAT Gateway without addresses is its owner's to complete, not a reason to reject the identity: " + e.Message)
		}

		By("Attaching a Public IP, keeping the link: the pods egress through it without anything registered again")
		putBYOResource(natGatewayID, fmt.Sprintf(`{"location":%q,"sku":{"name":"StandardV2"},"properties":{"publicIpAddresses":%s,"publicIpAddressesV6":%s,"serviceGateway":{"id":%q}}}`,
			clusterLocation(), subResourceRefs(addresses.ipv4), subResourceRefs(addresses.ipv6), serviceGatewayResourceID()))
		Expect(byoRegisteredErr(cs, ns.Name, egressName, natGatewayID)).To(Succeed())
		carriesEgress := expectEgressThroughNATGateway(cs, ns.Name, egressPodName(egressName, 0), natGatewayID)

		By("Deleting the egress pod and checking the gateway is unlinked")
		deleteEgressPods(cs, ns.Name, egressName)
		eventuallyBYOUnlinked(egressName, natGatewayID)
		if !carriesEgress {
			Skip("control plane verified; no egress could be observed on this cluster (no pod showed an outbound address), so SNAT through the attached Public IP was not checked")
		}
	})
	It("should reject a BYO NAT Gateway that is not StandardV2", func() {
		suffix := ns.Name[len(ns.Name)-5:]
		byoRG := byoResourceGroup(suffix)
		egressName := "byo-sku-" + suffix

		By("Creating a Standard (not StandardV2) NAT Gateway")
		natGatewayID := byoNATGatewayARMID(byoRG, egressName)
		DeferCleanup(deleteBYOResource, natGatewayID)
		putBYOResource(natGatewayID, fmt.Sprintf(`{"location":%q,"sku":{"name":"Standard"}}`, clusterLocation()))

		By("Creating egress pods that name it: the identity must be rejected and nothing linked")
		createBYOEgressPods(cs, ns.Name, egressName, byoRG, 1)
		Expect(utils.WaitPodsToBeReady(cs, ns.Name)).To(Succeed())
		eventuallyRejected(cs, ns.Name, byoRG, "SKU")
		Expect(outboundServiceGoneErr(egressName)).To(Succeed(), "a rejected identity must not be registered")
		Expect(byoNATGatewayLink(natGatewayID)).To(BeEmpty(), "a rejected NAT Gateway must not be linked")
		expectNoManagedNATGateway(egressName)
	})

	It("should use a BYO NAT Gateway that has a Public IP prefix instead of a Public IP", func() {
		suffix := ns.Name[len(ns.Name)-5:]
		byoRG := byoResourceGroup(suffix)
		egressName := "byo-prefix-" + suffix

		By("Creating StandardV2 Public IP prefixes and a NAT Gateway that uses them")
		prefixes := byoAddresses{ipv4: createBYOPublicIPPrefix(byoRG, egressName+"-prefix", "IPv4", 31)}
		if clusterHasIPv6Node(cs) {
			prefixes.ipv6 = createBYOPublicIPPrefix(byoRG, egressName+"-prefix-v6", "IPv6", 127)
		}
		natGatewayID := byoNATGatewayARMID(byoRG, egressName)
		DeferCleanup(deleteBYOResource, natGatewayID)
		putBYOResource(natGatewayID, fmt.Sprintf(`{"location":%q,"sku":{"name":"StandardV2"},"properties":{"publicIpPrefixes":%s,"publicIpPrefixesV6":%s}}`,
			clusterLocation(), subResourceRefs(prefixes.ipv4), subResourceRefs(prefixes.ipv6)))

		By("Creating egress pods that name it")
		createBYOEgressPods(cs, ns.Name, egressName, byoRG, 1)
		Expect(utils.WaitPodsToBeReady(cs, ns.Name)).To(Succeed())
		eventuallyBYORegistered(cs, ns.Name, byoRG, egressName, natGatewayID, 3*time.Minute)
		Expect(strings.ToLower(byoNATGatewayLink(natGatewayID))).To(Equal(strings.ToLower(serviceGatewayResourceID())))
		expectBYOPrefixesAttached(natGatewayID, prefixes)

		By("Deleting the pods: the gateway and prefix are only unlinked")
		deleteEgressPods(cs, ns.Name, egressName)
		eventuallyBYOUnlinked(egressName, natGatewayID)
		expectBYOResourcesExist(natGatewayID, prefixes)
		expectBYOPrefixesAttached(natGatewayID, prefixes)
	})

	It("should keep two BYO egress identities on their own NAT Gateways", func() {
		suffix := ns.Name[len(ns.Name)-5:]
		byoRG := byoResourceGroup(suffix)
		first, second := "byo-one-"+suffix, "byo-two-"+suffix
		firstAddresses := createBYOAddresses(cs, byoRG, first)
		firstID := createBYONATGateway(byoRG, first, firstAddresses)
		secondAddresses := createBYOAddresses(cs, byoRG, second)
		secondID := createBYONATGateway(byoRG, second, secondAddresses)

		By("Creating pods for both identities")
		createBYOEgressPods(cs, ns.Name, first, byoRG, 1)
		createBYOEgressPods(cs, ns.Name, second, byoRG, 2)
		Expect(utils.WaitPodsToBeReady(cs, ns.Name)).To(Succeed())
		eventuallyBYORegistered(cs, ns.Name, byoRG, first, firstID, 3*time.Minute)
		eventuallyBYORegistered(cs, ns.Name, byoRG, second, secondID, 3*time.Minute)

		By("Deleting the first identity's pods: only its gateway is unlinked")
		deleteEgressPods(cs, ns.Name, first)
		eventuallyBYOUnlinked(first, firstID)
		expectBYOResourcesExist(firstID, firstAddresses)
		eventuallyBYORegistered(cs, ns.Name, byoRG, second, secondID, time.Minute)
		Expect(strings.ToLower(byoNATGatewayLink(secondID))).To(Equal(strings.ToLower(serviceGatewayResourceID())), "the second gateway must stay linked")
	})

	It("should run BYO and managed egress identities side by side, through scaling and label moves", func() {
		suffix := ns.Name[len(ns.Name)-5:]
		byoRG := byoResourceGroup(suffix)
		byoName, managedName := "byo-mix-"+suffix, "managed-mix-"+suffix
		addresses := createBYOAddresses(cs, byoRG, byoName)
		natGatewayID := createBYONATGateway(byoRG, byoName, addresses)
		managedID := byoNATGatewayARMID(resourceGroupName, outboundServiceName(managedName))

		By("Creating pods for both identities")
		createBYOEgressPods(cs, ns.Name, byoName, byoRG, 1)
		createEgressPods(cs, ns.Name, managedName, 1)
		Expect(utils.WaitPodsToBeReady(cs, ns.Name)).To(Succeed())
		eventuallyBYORegistered(cs, ns.Name, byoRG, byoName, natGatewayID, 3*time.Minute)
		eventuallyManagedRegistered(cs, ns.Name, managedName, managedID)
		out, err := runAz("rest", "--method", "get", "--url", armURL(managedID), "--query", "tags", "-o", "json")
		Expect(err).NotTo(HaveOccurred(), string(out))
		Expect(string(out)).To(ContainSubstring(fmt.Sprintf(`%q: %q`, consts.ServiceGatewayManagedTagKey, consts.ServiceGatewayManagedTagValue)))

		By("Scaling the BYO identity up to 3 pods and down to 1")
		createBYOEgressPodsFrom(cs, ns.Name, byoName, byoRG, 1, 2)
		Expect(utils.WaitPodsToBeReady(cs, ns.Name)).To(Succeed())
		eventuallyBYORegistered(cs, ns.Name, byoRG, byoName, natGatewayID, 2*time.Minute)
		for _, i := range []int{1, 2} {
			Expect(cs.CoreV1().Pods(ns.Name).Delete(context.TODO(), egressPodName(byoName, i), metav1.DeleteOptions{})).To(Succeed())
		}
		Eventually(func() (int, error) { return livePodCount(cs, ns.Name, byoName) }, 3*time.Minute, defaultPollInterval).Should(Equal(1))
		eventuallyBYORegistered(cs, ns.Name, byoRG, byoName, natGatewayID, 2*time.Minute)

		By("Moving the last BYO pod to the managed identity: the BYO gateway is unlinked, the managed one gains the pod")
		relabelEgressPod(cs, ns.Name, egressPodName(byoName, 0), managedName, "")
		eventuallyBYOUnlinked(byoName, natGatewayID)
		expectBYOResourcesExist(natGatewayID, addresses)
		eventuallyManagedRegistered(cs, ns.Name, managedName, managedID)
	})

	It("should keep inbound and BYO egress with the same raw identity independent", func() {
		service, err := cs.CoreV1().Services(ns.Name).Create(context.TODO(), &v1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "ownership", Namespace: ns.Name},
			Spec:       v1.ServiceSpec{Type: v1.ServiceTypeClusterIP, Ports: []v1.ServicePort{{Port: 80, Protocol: v1.ProtocolTCP}}},
		}, metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())
		identity := string(service.UID)
		byoRG := byoResourceGroup(ns.Name[len(ns.Name)-5:])
		addresses := createBYOAddresses(cs, byoRG, identity)
		natID := createBYONATGateway(byoRG, identity, addresses)
		createBYOEgressPods(cs, ns.Name, identity, byoRG, 1)
		Expect(utils.WaitPodsToBeReady(cs, ns.Name)).To(Succeed())
		eventuallyBYORegistered(cs, ns.Name, byoRG, identity, natID, 3*time.Minute)

		By("Retyping the Service while BYO egress uses the same raw identity")
		Eventually(func() error {
			current, getErr := cs.CoreV1().Services(ns.Name).Get(context.TODO(), service.Name, metav1.GetOptions{})
			if getErr != nil {
				return getErr
			}
			current.Spec.Type = v1.ServiceTypeLoadBalancer
			current.Spec.Selector = map[string]string{egressLabel: identity}
			current.Spec.Ports[0].TargetPort = intstr.FromInt(8080)
			_, updateErr := cs.CoreV1().Services(ns.Name).Update(context.TODO(), current, metav1.UpdateOptions{})
			return updateErr
		}, time.Minute, defaultPollInterval).Should(Succeed())
		inboundRegistered := func() error {
			want, podCount, listErr := livePodIPsForSelector(cs, ns.Name, map[string]string{egressLabel: identity}, service.Spec.IPFamilies)
			if listErr != nil {
				return listErr
			}
			if podCount != 1 {
				return fmt.Errorf("expected one Ready dual-traffic pod, got %d", podCount)
			}
			return serviceReconciledMatchErr(identity, want)
		}
		Eventually(func() error {
			if err := inboundRegistered(); err != nil {
				return err
			}
			return byoRegisteredErr(cs, ns.Name, identity, natID)
		}, 5*time.Minute, defaultPollInterval).Should(Succeed())
		service, err = utils.WaitServiceExposure(cs, ns.Name, service.Name, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(string(service.UID)).To(Equal(identity))
		pod, err := cs.CoreV1().Pods(ns.Name).Get(context.TODO(), egressPodName(identity, 0), metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred())
		Expect(pod.Labels[egressLabel]).To(Equal(identity))
		services, err := queryServiceGatewayServices()
		Expect(err).NotTo(HaveOccurred())
		for _, registered := range services.Value {
			Expect(registered.Name).NotTo(Equal(identity), "the raw identity must not be registered")
		}

		By("Removing BYO egress without deleting the inbound resources")
		deleteEgressPods(cs, ns.Name, identity)
		Eventually(func() (int, error) { return livePodCount(cs, ns.Name, identity) }, 3*time.Minute, defaultPollInterval).Should(BeZero())
		eventuallyBYOUnlinked(identity, natID)
		eventuallyServiceReconciled(cs, ns.Name, identity, 0, 3*time.Minute)
		expectBYOResourcesExist(natID, addresses)

		By("Recreating BYO egress while inbound remains registered")
		createBYOEgressPods(cs, ns.Name, identity, byoRG, 1)
		Expect(utils.WaitPodsToBeReady(cs, ns.Name)).To(Succeed())
		eventuallyBYORegistered(cs, ns.Name, byoRG, identity, natID, 3*time.Minute)
		Eventually(inboundRegistered, 3*time.Minute, defaultPollInterval).Should(Succeed())

		By("Deleting inbound while BYO egress remains registered")
		Expect(cs.CoreV1().Services(ns.Name).Delete(context.TODO(), service.Name, metav1.DeleteOptions{})).To(Succeed())
		eventuallyServiceDeleted(identity, 5*time.Minute)
		Eventually(func() error {
			_, getErr := cs.CoreV1().Services(ns.Name).Get(context.TODO(), service.Name, metav1.GetOptions{})
			if apierrors.IsNotFound(getErr) {
				return nil
			}
			if getErr != nil {
				return getErr
			}
			return fmt.Errorf("inbound Service %s is still being deleted", service.Name)
		}, 5*time.Minute, defaultPollInterval).Should(Succeed())
		eventuallyBYORegistered(cs, ns.Name, byoRG, identity, natID, 3*time.Minute)
		deleteEgressPods(cs, ns.Name, identity)
		eventuallyBYOUnlinked(identity, natID)
		expectBYOResourcesExist(natID, addresses)
	})

	It("should never take over the NAT Gateway of the default outbound service", func() {
		defaultServiceName, defaultNATGatewayID := defaultOutboundService()
		Expect(defaultNATGatewayID).NotTo(BeEmpty(), "the cluster must have a default outbound service")
		defaultName := strings.ToLower(resourceNameFromID(defaultNATGatewayID))
		defaultRG := resourceGroupFromID(defaultNATGatewayID)
		defaultLink := byoNATGatewayLink(defaultNATGatewayID)
		reservedIdentity := defaultName == "default-natgw" || outboundServiceName(defaultName) == "default-natgw" ||
			strings.EqualFold(outboundServiceName(defaultName), defaultServiceName)
		if len(validation.IsValidLabelValue(defaultName)) != 0 {
			Skip("the default gateway name cannot be expressed as an egress label")
		}
		By("Requesting the default gateway by its resource group and same-name identity: rejected")
		byoName := defaultName
		createBYOEgressPods(cs, ns.Name, byoName, defaultRG, 1)
		Expect(utils.WaitPodsToBeReady(cs, ns.Name)).To(Succeed())
		if reservedIdentity {
			eventuallyNamespaceEvent(cs, ns.Name, "ServiceGatewayReservedEgressLabel", time.Minute)
		} else {
			eventuallyRejected(cs, ns.Name, defaultRG, fmt.Sprintf("Egress identity %q", outboundServiceName(byoName)))
			Expect(outboundServiceGoneErr(byoName)).To(Succeed(), "no additional identity may use the default gateway")
		}
		deleteEgressPods(cs, ns.Name, byoName)
		Eventually(func() (int, error) { return livePodCount(cs, ns.Name, byoName) }, 2*time.Minute, defaultPollInterval).Should(BeZero())

		By("Checking the default outbound service and its NAT Gateway are untouched")
		Consistently(func() error {
			if got := defaultOutboundNATGatewayID(); !strings.EqualFold(got, defaultNATGatewayID) {
				return fmt.Errorf("the default outbound service now uses %q, want %q", got, defaultNATGatewayID)
			}
			if link := byoNATGatewayLink(defaultNATGatewayID); !strings.EqualFold(link, defaultLink) {
				return fmt.Errorf("the default outbound NAT Gateway is linked to %q, want %q", link, defaultLink)
			}
			return nil
		}, time.Minute, defaultPollInterval).Should(Succeed())
	})

	It("should never sweep or take over a NAT Gateway in the cluster resource group it did not create", func() {
		foreignName := "foreign-" + ns.Name[len(ns.Name)-5:]

		By("Creating an untagged NAT Gateway in the cluster resource group")
		foreignID := byoNATGatewayARMID(resourceGroupName, outboundServiceName(foreignName))
		DeferCleanup(deleteBYOResource, foreignID)
		putBYOResource(foreignID, fmt.Sprintf(`{"location":%q,"sku":{"name":"StandardV2"}}`, clusterLocation()))
		snapshot := natGatewayTagsAndLink(foreignID)
		Expect(snapshot).NotTo(ContainSubstring(consts.ServiceGatewayManagedTagKey))
		expectUnchanged := func() {
			Consistently(func() (string, error) {
				_, err := runAz("rest", "--method", "get", "--url", armURL(foreignID))
				if err != nil {
					return "", err
				}
				return natGatewayTagsAndLink(foreignID), nil
			}, time.Minute, defaultPollInterval).Should(Equal(snapshot), "the NAT Gateway must be neither deleted nor modified")
		}

		By("Creating egress pods named after it while the controller is running: rejected by the live ownership check")
		createEgressPods(cs, ns.Name, foreignName, 1)
		Expect(utils.WaitPodsToBeReady(cs, ns.Name)).To(Succeed())
		eventuallyRejected(cs, ns.Name, resourceGroupName, fmt.Sprintf("Egress identity %q", outboundServiceName(foreignName)))
		Expect(outboundServiceGoneErr(foreignName)).To(Succeed(), "a rejected identity must not be registered")
		deleteEgressPods(cs, ns.Name, foreignName)
		expectUnchanged()

		By("Rejecting explicit BYO selection of the cluster resource group")
		byoName := "byo-" + foreignName
		clearNamespaceEvents(cs, ns.Name)
		createBYOEgressPods(cs, ns.Name, byoName, resourceGroupName, 1)
		Expect(utils.WaitPodsToBeReady(cs, ns.Name)).To(Succeed())
		eventuallyRejected(cs, ns.Name, resourceGroupName, "is the cluster resource group")
		Expect(outboundServiceGoneErr(byoName)).To(Succeed(), "a rejected identity must not be registered")
		deleteEgressPods(cs, ns.Name, byoName)
		expectUnchanged()

		if !IsCCMClusterConfigured() {
			Skip("CCM cluster access is not configured; the start-up part of this spec needs a cloud-controller-manager restart")
		}
		By("Restarting the cloud-controller-manager, whose start-up cleanup must leave it alone")
		ccmClient, err := NewCCMClusterClient()
		Expect(err).NotTo(HaveOccurred())
		Expect(ccmClient.CrashCCMAndWaitForRecovery(context.TODO(), GetCCMRecoveryTimeout())).To(Succeed())
		expectUnchanged()

		By("Creating egress pods named after it again: rejected by the live ownership check")
		clearNamespaceEvents(cs, ns.Name)
		createEgressPods(cs, ns.Name, foreignName, 1)
		Expect(utils.WaitPodsToBeReady(cs, ns.Name)).To(Succeed())
		eventuallyRejected(cs, ns.Name, resourceGroupName, fmt.Sprintf("Egress identity %q", outboundServiceName(foreignName)))
		deleteEgressPods(cs, ns.Name, foreignName)
		expectUnchanged()
		Eventually(func() (int, error) { return livePodCount(cs, ns.Name, foreignName) }, 2*time.Minute, defaultPollInterval).Should(BeZero())

		By("Using a same-named BYO gateway in another RG despite the unrelated node-RG gateway")
		byoRG := byoResourceGroup(ns.Name[len(ns.Name)-5:])
		addresses := createBYOAddresses(cs, byoRG, foreignName)
		externalID := createBYONATGateway(byoRG, foreignName, addresses)
		createBYOEgressPods(cs, ns.Name, foreignName, byoRG, 1)
		Expect(utils.WaitPodsToBeReady(cs, ns.Name)).To(Succeed())
		eventuallyBYORegistered(cs, ns.Name, byoRG, foreignName, externalID, 3*time.Minute)
		deleteEgressPods(cs, ns.Name, foreignName)
		eventuallyBYOUnlinked(foreignName, externalID)
		expectUnchanged()
	})

	It("should keep treating a BYO NAT Gateway as BYO after the controller restarts", func() {
		if !IsCCMClusterConfigured() {
			Skip("CCM cluster access is not configured; cannot restart the cloud-controller-manager")
		}
		suffix := ns.Name[len(ns.Name)-5:]
		byoRG := byoResourceGroup(suffix)
		egressName := "byo-restart-" + suffix
		addresses := createBYOAddresses(cs, byoRG, egressName)
		natGatewayID := createBYONATGateway(byoRG, egressName, addresses)

		By("Registering an identity on the BYO NAT Gateway")
		createBYOEgressPods(cs, ns.Name, egressName, byoRG, 2)
		Expect(utils.WaitPodsToBeReady(cs, ns.Name)).To(Succeed())
		eventuallyBYORegistered(cs, ns.Name, byoRG, egressName, natGatewayID, 3*time.Minute)

		By("Restarting the cloud-controller-manager")
		ccmClient, err := NewCCMClusterClient()
		Expect(err).NotTo(HaveOccurred())
		Expect(ccmClient.CrashCCMAndWaitForRecovery(context.TODO(), GetCCMRecoveryTimeout())).To(Succeed())
		eventuallyBYORegistered(cs, ns.Name, byoRG, egressName, natGatewayID, 3*time.Minute)

		By("Deleting the pods: the restarted controller must only unlink the BYO NAT Gateway")
		deleteEgressPods(cs, ns.Name, egressName)
		eventuallyBYOUnlinked(egressName, natGatewayID)
		expectBYOResourcesExist(natGatewayID, addresses)
		expectNoManagedNATGateway(egressName)
	})

	It("should not hold the last egress pod when a lock prevents unlinking the BYO NAT Gateway", func() {
		suffix := ns.Name[len(ns.Name)-5:]
		byoRG := byoResourceGroup(suffix)
		egressName := "byo-lock-" + suffix
		addresses := createBYOAddresses(cs, byoRG, egressName)
		natGatewayID := createBYONATGateway(byoRG, egressName, addresses)

		By("Registering an identity on the BYO NAT Gateway")
		createBYOEgressPods(cs, ns.Name, egressName, byoRG, 1)
		Expect(utils.WaitPodsToBeReady(cs, ns.Name)).To(Succeed())
		eventuallyBYORegistered(cs, ns.Name, byoRG, egressName, natGatewayID, 3*time.Minute)

		By("Locking the BYO NAT Gateway read-only, then deleting the pod")
		lockID := natGatewayID + "/providers/Microsoft.Authorization/locks/byo-e2e-readonly"
		// Runs before the gateway's own cleanup: unlock, then clear the link the lock left behind.
		DeferCleanup(func() {
			_, _ = runAz("rest", "--method", "delete", "--url", "https://management.azure.com"+lockID+"?api-version=2016-09-01")
			if byoNATGatewayLink(natGatewayID) != "" {
				putBYONATGateway(byoRG, egressName, addresses)
			}
		})
		out, err := runAz("rest", "--method", "put", "--url", "https://management.azure.com"+lockID+"?api-version=2016-09-01",
			"--body", `{"properties":{"level":"ReadOnly","notes":"cloud-provider-azure e2e"}}`)
		if err != nil && strings.Contains(string(out), "AuthorizationFailed") {
			Skip("the test identity cannot create resource locks (Microsoft.Authorization/locks/write); the lock handling is covered by unit tests")
		}
		Expect(err).NotTo(HaveOccurred(), string(out))
		deleteEgressPods(cs, ns.Name, egressName)

		By("The pod must go away and the identity be unregistered; the link is left behind")
		Eventually(func() (int, error) { return livePodCount(cs, ns.Name, egressName) }, 5*time.Minute, defaultPollInterval).Should(BeZero(),
			"a lock on the BYO NAT Gateway must not hold the pod in Terminating")
		Eventually(func() error { return outboundServiceGoneErr(egressName) }, 3*time.Minute, defaultPollInterval).Should(Succeed())
		Expect(strings.ToLower(byoNATGatewayLink(natGatewayID))).To(Equal(strings.ToLower(serviceGatewayResourceID())),
			"the locked gateway cannot be unlinked, so its link stays")
		expectBYOResourcesExist(natGatewayID, addresses)
	})

	It("should reject reserved raw egress labels while allowing similar names", func() {
		defaultNATGatewayID := defaultOutboundNATGatewayID()
		Expect(defaultNATGatewayID).NotTo(BeEmpty(), "the cluster must have a default outbound service")

		for _, label := range []string{"default", "default-natgw"} {
			By(fmt.Sprintf("Rejecting the reserved raw label %q before registration or finalizers", label))
			createEgressPods(cs, ns.Name, label, 1)
			Expect(utils.WaitPodsToBeReady(cs, ns.Name)).To(Succeed())
			Eventually(func() bool {
				return namespaceHasEventContaining(cs, ns.Name, "ServiceGatewayReservedEgressLabel",
					fmt.Sprintf("Egress label %q is reserved", label))
			}, 2*time.Minute, defaultPollInterval).Should(BeTrue())
			pod, err := cs.CoreV1().Pods(ns.Name).Get(context.TODO(), egressPodName(label, 0), metav1.GetOptions{})
			Expect(err).NotTo(HaveOccurred())
			Expect(hasFinalizer(pod.Finalizers, serviceGatewayPodFinalizer)).To(BeFalse())
			if label == "default-natgw" {
				Expect(egressOutboundGoneErr(label)).To(Succeed(), "a rejected label must not create an extra service or Azure resources")
			}
			deleteEgressPods(cs, ns.Name, label)
			Eventually(func() (int, error) { return livePodCount(cs, ns.Name, label) }, 2*time.Minute, defaultPollInterval).Should(BeZero())
		}

		By("Creating an ordinary egress identity with a similar name")
		const ordinary = "default-natgw2"
		createEgressPods(cs, ns.Name, ordinary, 1)
		Expect(utils.WaitPodsToBeReady(cs, ns.Name)).To(Succeed())
		managedID := byoNATGatewayARMID(resourceGroupName, outboundServiceName(ordinary))
		Expect(strings.EqualFold(managedID, defaultNATGatewayID)).To(BeFalse())
		eventuallyManagedRegistered(cs, ns.Name, ordinary, managedID)

		By("Deleting the managed egress pod without touching the default outbound service")
		deleteEgressPods(cs, ns.Name, ordinary)
		Eventually(func() error { return egressOutboundGoneErr(ordinary) }, 6*time.Minute, defaultPollInterval).Should(Succeed())
		Consistently(func() string { return defaultOutboundNATGatewayID() }, time.Minute, defaultPollInterval).
			Should(Equal(defaultNATGatewayID), "the default outbound service must keep its NAT Gateway")
	})

	It("should use a BYO NAT Gateway that its owner already linked to the Service Gateway", func() {
		suffix := ns.Name[len(ns.Name)-5:]
		byoRG := byoResourceGroup(suffix)
		egressName := "byo-prelinked-" + suffix
		addresses := createBYOAddresses(cs, byoRG, egressName)
		natGatewayID := byoNATGatewayARMID(byoRG, egressName)
		DeferCleanup(deleteBYOResource, natGatewayID)
		putBYOResource(natGatewayID, fmt.Sprintf(`{"location":%q,"sku":{"name":"StandardV2"},"properties":{"publicIpAddresses":%s,"publicIpAddressesV6":%s,"serviceGateway":{"id":%q}}}`,
			clusterLocation(), subResourceRefs(addresses.ipv4), subResourceRefs(addresses.ipv6), serviceGatewayResourceID()))
		Expect(strings.ToLower(byoNATGatewayLink(natGatewayID))).To(Equal(strings.ToLower(serviceGatewayResourceID())), "precondition: linked by its owner")

		By("Creating egress pods that name it")
		createBYOEgressPods(cs, ns.Name, egressName, byoRG, 1)
		Expect(utils.WaitPodsToBeReady(cs, ns.Name)).To(Succeed())
		eventuallyBYORegistered(cs, ns.Name, byoRG, egressName, natGatewayID, 3*time.Minute)
		expectNoManagedNATGateway(egressName)

		By("Deleting the pods: the link is removed like any other BYO link")
		deleteEgressPods(cs, ns.Name, egressName)
		eventuallyBYOUnlinked(egressName, natGatewayID)
		expectBYOResourcesExist(natGatewayID, addresses)
	})

	It("should reject a BYO NAT Gateway linked to another Service Gateway and leave that link alone", func() {
		suffix := ns.Name[len(ns.Name)-5:]
		byoRG := byoResourceGroup(suffix)
		egressName := "byo-othersgw-" + suffix

		By("Creating another Service Gateway (with its own VNet) in the BYO resource group")
		otherVNetID := fmt.Sprintf("/subscriptions/%s/resourceGroups/%s/providers/Microsoft.Network/virtualNetworks/other-sgw-vnet-%s", subscriptionID, byoRG, suffix)
		DeferCleanup(deleteBYOResource, otherVNetID)
		putBYOResource(otherVNetID, fmt.Sprintf(`{"location":%q,"properties":{"addressSpace":{"addressPrefixes":["10.50.0.0/16"]}}}`, clusterLocation()))
		otherSGWID := fmt.Sprintf("/subscriptions/%s/resourceGroups/%s/providers/Microsoft.Network/serviceGateways/other-sgw-%s", subscriptionID, byoRG, suffix)
		DeferCleanup(deleteBYOResource, otherSGWID)
		putBYOResource(otherSGWID, fmt.Sprintf(`{"location":%q,"sku":{"name":"Standard","tier":"Regional"},"properties":{"virtualNetwork":{"id":%q}}}`, clusterLocation(), otherVNetID))

		By("Creating a BYO NAT Gateway linked to that other Service Gateway")
		addresses := createBYOAddresses(cs, byoRG, egressName)
		natGatewayID := byoNATGatewayARMID(byoRG, egressName)
		DeferCleanup(deleteBYOResource, natGatewayID)
		// Runs first: unlink it from the other Service Gateway so both can be deleted.
		DeferCleanup(func() { putBYONATGateway(byoRG, egressName, addresses) })
		putBYOResource(natGatewayID, fmt.Sprintf(`{"location":%q,"sku":{"name":"StandardV2"},"properties":{"publicIpAddresses":%s,"publicIpAddressesV6":%s,"serviceGateway":{"id":%q}}}`,
			clusterLocation(), subResourceRefs(addresses.ipv4), subResourceRefs(addresses.ipv6), otherSGWID))

		By("Creating egress pods that name it: rejected, and the other link kept")
		createBYOEgressPods(cs, ns.Name, egressName, byoRG, 1)
		Expect(utils.WaitPodsToBeReady(cs, ns.Name)).To(Succeed())
		eventuallyRejected(cs, ns.Name, byoRG, "already linked to Service Gateway")
		Expect(outboundServiceGoneErr(egressName)).To(Succeed(), "a rejected identity must not be registered")
		deleteEgressPods(cs, ns.Name, egressName)
		Consistently(func() string { return strings.ToLower(byoNATGatewayLink(natGatewayID)) }, time.Minute, defaultPollInterval).
			Should(Equal(strings.ToLower(otherSGWID)), "the link to the other Service Gateway must never be touched")
		expectNoManagedNATGateway(egressName)
	})

	It("should reuse and later delete a tagged managed NAT Gateway already in the cluster resource group", func() {
		egressName := "managed-tagged-" + ns.Name[len(ns.Name)-5:]

		By("Creating a NAT Gateway and Public IP with the CCM managed marker in the cluster resource group")
		pipID := createClusterPublicIP(PublicIPNameForEgress(egressName), true)
		natGatewayID := byoNATGatewayARMID(resourceGroupName, outboundServiceName(egressName))
		DeferCleanup(deleteBYOResource, natGatewayID)
		putBYOResource(natGatewayID, fmt.Sprintf(`{"location":%q,"sku":{"name":"StandardV2"},"tags":{%q:%q},"properties":{"publicIpAddresses":[{"id":%q}]}}`,
			clusterLocation(), consts.ServiceGatewayManagedTagKey, consts.ServiceGatewayManagedTagValue, pipID))

		By("Creating egress pods: the identity must use it as its managed NAT Gateway")
		createEgressPods(cs, ns.Name, egressName, 1)
		Expect(utils.WaitPodsToBeReady(cs, ns.Name)).To(Succeed())
		eventuallyManagedRegistered(cs, ns.Name, egressName, natGatewayID)

		By("Deleting the pods: the controller owns it and deletes it")
		deleteEgressPods(cs, ns.Name, egressName)
		eventuallyResourcesDeleted(natGatewayID, pipID)
	})

	It("should never adopt an untagged NAT Gateway with canonical managed resource names", func() {
		egressName := "managed-pretag-" + ns.Name[len(ns.Name)-5:]

		By("Creating an untagged NAT Gateway and Public IP with canonical managed names")
		pipID := createClusterPublicIP(PublicIPNameForEgress(egressName), false)
		natGatewayID := byoNATGatewayARMID(resourceGroupName, outboundServiceName(egressName))
		DeferCleanup(deleteBYOResource, natGatewayID)
		putBYOResource(natGatewayID, fmt.Sprintf(`{"location":%q,"sku":{"name":"StandardV2"},"properties":{"publicIpAddresses":[{"id":%q}]}}`, clusterLocation(), pipID))
		snapshot := natGatewayTagsAndLink(natGatewayID)

		By("Creating egress pods named after it: rejected, and it is neither tagged, linked nor deleted")
		createEgressPods(cs, ns.Name, egressName, 1)
		Expect(utils.WaitPodsToBeReady(cs, ns.Name)).To(Succeed())
		eventuallyRejected(cs, ns.Name, resourceGroupName, fmt.Sprintf("Egress identity %q", outboundServiceName(egressName)))
		Expect(outboundServiceGoneErr(egressName)).To(Succeed(), "a rejected identity must not be registered")
		deleteEgressPods(cs, ns.Name, egressName)
		Consistently(func() (string, error) {
			if _, err := runAz("rest", "--method", "get", "--url", armURL(pipID)); err != nil {
				return "", err
			}
			return natGatewayTagsAndLink(natGatewayID), nil
		}, time.Minute, defaultPollInterval).Should(Equal(snapshot), "an untagged NAT Gateway and its Public IP must be left as they are")
	})

	It("should move pods between BYO and managed egress identities", func() {
		suffix := ns.Name[len(ns.Name)-5:]
		byoRG := byoResourceGroup(suffix)
		first, second, managedName := "byo-move-a-"+suffix, "byo-move-b-"+suffix, "managed-move-"+suffix
		firstAddresses := createBYOAddresses(cs, byoRG, first)
		firstID := createBYONATGateway(byoRG, first, firstAddresses)
		secondAddresses := createBYOAddresses(cs, byoRG, second)
		secondID := createBYONATGateway(byoRG, second, secondAddresses)
		managedID := byoNATGatewayARMID(resourceGroupName, outboundServiceName(managedName))

		createBYOEgressPods(cs, ns.Name, first, byoRG, 1)
		createBYOEgressPods(cs, ns.Name, second, byoRG, 1)
		createEgressPods(cs, ns.Name, managedName, 1)
		Expect(utils.WaitPodsToBeReady(cs, ns.Name)).To(Succeed())
		eventuallyBYORegistered(cs, ns.Name, byoRG, first, firstID, 3*time.Minute)
		eventuallyBYORegistered(cs, ns.Name, byoRG, second, secondID, 3*time.Minute)
		eventuallyManagedRegistered(cs, ns.Name, managedName, managedID)

		By("Moving the first BYO identity's only pod to the second: the first gateway is unlinked")
		relabelEgressPod(cs, ns.Name, egressPodName(first, 0), second, byoRG)
		eventuallyBYOUnlinked(first, firstID)
		eventuallyBYORegistered(cs, ns.Name, byoRG, second, secondID, 3*time.Minute)

		By("Moving the managed identity's only pod to the first BYO identity, naming its NAT Gateway: the managed gateway is deleted, the BYO one linked again")
		relabelEgressPod(cs, ns.Name, egressPodName(managedName, 0), first, byoRG)
		eventuallyResourcesDeleted(managedID)
		eventuallyBYORegistered(cs, ns.Name, byoRG, first, firstID, 3*time.Minute)
		expectBYOResourcesExist(firstID, firstAddresses)
		expectBYOResourcesExist(secondID, secondAddresses)
	})

	It("should keep a BYO identity on its NAT Gateway when its last pod is replaced at once", func() {
		suffix := ns.Name[len(ns.Name)-5:]
		byoRG := byoResourceGroup(suffix)
		egressName := "byo-replace-" + suffix
		addresses := createBYOAddresses(cs, byoRG, egressName)
		natGatewayID := createBYONATGateway(byoRG, egressName, addresses)

		createBYOEgressPods(cs, ns.Name, egressName, byoRG, 1)
		Expect(utils.WaitPodsToBeReady(cs, ns.Name)).To(Succeed())
		eventuallyBYORegistered(cs, ns.Name, byoRG, egressName, natGatewayID, 3*time.Minute)

		By("Deleting the only pod and creating a replacement straight away")
		Expect(cs.CoreV1().Pods(ns.Name).Delete(context.TODO(), egressPodName(egressName, 0), metav1.DeleteOptions{})).To(Succeed())
		createBYOEgressPodsFrom(cs, ns.Name, egressName, byoRG, 1, 1)
		Eventually(func() (int, error) { return livePodCount(cs, ns.Name, egressName) }, 3*time.Minute, defaultPollInterval).Should(Equal(1))
		Expect(utils.WaitPodsToBeReady(cs, ns.Name)).To(Succeed())
		eventuallyBYORegistered(cs, ns.Name, byoRG, egressName, natGatewayID, 5*time.Minute)
		Expect(strings.ToLower(byoNATGatewayLink(natGatewayID))).To(Equal(strings.ToLower(serviceGatewayResourceID())))
		expectNoManagedNATGateway(egressName)
	})

	It("should unlink a BYO NAT Gateway whose pods were deleted while the controller was down", func() {
		if !IsCCMClusterConfigured() {
			Skip("CCM cluster access is not configured; cannot stop the cloud-controller-manager")
		}
		suffix := ns.Name[len(ns.Name)-5:]
		byoRG := byoResourceGroup(suffix)
		egressName := "byo-down-" + suffix
		addresses := createBYOAddresses(cs, byoRG, egressName)
		natGatewayID := createBYONATGateway(byoRG, egressName, addresses)
		createBYOEgressPods(cs, ns.Name, egressName, byoRG, 2)
		Expect(utils.WaitPodsToBeReady(cs, ns.Name)).To(Succeed())
		eventuallyBYORegistered(cs, ns.Name, byoRG, egressName, natGatewayID, 3*time.Minute)

		By("Stopping the cloud-controller-manager and deleting the pods while it is down")
		ccmClient, err := NewCCMClusterClient()
		Expect(err).NotTo(HaveOccurred())
		Expect(restart.stop(context.TODO(), ccmClient)).To(Succeed())
		deleteEgressPods(cs, ns.Name, egressName)
		Consistently(func() (int, error) { return livePodCount(cs, ns.Name, egressName) }, 30*time.Second, 5*time.Second).
			Should(Equal(2), "the cleanup finalizer must hold the pods while the controller is down")

		By("Starting the cloud-controller-manager: it must only unlink the BYO NAT Gateway and release the pods")
		Expect(restart.restore(context.TODO())).To(Succeed())
		Eventually(func() (int, error) { return livePodCount(cs, ns.Name, egressName) }, 6*time.Minute, defaultPollInterval).Should(BeZero())
		eventuallyBYOUnlinked(egressName, natGatewayID)
		expectBYOResourcesExist(natGatewayID, addresses)
		expectNoManagedNATGateway(egressName)
	})

	It("should sweep only its own orphaned NAT Gateways at start-up", func() {
		if !IsCCMClusterConfigured() {
			Skip("CCM cluster access is not configured; cannot restart the cloud-controller-manager")
		}
		suffix := ns.Name[len(ns.Name)-5:]
		tagged, preTag, foreign := "orphan-tagged-"+suffix, "orphan-pretag-"+suffix, "orphan-foreign-"+suffix

		By("Creating tagged, untagged and foreign unreferenced NAT Gateways in the cluster resource group")
		taggedPIP := createClusterPublicIP(PublicIPNameForEgress(tagged), true)
		taggedID := byoNATGatewayARMID(resourceGroupName, outboundServiceName(tagged))
		DeferCleanup(deleteBYOResource, taggedID)
		putBYOResource(taggedID, fmt.Sprintf(`{"location":%q,"sku":{"name":"StandardV2"},"tags":{%q:%q},"properties":{"publicIpAddresses":[{"id":%q}]}}`,
			clusterLocation(), consts.ServiceGatewayManagedTagKey, consts.ServiceGatewayManagedTagValue, taggedPIP))
		preTagPIP := createClusterPublicIP(PublicIPNameForEgress(preTag), false)
		preTagID := byoNATGatewayARMID(resourceGroupName, outboundServiceName(preTag))
		DeferCleanup(deleteBYOResource, preTagID)
		putBYOResource(preTagID, fmt.Sprintf(`{"location":%q,"sku":{"name":"StandardV2"},"properties":{"publicIpAddresses":[{"id":%q}]}}`, clusterLocation(), preTagPIP))
		preTagSnapshot := natGatewayTagsAndLink(preTagID)
		foreignID := byoNATGatewayARMID(resourceGroupName, foreign)
		DeferCleanup(deleteBYOResource, foreignID)
		putBYOResource(foreignID, fmt.Sprintf(`{"location":%q,"sku":{"name":"StandardV2"}}`, clusterLocation()))
		foreignSnapshot := natGatewayTagsAndLink(foreignID)

		By("Restarting the cloud-controller-manager")
		ccmClient, err := NewCCMClusterClient()
		Expect(err).NotTo(HaveOccurred())
		Expect(ccmClient.CrashCCMAndWaitForRecovery(context.TODO(), GetCCMRecoveryTimeout())).To(Succeed())

		By("Its own tagged orphan is deleted; the untagged NAT Gateways are kept")
		eventuallyResourcesDeleted(taggedID, taggedPIP)
		Consistently(func() ([]string, error) {
			for _, id := range []string{foreignID, preTagID, preTagPIP} {
				if _, err := runAz("rest", "--method", "get", "--url", armURL(id)); err != nil {
					return nil, err
				}
			}
			return []string{natGatewayTagsAndLink(foreignID), natGatewayTagsAndLink(preTagID)}, nil
		}, 2*time.Minute, defaultPollInterval).Should(Equal([]string{foreignSnapshot, preTagSnapshot}),
			"an untagged NAT Gateway, including one with canonical managed names, must never be swept or changed")
	})

	It("should handle missing write access to BYO NAT Gateways without holding pods", func() {
		ids := byoAccessTestIdentities()
		suffix := ns.Name[len(ns.Name)-5:]
		byoRG := byoResourceGroup(suffix)
		inUse := "byo-acc-used-" + suffix
		inUseAddresses := createBYOAddresses(cs, byoRG, inUse)
		inUseID := createBYONATGateway(byoRG, inUse, inUseAddresses)

		By("Registering an identity while the cluster identity has write access")
		createBYOEgressPods(cs, ns.Name, inUse, byoRG, 1)
		Expect(utils.WaitPodsToBeReady(cs, ns.Name)).To(Succeed())
		eventuallyBYORegistered(cs, ns.Name, byoRG, inUse, inUseID, 3*time.Minute)

		By("Reducing the cluster identity to Reader on the BYO resource group")
		restore := replaceClusterIdentityRoles(ids, byoRG, "Reader")
		DeferCleanup(func() {
			if byoNATGatewayLink(inUseID) != "" {
				putBYONATGateway(byoRG, inUse, inUseAddresses)
			}
		})

		By("Probing with new identities until one is rejected with access denied when linking")
		var probe, probeID string
		untilRoleChangeApplies(func(attempt int) bool {
			probe = fmt.Sprintf("byo-acc-probe-%s-%d", suffix, attempt)
			probeAddresses := createBYOAddresses(cs, byoRG, probe)
			probeID = createBYONATGateway(byoRG, probe, probeAddresses)
			name, id := probe, probeID
			DeferCleanup(func() { // a probe linked before the change applied, then denied its unlink
				if byoNATGatewayLink(id) != "" {
					putBYONATGateway(byoRG, name, probeAddresses)
				}
			})
			createBYOEgressPods(cs, ns.Name, probe, byoRG, 1)
			Expect(utils.WaitPodsToBeReady(cs, ns.Name)).To(Succeed())
			denied := false
			Eventually(func() bool {
				denied = namespaceHasEventContaining(cs, ns.Name, "ServiceGatewayEgressNATGatewayRejected",
					fmt.Sprintf("Egress identity %q cannot use NAT Gateway", outboundServiceName(name)), "access denied when linking")
				return denied || byoRegisteredErr(cs, ns.Name, name, id) == nil
			}, 3*time.Minute, defaultPollInterval).Should(BeTrue())
			if !denied {
				deleteEgressPods(cs, ns.Name, name) // linked before the change applied; try a new one
				Eventually(func() error { return outboundServiceGoneErr(name) }, 6*time.Minute, defaultPollInterval).Should(Succeed())
			}
			return denied
		})
		Expect(outboundServiceGoneErr(probe)).To(Succeed())

		By("Deleting the registered identity's pod: it must go away although the unlink is denied")
		deleteEgressPods(cs, ns.Name, inUse)
		Eventually(func() (int, error) { return livePodCount(cs, ns.Name, inUse) }, 6*time.Minute, defaultPollInterval).Should(BeZero(),
			"missing write access must not hold the pod in Terminating")
		Eventually(func() error { return outboundServiceGoneErr(inUse) }, 3*time.Minute, defaultPollInterval).Should(Succeed())
		Expect(strings.ToLower(byoNATGatewayLink(inUseID))).To(Equal(strings.ToLower(serviceGatewayResourceID())), "the denied unlink leaves the link")

		By("Restoring write access: the rejected identity is picked up without restarting its pod")
		restore()
		eventuallyBYORegistered(cs, ns.Name, byoRG, probe, probeID, 20*time.Minute)
		deleteEgressPods(cs, ns.Name, probe)
		eventuallyBYOUnlinked(probe, probeID)
	})

	It("should reject a BYO NAT Gateway it may not read, never fall back to a managed one, and use it once access is restored", func() {
		ids := byoAccessTestIdentities()
		suffix := ns.Name[len(ns.Name)-5:]
		byoRG := byoResourceGroup(suffix)
		egressName := "byo-noread-" + suffix
		addresses := createBYOAddresses(cs, byoRG, egressName)
		natGatewayID := createBYONATGateway(byoRG, egressName, addresses)

		By("Removing the cluster identity's access to the BYO resource group")
		restore := replaceClusterIdentityRoles(ids, byoRG, "")

		By("Probing with new identities that name a NAT Gateway that does not exist, until one is rejected because it may not be read")
		untilRoleChangeApplies(func(attempt int) bool {
			// A probe never links anything: its same-named gateway is absent.
			probe := fmt.Sprintf("byo-noread-probe-%s-%d", suffix, attempt)
			createBYOEgressPods(cs, ns.Name, probe, byoRG, 1)
			Expect(utils.WaitPodsToBeReady(cs, ns.Name)).To(Succeed())
			rejected := fmt.Sprintf("Egress identity %q cannot be used", outboundServiceName(probe))
			denied := false
			Eventually(func() bool {
				denied = namespaceHasEventContaining(cs, ns.Name, "ServiceGatewayEgressNATGatewayRejected", rejected, "access denied when reading")
				return denied || namespaceHasEventContaining(cs, ns.Name, "ServiceGatewayEgressNATGatewayRejected", rejected, "not found in resource group")
			}, 3*time.Minute, defaultPollInterval).Should(BeTrue())
			deleteEgressPods(cs, ns.Name, probe)
			Eventually(func() (int, error) { return livePodCount(cs, ns.Name, probe) }, 6*time.Minute, defaultPollInterval).Should(BeZero(),
				"a rejected identity must not hold its pods")
			return denied
		})

		By("Creating the identity's pod while access is denied: rejected, no managed NAT Gateway, nothing linked")
		createBYOEgressPods(cs, ns.Name, egressName, byoRG, 1)
		Expect(utils.WaitPodsToBeReady(cs, ns.Name)).To(Succeed())
		Eventually(func() bool {
			return namespaceHasEventContaining(cs, ns.Name, "ServiceGatewayEgressNATGatewayRejected",
				fmt.Sprintf("Egress identity %q cannot be used", outboundServiceName(egressName)), "access denied when reading")
		}, 3*time.Minute, defaultPollInterval).Should(BeTrue())
		Expect(outboundServiceGoneErr(egressName)).To(Succeed(), "an identity whose NAT Gateway may not be read must not be registered")
		expectNoManagedNATGateway(egressName)
		Expect(byoNATGatewayLink(natGatewayID)).To(BeEmpty(), "a NAT Gateway that may not be read must not be linked")

		By("Restoring access: the identity is created on its BYO NAT Gateway without restarting its pod")
		restore()
		eventuallyBYORegistered(cs, ns.Name, byoRG, egressName, natGatewayID, 20*time.Minute)
		expectNoManagedNATGateway(egressName)
		deleteEgressPods(cs, ns.Name, egressName)
		eventuallyBYOUnlinked(egressName, natGatewayID)
		expectBYOResourcesExist(natGatewayID, addresses)
	})
})

type outboundCCMRestart struct {
	client   *CCMClusterClient
	replicas int32
}

func (r *outboundCCMRestart) stop(ctx context.Context, client *CCMClusterClient) error {
	deployment, err := client.ClientSet.AppsV1().Deployments(client.Namespace).Get(ctx, ccmDeploymentName, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("reading CCM replicas before shutdown: %w", err)
	}
	if deployment.Spec.Replicas == nil || *deployment.Spec.Replicas < 1 {
		return errors.New("cannot restart CCM without a positive desired replica count")
	}

	// Save the target before scaling: a failed request may still have taken effect.
	r.client, r.replicas = client, *deployment.Spec.Replicas
	if err := scaleCCMDeployment(ctx, client, 0); err != nil {
		return err
	}
	return waitForCCMFullyDown(ctx, client, GetCCMRecoveryTimeout())
}

func (r *outboundCCMRestart) restore(ctx context.Context) error {
	if r.client == nil {
		return nil
	}
	if err := scaleCCMDeployment(ctx, r.client, r.replicas); err != nil {
		return err
	}
	deployments := r.client.ClientSet.AppsV1().Deployments(r.client.Namespace)
	err := wait.PollUntilContextTimeout(ctx, CCMRecoveryPollInterval, GetCCMRecoveryTimeout(), true, func(ctx context.Context) (bool, error) {
		deployment, err := deployments.Get(ctx, ccmDeploymentName, metav1.GetOptions{})
		if err != nil {
			utils.Logf("Error checking CCM recovery: %v", err)
			return false, nil
		}
		return deployment.Spec.Replicas != nil && *deployment.Spec.Replicas == r.replicas &&
			deployment.Status.ObservedGeneration >= deployment.Generation && deployment.Status.ReadyReplicas == r.replicas, nil
	})
	if err != nil {
		return fmt.Errorf("waiting for %d ready CCM replicas: %w", r.replicas, err)
	}
	*r = outboundCCMRestart{}
	return nil
}

func TestOutboundCCMRestart(t *testing.T) {
	for _, tc := range []struct {
		name        string
		replicas    int32
		failStop    bool
		failRestore bool
	}{
		{name: "single replica", replicas: 1},
		{name: "multiple replicas", replicas: 3},
		{name: "lost scale-down response", replicas: 2, failStop: true},
		{name: "cleanup retries failed restore", replicas: 3, failRestore: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			cs := fake.NewSimpleClientset()
			ccm := &CCMClusterClient{ClientSet: cs, Namespace: "test"}
			desired := tc.replicas
			deployment := &appsv1.Deployment{Spec: appsv1.DeploymentSpec{Replicas: &desired}}
			cs.PrependReactor("get", "deployments", func(k8stesting.Action) (bool, runtime.Object, error) {
				return true, deployment.DeepCopy(), nil
			})
			var writes []int32
			cs.PrependReactor("update", "deployments", func(a k8stesting.Action) (bool, runtime.Object, error) {
				g.Expect(a.GetSubresource()).To(Equal("scale"))
				scale := a.(k8stesting.UpdateAction).GetObject().(*autoscalingv1.Scale)
				g.Expect(scale.Name).To(Equal(ccmDeploymentName))
				desired = scale.Spec.Replicas
				writes = append(writes, desired)
				deployment.Status.ReadyReplicas = desired
				if (tc.failStop && len(writes) == 1) || (tc.failRestore && len(writes) == 2) {
					return true, nil, errors.New("scale response lost")
				}
				return true, scale, nil
			})

			var restart outboundCCMRestart
			g.Expect(restart.stop(t.Context(), ccm) != nil).To(Equal(tc.failStop))
			g.Expect(desired).To(BeZero())
			if !tc.failStop {
				g.Expect(restart.restore(t.Context()) != nil).To(Equal(tc.failRestore))
			}
			g.Expect(restart.restore(t.Context())).To(Succeed(), "AfterEach must restore only unfinished restarts")
			want := []int32{0, tc.replicas}
			if tc.failRestore {
				want = append(want, tc.replicas)
			}
			g.Expect(writes).To(Equal(want))
		})
	}
}

func TestOutboundCCMRestartRequiresOriginalScale(t *testing.T) {
	for _, tc := range []struct {
		name     string
		replicas *int32
		readErr  error
	}{
		{name: "read failed", readErr: errors.New("API unavailable")},
		{name: "missing replica count"},
		{name: "already stopped", replicas: new(int32)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			cs := fake.NewSimpleClientset()
			cs.PrependReactor("get", "deployments", func(k8stesting.Action) (bool, runtime.Object, error) {
				return true, &appsv1.Deployment{Spec: appsv1.DeploymentSpec{Replicas: tc.replicas}}, tc.readErr
			})
			var restart outboundCCMRestart
			g.Expect(restart.stop(t.Context(), &CCMClusterClient{ClientSet: cs, Namespace: "test"})).To(HaveOccurred())
			g.Expect(restart.restore(t.Context())).To(Succeed())
			g.Expect(cs.Actions()).To(HaveLen(1), "only the initial deployment read is allowed")
		})
	}
}

func TestOutboundCCMRestoreRequiresCurrentReadyReplicas(t *testing.T) {
	for _, tc := range []struct {
		name           string
		desired, ready int32
		observed       int64
	}{
		{"one ready pod", 3, 1, 2},
		{"stale status", 3, 3, 1},
		{"wrong scale", 1, 3, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			cs := fake.NewSimpleClientset()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			cs.PrependReactor("update", "deployments", func(a k8stesting.Action) (bool, runtime.Object, error) {
				return true, a.(k8stesting.UpdateAction).GetObject(), nil
			})
			cs.PrependReactor("get", "deployments", func(k8stesting.Action) (bool, runtime.Object, error) {
				cancel() // Only allow the first readiness check.
				return true, &appsv1.Deployment{
					ObjectMeta: metav1.ObjectMeta{Generation: 2},
					Spec:       appsv1.DeploymentSpec{Replicas: &tc.desired},
					Status:     appsv1.DeploymentStatus{ObservedGeneration: tc.observed, ReadyReplicas: tc.ready},
				}, nil
			})
			restart := outboundCCMRestart{client: &CCMClusterClient{ClientSet: cs, Namespace: "test"}, replicas: 3}
			g.Expect(restart.restore(ctx)).To(MatchError(context.Canceled))
			g.Expect(restart.client).NotTo(BeNil(), "AfterEach still needs to recover CCM")
		})
	}
}

// livePodIPsWithLabel returns the address set the pods carrying labelKey=labelValue should have
// registered. Egress specs compare against this set rather than a count: after a partial deletion
// only the set can distinguish the surviving pods from the deleted ones.
func livePodIPsWithLabel(cs clientset.Interface, namespace, labelKey, labelValue string) (map[string]struct{}, int, error) {
	pods, err := cs.CoreV1().Pods(namespace).List(context.TODO(), metav1.ListOptions{
		LabelSelector: labels.SelectorFromSet(map[string]string{labelKey: labelValue}).String(),
	})
	if err != nil {
		return nil, 0, err
	}
	ready := make([]v1.Pod, 0, len(pods.Items))
	for i := range pods.Items {
		if pods.Items[i].DeletionTimestamp == nil &&
			(pods.Items[i].Status.Phase == v1.PodRunning || pods.Items[i].Status.Phase == v1.PodPending) {
			ready = append(ready, pods.Items[i])
		}
	}
	addresses, err := egressPodIPSet(ready)
	if err == nil && len(ready) > 0 && len(addresses) == 0 {
		err = fmt.Errorf("no eligible egress addresses for %d active pods in namespace %s", len(ready), namespace)
	}
	return addresses, len(ready), err
}

func dualTrafficAddressesMatchErr(locations []ServiceGatewayAddressLocation, outbound, inbound string, wantEgress, wantInbound map[string]struct{}, afterDeletion bool) error {
	egressIPs, err := registeredAddressesIn(locations, outbound)
	if err != nil {
		return err
	}
	if err := registeredAddressSetsMatchErr(outbound, egressIPs, wantEgress); err != nil {
		return err
	}
	inboundIPs, err := registeredAddressesIn(locations, inbound)
	if err != nil {
		return err
	}
	if err := registeredAddressSetsMatchErr(inbound, inboundIPs, wantInbound); err != nil {
		return err
	}
	// Inbound serves only the Service's IP families; egress can include both.
	for ip := range inboundIPs {
		if _, ok := egressIPs[ip]; !ok {
			return fmt.Errorf("inbound address %s for %s is not registered for egress on %s", ip, inbound, outbound)
		}
	}
	if afterDeletion {
		return dualTrafficLocationsUniqueErr(locations, outbound, inbound)
	}
	return nil
}

func dualTrafficLocationsUniqueErr(locations []ServiceGatewayAddressLocation, outbound, inbound string) error {
	type registration struct{ service, ip string }
	nodes := make(map[registration]string)
	for _, location := range locations {
		if strings.EqualFold(location.AddressUpdateAction, "Delete") {
			continue
		}
		for _, addr := range location.Addresses {
			for _, service := range addr.Services {
				if service != outbound && service != inbound {
					continue
				}
				key := registration{service, net.ParseIP(addr.Address).String()}
				if previous, ok := nodes[key]; ok && !ipEqual(previous, location.AddressLocation) {
					return fmt.Errorf("address %s for %s is still registered at both %s and %s", key.ip, service, previous, location.AddressLocation)
				}
				nodes[key] = location.AddressLocation
			}
		}
	}
	return nil
}

func TestDualTrafficAddressesMatchErr(t *testing.T) {
	const outbound, inbound = "dual-natgw", "web-lb"
	v4 := map[string]struct{}{"10.1.0.1": {}}
	v6 := map[string]struct{}{"fd00:1::1": {}}
	both := map[string]struct{}{"10.1.0.1": {}, "fd00:1::1": {}}
	for _, tc := range []struct {
		name                    string
		egressV6, inboundV6     string
		wantEgress, wantInbound map[string]struct{}
		wantErr                 string
	}{
		{"IPv4 only", "", "", v4, v4, ""},
		{"IPv4 service on dual-stack pods", "FD00:1::1", "", both, v4, ""},
		{"equivalent IPv6 in both services", "FD00:1::1", "fd00:0001:0:0:0:0:0:1", both, v6, ""},
		{"stale survivor", "fd00:1::2", "", both, v4, "missing [fd00:1::1]"},
		{"missing inbound", "fd00:1::1", "", both, both, "missing [fd00:1::1]"},
		{"invalid inbound", "fd00:1::1", "fd00:::1", both, both, "invalid IP address"},
		{"disjoint sets", "", "fd00:1::1", v4, v6, "not registered for egress"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			services := []string{outbound}
			if _, ok := tc.wantInbound["10.1.0.1"]; ok {
				services = append(services, inbound)
			}
			locations := []ServiceGatewayAddressLocation{
				{AddressLocation: "10.0.0.1", Addresses: []Address{{Address: "10.1.0.1", Services: services}}},
				{AddressLocation: "10.0.0.2", Addresses: []Address{{Address: "10.1.0.1", Services: services}}},
				{AddressUpdateAction: "Delete", Addresses: []Address{{Address: "10.1.0.9", Services: []string{outbound, inbound}}}},
			}
			for service, ip := range map[string]string{outbound: tc.egressV6, inbound: tc.inboundV6} {
				if ip != "" {
					locations = append(locations, ServiceGatewayAddressLocation{
						AddressLocation: "fd00::1", Addresses: []Address{{Address: ip, Services: []string{service}}},
					})
				}
			}
			err := dualTrafficAddressesMatchErr(locations, outbound, inbound, tc.wantEgress, tc.wantInbound, false)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("got %v, want error containing %q", err, tc.wantErr)
			}
		})
	}
}

func TestDualTrafficAddressesAfterDeletion(t *testing.T) {
	const outbound, inbound = "dual-natgw", "web-lb"
	want := map[string]struct{}{"10.1.0.1": {}, "fd00:1::1": {}}
	for _, tc := range []struct {
		name, node, ip, service, action string
		wantErr                         bool
	}{
		{"outbound on two nodes", "10.0.0.2", "10.1.0.1", outbound, "", true},
		{"inbound on two nodes", "10.0.0.2", "10.1.0.1", inbound, "", true},
		{"IPv6 on two nodes", "fd00::2", "FD00:1::01", outbound, "", true},
		{"same node", "10.0.0.1", "10.1.0.1", inbound, "", false},
		{"equivalent IPv6 node", "FD00:0:0:0:0:0:0:1", "fd00:1::1", outbound, "", false},
		{"deleted location", "10.0.0.2", "10.1.0.1", inbound, "Delete", false},
		{"unrelated service on two nodes", "10.0.0.2", "10.1.0.1", "other-lb", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			services := []string{outbound, inbound, "other-lb"}
			locations := []ServiceGatewayAddressLocation{
				{AddressLocation: "10.0.0.1", Addresses: []Address{{Address: "10.1.0.1", Services: services}}},
				{AddressLocation: "fd00::1", Addresses: []Address{{Address: "fd00:1::1", Services: services}}},
				{AddressLocation: tc.node, AddressUpdateAction: tc.action, Addresses: []Address{{Address: tc.ip, Services: []string{tc.service}}}},
			}
			err := dualTrafficAddressesMatchErr(locations, outbound, inbound, want, want, true)
			if tc.wantErr {
				if err == nil || !strings.Contains(err.Error(), tc.service) || !strings.Contains(err.Error(), tc.node) {
					t.Fatalf("got %v, want duplicate registration for %s on %s", err, tc.service, tc.node)
				}
			} else if err != nil {
				t.Fatal(err)
			}
		})
	}
}

// byoResourceAPIVersion supports StandardV2 NAT Gateways and Public IPs.
const byoResourceAPIVersion = "2025-05-01"

// byoGrantedResourceGroups tracks resource groups granted access by this spec,
// which may still be waiting for RBAC propagation.
var byoGrantedResourceGroups = map[string]bool{}

func byoResourceGroup(suffix string) string {
	rg := createEgressResourceGroup("e2e-sgw-byo-" + suffix)
	ids := clusterIdentityObjectIDs()
	grantEgressNetworkContributor(rg, ids)
	if len(ids) > 0 {
		byoGrantedResourceGroups[rg] = true
		DeferCleanup(func() { delete(byoGrantedResourceGroups, rg) })
	}
	return rg
}

// createEgressResourceGroup registers cleanup before creation, in reverse dependency order.
func createEgressResourceGroup(rg string) string {
	// An authorization refusal may also prevent checking or deleting the group.
	refused := false
	DeferCleanup(func() {
		if refused {
			return
		}
		if out, err := runAz("group", "exists", "--subscription", subscriptionID, "--name", rg); err == nil && strings.TrimSpace(string(out)) == "false" {
			return
		}
		out, err := runAz("group", "delete", "--subscription", subscriptionID, "--name", rg, "--yes")
		Expect(err).NotTo(HaveOccurred(), "deleting test resource group %s: %s", rg, string(out))
	})
	out, err := runAz("group", "create", "--subscription", subscriptionID, "--name", rg, "--location", clusterLocation(),
		"--tags", "purpose=cloud-provider-azure-e2e", "--output", "none")
	if err != nil && strings.Contains(string(out), "AuthorizationFailed") {
		refused = true
		Skip(fmt.Sprintf("the test identity cannot create resource group %s: %s", rg, string(out)))
	}
	Expect(err).NotTo(HaveOccurred(), string(out))
	return rg
}

func grantEgressNetworkContributor(rg string, ids []string) {
	scope := fmt.Sprintf("/subscriptions/%s/resourceGroups/%s", subscriptionID, rg)
	for _, id := range ids {
		DeferCleanup(func() {
			_, _ = runAz("role", "assignment", "delete", "--assignee", id, "--role", "Network Contributor", "--scope", scope)
		})
		out, err := runAz("role", "assignment", "create", "--assignee-object-id", id, "--assignee-principal-type", "ServicePrincipal",
			"--role", "Network Contributor", "--scope", scope)
		Expect(err).NotTo(HaveOccurred(), string(out))
	}
}

type egressIdleGatewayState struct {
	ID, ETag, State, Link string
	Idle                  *int32
	IPv4, IPv6            []string
	Tags                  map[string]string
}

func namespaceEventAbsentErr(cs clientset.Interface, namespace, reason string) error {
	events, err := cs.CoreV1().Events(namespace).List(context.TODO(), metav1.ListOptions{})
	if err != nil {
		return fmt.Errorf("listing events in %s: %w", namespace, err)
	}
	for _, event := range events.Items {
		if event.Reason == reason {
			return fmt.Errorf("unexpected %s event in %s: %s", reason, namespace, event.Message)
		}
	}
	return nil
}

func TestNamespaceEventAbsentErr(t *testing.T) {
	for _, test := range []struct {
		name, reason string
		listError    bool
		wantError    bool
	}{
		{name: "no events"},
		{name: "other event", reason: "Other"},
		{name: "unexpected event", reason: "InvalidEgressConfig", wantError: true},
		{name: "read failure is not absence", listError: true, wantError: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			cs := fake.NewSimpleClientset()
			if test.reason != "" {
				_, err := cs.CoreV1().Events("test").Create(context.TODO(), &v1.Event{
					ObjectMeta: metav1.ObjectMeta{Namespace: "test", Name: "event"}, Reason: test.reason,
				}, metav1.CreateOptions{})
				if err != nil {
					t.Fatal(err)
				}
			}
			if test.listError {
				cs.PrependReactor("list", "events", func(k8stesting.Action) (bool, runtime.Object, error) {
					return true, nil, errors.New("API unavailable")
				})
			}
			if err := namespaceEventAbsentErr(cs, "test", "InvalidEgressConfig"); (err != nil) != test.wantError {
				t.Fatalf("error=%v, want error=%v", err, test.wantError)
			}
		})
	}
}

const egressGatewayQuery = "{ID:id,ETag:etag,State:properties.provisioningState,Idle:properties.idleTimeoutInMinutes," +
	"IPv4:properties.publicIpAddresses[].id,IPv6:properties.publicIpAddressesV6[].id,Link:properties.serviceGateway.id,Tags:tags}"

func readEgressIdleGateway(id string) (egressIdleGatewayState, error) {
	var state egressIdleGatewayState
	out, err := runAz("rest", "--method", "get", "--url", armURL(id), "--query", egressGatewayQuery, "-o", "json")
	if err != nil {
		return state, fmt.Errorf("reading egress NAT Gateway %s: %w: %s", id, err, out)
	}
	if err := json.Unmarshal(out, &state); err != nil {
		return state, fmt.Errorf("decoding egress NAT Gateway %s: %w", id, err)
	}
	if !strings.EqualFold(state.ID, id) || state.ETag == "" || !strings.EqualFold(state.State, "Succeeded") {
		return state, fmt.Errorf("NAT Gateway %s is not ready: ID=%q ETag=%q state=%q", id, state.ID, state.ETag, state.State)
	}
	if state.Idle == nil {
		minutes := int32(4)
		state.Idle = &minutes
	}
	state.ID = id
	state.Link = strings.ToLower(state.Link)
	state.IPv4 = canonicalEgressPublicIPIDs(state.IPv4)
	state.IPv6 = canonicalEgressPublicIPIDs(state.IPv6)
	return state, nil
}

func canonicalEgressPublicIPIDs(ids []string) []string {
	if len(ids) == 0 {
		return nil
	}
	for i, id := range ids {
		ids[i] = strings.ToLower(id)
	}
	slices.Sort(ids)
	return ids
}

func TestReadEgressIdleGateway(t *testing.T) {
	const network = "/subscriptions/test/resourceGroups/rg/providers/Microsoft.Network/"
	const natID = network + "natGateways/payments"
	const pip = network + "publicIPAddresses/payments"
	directory := t.TempDir()
	script := "#!/bin/sh\nprintf '%s' \"$NAT_JSON\"\n"
	// #nosec G306 -- owner-only executable Azure CLI fixture.
	NewWithT(t).Expect(os.WriteFile(filepath.Join(directory, "az"), []byte(script), 0o700)).To(Succeed())
	t.Setenv("PATH", directory)

	for _, tc := range []struct {
		name          string
		before, after []string
	}{
		{"single stack", nil, []string{}},
		{"dual stack", []string{pip + "-v6"}, []string{strings.ToUpper(pip + "-v6")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			read := func(reply egressIdleGatewayState) egressIdleGatewayState {
				t.Helper()
				data, err := json.Marshal(reply)
				g.Expect(err).NotTo(HaveOccurred())
				t.Setenv("NAT_JSON", string(data))
				state, err := readEgressIdleGateway(natID)
				g.Expect(err).NotTo(HaveOccurred())
				return state
			}
			reply := egressIdleGatewayState{
				ID: natID, ETag: "AbC", State: "Succeeded", Link: network + "serviceGateways/sgw",
				IPv4: []string{pip, pip + "-b"}, IPv6: tc.before,
			}
			baseline := read(reply)
			reply.ID = strings.ToUpper(natID)
			reply.Link = strings.ToUpper(reply.Link)
			reply.IPv4 = []string{strings.ToUpper(pip + "-b"), pip}
			reply.IPv6 = tc.after
			g.Expect(read(reply)).To(Equal(baseline))
			_, err := readEgressIdleGateway(natID + "-other")
			g.Expect(err).To(HaveOccurred())

			reply.ETag = "abc"
			g.Expect(read(reply)).NotTo(Equal(baseline))
			reply.ETag = baseline.ETag
			reply.IPv4 = append(reply.IPv4, pip)
			g.Expect(read(reply)).NotTo(Equal(baseline))
		})
	}
}

func eventuallyEgressIdleTimeout(id string, wanted int32) egressIdleGatewayState {
	var state egressIdleGatewayState
	Eventually(func() error {
		var err error
		state, err = readEgressIdleGateway(id)
		if err != nil {
			return err
		}
		if *state.Idle != wanted {
			return fmt.Errorf("NAT Gateway %s idle timeout is %d, want %d", id, *state.Idle, wanted)
		}
		return nil
	}, 4*time.Minute, defaultPollInterval).Should(Succeed())
	return state
}

func managedEgressPIPID(identity string) string {
	return fmt.Sprintf("/subscriptions/%s/resourceGroups/%s/providers/Microsoft.Network/publicIPAddresses/%s",
		subscriptionID, resourceGroupName, PublicIPNameForEgress(identity))
}

func managedCountStateErr(state egressIdleGatewayState, base string, v4, v6 int, minutes int32) error {
	if state.Tags[consts.ServiceGatewayManagedTagKey] != consts.ServiceGatewayManagedTagValue {
		return fmt.Errorf("NAT Gateway %s lacks the managed marker", state.ID)
	}
	if state.Idle == nil || *state.Idle != minutes || !strings.EqualFold(state.Link, serviceGatewayResourceID()) {
		return fmt.Errorf("NAT Gateway %s does not have the expected timeout %d or SGW link", state.ID, minutes)
	}
	for family, count := range []int{v4, v6} {
		first, got := base, state.IPv4
		if family == 1 {
			first, got = base+"-v6", state.IPv6
		}
		want := make([]string, 0, count)
		for i := 1; i <= count; i++ {
			id := first
			if i > 1 {
				id = fmt.Sprintf("%s-%d", first, i)
			}
			want = append(want, id)
		}
		if !slices.Equal(got, canonicalEgressPublicIPIDs(want)) {
			return fmt.Errorf("NAT Gateway %s public IPs %v, want %v", state.ID, got, want)
		}
	}
	return nil
}

func checkedEgressAddresses(state egressIdleGatewayState) map[string]string {
	addresses := make(map[string]string)
	for _, id := range slices.Concat(state.IPv4, state.IPv6) {
		out, err := runAz("rest", "--method", "get", "--url", armURL(id), "--query",
			"{IP:properties.ipAddress,Tags:tags,NAT:properties.natGateway.id}", "-o", "json")
		Expect(err).NotTo(HaveOccurred())
		var ip struct {
			IP, NAT string
			Tags    map[string]string
		}
		Expect(json.Unmarshal(out, &ip)).To(Succeed())
		Expect(ip.Tags).To(HaveKeyWithValue(consts.ServiceGatewayManagedTagKey, consts.ServiceGatewayManagedTagValue))
		Expect(strings.EqualFold(ip.NAT, state.ID)).To(BeTrue(), "wrong NAT for %s: %s", id, ip.NAT)
		parsed := net.ParseIP(ip.IP)
		Expect(parsed).NotTo(BeNil(), id)
		Expect(parsed.To4() != nil).To(Equal(slices.Contains(state.IPv4, id)))
		addresses[id] = parsed.String()
	}
	return addresses
}

func managedEgressAttachmentsErr(state egressIdleGatewayState, pipID string, wantIPv6 bool) error {
	wantV4 := []string{pipID}
	var wantV6 []string
	if wantIPv6 {
		wantV6 = []string{pipID + "-v6"}
	}
	if !slices.EqualFunc(state.IPv4, wantV4, strings.EqualFold) || !slices.EqualFunc(state.IPv6, wantV6, strings.EqualFold) {
		return fmt.Errorf("NAT Gateway %s has public IPs IPv4 %v, IPv6 %v; want IPv4 %v, IPv6 %v",
			state.ID, state.IPv4, state.IPv6, wantV4, wantV6)
	}
	return nil
}

func TestManagedCountState(t *testing.T) {
	const base = "/subscriptions/sub/resourcegroups/rg/providers/microsoft.network/publicipaddresses/payments-natgw-pip"
	for _, tc := range []struct {
		name    string
		v4, v6  []string
		wantErr bool
	}{
		{"both families", []string{base, base + "-2"}, []string{base + "-v6"}, false},
		{"duplicate", []string{base, base}, []string{base + "-v6"}, true},
		{"skipped slot", []string{base, base + "-3"}, []string{base + "-v6"}, true},
		{"family swapped", []string{base, base + "-v6"}, []string{base + "-2"}, true},
		{"missing IPv6", []string{base, base + "-2"}, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			minutes := int32(12)
			state := egressIdleGatewayState{IPv4: tc.v4, IPv6: tc.v6, Idle: &minutes, Link: serviceGatewayResourceID(),
				Tags: map[string]string{consts.ServiceGatewayManagedTagKey: consts.ServiceGatewayManagedTagValue}}
			if err := managedCountStateErr(state, base, 2, 1, 12); (err != nil) != tc.wantErr {
				t.Fatalf("unexpected validation result: %v", err)
			}
		})
	}
}

func TestManagedEgressAttachments(t *testing.T) {
	const v4 = "/subscriptions/sub/resourceGroups/rg/providers/Microsoft.Network/publicIPAddresses/payments-natgw-pip"
	const v6 = v4 + "-v6"
	for _, tc := range []struct {
		name       string
		wantIPv6   bool
		ipv4, ipv6 []string
		wantErr    bool
	}{
		{"IPv4 only", false, []string{v4}, nil, false},
		{"dual stack with ARM casing", true, []string{strings.ToUpper(v4)}, []string{strings.ToUpper(v6)}, false},
		{"missing IPv4", true, nil, []string{v6}, true},
		{"missing IPv6", true, []string{v4}, nil, true},
		{"unexpected IPv6", false, []string{v4}, []string{v6}, true},
		{"duplicate IPv4", false, []string{v4, v4}, nil, true},
		{"duplicate IPv6", true, []string{v4}, []string{v6, v6}, true},
		{"swapped families", true, []string{v6}, []string{v4}, true},
		{"wrong subscription", false, []string{strings.Replace(v4, "/sub/", "/other/", 1)}, nil, true},
		{"wrong resource group", true, []string{v4}, []string{strings.Replace(v6, "/rg/", "/other/", 1)}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state := egressIdleGatewayState{IPv4: tc.ipv4, IPv6: tc.ipv6}
			if err := managedEgressAttachmentsErr(state, v4, tc.wantIPv6); (err != nil) != tc.wantErr {
				t.Fatalf("error=%v, want error=%t", err, tc.wantErr)
			}
		})
	}
}

func expectEgressIdleAddressesUnchanged(before, after egressIdleGatewayState) {
	Expect(after.ID).To(Equal(before.ID))
	Expect(after.IPv4).To(Equal(before.IPv4))
	Expect(after.IPv6).To(Equal(before.IPv6))
	Expect(after.Link).To(Equal(before.Link))
}

func rolloutVoterIPs(pods []v1.Pod, identity string, uids []types.UID, votes []string) (map[string]struct{}, error) {
	if len(pods) != len(votes) || len(uids) != len(votes) {
		return nil, fmt.Errorf("egress %s has %d pods and %d original UIDs, want %d voters", identity, len(pods), len(uids), len(votes))
	}
	byName := make(map[string]*v1.Pod, len(pods))
	for i := range pods {
		byName[pods[i].Name] = &pods[i]
	}
	ips := make(map[string]struct{})
	for i, vote := range votes {
		name := egressPodName(identity, i)
		pod := byName[name]
		if pod == nil || pod.UID == "" || pod.UID != uids[i] {
			return nil, fmt.Errorf("missing or replaced voter %s, want UID %s", name, uids[i])
		}
		if pod.DeletionTimestamp != nil || (pod.Status.Phase != v1.PodRunning && pod.Status.Phase != v1.PodPending) {
			return nil, fmt.Errorf("voter %s is not active: phase=%s deletionTimestamp=%v", name, pod.Status.Phase, pod.DeletionTimestamp)
		}
		if got := pod.Annotations[egressIdleTimeoutAnnotation]; got != vote {
			return nil, fmt.Errorf("voter %s has idle timeout %q, want %q", name, got, vote)
		}
		addresses, err := egressPodIPSet([]v1.Pod{*pod})
		if err != nil {
			return nil, err
		}
		if len(addresses) == 0 {
			return nil, fmt.Errorf("voter %s has no eligible egress address", name)
		}
		maps.Copy(ips, addresses)
	}
	return ips, nil
}

func TestRolloutVoterIPs(t *testing.T) {
	const identity = "payments"
	uids := []types.UID{"a", "b", "c"}
	votes := []string{"20", "20", "12"}
	for _, tc := range []struct {
		name string
		edit func(*v1.Pod)
	}{
		{"eligible majority", nil},
		{"failed voter", func(p *v1.Pod) { p.Status.Phase = v1.PodFailed }},
		{"terminating voter", func(p *v1.Pod) { now := metav1.Now(); p.DeletionTimestamp = &now }},
		{"replacement", func(p *v1.Pod) { p.UID = "replacement" }},
		{"wrong vote", func(p *v1.Pod) { p.Annotations[egressIdleTimeoutAnnotation] = "12" }},
		{"no matching host family", func(p *v1.Pod) { p.Status.HostIP = "fd00::1" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pods := make([]v1.Pod, len(uids))
			for i, uid := range uids {
				pods[i] = v1.Pod{
					ObjectMeta: metav1.ObjectMeta{Name: egressPodName(identity, i), UID: uid,
						Annotations: map[string]string{egressIdleTimeoutAnnotation: votes[i]}},
					Status: v1.PodStatus{Phase: v1.PodRunning, HostIP: "10.0.0.1", PodIP: fmt.Sprintf("10.1.0.%d", i+1)},
				}
			}
			pods[0].Status.HostIPs = []v1.HostIP{{IP: "10.0.0.1"}, {IP: "fd00::1"}}
			pods[0].Status.PodIPs = []v1.PodIP{{IP: "10.1.0.1"}, {IP: "fd00:1::1"}}
			if tc.edit != nil {
				tc.edit(&pods[1])
			}
			slices.Reverse(pods)
			got, err := rolloutVoterIPs(pods, identity, uids, votes)
			if tc.edit != nil {
				if err == nil {
					t.Fatal("accepted a rollout without the expected voters")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			want := map[string]struct{}{"10.1.0.1": {}, "10.1.0.2": {}, "10.1.0.3": {}, "fd00:1::1": {}}
			if !maps.Equal(got, want) {
				t.Fatalf("got addresses %v, want %v", got, want)
			}
		})
	}
}

func readRegisteredEgressGateway(cs clientset.Interface, namespace, identity, natID string) (egressIdleGatewayState, error) {
	state, err := readEgressIdleGateway(natID)
	if err != nil {
		return state, err
	}
	return state, outboundServiceUsesNATGatewayErr(cs, namespace, identity, natID)
}

func consistentlyBlockedEgress(cs clientset.Interface, namespace, identity string, before egressIdleGatewayState) {
	Consistently(func() (egressIdleGatewayState, error) {
		return readRegisteredEgressGateway(cs, namespace, identity, before.ID)
	}, 30*time.Second, defaultPollInterval).Should(Equal(before), "blocked votes must preserve pod registrations, the NAT Gateway and its ETag for %s", identity)
}

func TestReadRegisteredEgressGateway(t *testing.T) {
	oldSub, oldGroup, oldGateway, oldVersion := subscriptionID, resourceGroupName, serviceGatewayName, apiVersion
	subscriptionID, resourceGroupName, serviceGatewayName, apiVersion = "test", "rg", "sgw", "2025-01-01"
	t.Cleanup(func() {
		subscriptionID, resourceGroupName, serviceGatewayName, apiVersion = oldSub, oldGroup, oldGateway, oldVersion
	})
	natID := byoNATGatewayARMID("customer", "payments")
	cs := fake.NewSimpleClientset(&v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "test", Name: "member", Labels: map[string]string{egressLabel: "payments"},
			Annotations: map[string]string{egressIdleTimeoutAnnotation: "121"},
		},
		Status: v1.PodStatus{
			Phase: v1.PodRunning, HostIP: "10.0.0.1", HostIPs: []v1.HostIP{{IP: "10.0.0.1"}, {IP: "fd00::1"}},
			PodIPs: []v1.PodIP{{IP: "10.1.0.1"}, {IP: "fd00:1::1"}},
		},
	})
	for _, tc := range []struct {
		name, binding, ipv6, wantErr string
	}{
		{"registered", natID, "FD00:1::1", ""},
		{"missing IPv6", natID, "", "missing [fd00:1::1]"},
		{"wrong binding", natID + "-other", "fd00:1::1", "uses NAT Gateway"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			v6 := ""
			if tc.ipv6 != "" {
				v6 = fmt.Sprintf(`,{"addressLocation":"fd00::1","addresses":[{"address":%q,"services":["payments-natgw"]}]}`, tc.ipv6)
			}
			script := fmt.Sprintf(`#!/bin/sh
case "$*" in
    *"/services?"*) echo '{"value":[{"name":"payments-natgw","properties":{"serviceType":"Outbound","publicNatGatewayId":%q}}]}' ;;
    *"/addressLocations?"*) echo '{"value":[{"addressLocation":"10.0.0.1","addresses":[{"address":"10.1.0.1","services":["payments-natgw"]}]}%s]}' ;;
    *"/natGateways/payments?"*) echo '{"ID":%q,"ETag":"unchanged","State":"Succeeded","Idle":20}' ;;
    *) exit 9 ;;
esac
`, tc.binding, v6, natID)
			directory := t.TempDir()
			// #nosec G306 -- owner-only executable Azure CLI fixture.
			g.Expect(os.WriteFile(filepath.Join(directory, "az"), []byte(script), 0o700)).To(Succeed())
			t.Setenv("PATH", directory)
			state, err := readRegisteredEgressGateway(cs, "test", "payments", natID)
			g.Expect(state.ETag).To(Equal("unchanged"))
			if tc.wantErr != "" {
				g.Expect(err).To(MatchError(ContainSubstring(tc.wantErr)))
			} else {
				g.Expect(err).NotTo(HaveOccurred())
			}
		})
	}
}

func patchEgressIdleTimeout(cs clientset.Interface, namespace, name string, value *string) {
	patchEgressAnnotations(cs, namespace, name, map[string]any{egressIdleTimeoutAnnotation: value})
}

func patchEgressAnnotations(cs clientset.Interface, namespace, name string, changes map[string]any) {
	payload, err := json.Marshal(map[string]interface{}{"metadata": map[string]interface{}{
		"annotations": changes,
	}})
	Expect(err).NotTo(HaveOccurred())
	_, err = cs.CoreV1().Pods(namespace).Patch(context.TODO(), name, types.MergePatchType, payload, metav1.PatchOptions{})
	Expect(err).NotTo(HaveOccurred(), "patching the egress configuration of %s/%s", namespace, name)
}

var resourceGroupInIDRegexp = regexp.MustCompile(`(?i)/resourceGroups/([^/]+)/`)

func armURL(resourceID string) string {
	return fmt.Sprintf("https://management.azure.com%s?api-version=%s", resourceID, byoResourceAPIVersion)
}

func serviceGatewayResourceID() string {
	return fmt.Sprintf("/subscriptions/%s/resourceGroups/%s/providers/Microsoft.Network/serviceGateways/%s", subscriptionID, resourceGroupName, serviceGatewayName)
}

func clusterLocation() string {
	out, err := runAz("group", "show", "-n", resourceGroupName, "--query", "location", "-o", "tsv")
	Expect(err).NotTo(HaveOccurred(), string(out))
	return strings.TrimSpace(string(out))
}

func deleteBYOResource(resourceID string) {
	out, err := runAz("resource", "delete", "--ids", resourceID)
	Expect(err).NotTo(HaveOccurred(), "deleting %s: %s", resourceID, string(out))
}

func putBYOResource(resourceID, body string) {
	out, err := runAz("rest", "--method", "put", "--url", armURL(resourceID), "--body", body)
	Expect(err).NotTo(HaveOccurred(), string(out))
	Eventually(func() (string, error) {
		out, err := runAz("rest", "--method", "get", "--url", armURL(resourceID), "--query", "properties.provisioningState", "-o", "tsv")
		return strings.TrimSpace(string(out)), err
	}, 3*time.Minute, defaultPollInterval).Should(Equal("Succeeded"), "resource %s should be provisioned", resourceID)
}

type byoAddresses struct{ ipv4, ipv6 string }

func createBYOAddresses(cs clientset.Interface, rg, name string) byoAddresses {
	addresses := byoAddresses{ipv4: createBYOPublicIP(rg, name+"-pip", "IPv4")}
	if clusterHasIPv6Node(cs) {
		addresses.ipv6 = createBYOPublicIP(rg, name+"-pip-v6", "IPv6")
	}
	return addresses
}

func createBYOPublicIP(rg, name, version string) string {
	id := fmt.Sprintf("/subscriptions/%s/resourceGroups/%s/providers/Microsoft.Network/publicIPAddresses/%s", subscriptionID, rg, name)
	// Register cleanup before any write: a failed PUT may still create the resource.
	DeferCleanup(deleteBYOResource, id)
	putBYOResource(id, fmt.Sprintf(`{"location":%q,"sku":{"name":"StandardV2"},"properties":{"publicIPAllocationMethod":"Static","publicIPAddressVersion":%q}}`, clusterLocation(), version))
	return id
}

// createBYONATGateway registers cleanup; call it after creating addresses so reverse-order
// cleanup removes the NAT Gateway first.
func createBYONATGateway(rg, name string, addresses byoAddresses) string {
	DeferCleanup(deleteBYOResource, byoNATGatewayARMID(rg, name))
	return putBYONATGateway(rg, name, addresses)
}

func byoNATGatewayARMID(rg, name string) string {
	return fmt.Sprintf("/subscriptions/%s/resourceGroups/%s/providers/Microsoft.Network/natGateways/%s", subscriptionID, rg, name)
}

func putBYONATGateway(rg, name string, addresses byoAddresses) string {
	id := byoNATGatewayARMID(rg, name)
	putBYOResource(id, fmt.Sprintf(`{"location":%q,"sku":{"name":"StandardV2"},"properties":{"publicIpAddresses":%s,"publicIpAddressesV6":%s}}`,
		clusterLocation(), subResourceRefs(addresses.ipv4), subResourceRefs(addresses.ipv6)))
	return id
}

func egressSourceIP(namespace, podName string) string {
	return egressSourceIPFrom(utils.RunKubectl(namespace, "exec", podName, "--", "/bin/sh", "-c", "curl -4 -s -m 10 ifconfig.me/ip || true"))
}

// egressSourceIPFrom extracts a complete IPv4 address from RunKubectl's wrapped stdout,
// never an address embedded in an exec error.
func egressSourceIPFrom(out string, err error) string {
	if err != nil {
		return ""
	}
	out, _, _ = strings.Cut(strings.TrimPrefix(out, "stdout:"), "\nstderr:")
	if ip := net.ParseIP(strings.TrimSpace(out)); ip != nil && ip.To4() != nil {
		return ip.String()
	}
	return ""
}

type egressOutcome int

const (
	egressUnobservable egressOutcome = iota
	egressThroughNATGateway
	egressElsewhere
)

func classifyEgress(natIPs, seen []string, controlSawEgress bool) egressOutcome {
	switch {
	case slices.ContainsFunc(seen, func(ip string) bool { return ip != "" && slices.Contains(natIPs, ip) }):
		return egressThroughNATGateway
	case controlSawEgress || slices.ContainsFunc(seen, func(ip string) bool { return ip != "" }):
		return egressElsewhere
	}
	return egressUnobservable
}

// expectEgressThroughNATGateway returns false only when both test and default-egress
// control pods are unobservable.
func expectEgressThroughNATGateway(cs clientset.Interface, namespace, podName, natGatewayID string) bool {
	natIPs, err := getNatGatewayPublicIPs(natGatewayID)
	Expect(err).NotTo(HaveOccurred())
	var seen []string
	for deadline := time.Now().Add(3 * time.Minute); ; time.Sleep(10 * time.Second) {
		seen = append(seen, egressSourceIP(namespace, podName))
		if classifyEgress(natIPs, seen, false) == egressThroughNATGateway {
			return true
		}
		if time.Now().After(deadline) {
			break
		}
	}
	controlSawEgress := false
	if classifyEgress(natIPs, seen, false) == egressUnobservable {
		control := &v1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "egress-control", Namespace: namespace}, Spec: v1.PodSpec{Containers: []v1.Container{{
			Name: "test-app", Image: utils.AgnhostImage, ImagePullPolicy: v1.PullIfNotPresent, Args: []string{"netexec", "--http-port=8080"},
		}}}}
		_, err := cs.CoreV1().Pods(namespace).Create(context.TODO(), control, metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())
		Expect(utils.WaitPodsToBeReady(cs, namespace)).To(Succeed())
		for i := 0; i < 3 && !controlSawEgress; i++ {
			controlSawEgress = egressSourceIP(namespace, control.Name) != ""
		}
	}
	if classifyEgress(natIPs, seen, controlSawEgress) == egressUnobservable {
		return false
	}
	Fail(fmt.Sprintf("pod %s must egress through NAT Gateway %s (%v); the source addresses seen were %q (empty: no egress)",
		podName, natGatewayID, natIPs, seen))
	return false
}

func byoNATGatewayLink(natGatewayID string) string {
	out, err := runAz("rest", "--method", "get", "--url", armURL(natGatewayID), "--query", "properties.serviceGateway.id", "-o", "tsv")
	Expect(err).NotTo(HaveOccurred(), string(out))
	return strings.TrimSpace(string(out))
}

func createEgressPods(cs clientset.Interface, namespace, egressName string, count int) {
	createEgressPodsFrom(cs, namespace, egressName, 0, count)
}

func createEgressPodsFrom(cs clientset.Interface, namespace, egressName string, first, count int) {
	createEgressPodsWith(cs, namespace, egressName, first, count, nil)
}

func createBYOEgressPods(cs clientset.Interface, namespace, egressName, resourceGroup string, count int) {
	createBYOEgressPodsFrom(cs, namespace, egressName, resourceGroup, 0, count)
}

func createBYOEgressPodsFrom(cs clientset.Interface, namespace, egressName, resourceGroup string, first, count int) {
	createEgressPodsWith(cs, namespace, egressName, first, count, map[string]string{byoNATGatewayResourceGroupAnnotation: resourceGroup})
}

func createEgressPodsWith(cs clientset.Interface, namespace, egressName string, first, count int, annotations map[string]string) []types.UID {
	uids := make([]types.UID, 0, count)
	for i := first; i < first+count; i++ {
		pod := &v1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: egressPodName(egressName, i), Namespace: namespace, Labels: map[string]string{egressLabel: egressName},
				Annotations: annotations},
			Spec: v1.PodSpec{Containers: []v1.Container{{
				Name: "test-app", Image: utils.AgnhostImage, ImagePullPolicy: v1.PullIfNotPresent, Args: []string{"netexec", "--http-port=8080"},
			}}},
		}
		created, err := cs.CoreV1().Pods(namespace).Create(context.TODO(), pod, metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())
		uids = append(uids, created.UID)
	}
	return uids
}

func outboundServiceUsesNATGatewayErr(cs clientset.Interface, namespace, egressName, natGatewayID string) error {
	want, podCount, err := livePodIPsWithLabel(cs, namespace, egressLabel, egressName)
	if err != nil {
		return err
	}
	if podCount == 0 {
		return fmt.Errorf("egress %s has no active pods", egressName)
	}
	return registeredEgressAddressesErr(egressName, natGatewayID, want)
}

func registeredEgressAddressesErr(egressName, natGatewayID string, want map[string]struct{}) error {
	sgResponse, err := queryServiceGatewayServices()
	if err != nil {
		return err
	}
	for _, svc := range sgResponse.Value {
		if svc.Name == outboundServiceName(egressName) && svc.Properties.ServiceType == "Outbound" {
			if svc.Properties.PublicNatGatewayID == "" || !strings.EqualFold(svc.Properties.PublicNatGatewayID, natGatewayID) {
				return fmt.Errorf("egress %s uses NAT Gateway %q, want %q", egressName, svc.Properties.PublicNatGatewayID, natGatewayID)
			}
			return registeredAddressesMatchErr(outboundServiceName(egressName), want)
		}
	}
	return fmt.Errorf("egress %s is not registered", egressName)
}

func outboundServiceGoneErr(egressName string) error {
	sgResponse, err := queryServiceGatewayServices()
	if err != nil {
		return err
	}
	for _, svc := range sgResponse.Value {
		if svc.Name == outboundServiceName(egressName) {
			return fmt.Errorf("egress %s is still registered", egressName)
		}
	}
	return nil
}

func eventuallyNamespaceEvent(cs clientset.Interface, namespace, reason string, timeout time.Duration) {
	Eventually(func() bool { return namespaceHasEventContaining(cs, namespace, reason) }, timeout, defaultPollInterval).
		Should(BeTrue(), "expected a %s event in namespace %s", reason, namespace)
}

// skipIfBYONATGatewayInaccessible skips missing access only when the spec did not grant it.
// Otherwise keep retrying to allow role-assignment propagation.
func skipIfBYONATGatewayInaccessible(cs clientset.Interface, namespace, byoRG string) {
	if byoGrantedResourceGroups[byoRG] {
		return
	}
	events, err := cs.CoreV1().Events(namespace).List(context.TODO(), metav1.ListOptions{})
	if err != nil {
		return
	}
	for _, e := range events.Items {
		if e.Reason == "ServiceGatewayEgressNATGatewayRejected" && strings.Contains(e.Message, "access denied") {
			Skip(fmt.Sprintf("the cluster identity may not use the NAT Gateways in resource group %s (%s); set %s to the object IDs "+
				"of its identities so that the spec grants them Network Contributor there", byoRG, e.Message, byoAccessIdentitiesEnvVar))
		}
	}
}

func eventuallyBYORegistered(cs clientset.Interface, namespace, byoRG, egressName, natGatewayID string, timeout time.Duration) {
	if byoGrantedResourceGroups[byoRG] {
		timeout = max(timeout, 15*time.Minute)
	}
	Eventually(func() error {
		skipIfBYONATGatewayInaccessible(cs, namespace, byoRG)
		return byoRegisteredErr(cs, namespace, egressName, natGatewayID)
	}, timeout, defaultPollInterval).Should(Succeed())
}

func byoRegisteredErr(cs clientset.Interface, namespace, egressName, natGatewayID string) error {
	if err := outboundServiceUsesNATGatewayErr(cs, namespace, egressName, natGatewayID); err != nil {
		return err
	}
	if link := byoNATGatewayLink(natGatewayID); !strings.EqualFold(link, serviceGatewayResourceID()) {
		return fmt.Errorf("BYO NAT Gateway is linked to %q, want %q", link, serviceGatewayResourceID())
	}
	return nil
}

func expectBYOResourcesExist(natGatewayID string, addresses byoAddresses) {
	for _, id := range []string{natGatewayID, addresses.ipv4, addresses.ipv6} {
		if id != "" {
			out, err := runAz("rest", "--method", "get", "--url", armURL(id))
			Expect(err).NotTo(HaveOccurred(), "BYO resource %s must survive the identity's deletion", id)
			var resource struct {
				Tags map[string]string `json:"tags"`
			}
			Expect(json.Unmarshal(out, &resource)).To(Succeed())
			Expect(resource.Tags).NotTo(HaveKey(consts.ServiceGatewayManagedTagKey), "BYO resources must not receive the CCM managed marker")
		}
	}
}

func expectBYOPrefixesAttached(natGatewayID string, prefixes byoAddresses) {
	for query, want := range map[string]string{"properties.publicIpPrefixes[].id": prefixes.ipv4, "properties.publicIpPrefixesV6[].id": prefixes.ipv6} {
		out, err := runAz("rest", "--method", "get", "--url", armURL(natGatewayID), "--query", query, "-o", "tsv")
		Expect(err).NotTo(HaveOccurred(), string(out))
		Expect(strings.ToLower(strings.TrimSpace(string(out)))).To(Equal(strings.ToLower(want)), "%s of NAT Gateway %s", query, natGatewayID)
	}
}

func defaultOutboundNATGatewayID() string {
	_, id := defaultOutboundService()
	return id
}

func defaultOutboundService() (name, natGatewayID string) {
	sgResponse, err := queryServiceGatewayServices()
	Expect(err).NotTo(HaveOccurred())
	for _, svc := range sgResponse.Value {
		if isDefaultOutboundService(svc) {
			return svc.Name, svc.Properties.PublicNatGatewayID
		}
	}
	return "", ""
}

func resourceNameFromID(id string) string {
	return id[strings.LastIndex(id, "/")+1:]
}

// egressPodName returns a valid pod name for the i-th pod of an egress identity, whose name may
// contain characters or a length a pod name cannot have.
func egressPodName(egressName string, i int) string {
	base := strings.Trim(podNameInvalidChars.ReplaceAllString(strings.ToLower(egressName), "-"), "-")
	if len(base) > 50 {
		base = base[:50]
	}
	return fmt.Sprintf("egress-%s-%d", base, i)
}

var podNameInvalidChars = regexp.MustCompile(`[^a-z0-9-]+`)

func deleteEgressPods(cs clientset.Interface, namespace, egressName string) {
	Expect(cs.CoreV1().Pods(namespace).DeleteCollection(context.TODO(), metav1.DeleteOptions{},
		metav1.ListOptions{LabelSelector: egressLabel + "=" + egressName})).To(Succeed())
}

// livePodCount returns how many pods of an egress identity still exist (including terminating ones).
func livePodCount(cs clientset.Interface, namespace, egressName string) (int, error) {
	pods, err := cs.CoreV1().Pods(namespace).List(context.TODO(), metav1.ListOptions{LabelSelector: egressLabel + "=" + egressName})
	if err != nil {
		return 0, err
	}
	return len(pods.Items), nil
}

func eventuallyBYOUnlinked(egressName, natGatewayID string) {
	Eventually(func() error {
		if err := outboundServiceGoneErr(egressName); err != nil {
			return err
		}
		if link := byoNATGatewayLink(natGatewayID); link != "" {
			return fmt.Errorf("BYO NAT Gateway is still linked to %s", link)
		}
		return nil
	}, 6*time.Minute, defaultPollInterval).Should(Succeed())
}

func eventuallyManagedRegistered(cs clientset.Interface, namespace, egressName, natGatewayID string) {
	Eventually(func() error {
		return outboundServiceUsesNATGatewayErr(cs, namespace, egressName, natGatewayID)
	}, 3*time.Minute, defaultPollInterval).Should(Succeed(), "the managed identity must get a NAT Gateway in the cluster resource group")
}

func eventuallyRejected(cs clientset.Interface, namespace, rg, want string) {
	timeout := 2 * time.Minute
	if byoGrantedResourceGroups[rg] {
		// Allow RBAC propagation plus the controller's retry backoff.
		timeout = 15 * time.Minute
	}
	Eventually(func() bool {
		skipIfBYONATGatewayInaccessible(cs, namespace, rg)
		events, err := cs.CoreV1().Events(namespace).List(context.TODO(), metav1.ListOptions{})
		if err != nil {
			return false
		}
		for _, e := range events.Items {
			if e.Reason == "ServiceGatewayEgressNATGatewayRejected" && e.Type == v1.EventTypeWarning && strings.Contains(e.Message, want) {
				return true
			}
		}
		return false
	}, timeout, defaultPollInterval).Should(BeTrue(), "expected a ServiceGatewayEgressNATGatewayRejected Warning containing %q", want)
}

func clearNamespaceEvents(cs clientset.Interface, namespace string) {
	Expect(cs.CoreV1().Events(namespace).DeleteCollection(context.TODO(), metav1.DeleteOptions{}, metav1.ListOptions{})).To(Succeed())
}

func expectNoManagedNATGateway(egressName string) {
	out, err := runAz("network", "nat", "gateway", "show", "-g", resourceGroupName, "-n", outboundServiceName(egressName))
	Expect(err).To(HaveOccurred(), "no managed NAT Gateway may be created for %s", egressName)
	Expect(string(out)).To(ContainSubstring("ResourceNotFound"))
}

func natGatewayTagsAndLink(natGatewayID string) string {
	out, err := runAz("rest", "--method", "get", "--url", armURL(natGatewayID), "--query", "{tags:tags,link:properties.serviceGateway.id}", "-o", "json")
	Expect(err).NotTo(HaveOccurred(), string(out))
	return string(out)
}

func resourceGroupFromID(id string) string {
	if match := resourceGroupInIDRegexp.FindStringSubmatch(id); match != nil {
		return match[1]
	}
	return ""
}

func subResourceRefs(id string) string {
	if id == "" {
		return "[]"
	}
	return fmt.Sprintf(`[{"id":%q}]`, id)
}

func createBYOPublicIPPrefix(rg, name, version string, length int) string {
	id := fmt.Sprintf("/subscriptions/%s/resourceGroups/%s/providers/Microsoft.Network/publicIPPrefixes/%s", subscriptionID, rg, name)
	DeferCleanup(deleteBYOResource, id)
	putBYOResource(id, fmt.Sprintf(`{"location":%q,"sku":{"name":"StandardV2"},"properties":{"prefixLength":%d,"publicIPAddressVersion":%q}}`,
		clusterLocation(), length, version))
	return id
}

// byoAccessIdentitiesEnvVar names the environment variable for cluster identity object IDs.
// Role changes are limited to the spec's resource groups and restored during cleanup.
const byoAccessIdentitiesEnvVar = "BYO_E2E_CLUSTER_IDENTITY_OBJECT_IDS"

func clusterIdentityObjectIDs() []string {
	var ids []string
	for _, id := range strings.Split(os.Getenv(byoAccessIdentitiesEnvVar), ",") {
		if id = strings.TrimSpace(id); id != "" {
			ids = append(ids, id)
		}
	}
	return ids
}

func byoAccessTestIdentities() []string {
	ids := clusterIdentityObjectIDs()
	if len(ids) == 0 {
		Skip(byoAccessIdentitiesEnvVar + " is not set; this spec changes the cluster identity's role on the BYO resource group")
	}
	return ids
}

// replaceClusterIdentityRoles replaces scoped assignments and returns a restore function.
// Cleanup also restores the original assignments. Inherited grants would mask denial,
// so those cases must be skipped.
func replaceClusterIdentityRoles(ids []string, rg, role string) (restore func()) {
	scope := fmt.Sprintf("/subscriptions/%s/resourceGroups/%s", subscriptionID, rg)
	original := map[string][]string{}
	for _, id := range ids {
		out, err := runAz("role", "assignment", "list", "--assignee", id, "--all", "--query", "[].{role:roleDefinitionName,scope:scope}", "-o", "json")
		Expect(err).NotTo(HaveOccurred(), string(out))
		var assignments []struct{ Role, Scope string }
		Expect(json.Unmarshal(out, &assignments)).To(Succeed())
		for _, a := range assignments {
			switch {
			case strings.EqualFold(a.Scope, scope):
				original[id] = append(original[id], a.Role)
			case strings.HasPrefix(strings.ToLower(scope), strings.ToLower(a.Scope)+"/") && !strings.EqualFold(a.Role, role):
				Skip(fmt.Sprintf("identity %s has %q on %s, which also grants access to %s", id, a.Role, a.Scope, rg))
			}
		}
	}
	assign := func(roles map[string][]string) {
		for _, id := range ids {
			// Add replacement roles first; an empty target intentionally revokes access.
			for _, r := range roles[id] {
				out, err := runAz("role", "assignment", "create", "--assignee-object-id", id, "--assignee-principal-type", "ServicePrincipal", "--role", r, "--scope", scope)
				Expect(err).NotTo(HaveOccurred(), string(out))
			}
			for _, r := range append([]string{"Reader", "Network Contributor"}, original[id]...) {
				if !slices.Contains(roles[id], r) {
					_, _ = runAz("role", "assignment", "delete", "--assignee", id, "--role", r, "--scope", scope)
				}
			}
		}
	}
	target := map[string][]string{}
	for _, id := range ids {
		if role != "" {
			target[id] = []string{role}
		}
	}
	restored := false
	restore = func() {
		if !restored {
			restored = true
			assign(original)
		}
	}
	DeferCleanup(restore)
	assign(target)
	return restore
}

func relabelEgressPod(cs clientset.Interface, namespace, podName, egressName, resourceGroup string) {
	annotation := "null"
	if resourceGroup != "" {
		annotation = fmt.Sprintf("%q", resourceGroup)
	}
	patch := fmt.Sprintf(`{"metadata":{"labels":{%q:%q},"annotations":{%q:%s}}}`, egressLabel, egressName, byoNATGatewayResourceGroupAnnotation, annotation)
	_, err := cs.CoreV1().Pods(namespace).Patch(context.TODO(), podName, types.MergePatchType, []byte(patch), metav1.PatchOptions{})
	Expect(err).NotTo(HaveOccurred())
}

// createClusterPublicIP creates a PIP fixture, optionally marked as CCM-managed.
func createClusterPublicIP(name string, managed bool) string {
	id := fmt.Sprintf("/subscriptions/%s/resourceGroups/%s/providers/Microsoft.Network/publicIPAddresses/%s", subscriptionID, resourceGroupName, name)
	tags := "{}"
	if managed {
		tags = fmt.Sprintf(`{%q:%q}`, consts.ServiceGatewayManagedTagKey, consts.ServiceGatewayManagedTagValue)
	}
	DeferCleanup(deleteBYOResource, id)
	putBYOResource(id, fmt.Sprintf(`{"location":%q,"sku":{"name":"StandardV2"},"tags":%s,"properties":{"publicIPAllocationMethod":"Static","publicIPAddressVersion":"IPv4"}}`,
		clusterLocation(), tags))
	return id
}

func PublicIPNameForEgress(egressName string) string {
	return outboundServiceName(egressName) + "-pip"
}

func eventuallyResourcesDeleted(ids ...string) {
	Eventually(func() error {
		for _, id := range ids {
			out, err := runAz("rest", "--method", "get", "--url", armURL(id))
			if err == nil {
				return fmt.Errorf("%s still exists", id)
			}
			if !strings.Contains(string(out), "NotFound") {
				return fmt.Errorf("reading %s: %s", id, string(out))
			}
		}
		return nil
	}, 8*time.Minute, defaultPollInterval).Should(Succeed())
}

// namespaceHasEventContaining matches the reason and all requested fragments.
// An empty fragment list matches the reason alone.
func namespaceHasEventContaining(cs clientset.Interface, namespace, reason string, wants ...string) bool {
	events, err := cs.CoreV1().Events(namespace).List(context.TODO(), metav1.ListOptions{})
	if err != nil {
		return false
	}
	for _, e := range events.Items {
		if e.Reason != reason {
			continue
		}
		matches := true
		for _, want := range wants {
			matches = matches && strings.Contains(e.Message, want)
		}
		if matches {
			return true
		}
	}
	return false
}

// untilRoleChangeApplies requires each attempt to use a new identity so a gateway linked
// before the role change cannot be mistaken for a successful post-change write.
func untilRoleChangeApplies(attempt func(i int) bool) {
	deadline := time.Now().Add(20 * time.Minute)
	for i := 0; ; i++ {
		if attempt(i) {
			return
		}
		if time.Now().After(deadline) {
			Fail("the role change on the cluster identity did not take effect within 20 minutes")
		}
	}
}

func TestClassifyEgress(t *testing.T) {
	ips := []string{"134.138.232.22", "2001:db8::22"}
	for _, tc := range []struct {
		name             string
		natIPs           []string
		seen             []string
		controlSawEgress bool
		want             egressOutcome
	}{
		{name: "through a NAT Gateway address after probes that showed none", natIPs: ips, seen: []string{"", "134.138.232.22"}, want: egressThroughNATGateway},
		{name: "through its IPv6 address", natIPs: ips, seen: []string{"2001:db8::22"}, want: egressThroughNATGateway},
		{name: "through the NAT Gateway once the default egress stopped", natIPs: ips, seen: []string{"20.1.2.3", "134.138.232.22"}, want: egressThroughNATGateway},
		{name: "through another address only", natIPs: ips, seen: []string{"20.1.2.3", ""}, want: egressElsewhere},
		{name: "a NAT Gateway without Public IPs", seen: []string{"134.138.232.22"}, want: egressElsewhere},
		{name: "no egress from the pod while a control pod egresses", natIPs: ips, seen: []string{"", ""}, controlSawEgress: true, want: egressElsewhere},
		{name: "no egress anywhere", natIPs: ips, seen: []string{"", ""}, want: egressUnobservable},
		{name: "nothing probed", natIPs: ips, want: egressUnobservable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := classifyEgress(tc.natIPs, tc.seen, tc.controlSawEgress); got != tc.want {
				t.Errorf("classifyEgress(%v, %q, %v) = %d, want %d", tc.natIPs, tc.seen, tc.controlSawEgress, got, tc.want)
			}
		})
	}
}

func TestEgressSourceIPFrom(t *testing.T) {
	for _, tc := range []struct {
		name string
		out  string
		err  error
		want string
	}{
		{name: "the address curl printed", out: "stdout:134.138.232.22\nstderr:", want: "134.138.232.22"},
		{name: "surrounding whitespace", out: "stdout: 134.138.232.22\n\nstderr:", want: "134.138.232.22"},
		{name: "no egress", out: "stdout:\nstderr:"},
		{name: "a failed exec naming the node's address", out: "stdout:\nstderr:error: dial tcp 10.224.0.5:10250: connect: connection refused",
			err: errors.New("exit status 1")},
		{name: "a failed exec that printed an address", out: "stdout:134.138.232.22\nstderr:error: stream closed", err: errors.New("exit status 1")},
		{name: "an address only in stderr", out: "stdout:\nstderr:10.224.0.5"},
		{name: "a page that is not an address", out: "stdout:<html>134.138.232.22</html>\nstderr:"},
		{name: "an IPv6 address", out: "stdout:2001:db8::1\nstderr:"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := egressSourceIPFrom(tc.out, tc.err); got != tc.want {
				t.Errorf("egressSourceIPFrom(%q, %v) = %q, want %q", tc.out, tc.err, got, tc.want)
			}
		})
	}
}
