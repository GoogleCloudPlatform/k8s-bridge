//go:build e2e

/*
Copyright 2026 Google LLC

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

package e2e

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/GoogleCloudPlatform/k8s-bridge/internal/controller/slurmjob"
	"github.com/GoogleCloudPlatform/k8s-bridge/test/utils"
)

// namespace where the project is deployed in
const namespace = "k8s-bridge-system"

// serviceAccountName created for the project
const serviceAccountName = "k8s-bridge-controller-manager"

// metricsServiceName is the name of the metrics service of the project
const metricsServiceName = "k8s-bridge-controller-manager-metrics-service"

// metricsRoleBindingName is the name of the RBAC that will be created to allow get the metrics data
const metricsRoleBindingName = "k8s-bridge-metrics-binding"

var _ = Describe("Manager", func() {
	BeforeEach(func() {
		utils.ResetSlurmAndK8sState(slurmNamespace)
	})

	// After each test, check for failures and collect logs, events,
	// and pod descriptions for debugging.
	AfterEach(func() {
		specReport := CurrentSpecReport()
		if specReport.Failed() {
			utils.DumpFailureDiagnostics(controllerPodName, namespace, slurmNamespace)
		}
	})

	SetDefaultEventuallyTimeout(2 * time.Minute)
	SetDefaultEventuallyPollingInterval(time.Second)

	Context("Slurm Control Plane", func() {
		It("should verify Slurm control plane is ready", func() {
			By("checking that slurm-controller statefulset is ready")
			cmd := exec.Command("kubectl", "get", "statefulset", "slurm-controller", "-n", "slurm",
				"-o", "jsonpath={.status.readyReplicas}")
			output, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Expect(output).To(Equal("1"), "slurm-controller not ready")
		})

		It("should place job in HELD state when submitted to single workloadmixing partition", func() {
			By("submitting a job targeting workloadmixing-partition from the login pod as " + utils.DefaultSlurmTestUser)
			jobID := utils.NewBatchJobBuilder(slurmNamespace).
				WithPartition(defaultSlurmPartition).
				WithWrap("sleep 10").
				Submit()

			By("verifying the job state is HELD (Reason=JobHeldUser)")
			utils.VerifySlurmJobReason(slurmNamespace, jobID, "JobHeldUser")
		})

		It("should reject job submission targeting multiple partitions when one is workloadmixing", func() {
			By("submitting a job targeting workloadmixing-partition,workloadmixing-debug-partition")
			utils.NewBatchJobBuilder(slurmNamespace).
				WithPartition("workloadmixing-partition,workloadmixing-debug-partition").
				WithWrap("sleep 10").
				SubmitExpectError("Batch job submission failed")
		})
	})

	Context("Slurm Job Translation and Lifecycle", func() {
		It("should translate Slurm job to JobSet with custom template", func() {
			const configPath = "test/e2e/testdata/workloadmixing_template.yaml"

			const (
				expectedCPUs  = 2
				expectedMemMB = 4096
			)

			By("applying the WorkloadMixing template CR")
			utils.ApplyManifestWithCleanup(configPath)

			By("submitting a batch job to Slurm with an explicit --job-name")
			jobID := utils.NewBatchJobBuilder(slurmNamespace).
				WithPartition(defaultSlurmPartition).
				WithCpusPerTask(expectedCPUs).
				WithMem(expectedMemMB).
				WithWrap("sleep 300").
				WithArgs("--job-name=E2E_Custom-Template.Job!").
				Submit()
			jobSetName := fmt.Sprintf("slurm-job-%s", jobID)
			nodeName := fmt.Sprintf("%s-slurmd-0-0", jobSetName)

			// The job name is lower-cased, invalid label characters are replaced
			// with "-" and leading/trailing separators are trimmed.
			verifyJobSetCreatedWithCustomTemplate(jobSetName, jobID, "e2e_custom-template.job")

			By("verifying worker pod is scheduled and running")
			utils.WaitForWorkerPodsRunning(slurmNamespace, jobSetName, 1, 3*time.Minute)

			By("verifying the job is running on the dynamic node in Slurmctld")
			utils.NewSlurmJobVerifier(slurmNamespace, jobID).
				WithState("RUNNING").
				WithNodeList(nodeName).
				WithTimeout(3 * time.Minute).
				Verify()

			By("verifying slurmctld schedules the pod's CPUs and memory on the dynamic node, not the host's")
			utils.VerifySlurmNodeSchedulableResources(slurmNamespace, nodeName, expectedCPUs, expectedMemMB, 2*time.Minute)
		})

		It("should size the JobSet from the requested node count when a smaller node is in a static partition", func() {
			const configPath = "test/e2e/testdata/workloadmixing_template.yaml"

			By("applying the WorkloadMixing template CR")
			utils.ApplyManifestWithCleanup(configPath)

			By("submitting a 2-node batch job with 4 tasks")
			jobID := utils.NewBatchJobBuilder(slurmNamespace).
				WithPartition(defaultSlurmPartition).
				WithNodes(2).
				WithWrap("srun hostname").
				WithArgs("--ntasks=4").
				Submit()
			jobSetName := fmt.Sprintf("slurm-job-%s", jobID)
			logSlurmJobNodeFields(jobID)

			By("verifying the JobSet has one replica per requested node, each sized for 2 tasks")
			// CPU: 1 CPU per task * 2 tasks per node; memory: 2048MB fallback per CPU.
			utils.VerifyJobSetSizing(jobSetName, slurmNamespace, 2, "2", "4096Mi")

			By("verifying Slurm ran the job on both slurmd pods")
			utils.NewSlurmJobVerifier(slurmNamespace, jobID).
				WithState("COMPLETED").
				WithNodeList(fmt.Sprintf("%s-slurmd-0-0,%s-slurmd-1-0", jobSetName, jobSetName)).
				WithTimeout(5 * time.Minute).
				Verify()
		})

		It("should size the JobSet from the requested node count when --cpus-per-task inflates node_count", func() {
			const configPath = "test/e2e/testdata/workloadmixing_template.yaml"

			By("applying the WorkloadMixing template CR")
			utils.ApplyManifestWithCleanup(configPath)

			// For --cpus-per-task > 1, slurmctld estimates node_count of a PENDING job in a partition
			// without nodes as ntasks / max(largest node CPUs / cpus-per-task, 1). With the suite's
			// 1-CPU static node that is one node per task, i.e. 4 nodes for "-N 2 -n 4 -c 2", which
			// used to produce a JobSet with 4 replicas.
			By("submitting a 2-node batch job with 4 tasks of 2 CPUs each")
			jobID := utils.NewBatchJobBuilder(slurmNamespace).
				WithPartition(defaultSlurmPartition).
				WithNodes(2).
				WithCpusPerTask(2).
				WithWrap("sleep 300").
				WithArgs("--ntasks=4").
				Submit()
			jobSetName := fmt.Sprintf("slurm-job-%s", jobID)
			logSlurmJobNodeFields(jobID)

			By("verifying the JobSet has one replica per requested node, each sized for 2 tasks")
			// CPU: 2 CPUs per task * 2 tasks per node; memory: 2048MB fallback per CPU.
			utils.VerifyJobSetSizing(jobSetName, slurmNamespace, 2, "4", "8192Mi")
		})

		It("should cancel Slurm job if translation fails due to unmapped GRES", func() {
			const configPath = "test/e2e/testdata/workloadmixing_template.yaml"

			By("applying the WorkloadMixing template CR")
			utils.ApplyManifestWithCleanup(configPath)

			By("submitting a batch job to Slurm requesting unmapped GRES (GPU)")
			jobID := utils.NewBatchJobBuilder(slurmNamespace).
				WithPartition(defaultSlurmPartition).
				WithGres("gpu:l4:1").
				WithWrap("sleep 300").
				Submit()
			jobSetName := fmt.Sprintf("slurm-job-%s", jobID)

			By("verifying the job is cancelled in Slurm with the expected comment")
			utils.VerifySlurmJobCancelled(slurmNamespace, jobID,
				"Translation failed: missing GRES mapping for gpu:l4")

			By("verifying no JobSet was created")
			utils.VerifyJobSetNotFound(jobSetName, slurmNamespace)
		})

		It("should cancel Slurm job that needs more than the maximum node size", func() {
			const configPath = "test/e2e/testdata/workloadmixing_max_node_size.yaml"

			By("applying a WorkloadMixing CR whose slurmd container has CPU and memory limits")
			utils.ApplyManifestWithCleanup(configPath)

			By("submitting a batch job that needs 8 CPUs and 16384 MiB on one node")
			jobID := utils.NewBatchJobBuilder(slurmNamespace).
				WithPartition(defaultSlurmPartition).
				WithNodes(1).
				WithArgs("--ntasks=8").
				WithWrap("sleep 300").
				Submit()
			jobSetName := fmt.Sprintf("slurm-job-%s", jobID)

			By("verifying the job is cancelled with a comment that names the need and the limit")
			utils.VerifySlurmJobCancelled(slurmNamespace, jobID,
				"Translation failed: job needs 8 CPUs and 16384 MiB per node, but the maximum node size of partition "+
					defaultSlurmPartition+" is 4 CPUs and 8192 MiB")

			By("verifying no JobSet was created")
			utils.VerifyJobSetNotFound(jobSetName, slurmNamespace)
		})

		It("k8s-bridge core should cancel Slurm job if it requests multiple partitions", func() {
			const configPath = "test/e2e/testdata/workloadmixing_multi_unmanaged.yaml"

			By("applying the WorkloadMixing CR mapping partitions not managed by job_submit.lua")
			utils.ApplyManifestWithCleanup(configPath)

			By("submitting a batch job requesting multiple partitions that bypass job_submit.lua rejection")
			jobID := utils.NewBatchJobBuilder(slurmNamespace).
				WithHold().
				WithPartition("workloadmixing-other-partition,workloadmixing-other-partition-2").
				WithWrap("sleep 300").
				Submit()
			jobSetName := fmt.Sprintf("slurm-job-%s", jobID)

			By("verifying the job is cancelled in Slurm with the expected comment")
			utils.VerifySlurmJobCancelled(slurmNamespace, jobID,
				"Multi-partition jobs with multiple mapped partitions are not supported")

			By("verifying no JobSet was created")
			utils.VerifyJobSetNotFound(jobSetName, slurmNamespace)
		})

		It("should cancel Slurm job when JobSet completes", func() {
			jobID, jobSetName := setupJobSetTerminalStateTest()

			By("artificially completing the JobSet")
			patchJobSetCondition(jobSetName, "slurm", "Completed", "True", "E2ETest", "Completed for E2E")

			By("verifying the job is cancelled in Slurm with the expected comment")
			utils.VerifySlurmJobCancelled(slurmNamespace, jobID, "JobSet completed")

			By("verifying the JobSet is deleted")
			utils.VerifyJobSetNotFound(jobSetName, slurmNamespace)
		})

		It("should cancel Slurm job when JobSet fails", func() {
			jobID, jobSetName := setupJobSetTerminalStateTest()

			By("artificially failing the JobSet")
			patchJobSetCondition(jobSetName, "slurm", "Failed", "True", "E2ETest", "Failed for E2E")

			By("verifying the job is cancelled in Slurm with the expected comment")
			utils.VerifySlurmJobCancelled(slurmNamespace, jobID, "JobSet failed")

			By("verifying the JobSet is deleted")
			utils.VerifyJobSetNotFound(jobSetName, slurmNamespace)
		})

		It("should cancel Slurm job when JobSet goes missing", func() {
			jobID, jobSetName := setupJobSetTerminalStateTest()

			By("recording the UID of the JobSet created by the controller")
			originalUID := waitForJobSetUID(jobSetName)

			By("artificially deleting the JobSet")
			deleteJobSetForSlurmJob(jobSetName)

			verifySlurmJobCancelledWithoutJobSetRecreation(jobID, jobSetName, originalUID)
		})

		It("should cancel Slurm job without recreating JobSet when JobSet is deleted "+
			"while Slurm re-holds job with BadConstraints", func() {
			const configPath = "test/e2e/testdata/workloadmixing_template.yaml"

			By("applying the WorkloadMixing template CR")
			utils.ApplyManifestWithCleanup(configPath)

			By("submitting Job A and waiting for its dynamic node to register and run")
			jobIDA := utils.NewBatchJobBuilder(slurmNamespace).
				WithPartition(defaultSlurmPartition).
				WithNodes(1).
				WithCpusPerTask(1).
				WithWrap("sleep 300").
				Submit()
			jobSetNameA := fmt.Sprintf("slurm-job-%s", jobIDA)
			nodeNameA := fmt.Sprintf("%s-slurmd-0-0", jobSetNameA)
			utils.WaitForWorkerPodsRunning(slurmNamespace, jobSetNameA, 1, 3*time.Minute)
			utils.NewSlurmJobVerifier(slurmNamespace, jobIDA).
				WithState("RUNNING").
				WithNodeList(nodeNameA).
				Verify()

			By("holding test-local-queue so Job B's JobSet stays suspended from creation")
			holdLocalQueueWithCleanup("test-local-queue")

			By("submitting Job B and waiting for Slurm to re-hold it with BadConstraints")
			jobIDB := utils.NewBatchJobBuilder(slurmNamespace).
				WithPartition(defaultSlurmPartition).
				WithNodes(1).
				WithCpusPerTask(1).
				WithWrap("sleep 300").
				Submit()
			jobSetNameB := fmt.Sprintf("slurm-job-%s", jobIDB)
			originalUID := waitForJobSetUID(jobSetNameB)
			utils.NewSlurmJobVerifier(slurmNamespace, jobIDB).
				WithState("PENDING").
				WithReason("BadConstraints").
				WithComment(fmt.Sprintf(
					"Unheld by k8s-bridge: Kubernetes resource %s created successfully",
					jobSetNameB,
				)).
				Verify()

			By("deleting Job B's JobSet and verifying Job B is cancelled without recreation")
			deleteJobSetForSlurmJob(jobSetNameB)
			verifySlurmJobCancelledWithoutJobSetRecreation(jobIDB, jobSetNameB, originalUID)

			By("verifying Job A remains RUNNING on its dynamic node")
			utils.NewSlurmJobVerifier(slurmNamespace, jobIDA).
				WithState("RUNNING").
				WithNodeList(nodeNameA).
				Verify()
		})

		It("should hold Slurm job until referenced LocalQueue and WorkloadPriorityClass exist", func() {
			const (
				wmName    = "workloadmixing-template"
				queueName = "deferred-e2e-queue"
				prioName  = "deferred-e2e-prio"
			)

			By("ensuring no leftover deferred LocalQueue or WorkloadPriorityClass exists")
			preCleanLQCmd := exec.Command("kubectl", "delete", "localqueue", queueName,
				"-n", slurmNamespace, "--ignore-not-found", "--wait=true", "--timeout=2m")
			_, err := utils.Run(preCleanLQCmd)
			Expect(err).NotTo(HaveOccurred())

			preCleanWPCCmd := exec.Command("kubectl", "delete", "workloadpriorityclass", prioName,
				"--ignore-not-found", "--wait=true", "--timeout=2m")
			_, err = utils.Run(preCleanWPCCmd)
			Expect(err).NotTo(HaveOccurred())

			By("applying WorkloadMixing referencing missing LocalQueue and WorkloadPriorityClass")
			projectDir, err := utils.GetProjectDir()
			Expect(err).NotTo(HaveOccurred())
			templateBytes, err := os.ReadFile(
				filepath.Join(projectDir, "test/e2e/testdata/workloadmixing_template.yaml"),
			)
			Expect(err).NotTo(HaveOccurred())

			origManifest := string(templateBytes)
			manifest := strings.ReplaceAll(origManifest, "localQueue: test-local-queue",
				"localQueue: "+queueName+"\n      workloadPriorityClass: "+prioName)
			Expect(manifest).NotTo(Equal(origManifest), "expected template to reference test-local-queue")

			applyWMCmd := exec.Command("kubectl", "apply", "--server-side", "--force-conflicts", "-f", "-")
			applyWMCmd.Stdin = strings.NewReader(manifest)
			_, err = utils.Run(applyWMCmd)
			Expect(err).NotTo(HaveOccurred())

			DeferCleanup(func() {
				delWMCmd := exec.Command("kubectl", "delete", "workloadmixing", wmName,
					"-n", slurmNamespace, "--ignore-not-found")
				if _, delErr := utils.Run(delWMCmd); delErr != nil {
					utils.WarnError(delErr)
				}

				delLQCmd := exec.Command("kubectl", "delete", "localqueue", queueName,
					"-n", slurmNamespace, "--ignore-not-found")
				if _, delErr := utils.Run(delLQCmd); delErr != nil {
					utils.WarnError(delErr)
				}

				delWPCCmd := exec.Command("kubectl", "delete", "workloadpriorityclass", prioName,
					"--ignore-not-found")
				if _, delErr := utils.Run(delWPCCmd); delErr != nil {
					utils.WarnError(delErr)
				}
			})

			expectAvailableCondition := func(expectedStatusReason string, expectedMsgSubstrs ...string) {
				Eventually(func(g Gomega) {
					cmd := exec.Command("kubectl", "get", "workloadmixing", wmName, "-n", slurmNamespace,
						"-o", "jsonpath={.status.conditions[?(@.type=='Available')].status}:"+
							"{.status.conditions[?(@.type=='Available')].reason}|"+
							"{.status.conditions[?(@.type=='Available')].message}")
					output, runErr := utils.Run(cmd)
					g.Expect(runErr).NotTo(HaveOccurred())
					statusReason, msg, _ := strings.Cut(output, "|")
					g.Expect(statusReason).To(Equal(expectedStatusReason))
					for _, substr := range expectedMsgSubstrs {
						g.Expect(msg).To(ContainSubstring(substr))
					}
				}, 2*time.Minute, time.Second).Should(Succeed())
			}

			By("verifying WorkloadMixing reports Available=False with Reason=LocalQueueNotFound")
			expectAvailableCondition(
				"False:LocalQueueNotFound",
				fmt.Sprintf("LocalQueue %q not found", queueName),
				fmt.Sprintf("WorkloadPriorityClass %q not found", prioName),
			)

			By("submitting a Slurm batch job while WorkloadMixing is unavailable")
			jobID := utils.NewBatchJobBuilder(slurmNamespace).
				WithPartition(defaultSlurmPartition).
				WithCpusPerTask(1).
				WithWrap("echo E2E_GATE_RELEASED").
				Submit()
			jobSetName := fmt.Sprintf("slurm-job-%s", jobID)
			nodeName := fmt.Sprintf("%s-slurmd-0-0", jobSetName)

			expectJobHeldWithoutJobSet := func() {
				Consistently(func(g Gomega) {
					js, queryErr := utils.QuerySlurmJobState(slurmNamespace, jobID)
					g.Expect(queryErr).NotTo(HaveOccurred())
					g.Expect(js.JobState).To(Equal("PENDING"))
					g.Expect(js.Reason).To(Equal("JobHeldUser"))
					g.Expect(js.Comment).To(ContainSubstring(slurmjob.AutoHoldMarker))

					uid, uidErr := utils.JobSetUID(jobSetName, slurmNamespace)
					g.Expect(uidErr).NotTo(HaveOccurred())
					g.Expect(uid).To(BeEmpty())
				}, 3*utils.E2EPollInterval, time.Second).Should(Succeed())
			}

			By("verifying the job stays held with auto-hold marker and no JobSet is created")
			expectJobHeldWithoutJobSet()

			By("creating the missing LocalQueue in slurm namespace")
			lqManifest := fmt.Sprintf(`apiVersion: kueue.x-k8s.io/v1beta2
kind: LocalQueue
metadata:
  name: %s
  namespace: %s
spec:
  clusterQueue: cluster-queue
`, queueName, slurmNamespace)
			applyLQCmd := exec.Command("kubectl", "apply", "-f", "-")
			applyLQCmd.Stdin = strings.NewReader(lqManifest)
			_, err = utils.Run(applyLQCmd)
			Expect(err).NotTo(HaveOccurred())

			By("verifying WorkloadMixing transitions to Available=False with Reason=WorkloadPriorityClassNotFound")
			expectAvailableCondition(
				"False:WorkloadPriorityClassNotFound",
				fmt.Sprintf("WorkloadPriorityClass %q not found", prioName),
			)

			By("verifying the job stays held while referenced WorkloadPriorityClass is still missing")
			expectJobHeldWithoutJobSet()

			By("creating the missing cluster-scoped WorkloadPriorityClass")
			wpcManifest := fmt.Sprintf(`apiVersion: kueue.x-k8s.io/v1beta2
kind: WorkloadPriorityClass
metadata:
  name: %s
value: 50
`, prioName)
			applyWPCCmd := exec.Command("kubectl", "apply", "-f", "-")
			applyWPCCmd.Stdin = strings.NewReader(wpcManifest)
			_, err = utils.Run(applyWPCCmd)
			Expect(err).NotTo(HaveOccurred())

			By("verifying WorkloadMixing transitions to Available=True with Reason=Reconciled")
			expectAvailableCondition("True:Reconciled")

			By("verifying the previously held Slurm job completes and tears down cleanly")
			utils.WaitForSlurmJobCompletion(slurmNamespace, jobID, 3*time.Minute)
			utils.VerifyJobSetNotFound(jobSetName, slurmNamespace)
			utils.VerifySlurmNodeNotFound(slurmNamespace, nodeName, 2*time.Minute)
		})
	})

	Context("Slurm Worker Connectivity and Job Execution", func() {
		It("should launch dynamic worker pod, register node with slurmctld, "+
			"execute batch task, and tear down cleanly", func() {
			const configPath = "test/e2e/testdata/workloadmixing_template.yaml"

			By("applying the WorkloadMixing template CR")
			utils.ApplyManifestWithCleanup(configPath)

			By("submitting an end-to-end batch job to Slurm as unprivileged user")
			jobID := utils.NewBatchJobBuilder(slurmNamespace).
				WithPartition(defaultSlurmPartition).
				WithCpusPerTask(1).
				WithWrap("hostname; uptime; echo 'E2E_TASK_SUCCESS'").
				Submit()
			jobSetName := fmt.Sprintf("slurm-job-%s", jobID)
			nodeName := fmt.Sprintf("%s-slurmd-0-0", jobSetName)

			By("verifying worker pod is scheduled and running")
			workerPodName := utils.WaitForWorkerPodsRunning(slurmNamespace, jobSetName, 1, 3*time.Minute)[0]

			By("verifying dynamic node registration in Slurmctld")
			utils.WaitForSlurmNodeState(slurmNamespace, nodeName, "IDLE", 3*time.Minute)

			By("verifying batch job execution and transition to COMPLETED in Slurm")
			utils.WaitForSlurmJobCompletion(slurmNamespace, jobID, 3*time.Minute)

			By("verifying slurmd probes did not restart or kill the worker pod")
			utils.VerifySlurmdNotKilledByProbes(slurmNamespace, workerPodName)

			By("verifying teardown reconciler cleans up JobSet and dynamic node")
			utils.VerifyJobSetNotFound(jobSetName, slurmNamespace)
			utils.VerifySlurmNodeNotFound(slurmNamespace, nodeName, 2*time.Minute)
		})

		It("should execute a multi-node batch job across two dynamic worker pods "+
			"without liveness probe failure", func() {
			const configPath = "test/e2e/testdata/workloadmixing_template.yaml"
			const jobSleepSeconds = 6*slurmjob.SlurmdProbePeriodSeconds + slurmjob.SlurmdProbeTimeoutSeconds

			By("applying the WorkloadMixing template CR")
			utils.ApplyManifestWithCleanup(configPath)

			By("submitting a 2-node batch job to Slurm as unprivileged user")
			jobID := utils.NewBatchJobBuilder(slurmNamespace).
				WithPartition(defaultSlurmPartition).
				WithNodes(2).
				WithCpusPerTask(1).
				WithWrap(fmt.Sprintf("sleep %d; srun --nodes=2 hostname; echo 'E2E_MULTINODE_SUCCESS'", jobSleepSeconds)).
				Submit()
			jobSetName := fmt.Sprintf("slurm-job-%s", jobID)
			nodeName0 := fmt.Sprintf("%s-slurmd-0-0", jobSetName)
			nodeName1 := fmt.Sprintf("%s-slurmd-1-0", jobSetName)

			By("verifying both worker pods are scheduled and running")
			workerPodNames := utils.WaitForWorkerPodsRunning(slurmNamespace, jobSetName, 2, 3*time.Minute)

			By("verifying both dynamic nodes are allocated to the running job in Slurmctld")
			utils.NewSlurmJobVerifier(slurmNamespace, jobID).
				WithState("RUNNING").
				WithNodeList(fmt.Sprintf("%s,%s", nodeName0, nodeName1)).
				WithTimeout(3 * time.Minute).
				Verify()

			By("verifying slurmd probes stay healthy on both worker pods while the multi-node job is active")
			utils.VerifySlurmdProbesStayHealthy(slurmNamespace, jobID,
				slurmjob.SlurmdProbePeriodSeconds*time.Second, workerPodNames...)

			By("verifying multi-node batch job execution and transition to COMPLETED in Slurm")
			utils.WaitForSlurmJobCompletion(slurmNamespace, jobID, 3*time.Minute)

			By("verifying slurmd probes did not restart or kill either worker pod")
			for _, podName := range workerPodNames {
				utils.VerifySlurmdNotKilledByProbes(slurmNamespace, podName)
			}

			By("verifying teardown reconciler cleans up JobSet and both dynamic nodes")
			utils.VerifyJobSetNotFound(jobSetName, slurmNamespace)
			utils.VerifySlurmNodeNotFound(slurmNamespace, nodeName0, 2*time.Minute)
			utils.VerifySlurmNodeNotFound(slurmNamespace, nodeName1, 2*time.Minute)
		})
	})
})
