package standtest

import "testing"

// The job of k6 of the table runs only for a load run, which wallet-service
// at its four replicas takes part in too: the machine of a load run is the
// laptop, not the runner.
const loadJob = "k6"

// The stand runs on the runner of the job kind of CI, a node of 4 CPUs and
// 15 GiB, the smallest machine it must run on: there four processes stayed
// Pending for want of CPU, while the 14 CPUs of the laptop hid the sum.
//
// kind allocates the whole machine to its node, and the scheduler places a
// pod only where its requests fit. The requests of the stand as infra-up
// raises it, one replica of every workload and no load job, with one more
// of its largest pod that rolls, and those of kind's own pods fit 85 % of
// the node: the rest is room for the probes of the check. The limits of
// memory of the same stand and the memory kind's pods take stay 1 GiB below
// the machine's, which Docker, the runner and the tools of the job use.
func TestStand_kindFitsTheRunner(t *testing.T) {
	s := readStand(t)
	var stand, surge [4]int
	for _, rows := range s.Workloads {
		for name, w := range rows {
			if name == loadJob {
				continue
			}
			stand = add(stand, max(w.Containers, 1), quantities(t, w))
			if w.Rolls {
				surge = largest(surge, podOf(t, rows, name))
			}
		}
	}
	stand = add(stand, 1, surge)
	system := s.Node.System
	nodeCPU, nodeMemory := milliCPU(t, s.Node.CPU), mebibytes(t, s.Node.Memory)

	requestsCPU := stand[0] + milliCPU(t, system.Requests.CPU)
	if requestsCPU > nodeCPU*85/100 {
		t.Errorf("the requests of CPU of the stand and of kind come to %dm, more than 85 %% of the %dm of the node", requestsCPU, nodeCPU)
	}
	requestsMemory := stand[2] + mebibytes(t, system.Requests.Memory)
	if requestsMemory > nodeMemory*85/100 {
		t.Errorf("the requests of memory of the stand and of kind come to %d MiB, more than 85 %% of the %d MiB of the node", requestsMemory, nodeMemory)
	}
	// The margin covers what no limit bounds; the second GiB of PostgreSQL is
	// page cache, which the kernel takes back before it kills a process.
	const reserve = 1024
	limitsMemory := stand[3] + mebibytes(t, system.WorkingSet)
	if limitsMemory > nodeMemory-reserve {
		t.Errorf("the limits of memory of the stand and the memory of kind come to %d MiB, more than the %d MiB of the node less %d MiB for the machine", limitsMemory, nodeMemory, reserve)
	}
	t.Logf("CPU requests %dm of %dm; memory requests %d MiB, limits and kind %d MiB of %d MiB", requestsCPU, nodeCPU, requestsMemory, limitsMemory, nodeMemory)
}
