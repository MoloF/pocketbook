package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// cluster runs kubectl inside the node of the kind stand, with the
// administrator's configuration of the node, as the Makefile and
// infra/check.sh do: the machine needs no kubectl of its own.
type cluster struct {
	node      string
	namespace string
}

func newCluster(name, namespace string) cluster {
	return cluster{node: name + "-control-plane", namespace: namespace}
}

// kubectl runs kubectl in the namespace of the stand's processes with the
// arguments and stdin, and returns what it printed.
func (c cluster) kubectl(ctx context.Context, stdin []byte, args ...string) (string, error) {
	return c.kubectlIn(ctx, c.namespace, stdin, args...)
}

// kubectlIn runs kubectl in the namespace.
func (c cluster) kubectlIn(ctx context.Context, namespace string, stdin []byte, args ...string) (string, error) {
	command := append([]string{"exec", "--interactive", c.node, "kubectl", "--kubeconfig=/etc/kubernetes/admin.conf", "--namespace", namespace}, args...)
	cmd := exec.CommandContext(ctx, "docker", command...)
	cmd.Stdin = bytes.NewReader(stdin)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		return stdout.String(), kubectlError(args, err, stderr.String())
	}
	return stdout.String(), nil
}

// kubectlError is a kubectl that failed: its arguments, the error and what
// it said, when it said anything.
func kubectlError(args []string, err error, stderr string) error {
	err = fmt.Errorf("kubectl %s: %w", strings.Join(args, " "), err)
	if said := strings.TrimSpace(stderr); said != "" {
		err = fmt.Errorf("%w: %s", err, said)
	}
	return err
}

// ready checks that the stand is up: the Deployment of web-proxy, which the
// load comes through, has a ready replica.
func (c cluster) ready(ctx context.Context) error {
	out, err := c.kubectl(ctx, nil, "get", "deployment", "web-proxy", "--output=jsonpath={.status.readyReplicas}")
	if err != nil {
		return fmt.Errorf("the kind stand is not up, make infra-up starts it: %w", err)
	}
	if n, _ := strconv.Atoi(out); n < 1 {
		return fmt.Errorf("web-proxy of the kind stand has no ready replica")
	}
	return nil
}

// waitJob waits for the Job to end, until its deadline and a minute more,
// and tells whether it succeeded: k6 fails it when a threshold that ends
// the run broke.
func (c cluster) waitJob(ctx context.Context, name string, deadline time.Duration) (succeeded bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, deadline+time.Minute)
	defer cancel()
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		out, err := c.kubectl(ctx, nil, "get", "job", name, "--output=jsonpath={.status.succeeded},{.status.failed}")
		if err != nil {
			return false, err
		}
		succeededCount, failedCount, _ := strings.Cut(out, ",")
		switch {
		case succeededCount != "" && succeededCount != "0":
			return true, nil
		case failedCount != "" && failedCount != "0":
			return false, nil
		}
		select {
		case <-ctx.Done():
			return false, fmt.Errorf("the Job %s did not end within %s: %w", name, deadline, ctx.Err())
		case <-ticker.C:
		}
	}
}

// deleteRun takes the Job, its pod and its ConfigMap away.
func (c cluster) deleteRun(ctx context.Context, name string) error {
	_, err := c.kubectl(ctx, nil, "delete", "job,configmap", name, "--ignore-not-found", "--cascade=foreground", "--timeout=2m")
	return err
}

// walletImage is the image the Deployment of wallet-service runs, whose tag
// the third layer is applied with again to change the replicas: the tag of
// the tree now may name images the node does not have.
func (c cluster) walletImage(ctx context.Context) (string, error) {
	return c.kubectl(ctx, nil, "get", "deployment", "wallet", "--output=jsonpath={.spec.template.spec.containers[0].image}")
}

// walletReplicas is how many replicas wallet-service is set to run.
func (c cluster) walletReplicas(ctx context.Context) (int, error) {
	out, err := c.kubectl(ctx, nil, "get", "deployment", "wallet", "--output=jsonpath={.spec.replicas}")
	if err != nil {
		return 0, err
	}
	return strconv.Atoi(out)
}

// diskUsedGiB is how much of the disk of the Docker VM is used, read by df
// in a container of image, as infra-up reads the free space.
func diskUsedGiB(ctx context.Context, image string) (float64, error) {
	out, err := exec.CommandContext(ctx, "docker", "run", "--rm", image, "df", "-Pk", "/").Output()
	if err != nil {
		return 0, fmt.Errorf("read the disk of Docker: %w", err)
	}
	lines := strings.Split(strings.TrimSpace(string(out)), "\n")
	fields := strings.Fields(lines[len(lines)-1])
	if len(fields) < 3 {
		return 0, fmt.Errorf("read the disk of Docker: df printed %q", out)
	}
	usedKiB, err := strconv.ParseFloat(fields[2], 64)
	if err != nil {
		return 0, fmt.Errorf("read the disk of Docker: %w", err)
	}
	return usedKiB / (1 << 20), nil
}

// applyWalletReplicas applies the third layer of the stand again with the
// replicas of wallet-service and the image tag the stand runs, then waits
// for the rollout. The variables of the layer come from the environment
// make kind-load exports, as for infra-up.
//
// BFF is restarted then: it resolves the replicas of wallet-service when it
// connects, and a replica added while every connection holds would take no
// call. web-proxy is not: it drops a connection it kept to the BFF that is
// gone within 30 s, and a request on one waits 12 s at most
// (deploy/compose/web-proxy).
func applyWalletReplicas(ctx context.Context, c cluster, terraform, layer string, replicas int) error {
	image, err := c.walletImage(ctx)
	if err != nil {
		return err
	}
	_, tag, found := strings.Cut(image, ":")
	if !found {
		return fmt.Errorf("the image of wallet-service %q has no tag", image)
	}
	if err := terraformApply(ctx, terraform, layer, tag, replicas).Run(); err != nil {
		return fmt.Errorf("apply %s with %d replicas of wallet-service: %w", layer, replicas, err)
	}
	for _, steps := range [][]string{
		{"rollout", "status", "deployment/wallet", "--timeout=10m"},
		{"rollout", "restart", "deployment/bff"},
		{"rollout", "status", "deployment/bff", "--timeout=10m"},
	} {
		if _, err := c.kubectl(ctx, nil, steps...); err != nil {
			return err
		}
	}
	return nil
}

// lossyWriter passes writes on to w and drops what w fails to take, so a
// child whose output it carries never sees the error.
type lossyWriter struct{ w io.Writer }

func (l lossyWriter) Write(p []byte) (int, error) {
	_, _ = l.w.Write(p)
	return len(p), nil
}

// terraformWait is how long Terraform has, once interrupted, to finish what
// it applies and write its state.
const terraformWait = 5 * time.Minute

// terraformApply is the command that applies the layer with the replicas of
// wallet-service and the image tag. When ctx ends it interrupts Terraform
// once, and kills it only terraformWait later: killed at once, Terraform
// would leave its state locked and half written. Terraform runs in a
// process group of its own, so a Ctrl+C at the terminal reaches only this
// program, which interrupts Terraform itself; reaching both, it would
// interrupt Terraform twice, and a second interrupt makes it stop at once.
func terraformApply(ctx context.Context, terraform, layer, tag string, replicas int) *exec.Cmd {
	cmd := exec.CommandContext(ctx, terraform, "-chdir="+layer, "apply", "-input=false", "-auto-approve", "-var", "wallet_replicas="+strconv.Itoa(replicas))
	cmd.Env = append(os.Environ(), "TF_VAR_image_tag="+tag)
	// Terraform writes to a pipe of this program, which passes its output
	// on: given the terminal or the pipe of make kind-load | tee itself, it
	// would die on its first line once tee ended at a Ctrl+C, and so would
	// every undo that applies it.
	cmd.Stdout, cmd.Stderr = lossyWriter{os.Stdout}, lossyWriter{os.Stderr}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return cmd.Process.Signal(os.Interrupt) }
	cmd.WaitDelay = terraformWait
	return cmd
}
