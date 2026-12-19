#!/bin/sh
# Runs inside the Fargate task (baked into the image): one execd test binary, libtest output on stdout, which the
# task's awslogs driver ships. The banner lines say what the task is: kernel, user, and whether root is available.
suite=$1
shift
echo "== kernel $(uname -r) arch $(uname -m) user $(id -un) uid $(id -u)"
if sudo -n true 2>/dev/null; then echo "== root: sudo -n works (uid $(sudo -n id -u))"; else echo "== root: sudo -n FAILED"; fi
# (sudo grumbles that the task's hostname does not resolve; that is noise)
echo "== caps (as root): $(sudo -n sh -c 'grep CapEff /proc/self/status' 2>&1 | grep -v 'unable to resolve')"
echo "== cgroup: $(stat -f -c %T /sys/fs/cgroup 2>&1); root can mkdir under it: $(sudo -n sh -c 'mkdir /sys/fs/cgroup/execd-probe 2>&1 && rmdir /sys/fs/cgroup/execd-probe && echo yes' 2>&1 | grep -v 'unable to resolve' | head -1)"
if sudo -n unshare --pid --fork --mount-proc true 2>/dev/null; then echo "== unshare as root: works"; else echo "== unshare as root: FAILS ($(sudo -n unshare --pid --fork --mount-proc true 2>&1 | grep -v 'unable to resolve' | head -1))"; fi
echo "     Running tests/$suite.rs (/opt/execd-tests/$suite)"
timeout 1500 "/opt/execd-tests/$suite" --show-output "$@"
echo "== exit $?"
