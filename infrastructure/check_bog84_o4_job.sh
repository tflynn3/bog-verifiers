#!/bin/sh
# Check the live rollout and optionally a generated Job without starting a benchmark.
set -eu

if [ "$#" -ne 2 ]; then
    echo "usage: $0 NAMESPACE JOB | $0 --preflight NAMESPACE" >&2
    exit 2
fi

namespace=$1
job=$2
if [ "$1" = --preflight ]; then
    namespace=$2
    job=
fi
failed=0
kube() {
    kubectl --request-timeout=5s "$@"
}

kube -n kslip-system rollout status deployment/kslip-controller --timeout=5s || failed=1
if ! image=$(kube -n kslip-system get deployment kslip-controller \
    -o 'jsonpath={.spec.template.spec.containers[?(@.name=="controller")].image}'); then
    failed=1
fi
case "$image" in
    ""|ghcr.io/kslip-dev/kslip:v0.3.1)
        echo "A patched kslip controller image is required. Current image: ${image:-unknown}" >&2
        failed=1
        ;;
esac
if [ -n "${BOG84_KSLIP_IMAGE:-}" ] && [ "$image" != "$BOG84_KSLIP_IMAGE" ]; then
    echo "Controller image ${image:-unknown} differs from expected $BOG84_KSLIP_IMAGE" >&2
    failed=1
fi
if ! kube get node bog-linux-01 -o json | jq -e '
    .spec.unschedulable != true and any(.status.conditions[]; .type == "Ready" and .status == "True")
' >/dev/null; then
    echo "Missing Ready, schedulable benchmark worker bog-linux-01" >&2
    failed=1
fi
if ! kube -n "$namespace" get pvc bog-84-workload -o json |
    jq -e '.status.phase == "Bound"' >/dev/null; then
    echo "Workload claim $namespace/bog-84-workload must be Bound" >&2
    failed=1
fi

if [ -z "$job" ]; then
    [ "$failed" -eq 0 ] || exit 2
    echo "Controller rollout, worker and claim checked in $namespace. Check the generated Job after submission."
    exit 0
fi

if ! job_spec=$(kube -n "$namespace" get job "$job" -o json); then
    exit 2
fi
if ! printf '%s\n' "$job_spec" | jq -e '
    .spec.template.spec as $pod |
    ($pod.containers[] | select(.name == "verify")) as $verify |
    ($verify.env | map({key: .name, value: .value}) | from_entries) as $env |
    (($env.KSLIP_PARAM_JOURNEYS // "") | split(",") | map(gsub("^\\s+|\\s+$"; ""))) as $ids |
    $env.KSLIP_PARAM_MODE == "journeys" and
    any($ids[]; . == "bog/8.4/O4/J1" or . == "bog/8.4/O4/J2" or
        . == "bog/8.4/O2/J2" or . == "bog/8.4/O2/J3") and
    $pod.nodeSelector["kubernetes.io/hostname"] == "bog-linux-01" and
    $pod.securityContext.runAsUser == 65532 and
    all($verify.resources.requests.cpu, $verify.resources.limits.cpu; . == "4" or . == "4000m") and
    all(($pod.containers[], $pod.initContainers[]?);
        .resources.requests.cpu != null and .resources.requests.cpu == .resources.limits.cpu and
        .resources.requests.memory != null and .resources.requests.memory == .resources.limits.memory) and
    any($pod.volumes[]?; .name == "bog-84-workload" and
        .persistentVolumeClaim.claimName == "bog-84-workload") and
    any($verify.volumeMounts[]?; .name == "bog-84-workload" and .subPath == "scratch" and
        .mountPath == "/bog-workload" and .readOnly != true) and
    $env.BOG84_O4_WORKLOAD == "/bog-workload" and
    (if ($ids | index("bog/8.4/O2/J3")) and ($env.KSLIP_PARAM_BOG84_DENSITY // "") == "" then
        any($verify.volumeMounts[]?; .name == "bog-84-workload" and .subPath == "density" and
            .mountPath == "/fixtures/density" and .readOnly == true)
     else true end) and
    (if ($ids | index("bog/8.4/O4/J2")) or ($ids | index("bog/8.4/O2/J2")) then
        ($env.KSLIP_PARAM_BOG84_CLICKHOUSE // "") != "" and
        (if $env.KSLIP_PARAM_BOG84_CLICKHOUSE == "/bog-tools/clickhouse" then
            any($verify.volumeMounts[]?; .name == "bog-84-workload" and .subPath == "tools" and
                .mountPath == "/bog-tools" and .readOnly == true)
         else true end)
     else true end)
' >/dev/null; then
    cpu=$(printf '%s\n' "$job_spec" | jq -r '
        .spec.template.spec.containers[] | select(.name == "verify") |
        "request=\(.resources.requests.cpu // "unset") limit=\(.resources.limits.cpu // "unset")"
    ')
    echo "Job $namespace/$job lacks Bog 8.4 benchmark provisioning (CPU ${cpu:-unknown}; expected request=4 limit=4). Controller image: ${image:-unknown}. Check a newly created Job after the patched rollout." >&2
    failed=1
fi

[ "$failed" -eq 0 ] || exit 2
echo "Bog 8.4 benchmark Job resources, worker and claim verified for $namespace/$job"
