#!/bin/sh
# Collect an existing Job's evidence without launching a benchmark.
set -eu

if [ "$#" -ne 4 ]; then
    echo "usage: $0 NAMESPACE JOB OUTPUT_DIR WORKER_SCRATCH_DIR" >&2
    exit 2
fi
namespace=$1
job=$2
output=$3
scratch=$4
umask 077
mkdir -- "$output" || exit 2

kube() {
    kubectl --request-timeout=10s -n "$namespace" "$@"
}
object=$(kube get job "$job" -o json) || exit 2
uid=$(printf '%s\n' "$object" | jq -er '.metadata.uid') || exit 2
printf '%s\n' "$object" | jq '{metadata: {name: .metadata.name, uid: .metadata.uid}, status}' > "$output/job.json" || exit 2
kube get events --field-selector "involvedObject.uid=$uid" -o json > "$output/job.events.json" || exit 2
pods=$(kube get pods -l "batch.kubernetes.io/controller-uid=$uid" -o json) || exit 2
attempts=$(printf '%s\n' "$pods" | jq -r --arg uid "$uid" '
    .items[] | select(any(.metadata.ownerReferences[]?; .uid == $uid and .controller == true)) |
    [.metadata.name, .metadata.uid] | @tsv
') || exit 2
if [ -z "$attempts" ]; then
    echo "provisioning: no verifier pod for $namespace/$job"
    exit 0
fi

failed=0
while read -r pod pod_uid; do
    dir=$output/$pod
    mkdir -p -- "$dir/artifacts"
    printf '%s\n' "$pods" | jq -e --arg uid "$pod_uid" '
        .items[] | select(.metadata.uid == $uid) |
        {metadata: {name: .metadata.name, uid: .metadata.uid}, node: .spec.nodeName, status}
    ' > "$dir/pod.json" || exit 2
    kube get events --field-selector "involvedObject.uid=$pod_uid" -o json > "$dir/events.json" || failed=1
    state=$(jq -r '
        [.status.containerStatuses[]? | select(.name == "verify") | .state][0] |
        if .terminated then (.terminated.exitCode | tostring)
        elif .running then "running" else "waiting" end
    ' "$dir/pod.json") || exit 2
    if [ "$state" = waiting ]; then
        echo "$pod provisioning: verifier has not started"
        continue
    fi
    if ! kube logs "$pod" -c verify > "$dir/verify.log" 2> "$dir/logs.stderr"; then
        echo "$pod verdict collection: unable to retrieve verifier logs"
        failed=1
        continue
    fi
    if [ "$state" = running ]; then
        echo "$pod execution: verifier is running"
        continue
    fi
    sed -n 's/^BOG_RESULT //p' "$dir/verify.log" > "$dir/BOG_RESULT.json"
    artifact=$(sed -n 's|^bog artifacts=/bog-workload/\(bog-verify-[a-zA-Z0-9]\{6\}\)$|\1|p' "$dir/verify.log" | tail -n 1)
    if [ -n "$artifact" ] && [ -r "$scratch/$artifact/result.json" ]; then
        cp -- "$scratch/$artifact/result.json" "$dir/artifacts/result.json" || exit 2
    fi
    if [ ! -s "$dir/BOG_RESULT.json" ]; then
        echo "$pod execution ended (exit $state) before a verifier verdict was collected"
        failed=1
    elif [ ! -s "$dir/artifacts/result.json" ] ||
        ! jq -es --argjson exit_code "$state" '
            length == 2 and .[0] == .[1] and .[0].exit_code == $exit_code and
            .[0].status == (if $exit_code == 0 then "passed" elif $exit_code == 1 then "rejected" else "infra_error" end)
        ' "$dir/BOG_RESULT.json" "$dir/artifacts/result.json" >/dev/null; then
        echo "$pod verdict collection: report, artifact, or exit status is missing or mismatched"
        failed=1
    else
        jq -r --arg pod "$pod" '"\($pod) verifier verdict: \(.status) (exit \(.exit_code))"' "$dir/artifacts/result.json"
    fi
done <<EOF_ATTEMPTS
$attempts
EOF_ATTEMPTS
[ "$failed" -eq 0 ] || exit 2
