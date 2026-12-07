#!/bin/sh
# Provision or check Bog 8.4 verifier Jobs and prepare qualified retries.
set -eu

kube_api() {
    if [ -n "${BOG84_KUBE_CONTEXT:-}" ]; then
        set -- "--context=$BOG84_KUBE_CONTEXT" "$@"
    fi
    kubectl "$@"
}

get_workload_claim() {
    kube -n "$1" get pvc bog-84-workload --ignore-not-found -o json
}

kube() {
    kube_api --request-timeout=5s "$@"
}

ensure_workload_claim() {
    claim=$(get_workload_claim "$2") || return 2
    phase=
    if [ -n "$claim" ]; then
        phase=$(printf '%s\n' "$claim" | jq -er '.status.phase | select(type == "string")') || return 2
    fi
    if [ -z "$claim" ] || [ "$phase" = Pending ]; then
        "$0" "--provision-$1" "$2" >&2 || return 2
        repair_scratch=false
    else
        repair_scratch=true
    fi
}

case "${1:-}" in
--retry-o1-job|--retry-o1-run|--retry-o2-job|--retry-o2-run|--retry-o4-job|--retry-o4-run)
    objective=${1#--retry-}
    objective=${objective%-*}
    if [ "$1" = "--retry-$objective-job" ]; then
        if [ "$#" -ne 4 ]; then
            echo "usage: $0 $1 SOURCE_NAMESPACE JOB DESTINATION_NAMESPACE" >&2
            exit 2
        fi
        destination=$4
        set -- "--prepare-$objective" "$2" "$3"
    elif [ "$#" -ne 5 ]; then
        echo "usage: $0 $1 SOURCE_NAMESPACE WORKFLOWRUN STEP DESTINATION_NAMESPACE" >&2
        exit 2
    else
        destination=$5
        set -- "--prepare-$objective-run" "$2" "$3" "$4"
    fi
    [ -n "$destination" ] || exit 2
    if [ "$objective" = o1 ] && [ -z "${BOG84_RETRY_WORKER_SSH:-}" ]; then
        echo 'Set BOG84_RETRY_WORKER_SSH to verify O1/J3 ext4 scratch as UID 65532 before submission' >&2
        exit 2
    fi
    if { [ "$objective" = o2 ] || [ "$objective" = o4 ]; } && [ -z "${BOG84_RETRY_WORKER_SSH:-}" ]; then
        echo "Set BOG84_RETRY_WORKER_SSH to verify O${objective#o} scratch and the selected workload-claim fixtures before submission" >&2
        exit 2
    fi
    manifest_file=$(mktemp) || exit 2
    trap 'rm -f -- "$manifest_file"' EXIT
    trap 'exit 2' HUP INT TERM
    # Read the source Job or WorkflowRun before switching clusters.
    BOG84_RETRY_NAMESPACE=$destination "$0" "$@" > "$manifest_file" || exit 2
    if [ -n "${BOG84_RETRY_KUBECONFIG:-}" ]; then
        export KUBECONFIG=$BOG84_RETRY_KUBECONFIG
        # The source context belongs to the source kubeconfig. Use the
        # destination's current context unless a retry context is supplied.
        unset BOG84_KUBE_CONTEXT
    fi
    if [ -n "${BOG84_RETRY_CONTEXT:-}" ]; then
        export BOG84_KUBE_CONTEXT=$BOG84_RETRY_CONTEXT
    fi
    ensure_workload_claim "$objective" "$destination" || exit 2
    BOG84_RETRY_REPAIR_SCRATCH=$repair_scratch "$0" "--preflight-$objective" "$destination" "$manifest_file" >&2 || exit 2
    kube_api --request-timeout=10s -n "$destination" create -f "$manifest_file" -o name || exit 2
    exit 0
    ;;
esac

runtime=false
runtime_retry=
rollout=false
provision=false
managed=
standalone=false
manifest=false
prepare=
source_namespace=
workflow_step=
retry_preflight=
storage=
if [ "${1:-}" = --standalone ]; then
    standalone=true
    shift
fi
if [ "${1:-}" = --runtime ]; then
    runtime=true
    shift
fi
if [ "$#" -eq 4 ] && ! "$runtime" && ! "$standalone"; then
    case "$1" in
        --prepare-o1-run|--prepare-o2-run|--prepare-o4-run)
            source_namespace=$2
            workflow_step=$4
            [ -n "$source_namespace" ] && [ -n "$workflow_step" ] || exit 2
            set -- "${1%-run}" "$3"
            ;;
    esac
fi
if [ "$#" -eq 3 ] && ! "$runtime" && ! "$standalone"; then
    case "$1" in
        --runtime-o1|--runtime-o2|--runtime-o4)
            standalone=true
            runtime=true
            runtime_retry=${1#--runtime-}
            set -- "$2" "$3"
            ;;
        --preflight-o1|--preflight-o2|--preflight-o4)
            standalone=true
            retry_preflight=${1#--preflight-}
            set -- "$2" "$3"
            ;;
        --prepare-o1|--prepare-o2|--prepare-o4)
            source_namespace=$2
            set -- "$1" "$3"
            ;;
    esac
fi
if [ "$#" -ne 2 ] ||
   { [ "${1#--}" != "$1" ] && { "$runtime" || { "$standalone" && [ "$1" != --preflight ]; }; }; }; then
    echo "usage: $0 [--standalone] [--runtime] NAMESPACE JOB | $0 {--runtime-o1|--runtime-o2|--runtime-o4} NAMESPACE JOB | $0 [--standalone] --preflight NAMESPACE | $0 {--preflight-o1|--preflight-o2|--preflight-o4} NAMESPACE JOB_FILE | $0 {--preflight-o1-managed|--preflight-o2-managed|--preflight-o4-managed|--rollout|--rollout-o1|--rollout-o2|--rollout-o4|--provision-o1|--provision-o2|--provision-o4|--storage-o1|--storage-o2|--storage-o4} NAMESPACE | $0 {--manifest|--prepare-o1|--prepare-o2|--prepare-o4} JOB_FILE | $0 {--prepare-o1|--prepare-o2|--prepare-o4} NAMESPACE JOB | $0 {--prepare-o1-run|--prepare-o2-run|--prepare-o4-run} NAMESPACE WORKFLOWRUN STEP" >&2
    exit 2
fi

namespace=$1
job=$2
case "$1" in
    --manifest) manifest=true; standalone=true; namespace=local; job=$2 ;;
    --prepare-o1|--prepare-o2|--prepare-o4) prepare=${1#--prepare-}; manifest=true; standalone=true; namespace=local; job=$2 ;;
    --rollout|--rollout-o1|--rollout-o2|--rollout-o4)
        rollout=true
        if [ "$1" != --rollout ]; then managed=${1#--rollout-}; fi
        namespace=$2
        job=
        ;;
    --storage-o1|--storage-o2|--storage-o4) storage=${1#--storage-}; standalone=true; namespace=$2; job= ;;
    --provision-o1|--provision-o2|--provision-o4) provision=true; storage=${1#--provision-}; standalone=true; namespace=$2; job= ;;
    --preflight) namespace=$2; job= ;;
    --preflight-o1-managed|--preflight-o2-managed|--preflight-o4-managed)
        managed=${1#--preflight-}; managed=${managed%-managed}; namespace=$2; job=
        ;;
esac
retry_namespace=
retry_repository=
retry_image=
if [ -n "$prepare" ]; then
    retry_namespace=${BOG84_RETRY_NAMESPACE:-}
    retry_repository=${BOG84_RETRY_REPOSITORY:-}
    case "$retry_namespace" in
        *[!a-z0-9-]*|-*|*-)
            echo "BOG84_RETRY_NAMESPACE must be a Kubernetes namespace name" >&2
            exit 2 ;;
    esac
    [ "${#retry_namespace}" -le 63 ] || {
        echo "BOG84_RETRY_NAMESPACE must be at most 63 characters" >&2
        exit 2
    }
fi
if [ -n "$prepare" ]; then
    retry_image=${BOG84_RETRY_IMAGE:-}
fi
failed=0
selection=${managed:-${retry_preflight:-${prepare:-${storage:-$runtime_retry}}}}
workload_root=${BOG84_WORKLOAD_ROOT:-/srv/bog-84-workload}
case "$workload_root" in
    */|*//*|*/./*|*/../*|*/.|*/..) echo "BOG84_WORKLOAD_ROOT must be a dedicated absolute directory" >&2; exit 2 ;;
    /*) ;;
    *) echo "BOG84_WORKLOAD_ROOT must be an absolute directory" >&2; exit 2 ;;
esac
worker=bog-linux-01
worker_override=${BOG84_WORKLOAD_NODE:-}
case "$selection" in
    o1) worker_override=${BOG84_O1_NODE:-$worker_override} ;;
    o2|'') worker_override=${BOG84_O2_NODE:-$worker_override} ;;
esac
if [ -n "${BOG84_O1_NODE:-}" ] && [ "$selection" != o1 ]; then
    echo "BOG84_O1_NODE is only supported for O1 retry preparation and preflight" >&2
    exit 2
fi
if [ -n "${BOG84_O2_NODE:-}" ] && [ -n "$selection" ] && [ "$selection" != o2 ]; then
    echo "BOG84_O2_NODE is only supported for O2 retries" >&2
    exit 2
fi
if [ -n "$worker_override" ]; then
    case "$worker_override" in
        *[!a-z0-9.-]*|[.-]*|*[.-]) worker= ;;
        *) worker=$worker_override ;;
    esac
    if [ -z "$worker" ] || [ "${#worker}" -gt 63 ] || { ! "$standalone" && [ -n "${BOG84_O2_NODE:-}" ]; }; then
        echo "Set BOG84_WORKLOAD_NODE to a valid Kubernetes hostname label for managed Jobs" >&2
        exit 2
    fi
fi

if [ -n "$storage" ] && ! "$provision"; then
    case "$namespace" in
        ''|*[!a-z0-9-]*|-*|*-) namespace= ;;
    esac
    [ -n "$namespace" ] && [ "${#namespace}" -le 63 ] || {
        echo "Specify a valid Kubernetes namespace for the Bog 8.4 workload claim" >&2
        exit 2
    }
    infra=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
    objects=$(kubectl patch --local --type=merge -f "$infra/bog-8.4-o4-storage.yaml" -p '{}' -o json) || exit 2
    printf '%s\n' "$objects" | jq -es --arg namespace "$namespace" --arg worker "$worker" --arg root "$workload_root" '
        {apiVersion: "v1", kind: "List", items: map(
            if .kind == "PersistentVolume" then
                .spec.claimRef.namespace = $namespace |
                .spec.local.path = $root |
                (.spec.nodeAffinity.required.nodeSelectorTerms[].matchExpressions[] |
                    select(.key == "kubernetes.io/hostname")).values = [$worker]
            else .metadata.namespace = $namespace end
        )}
    ' || exit 2
    exit 0
fi
# The factory entrypoint copies KSLIP_* over matching SLIPWAY_* variables.
journey_params='
    def params:
        (.env // []) | map({key: .name, value: .value}) | from_entries;
    def param($env; $name):
        ("KSLIP_PARAM_" + $name) as $key |
        if ($env | has("KSLIP_PARAM_MODE") and has($key)) then
            $env[$key] // ""
        else
            [$env["SLIPWAY_PARAM_" + $name], $env[$key]]
            | map(select(. != null and . != "")) | first // ""
        end;
    def journeys($env):
        param($env; "JOURNEYS") | split(",") | map(gsub("^\\s+|\\s+$"; ""));
    def matching_aliases($env; $name):
        ("KSLIP_PARAM_" + $name) as $kslip |
        ("SLIPWAY_PARAM_" + $name) as $slipway |
        ($env | has($kslip) and has($slipway) | not) or $env[$kslip] == $env[$slipway];
    def pinned_inputs($verify; $env):
        ($verify.image // "" | test("^[^[:space:]@]+@sha256:[0-9a-f]{64}$")) and
        (($env.KSLIP_CANDIDATE_COMMIT // $env.SLIPWAY_CANDIDATE_COMMIT // param($env; "COMMIT"))
            | test("^[0-9a-f]{40}$"));
    def matching_verifier_aliases($env):
        all($env | keys[] | select(startswith("KSLIP_"));
            sub("^KSLIP_"; "SLIPWAY_") as $alias |
            ($env | has($alias) | not) or $env[.] == $env[$alias]);
    def local_intake($ids; $host):
        ($ids | index("bog/8.4/O1/J3")) != null and ($host == "" or $host == "bog-linux-01");
    def writable_mount($pod; $verify; $path):
        ([$verify.volumeMounts[]? | .mountPath as $mount |
            select($path == $mount or ($path | startswith($mount + "/")))] |
            max_by(.mountPath | length)) as $mount |
        $mount != null and $mount.readOnly != true and
        any($pod.volumes[]?; .name == $mount.name and .persistentVolumeClaim.readOnly != true);
    def o2_selected($ids):
        any($ids[]; . == "bog/8.4/O2/J2" or . == "bog/8.4/O2/J3");
    def o2_retry($ids):
        o2_selected($ids) and
        all($ids[]; . == "" or . == "bog/8.4/O2/J1" or . == "bog/8.4/O2/J2" or . == "bog/8.4/O2/J3");
    def o4_selected($ids):
        any($ids[]; . == "bog/8.4/O4/J1" or . == "bog/8.4/O4/J2");
    def o4_retry($ids):
        o4_selected($ids) and
        all($ids[]; . == "" or . == "bog/8.4/O4/J1" or . == "bog/8.4/O4/J2");
    def workload_workspace($ids; $host):
        local_intake($ids; $host) or o2_selected($ids) or o4_selected($ids);
    def density_mounted($pod; $verify; $density):
        if $density == "" or $density == "/fixtures/density" then
            any($verify.volumeMounts[]?; .name == "bog-84-workload" and .subPath == "density" and
                .mountPath == "/fixtures/density" and .readOnly == true and .subPathExpr == null)
        else
            ([$verify.volumeMounts[]? | .mountPath as $mount |
                select($density == $mount or ($density | startswith($mount + "/")))] |
                max_by(.mountPath | length)) as $mount |
            $mount != null and any($pod.volumes[]?; .name == $mount.name)
        end;
'
check_worker_inputs() {
    infra=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd) || return 2
    probe_host=$worker
    # O1 and O4 qualify the physical benchmark host. The Kubernetes hostname
    # label is used separately for scheduling and local volume affinity.
    case "$selection" in
        o1|o4) probe_host=bog-linux-01 ;;
    esac
    probe=$(jq -nr --arg host "$probe_host" --arg root "$workload_root" --args '
        ["sudo", "-n", "env", "BOG84_WORKLOAD_NODE=" + $host, "BOG84_O2_NODE=" + $host,
         "BOG84_WORKLOAD_ROOT=" + $root, "timeout", "-k", "1s", "16s", "sh", "-s", "--"]
        + $ARGS.positional | @sh' -- "$@") || return 2
    probe_script=$(cat "$infra/bog84_density_check.sh" "$infra/provision_bog84_o4.sh") || return 2
    printf '%s\n' "$probe_script" |
        ssh -T -o BatchMode=yes -o ConnectTimeout=5 -o ServerAliveInterval=5 -o ServerAliveCountMax=2 \
            -- "$BOG84_RETRY_WORKER_SSH" "$probe"
}

qualify_worker_scratch() {
    check_worker_inputs --check-scratch || {
        check_worker_inputs --scratch-only && check_worker_inputs --check-scratch
    }
}

qualify_worker_inputs() {
    check_worker_inputs "$1" && return 0
    case "$1" in
        --check-o2|--check-o2-j3)
            if [ -n "${BOG84_RETRY_DENSITY_SOURCE:-}" ] && ! check_worker_inputs --check-o2-j3; then
                check_worker_inputs --publish-density "$BOG84_RETRY_DENSITY_SOURCE" || return 2
                check_worker_inputs "$1" && return 0
            fi
            ;;
    esac
    case "$1" in
        --check-o2|--check-o2-j2|--check-o4) [ -n "${2:-}" ] || return 2 ;;
        *) return 2 ;;
    esac
    case "$2" in
        /*) ;;
        *) echo "BOG84_RETRY_CLICKHOUSE_SOURCE must be an absolute path on the workload worker" >&2; return 2 ;;
    esac
    # Only install a comparator on qualified scratch, and recheck the
    # destination executable before allowing rollout or submission.
    check_worker_inputs --check-scratch &&
        check_worker_inputs "$2" &&
        check_worker_inputs "$1"
}

same_retry_inputs() {
    printf '%s\n' "$1" "$2" | jq -es --arg retry "$selection" "$journey_params"'
        map(.spec.template.spec.containers[] | select(.name == "verify") |
            params as $env | {
                mode: param($env; "MODE"), journeys: journeys($env),
                image, repository: ($env.KSLIP_REPOSITORY // $env.SLIPWAY_REPOSITORY // param($env; "REPOSITORY")),
                branch: ($env.KSLIP_CANDIDATE_BRANCH // $env.SLIPWAY_CANDIDATE_BRANCH // param($env; "BRANCH")),
                commit: ($env.KSLIP_CANDIDATE_COMMIT // $env.SLIPWAY_CANDIDATE_COMMIT // param($env; "COMMIT"))
            } +
            (if $retry == "o2" or o2_retry(journeys($env)) then {
                clickhouse: param($env; "BOG84_CLICKHOUSE"), density: param($env; "BOG84_DENSITY"),
                workdir: param($env; "BOG84_WORKDIR"),
                directInputs: ($env | with_entries(select(.key | test(
                    "^SLIPWAY_(REPOSITORY|CANDIDATE_BRANCH|CANDIDATE_COMMIT|PARAM_(MODE|JOURNEYS|REPOSITORY|BRANCH|COMMIT))$"
                ))))
            } elif local_intake(journeys($env); param($env; "BOG84_HOST")) and
                   ($retry == "o1" or (o4_selected(journeys($env)) | not)) then {
                workdir: param($env; "BOG84_WORKDIR"), host: param($env; "BOG84_HOST"), tmpdir: $env.TMPDIR,
                artifactDir: param($env; "ARTIFACT_DIR"),
                directInputs: ($env | with_entries(select(.key | test(
                    "^SLIPWAY_(REPOSITORY|CANDIDATE_BRANCH|CANDIDATE_COMMIT|PARAM_(MODE|JOURNEYS|REPOSITORY|BRANCH|COMMIT|BOG84_(WORKDIR|HOST)|ARTIFACT_DIR))$"
                ))))
            } elif o4_selected(journeys($env)) then {
                clickhouse: param($env; "BOG84_CLICKHOUSE"), workdir: param($env; "BOG84_WORKDIR"),
                host: param($env; "BOG84_HOST"), tmpdir: $env.TMPDIR,
                directInputs: ($env | with_entries(select(.key | test(
                    "^SLIPWAY_(REPOSITORY|CANDIDATE_BRANCH|CANDIDATE_COMMIT|PARAM_(MODE|JOURNEYS|REPOSITORY|BRANCH|COMMIT|BOG84_(WORKDIR|HOST|CLICKHOUSE)|ARTIFACT_DIR))$"
                ))))
            } else {} end)) | length == 2 and .[0] == .[1]
    ' >/dev/null
}

if { "$rollout" || [ -n "$managed" ]; } && ! printf '%s\n' "${BOG84_KSLIP_IMAGE:-}" |
    grep -Eq '^[^[:space:]@]+@sha256:[0-9a-f]{64}$'; then
    echo "Set BOG84_KSLIP_IMAGE to the published patched controller image by digest" >&2
    exit 2
fi
if ! "$manifest" && ! {
    nodes=$(kube get nodes -l "kubernetes.io/hostname=$worker" -o json) &&
    printf '%s\n' "$nodes" | jq -es '
    def millicpu:
        if endswith("m") then rtrimstr("m") | tonumber else tonumber * 1000 end;
    length == 1 and any(.[0].items[];
        .spec.unschedulable != true and any(.status.conditions[]; .type == "Ready" and .status == "True") and
        ((.status.allocatable.cpu // "0") | millicpu >= 4000)
    )
' >/dev/null
}; then
    echo "Expected a Ready, schedulable worker labeled kubernetes.io/hostname=$worker with at least four allocatable CPUs" >&2
    failed=1
fi
if "$provision"; then
    [ "$failed" -eq 0 ] || exit 2
    if [ -z "${BOG84_RETRY_WORKER_SSH:-}" ]; then
        echo "Set BOG84_RETRY_WORKER_SSH to provision O${storage#o} scratch on $worker" >&2
        exit 2
    fi
    objects=$("$0" "--storage-$storage" "$namespace") || exit 2
    current_claim=$(get_workload_claim "$namespace") || exit 2
    if [ -n "$current_claim" ] && printf '%s\n' "$current_claim" | jq -e '.status.phase == "Pending"' >/dev/null; then
        # Complete an interrupted static binding without rewriting the existing claim.
        if ! printf '%s\n' "$current_claim" | jq -e --argjson storage "$objects" '
            ($storage.items[] | select(.kind == "PersistentVolumeClaim") | .spec) as $expected |
            .metadata.deletionTimestamp == null and
            (.spec | .volumeName == $expected.volumeName and .storageClassName == $expected.storageClassName and
                (.volumeMode // "Filesystem") == "Filesystem" and .accessModes == $expected.accessModes and
                .resources.requests == $expected.resources.requests and
                .selector == null and .dataSource == null and .dataSourceRef == null)
        ' >/dev/null; then
            echo "Pending claim $namespace/bog-84-workload does not match the static workload claim" >&2
            exit 2
        fi
        objects=$(printf '%s\n' "$objects" | jq -e '.items |= map(select(.kind == "PersistentVolume"))') || exit 2
    fi
    existing=$(kube get pv bog-84-workload --ignore-not-found -o json) || exit 2
    if [ -n "$existing" ] && ! printf '%s\n' "$existing" | jq -e --arg ns "$namespace" '
        .spec.claimRef.namespace == $ns and .spec.claimRef.name == "bog-84-workload"
    ' >/dev/null; then
        echo "Existing PV bog-84-workload is not reserved for $namespace/bog-84-workload" >&2
        exit 2
    fi
    printf '%s\n' "$objects" | kube apply --dry-run=server -f - >/dev/null || exit 2
    check_worker_inputs --scratch-only || exit 2
    printf '%s\n' "$objects" | kube apply -f - || exit 2
    kube_api --request-timeout=20s -n "$namespace" wait --for=jsonpath='{.status.phase}'=Bound --timeout=15s \
        pvc/bog-84-workload || exit 2
fi

repair_scratch=false
if "$rollout" && [ "$failed" -eq 0 ] && [ -n "${BOG84_RETRY_WORKER_SSH:-}" ]; then
    case "$managed" in
        o1|o2|o4) ensure_workload_claim "$managed" "$namespace" || exit 2 ;;
    esac
fi
if ! "$manifest" && ! {
    claim=$(kube -n "$namespace" get pvc bog-84-workload -o json) &&
    printf '%s\n' "$claim" | jq -es 'length == 1 and .[0].status.phase == "Bound"' >/dev/null
}; then
    echo "Workload claim $namespace/bog-84-workload must be Bound" >&2
    case "$selection" in
        o1|o2|o4) echo "Render the local PV and claim for the qualified worker with $0 --storage-$selection $namespace" >&2 ;;
    esac
    failed=1
fi

# An unrelated or dynamically provisioned Bound claim cannot supply the
# worker-local scratch, tools and density subdirectories.
if ! "$manifest" && [ "$failed" -eq 0 ] && ! {
    volume=$(printf '%s\n' "$claim" | jq -er '.spec.volumeName | select(length > 0)') &&
    pv=$(kube get pv "$volume" -o json) &&
    printf '%s\n' "$pv" | jq -e --arg ns "$namespace" --arg worker "$worker" --arg root "$workload_root" '
        .spec.local.path == $root and
        .spec.claimRef.namespace == $ns and .spec.claimRef.name == "bog-84-workload" and
        any(.spec.nodeAffinity.required.nodeSelectorTerms[]?;
            any(.matchExpressions[]?;
                .key == "kubernetes.io/hostname" and .operator == "In" and
                (.values | index($worker)) != null))
    ' >/dev/null
}; then
    echo "Claim $namespace/bog-84-workload must bind local storage at $workload_root on $worker" >&2
    failed=1
fi

if [ -n "$managed" ]; then
    operation=preflight
    if "$rollout"; then operation=rollout; fi
    objective_label=O${managed#o}
    worker_check=--check-$managed
    if [ "$managed" = o1 ]; then worker_check=--check-scratch; fi
    if [ -z "${BOG84_RETRY_WORKER_SSH:-}" ]; then
        echo "Set BOG84_RETRY_WORKER_SSH to verify the worker $objective_label fixtures before $operation" >&2
        failed=1
    elif [ "$failed" -eq 0 ] && "$repair_scratch" && ! qualify_worker_scratch; then
        echo "$objective_label $operation could not qualify ext4 scratch at $workload_root on $worker" >&2
        failed=1
    elif [ "$failed" -eq 0 ] && ! {
        if "$rollout"; then
            qualify_worker_inputs "$worker_check" "${BOG84_RETRY_CLICKHOUSE_SOURCE:-}"
        else
            check_worker_inputs "$worker_check"
        fi
    }; then
        echo "$objective_label $operation could not verify worker inputs at $workload_root on $worker" >&2
        failed=1
    fi
fi

image=
if ! "$standalone"; then
    if "$rollout"; then
        [ "$failed" -eq 0 ] || exit 2
        # The worker verified above must be the one used by newly generated Jobs.
        # Set it even when using the default, since a previous rollout may have selected another worker.
        controller_patch=$(jq -n --arg image "$BOG84_KSLIP_IMAGE" --arg worker "$worker" '
            {spec:{template:{spec:{containers:[{name:"controller", image:$image,
                env:[{name:"BOG84_WORKLOAD_NODE", value:$worker, valueFrom:null}]}]}}}}
        ') || exit 2
        kube -n kslip-system patch deployment/kslip-controller --type=strategic -p "$controller_patch" || exit 2
        kube_api --request-timeout=60s -n kslip-system rollout status deployment/kslip-controller --timeout=60s || exit 2
    else
        kube -n kslip-system rollout status deployment/kslip-controller --timeout=5s || failed=1
    fi
    if ! controller=$(kube -n kslip-system get deployment kslip-controller -o json |
        jq -ser '[.[].spec.template.spec.containers[] | select(.name == "controller")] |
            if length == 1 then .[0] else error("expected one controller container") end'); then
        failed=1
        controller='{}'
    fi
    image=$(printf '%s\n' "$controller" | jq -r '.image // ""')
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
    if deployed_worker=$(printf '%s\n' "$controller" |
        jq -er '[.env[]? | select(.name == "BOG84_WORKLOAD_NODE")] |
            if length == 0 then "bog-linux-01"
            elif length == 1 and .[0].valueFrom == null then
                (.[0].value // "" | if . == "" then "bog-linux-01" else . end)
            else error("cannot resolve controller workload hostname") end'); then
        if [ "$deployed_worker" != "$worker" ]; then
            echo "Controller workload hostname $deployed_worker differs from expected $worker" >&2
            failed=1
        fi
    else
        failed=1
    fi
fi

if [ -z "$job" ]; then
    [ "$failed" -eq 0 ] || exit 2
    if "$standalone"; then
        echo "Worker and local claim checked in $namespace for a standalone retry."
    else
        echo "Controller rollout, worker and claim checked in $namespace. Check the generated Job after submission."
    fi
    exit 0
fi

if [ -n "$prepare" ]; then
    infra=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
    case "$prepare" in
        o1) patch=bog-8.4-o1-j3-job.patch.yaml ;;
        o2|o4) patch=bog-8.4-o2-job.patch.yaml ;;
    esac
    # A saved Job may include server identity and a selector tied to its old UID.
    # Keep the pinned image, verifier parameters and source-fetch configuration.
    if [ -n "$workflow_step" ]; then
        # WorkflowRun status retains the verifier digest after the Job is collected.
        run=$(kube -n "$source_namespace" get workflowrun -o json -- "$job") || exit 2
        original=$(printf '%s\n' "$run" | jq -e --arg step "$workflow_step" --arg prepare "$prepare" '
            def retryable($attempt; $params):
                (($params.JOURNEYS // "") | split(",") | map(gsub("^\\s+|\\s+$"; ""))) as $selected |
                $attempt.outcome == "InfrastructureError" or
                ($attempt.outcome == "Rejected" and
                 # The aggregate exit remains a rejection when a sibling fails.
                 # Recover only when the summary identifies an affected journey.
                 (($attempt.diagnostic // "") as $diagnostic |
                   [($diagnostic | capture("^Bog [0-9a-f]{40} rejected in journeys \\(suites=[0-9]+\\): 1 journey\\(s\\) could not run: (?<id>bog/8[.]4/O1/J3); ") | .id),
                    ($diagnostic | capture("; [0-9]+ journey\\(s\\) could not run: (?<ids>[^;]+)[[:space:]]*$") | .ids | split(",")[])] |
                  map(gsub("^\\s+|\\s+$"; "")) |
                  any(.[]; . as $id | ($selected | index($id)) != null and
                      (($prepare == "o1" and $id == "bog/8.4/O1/J3") or
                       ($prepare == "o2" and ($id == "bog/8.4/O2/J2" or $id == "bog/8.4/O2/J3")) or
                       ($prepare == "o4" and ($id == "bog/8.4/O4/J1" or $id == "bog/8.4/O4/J2"))))) // false);
            .metadata as $meta |
            .spec as $spec |
            ([.status.steps[] | select(.name == $step)] | if length == 1 then .[0].verification else null end) as $status |
            ([$spec.steps[] | select(.name == $step)] | if length == 1 then .[0] else null end) as $source |
            ($source.verify.params // {} | to_entries) as $entries |
            ($entries | map(.key |= ascii_upcase) | from_entries) as $params |
            $source.verify.timeoutSeconds as $timeout |
            if .kind == "WorkflowRun" and $spec.repositoryLease == null and
               ($source.inputsFrom // {} | length) == 0 and $source.verify.verifier == "bog-blackbox" and
               ($status.candidateCommit // "") == "" and
               retryable($status.attempts[-1]; $params) and
               ($status.image // "" | test("^[^[:space:]@]+@sha256:[0-9a-f]{64}$")) and
               ($params.REPOSITORY // "" | length) > 0 and ($params.BRANCH // "" | length) > 0 and
               ($params.COMMIT // "" | test("^[0-9a-f]{40}$")) and
               ($timeout | type) == "number" and $timeout > 0 and
               ($entries | all(.[]; (.key | test("^[A-Za-z][A-Za-z0-9_]*$")) and (.value | type) == "string")) and
               ($entries | length) == ($params | length)
            then {
                apiVersion: "batch/v1", kind: "Job",
                metadata: {name: $meta.name, namespace: $meta.namespace},
                spec: {backoffLimit: 0, activeDeadlineSeconds: $timeout, template: {spec: {
                    restartPolicy: "Never", automountServiceAccountToken: false,
                    securityContext: {seccompProfile: {type: "RuntimeDefault"}},
                    containers: [{name: "verify", image: $status.image, imagePullPolicy: "IfNotPresent",
                        securityContext: {allowPrivilegeEscalation: false, capabilities: {drop: ["ALL"]}},
                        env: ($params | to_entries | map({
                            name: ("KSLIP_PARAM_" + .key),
                            value: (.value | gsub("\\$"; "$$"))
                        }))}]
                }}}
            }
            else error("expected a Bog 8.4 verifier step with an infrastructure error, pinned image and static repository inputs")
            end
        ') || exit 2
        patched=$(printf '%s\n' "$original" | kubectl patch --local --type=strategic -f - \
            --patch-file "$infra/$patch" -o json) || exit 2
    elif [ -n "$source_namespace" ]; then
        original=$(kube -n "$source_namespace" get job -o json -- "$job") || exit 2
        patched=$(printf '%s\n' "$original" | kubectl patch --local --type=strategic -f - \
            --patch-file "$infra/$patch" -o json) || exit 2
    else
        patched=$(kubectl patch --local --type=strategic -f "$job" \
            --patch-file "$infra/$patch" -o json) || exit 2
    fi
    job_spec=$(printf '%s\n' "$patched" | jq -e --arg prepare "$prepare" --arg workflow_step "$workflow_step" \
        --arg retry_namespace "$retry_namespace" --arg retry_repository "$retry_repository" --arg worker "$worker" \
        --arg retry_image "$retry_image" "$journey_params"'
        def clean_labels:
            del(.["batch.kubernetes.io/controller-uid"], .["batch.kubernetes.io/job-name"],
                .["controller-uid"], .["job-name"]);
        def mount($path; $subpath):
            .volumeMounts |= (map(select(.mountPath != $path)) +
                [{name: "bog-84-workload", mountPath: $path, subPath: $subpath, readOnly: true}]);
        def set_param($env; $key; $value):
            # The factory kslip entrypoint copies KSLIP_* over SLIPWAY_*.
            ((if ($env | has("KSLIP_PARAM_MODE")) then "KSLIP_PARAM_"
              else "SLIPWAY_PARAM_" end) + $key) as $name |
            .env |= (map(select(.name != $name)) + [{name: $name, value: $value}]);
        def set_param_aliases($key; $value):
            .env |= (map(select(.name != ("KSLIP_PARAM_" + $key) and
                               .name != ("SLIPWAY_PARAM_" + $key))) +
                [{name: ("KSLIP_PARAM_" + $key), value: $value},
                 {name: ("SLIPWAY_PARAM_" + $key), value: $value}]);
        def source_workload_root($env):
            [param($env; "BOG84_WORKLOAD_ROOT"), $env.BOG84_WORKLOAD_ROOT]
            | map(select(type == "string") | sub("/+$"; "") | select(startswith("/")))
            | first // "/srv/bog-84-workload";
        del(.status, .spec.selector, .spec.manualSelector, .spec.suspend) |
        # Let the scheduler place the retry on the destination workload node.
        del(.spec.template.spec.nodeName) |
        .spec.template.spec.nodeSelector["kubernetes.io/hostname"] = $worker |
        .metadata |= ({generateName: ("bog84-" + $prepare + "-retry-"), namespace, labels}
            | with_entries(select(.value != null))) |
        if $retry_namespace != "" then .metadata.namespace = $retry_namespace else . end |
        if $retry_image != "" then
            (.spec.template.spec.containers[] | select(.name == "verify")) |=
                (if ($retry_image | test("^[^[:space:]@]+@sha256:[0-9a-f]{64}$")) and
                    (.image | split("@") | last) == ($retry_image | split("@") | last) and
                    (.image | contains("@"))
                 then .image = $retry_image |
                    if .imagePullPolicy == "Never" then .imagePullPolicy = "IfNotPresent" else . end
                 else error("BOG84_RETRY_IMAGE must reference a mirror of the original verifier image digest")
                 end)
        else . end |
        .metadata.labels |= ((. // {}) | clean_labels) |
        .spec.template.metadata.labels |= ((. // {}) | clean_labels) |
        .spec.template.spec.initContainers[]?.resources |=
            (.requests.cpu = .limits.cpu | .requests.memory = .limits.memory) |
        if $retry_repository != "" then
            # A candidate lease takes precedence over the repository parameter
            # in verify.sh. Rewrite existing lease aliases as well as parameters.
            (.spec.template.spec.containers[] | select(.name == "verify") | .env) |=
                (map(select(.name != "KSLIP_PARAM_REPOSITORY" and .name != "SLIPWAY_PARAM_REPOSITORY") |
                     if .name == "KSLIP_REPOSITORY" or .name == "SLIPWAY_REPOSITORY"
                     then del(.valueFrom) | .value = $retry_repository else . end) +
                 [{name: "KSLIP_PARAM_REPOSITORY", value: $retry_repository},
                  {name: "SLIPWAY_PARAM_REPOSITORY", value: $retry_repository}])
        else . end |
        if $prepare == "o4" or $prepare == "o1" or
            ($prepare == "o2" and $workflow_step != "") then
            # Worker preflight qualifies the scratch root on the claim. A retained
            # path under that mount may still be absent or unwritable.
            (.spec.template.spec.containers[] | select(.name == "verify")) |=
                set_param_aliases("BOG84_WORKDIR"; "/bog-workload")
        elif $prepare == "o2" then
            (.spec.template.spec.containers[] | select(.name == "verify")) |=
                (params as $env |
                 param($env; "BOG84_WORKDIR") as $scratch |
                 source_workload_root($env) as $source_root |
                 if workload_workspace(journeys($env); param($env; "BOG84_HOST")) and
                    ($scratch == "" or $scratch == "/srv/bog-84-workload" or
                     $scratch == $source_root or $scratch == ($source_root + "/scratch") or
                     ($scratch | startswith("/bog-workload/") or startswith("/srv/bog-84-workload/"))) then
                     # The worker check qualifies the claim root, not stale child paths.
                     set_param_aliases("BOG84_WORKDIR"; "/bog-workload")
                 else set_param_aliases("BOG84_WORKDIR"; $scratch) end)
        else . end |
        if $prepare == "o1" or $prepare == "o4" then
            # Only the destination claim scratch is guaranteed to be writable.
            (.spec.template.spec.containers[] | select(.name == "verify")) |=
                set_param_aliases("ARTIFACT_DIR"; "/bog-workload")
        else . end |
        if $prepare == "o2" or $prepare == "o4" then
            (.spec.template.spec.containers[] | select(.name == "verify")) |=
                (params as $env | journeys($env) as $ids |
                 param($env; "BOG84_CLICKHOUSE") as $tool |
                 param($env; "BOG84_DENSITY") as $density |
                 source_workload_root($env) as $source_root |
                 if (($ids | index("bog/8.4/O2/J2")) or ($ids | index("bog/8.4/O4/J2"))) and
                    ($tool == "" or $tool == "/bog-tools/clickhouse" or
                     $tool == "/bog-workload/tools/clickhouse" or
                     $tool == "/srv/bog-84-workload/tools/clickhouse" or
                     $tool == ($source_root + "/tools/clickhouse")) then
                     mount("/bog-tools"; "tools") |
                     set_param($env; "BOG84_CLICKHOUSE"; "/bog-tools/clickhouse")
                 else . end |
                 if ($ids | index("bog/8.4/O2/J3")) and
                    ($density == "" or $density == "/fixtures/density" or
                     $density == "/bog-workload/density" or $density == "/srv/bog-84-workload/density" or
                     $density == ($source_root + "/density")) then
                     mount("/fixtures/density"; "density") |
                     set_param($env; "BOG84_DENSITY"; "/fixtures/density")
                 else . end)
        else . end |
        if $prepare == "o2" or $prepare == "o4" then
            (.spec.template.spec.containers[] | select(.name == "verify")) |=
                (params as $env | journeys($env) as $ids |
                 if ($ids | index("bog/8.4/O2/J2")) or ($ids | index("bog/8.4/O4/J2")) then
                     set_param_aliases("BOG84_CLICKHOUSE"; param($env; "BOG84_CLICKHOUSE"))
                 else . end |
                 if ($ids | index("bog/8.4/O2/J3")) then
                     set_param_aliases("BOG84_DENSITY"; param($env; "BOG84_DENSITY"))
                 else . end |
                 # The source host path is only a hint for rebinding inputs.
                 .env |= map(select(.name != "BOG84_WORKLOAD_ROOT" and
                     .name != "KSLIP_PARAM_BOG84_WORKLOAD_ROOT" and .name != "SLIPWAY_PARAM_BOG84_WORKLOAD_ROOT")))
        else . end |
        if $prepare == "o1" or $prepare == "o2" or $prepare == "o4" then
            # Reproduce the aliases from the factory entrypoint in a standalone Job.
            # The pinned image may run verify.sh directly on the destination.
            (.spec.template.spec.containers[] | select(.name == "verify") | .env) |=
                (if any(.[]; .name == "KSLIP_PARAM_MODE") then
                     map(select(.name | startswith("KSLIP_")) |
                         .name |= sub("^KSLIP_"; "SLIPWAY_")) as $aliases |
                     map(select(.name as $name | all($aliases[]; .name != $name))) + $aliases
                 else . end |
                 if $prepare == "o1" or $prepare == "o4" then
                     map(select(.name != "TMPDIR")) + [{name: "TMPDIR", value: "/bog-workload"}]
                 else . end)
        else . end
    ') || exit 2
elif "$manifest"; then
    job_spec=$(kubectl patch --local --type=merge -f "$job" -p '{}' -o json) || exit 2
elif [ -n "$retry_preflight" ]; then
    [ "$failed" -eq 0 ] || exit 2
    # Inspect the destination API's admitted template without starting a pod.
    job_spec=$(kube -n "$namespace" create --dry-run=server -f "$job" -o json) || exit 2
    requested_job=$(kubectl patch --local --type=merge -f "$job" -p '{}' -o json) || exit 2
    if ! same_retry_inputs "$requested_job" "$job_spec"; then
        echo "O${retry_preflight#o} retry Job admission must preserve the selected journeys and pinned benchmark inputs" >&2
        exit 2
    fi
else
    job_spec=$(kube -n "$namespace" get job "$job" -o json) || exit 2
fi
qualified_job() {
    bound_node=${2:-}
    printf '%s\n' "$1" | jq -e --arg prepare "$selection" --arg worker "$worker" --arg bound_node "$bound_node" "$journey_params"'
    .kind == "Job" and (.spec.template.spec as $pod |
    ($pod.containers[] | select(.name == "verify")) as $verify |
    ($verify | params) as $env |
    journeys($env) as $ids |
    param($env; "BOG84_HOST") as $host |
    param($env; "BOG84_WORKDIR") as $workdir |
    param($env; "BOG84_CLICKHOUSE") as $clickhouse |
    param($env; "BOG84_DENSITY") as $density |
    param($env; "MODE") == "journeys" and
    (if $prepare == "o1" then
        local_intake($ids; $host) and $workdir != "" and $env.TMPDIR == "/bog-workload" and
        param($env; "ARTIFACT_DIR") == "/bog-workload" and
        pinned_inputs($verify; $env) and
        all($ids[]; . == "" or . == "bog/8.4/O1/J1" or . == "bog/8.4/O1/J2" or . == "bog/8.4/O1/J3")
     elif $prepare == "o2" then
        o2_retry($ids) and $workdir != "" and pinned_inputs($verify; $env)
     elif $prepare == "o4" then
        o4_retry($ids)
     else true end) and
    any($ids[]; . == "bog/8.4/O4/J1" or . == "bog/8.4/O4/J2" or
        . == "bog/8.4/O2/J2" or . == "bog/8.4/O2/J3" or
        (. == "bog/8.4/O1/J3" and ($host == "" or $host == "bog-linux-01"))) and
    $pod.nodeSelector["kubernetes.io/hostname"] == $worker and
    (if $prepare != "" then ($pod.nodeName // "") == $bound_node else true end) and
    ($verify.securityContext.runAsUser // $pod.securityContext.runAsUser) == 65532 and
    ($verify.securityContext.runAsGroup // $pod.securityContext.runAsGroup) == 65532 and
    all($verify.resources.requests.cpu, $verify.resources.limits.cpu; . == "4" or . == "4000m") and
    all(($pod.containers[], $pod.initContainers[]?);
        .resources.requests.cpu != null and .resources.requests.cpu == .resources.limits.cpu and
        .resources.requests.memory != null and .resources.requests.memory == .resources.limits.memory) and
    any($pod.volumes[]?; .name == "bog-84-workload" and
        .persistentVolumeClaim.claimName == "bog-84-workload" and .persistentVolumeClaim.readOnly != true) and
    any($verify.volumeMounts[]?; .name == "bog-84-workload" and .subPath == "scratch" and
        .mountPath == "/bog-workload" and .readOnly != true and .subPathExpr == null) and
    $env.BOG84_O4_WORKLOAD == "/bog-workload" and
    (if o4_selected($ids) then
        pinned_inputs($verify; $env) and
        (if ($ids | index("bog/8.4/O4/J1")) then
            $host == "" or $host == "bog-linux-01"
         else true end) and
        param($env; "ARTIFACT_DIR") == "/bog-workload" and
        $env.TMPDIR == "/bog-workload" and
        (if $prepare == "o4" then $workdir == "/bog-workload" and matching_verifier_aliases($env) else true end)
     else true end) and
    (if workload_workspace($ids; $host) and $workdir != "" then writable_mount($pod; $verify; $workdir) else true end) and
    (if o2_selected($ids) then matching_aliases($env; "BOG84_WORKDIR") else true end) and
    (if $prepare == "o1" or $prepare == "o2" then matching_verifier_aliases($env) else true end) and
    (if ($ids | index("bog/8.4/O2/J3")) then
        matching_aliases($env; "BOG84_DENSITY") and density_mounted($pod; $verify; $density)
     else true end) and
    (if ($ids | index("bog/8.4/O2/J2")) then matching_aliases($env; "BOG84_CLICKHOUSE") else true end) and
    (if ($ids | index("bog/8.4/O4/J2")) or ($ids | index("bog/8.4/O2/J2")) then
        $clickhouse != "" and
        (if $clickhouse == "/bog-tools/clickhouse" then
            any($verify.volumeMounts[]?; .name == "bog-84-workload" and .subPath == "tools" and
                .mountPath == "/bog-tools" and .readOnly == true and .subPathExpr == null)
         else true end)
     else true end))
' >/dev/null
}
if ! qualified_job "$job_spec"; then
    provisioning=$(printf '%s\n' "$job_spec" | jq -r '
        .spec.template.spec as $pod |
        ($pod.containers[] | select(.name == "verify")) as $verify |
        ([$verify.volumeMounts[]? | select(.mountPath == "/bog-workload") | .name] | first) as $mount |
        ([$pod.volumes[]? | select(.name == $mount) | .persistentVolumeClaim.claimName] | first) as $claim |
        ([$verify.volumeMounts[]? | select(.mountPath == "/fixtures/density" and .readOnly == true) | .subPath] | first) as $density |
        "node=\($pod.nodeSelector["kubernetes.io/hostname"] // "unset") workloadClaim=\($claim // "unset") cpuRequest=\($verify.resources.requests.cpu // "unset") cpuLimit=\($verify.resources.limits.cpu // "unset") densitySubPath=\($density // "unset")"
    ')
    location=$namespace/$job
    if "$manifest"; then
        location=$job
    fi
    echo "Job $location lacks Bog 8.4 benchmark provisioning (${provisioning:-no verify container}). Expected node=$worker workloadClaim=bog-84-workload cpuRequest=4 cpuLimit=4." >&2
    if { [ "$selection" = o1 ] || [ "$selection" = o2 ]; } && printf '%s\n' "$job_spec" | jq -e "$journey_params"'
        .spec.template.spec.containers[] | select(.name == "verify") | select(pinned_inputs(.; params) | not)
    ' >/dev/null; then
        echo "O${selection#o} retry requires a digest-pinned verifier image and a full Bog commit SHA." >&2
    fi
    if printf '%s\n' "$job_spec" | jq -e "$journey_params"'
        .spec.template.spec.containers[] | select(.name == "verify") | params | o4_selected(journeys(.))
    ' >/dev/null; then
        echo "O4 also requires a digest-pinned verifier image, a full Bog commit SHA, and artifact_dir and TMPDIR set to /bog-workload. Standalone retries require BOG84_WORKDIR=/bog-workload and matching verifier aliases." >&2
        printf '%s\n' "$job_spec" | jq -r "$journey_params"'
            .spec.template.spec.containers[] | select(.name == "verify") | params as $env |
            param($env; "BOG84_HOST") as $host |
            select((journeys($env) | index("bog/8.4/O4/J1")) and $host != "" and $host != "bog-linux-01") |
            "O4/J1 requires BOG84_HOST=bog-linux-01; configure the Kubernetes hostname label with BOG84_WORKLOAD_NODE."
        ' >&2
    fi
    printf '%s\n' "$job_spec" | jq -r "$journey_params"'
        .spec.template.spec as $pod |
        ($pod.containers[] | select(.name == "verify")) as $verify |
        ($verify | params) as $env | param($env; "BOG84_WORKDIR") as $workdir |
        journeys($env) as $ids | param($env; "BOG84_HOST") as $host |
        select(workload_workspace($ids; $host) and
            $workdir != "" and (writable_mount($pod; $verify; $workdir) | not)) |
        (if local_intake($ids; $host) then "O1/J3"
         elif o2_selected($ids) then "O2"
         elif ($ids | index("bog/8.4/O4/J1")) != null then "O4/J1"
         else "O4/J2" end) as $journey |
        "\($journey) workspace override \($workdir) must point to a writable ext4 mount. Clear BOG84_WORKDIR to use /bog-workload."
    ' >&2
    printf '%s\n' "$job_spec" | jq -r "$journey_params"'
        .spec.template.spec as $pod | $pod.containers[] | select(.name == "verify") |
        . as $verify | params as $env | param($env; "BOG84_DENSITY") as $density |
        select((journeys($env) | index("bog/8.4/O2/J3")) and
            (density_mounted($pod; $verify; $density) | not)) |
        "O2/J3 requires the density bundle at \(if $density == "" then "/fixtures/density" else $density end). For the default path mount the bog-84-workload density subdirectory read-only."
    ' >&2
    if ! "$manifest" && [ -z "$retry_preflight" ] && printf '%s\n' "$job_spec" | jq -e "$journey_params"'
        .spec.template.spec.containers[] | select(.name == "verify") | params as $env |
        param($env; "MODE") == "journeys" and o2_retry(journeys($env))
    ' >/dev/null; then
        echo "To prepare a standalone O2 retry on a qualified cluster, run $0 --prepare-o2 $namespace $job" >&2
        echo "To preflight and submit it, run $0 --retry-o2-job $namespace $job DESTINATION_NAMESPACE" >&2
    fi
    if ! "$manifest" && [ -z "$retry_preflight" ] && printf '%s\n' "$job_spec" | jq -e "$journey_params"'
        .spec.template.spec.containers[] | select(.name == "verify") | params as $env |
        param($env; "MODE") == "journeys" and o4_retry(journeys($env))
    ' >/dev/null; then
        echo "To prepare a standalone O4 retry on a qualified cluster, run $0 --prepare-o4 $namespace $job" >&2
    fi
    if ! "$manifest" && [ -z "$retry_preflight" ] && printf '%s\n' "$job_spec" | jq -e "$journey_params"'
        .spec.template.spec.containers[] | select(.name == "verify") | params as $env |
        param($env; "BOG84_HOST") as $host |
        ($host == "" or $host == "bog-linux-01") and (journeys($env) | index("bog/8.4/O1/J3") != null)
    ' >/dev/null; then
        echo "To prepare a standalone local intake retry on a qualified cluster, run $0 --prepare-o1 $namespace $job" >&2
    fi
    if "$standalone"; then
        echo "Check the strategic merge patch on the Job manifest before creation." >&2
    else
        echo "Controller image: ${image:-unknown}. Check a newly created Job after the patched rollout." >&2
    fi
    failed=1
fi

[ "$failed" -eq 0 ] || exit 2
if "$manifest"; then
    if [ -n "$prepare" ]; then
        printf '%s\n' "$job_spec"
        exit 0
    fi
    echo "Bog 8.4 benchmark Job manifest verified for $job"
    exit 0
fi
if [ -n "$retry_preflight" ]; then
    # Job dry-run never exercises Pod admission. Check the effective verifier
    # resources, mounts and journey selection after Pod admission as well.
    if ! admitted_pod=$(printf '%s\n' "$job_spec" | jq -e --arg retry "$retry_preflight" '
            . as $job | .spec.template |
            .apiVersion = "v1" | .kind = "Pod" |
            .metadata |= (del(.name, .uid, .resourceVersion, .creationTimestamp) +
                {generateName: ("bog84-" + $retry + "-preflight-"), namespace: $job.metadata.namespace,
                 ownerReferences: [{apiVersion: "batch/v1", kind: "Job",
                     name: $job.metadata.name, uid: $job.metadata.uid, controller: true}]})
            ' | kube -n "$namespace" create --dry-run=server -f - -o json) ||
           ! effective_job=$(printf '%s\n' "$admitted_pod" | jq -e '
               select(.kind == "Pod") | {kind: "Job", spec: {template: {spec}}}
           ') || ! qualified_job "$effective_job" ||
       ! same_retry_inputs "$job_spec" "$effective_job"; then
        echo "O${retry_preflight#o} retry Pod admission must preserve writable /bog-workload, required fixture mounts, the selected journeys and pinned benchmark inputs, UID/GID 65532 and four-CPU benchmark provisioning" >&2
        exit 2
    fi
    if [ "$retry_preflight" = o1 ] && [ -z "${BOG84_RETRY_WORKER_SSH:-}" ]; then
        echo 'Set BOG84_RETRY_WORKER_SSH to verify O1/J3 ext4 scratch as UID 65532 before submission' >&2
        exit 2
    fi
    if [ "$retry_preflight" = o4 ] && [ -z "${BOG84_RETRY_WORKER_SSH:-}" ]; then
        echo 'Set BOG84_RETRY_WORKER_SSH to verify O4 ext4 scratch as UID 65532 before submission' >&2
        exit 2
    fi
    if [ -n "${BOG84_RETRY_WORKER_SSH:-}" ]; then
        # A Bound claim and admitted mounts do not prove that the host path
        # exists on ext4 or is writable by the verifier's numeric identity.
        check=$(printf '%s\n' "$effective_job" | jq -er --arg retry "$retry_preflight" "$journey_params"'
            .spec.template.spec.containers[] | select(.name == "verify") | params as $env |
            journeys($env) as $ids |
            (param($env; "BOG84_CLICKHOUSE") == "/bog-tools/clickhouse") as $bundled_tool |
            if $retry == "o1" then
                if param($env; "BOG84_WORKDIR") == "/bog-workload" then "--check-scratch"
                else error("O1 worker scratch check requires BOG84_WORKDIR=/bog-workload") end
            elif $retry == "o4" then
                if ($ids | index("bog/8.4/O4/J2")) != null and $bundled_tool then "--check-o4"
                else "--check-scratch" end
            else
                (($ids | index("bog/8.4/O2/J2")) != null and $bundled_tool) as $tool |
                (param($env; "BOG84_DENSITY")) as $density |
                (($ids | index("bog/8.4/O2/J3")) != null and
                    ($density == "" or $density == "/fixtures/density")) as $bundle |
                if $tool and $bundle then "--check-o2"
                elif $tool then "--check-o2-j2"
                elif $bundle then "--check-o2-j3"
                else "--check-scratch" end
            end
        ') || exit 2
        if [ "${BOG84_RETRY_REPAIR_SCRATCH:-}" = true ]; then
            # Repair scratch only after checking the bound claim and admitted mounts.
            # Qualification of the selected fixtures still runs separately.
            if ! qualify_worker_scratch; then
                echo "O${retry_preflight#o} retry could not qualify ext4 scratch at $workload_root on $worker" >&2
                exit 2
            fi
            if [ "$check" = --check-scratch ]; then check=; fi
        fi
        if [ -n "$check" ] && ! qualify_worker_inputs "$check" "${BOG84_RETRY_CLICKHOUSE_SOURCE:-}"; then
            echo "O${retry_preflight#o} retry could not verify worker inputs at $workload_root on $worker ($check)" >&2
            exit 2
        fi
    fi
    echo "Bog 8.4 O${retry_preflight#o} retry admission, Job resources, worker and claim verified in $namespace"
    exit 0
fi
echo "Bog 8.4 benchmark Job resources, worker and claim verified for $namespace/$job"
if "$runtime"; then
    uid=$(printf '%s\n' "$job_spec" | jq -er '.metadata.uid') || exit 2
    live_pod=$(kube -n "$namespace" get pods -l "batch.kubernetes.io/controller-uid=$uid" -o json |
        jq -er --arg uid "$uid" '
            [.items[] | select(any(.metadata.ownerReferences[]?; .uid == $uid and .controller == true) and
                .status.qosClass == "Guaranteed" and
                any(.status.containerStatuses[]?; .name == "verify" and .state.running != null))]
            | if length == 1 then .[0] else empty end
        ') || {
        echo "Expected one running Guaranteed verifier pod owned by Job $namespace/$job" >&2
        exit 2
    }
    effective_job=$(printf '%s\n' "$live_pod" | jq -e '
        select(.kind == "Pod") | {kind: "Job", spec: {template: {spec}}}
    ') || exit 2
    runtime_node=
    if [ -n "$runtime_retry" ]; then
        # Node names can differ from the hostname label used in the template.
        runtime_node=$(printf '%s\n' "$nodes" | jq -er '
            [.items[] | select(.spec.unschedulable != true and
                any(.status.conditions[]; .type == "Ready" and .status == "True")) | .metadata.name]
            | if length == 1 then .[0] | select(type == "string" and length > 0) else empty end
        ') || {
            echo "Expected one Ready, schedulable node with hostname label $worker for the Bog 8.4 retry" >&2
            exit 2
        }
    fi
    if ! qualified_job "$effective_job" "$runtime_node" || ! same_retry_inputs "$job_spec" "$effective_job"; then
        echo "Running verifier Pod must preserve the Job's four-CPU provisioning, fixture mounts and pinned inputs" >&2
        exit 2
    fi
    pod=$(printf '%s\n' "$live_pod" | jq -er '.metadata.name') || exit 2
    kube_api --request-timeout=15s -n "$namespace" exec "$pod" -c verify -- python3 -B -c '
import os
import re
import subprocess
import sys

# kubectl exec bypasses the factory entrypoint and sees the original variables.
if "KSLIP_PARAM_MODE" in os.environ:
    for name, value in list(os.environ.items()):
        if name.startswith("KSLIP_"):
            os.environ["SLIPWAY_" + name.removeprefix("KSLIP_")] = value

sys.path.insert(0, "/verifier/journeys/8.4")
sys.path.insert(0, "/verifier")
from bench import FIXTURES, bundled, cpus, tool
from journeys import (BOG84_DENSITY, BOG84_INTAKE, BOG84_RAW_SEARCH,
                      bog84_clickhouse_path, bog84_density_bundle, bog84_intake_workspace)

if os.getuid() != 65532:
    raise RuntimeError("expected verifier UID 65532")
requested = os.environ.get("SLIPWAY_PARAM_JOURNEYS") or os.environ["KSLIP_PARAM_JOURNEYS"]
ids = {value.strip() for value in requested.split(",")}
errors = []
try:
    cpus()
except (OSError, RuntimeError, ValueError) as exc:
    errors.append(str(exc))
try:
    with bog84_intake_workspace() as work:
        print(f"Verifier UID 65532 can create a private workspace on ext4 at {os.path.dirname(work)}")
except (OSError, ValueError) as exc:
    errors.append(str(exc))
if BOG84_DENSITY in ids:
    try:
        root = bog84_density_bundle(os.environ)
        subprocess.run(["sha256sum", "-c", "SHA256SUMS"], cwd=root, timeout=6, check=True)
        print(f"O2/J3 density bundle checksums verified at {root}")
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        errors.append(f"O2/J3 density bundle: {exc}")
if errors:
    sys.exit("\n".join(errors))
if BOG84_INTAKE in ids:
    bundled("bog-v8.3.0")
    tool("sqlite3")
if ids & {BOG84_INTAKE, "bog/8.4/O4/J1"}:
    tool("victoria-logs-1.55.0")
    for journey, date in ((BOG84_INTAKE, "dec03"), ("bog/8.4/O4/J1", "dec04")):
        if journey in ids:
            fixture = FIXTURES / f"loghub-84-{date}.ndjson"
            if not fixture.is_file() or not os.access(fixture, os.R_OK):
                raise RuntimeError(f"missing or unreadable {journey} fixture: {fixture}")
if BOG84_DENSITY in ids:
    tool("victoria-logs-1.55.0")
if ids & {BOG84_RAW_SEARCH, "bog/8.4/O4/J2"}:
    bundled("bog-v8.3.0")
    for name in ("victoria-logs-1.55.0", "sqlite3", "zstd", "rg"):
        tool(name)
if BOG84_RAW_SEARCH in ids:
    fixture = FIXTURES / "loghub-84-default.ndjson"
    if not fixture.is_file() or not os.access(fixture, os.R_OK):
        raise RuntimeError(f"missing or unreadable {BOG84_RAW_SEARCH} fixture: {fixture}")
if ids & {"bog/8.4/O4/J2", BOG84_RAW_SEARCH}:
    parameter = "SLIPWAY_PARAM_BOG84_CLICKHOUSE"
    os.environ[parameter] = bog84_clickhouse_path(os.environ) or ""
    ch = tool("clickhouse", parameter)
    version = subprocess.check_output([ch, "local", "--version"], text=True, timeout=3)
    if not re.search(r"\b26\.12\.1\.1370\b", version):
        raise RuntimeError(f"expected ClickHouse 26.12.1.1370, got {version.strip()}")
if "bog/8.4/O4/J2" in ids:
    # Exercise the frozen worker startup and packaged httpfs without S3 traffic.
    worker = "/verifier/journeys/8.4/parquet_worker.py"
    reply = subprocess.check_output([sys.executable, "-B", worker, "serve", "1"],
                                    stdin=subprocess.DEVNULL, text=True, timeout=5)
    if reply.strip() != "true":
        raise RuntimeError(f"O4/J2 DuckDB httpfs startup returned {reply.strip()!r}")
' || {
        echo "Runtime provisioning check failed for $namespace/$pod" >&2
        exit 2
    }
    echo "Verified effective CPU qualification, workspace and required tools in $namespace/$pod"
fi
