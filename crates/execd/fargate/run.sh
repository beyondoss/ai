#!/usr/bin/env bash
# execd's own test suites inside real AWS Fargate tasks (Fargate's kernel, a provider proof): the Fargate twin of
# `mise run test:rest:e2b`. Builds the static (musl) test binaries, bakes them into an image, runs one Fargate Spot task per
# suite, reads the libtest output back from CloudWatch Logs and writes target/rest-fargate/{<suite>.log,<suite>.json,
# report.md}, with this host's run of the same binaries beside it. See README.md.
#
#   run.sh run [libtest args]    SUITES='rest_exec ...' (default: the six that pass today)
#   run.sh kill [id|all]         tear down what a run left (idempotent; `all` = every run of this tool)
#   BUILD_WRAP=cmd prefixes the cargo calls (a build wrapper).
#
# No AWS credential enters the image, a task or a log: the task has no task role, its execution role only pulls the image
# and writes logs; credentials stay on this host. Everything made is named beyond-execd-rest-<id> and tagged
# beyond-execd-rest=<id>; teardown runs on exit, error, SIGINT and SIGTERM, then verifies nothing is left.
set -uo pipefail

REGION=us-west-2
TAGK=beyond-execd-rest
PREFIX=beyond-execd-rest
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
ROOT=$(cd "$HERE/../../.." && pwd)
TARGET=x86_64-unknown-linux-musl
CAP=${FARGATE_CAPACITY:-FARGATE_SPOT}   # FARGATE_SPOT (default) or FARGATE
CPU=${FARGATE_CPU:-2048}
MEM=${FARGATE_MEM:-4096}
DEADLINE_S=1800                          # a task is cut at 25 minutes inside (suite.sh's timeout); the wait gives up at 30
OUT=${OUT:-$ROOT/target/rest-fargate}
aws() { command aws --region "$REGION" --output text "$@"; }
awsj() { command aws --region "$REGION" --output json "$@"; }
say() { echo "-- $*" >&2; }

# ---- teardown --------------------------------------------------------------------------------

# Idempotent: every step tolerates "already gone". Returns 0 only when verify finds nothing.
teardown() { # id
  local id=$1 n=$PREFIX-$1 t v rt g s i try
  for t in $(aws ecs list-tasks --cluster "$n" --query 'taskArns[]' 2>/dev/null); do
    aws ecs stop-task --cluster "$n" --task "$t" >/dev/null 2>&1
  done
  aws ecs delete-cluster --cluster "$n" >/dev/null 2>&1
  aws logs delete-log-group --log-group-name "/$n" >/dev/null 2>&1
  aws ecr delete-repository --repository-name "$n" --force >/dev/null 2>&1
  aws iam detach-role-policy --role-name "$n" --policy-arn arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy >/dev/null 2>&1
  aws iam delete-role --role-name "$n" >/dev/null 2>&1
  for t in $(aws ecs list-task-definitions --family-prefix "$n" --query 'taskDefinitionArns[]' 2>/dev/null); do
    aws ecs deregister-task-definition --task-definition "$t" >/dev/null 2>&1
  done
  for v in $(aws ec2 describe-vpcs --filters "Name=tag:$TAGK,Values=$id" --query 'Vpcs[].VpcId' 2>/dev/null); do
    for try in 1 2 3 4 5 6 7 8 9 10; do   # a stopped task's network interface can take a minute to go
      for g in $(aws ec2 describe-security-groups --filters "Name=vpc-id,Values=$v" --query 'SecurityGroups[?GroupName!=`default`].GroupId' 2>/dev/null); do aws ec2 delete-security-group --group-id "$g" >/dev/null 2>&1; done
      for s in $(aws ec2 describe-subnets --filters "Name=vpc-id,Values=$v" --query 'Subnets[].SubnetId' 2>/dev/null); do aws ec2 delete-subnet --subnet-id "$s" >/dev/null 2>&1; done
      for rt in $(aws ec2 describe-route-tables --filters "Name=vpc-id,Values=$v" --query 'RouteTables[?length(Associations[?Main==`true`])==`0`].RouteTableId' 2>/dev/null); do aws ec2 delete-route-table --route-table-id "$rt" >/dev/null 2>&1; done
      for i in $(aws ec2 describe-internet-gateways --filters "Name=attachment.vpc-id,Values=$v" --query 'InternetGateways[].InternetGatewayId' 2>/dev/null); do
        aws ec2 detach-internet-gateway --internet-gateway-id "$i" --vpc-id "$v" >/dev/null 2>&1
        aws ec2 delete-internet-gateway --internet-gateway-id "$i" >/dev/null 2>&1
      done
      aws ec2 delete-vpc --vpc-id "$v" >/dev/null 2>&1 && break
      sleep 8
    done
  done
  for i in $(aws ec2 describe-internet-gateways --filters "Name=tag:$TAGK,Values=$id" --query 'InternetGateways[].InternetGatewayId' 2>/dev/null); do
    aws ec2 delete-internet-gateway --internet-gateway-id "$i" >/dev/null 2>&1
  done
  verify_gone "$id"
}

verify_gone() { # id: print what is left; fail if anything is
  local id=$1 n=$PREFIX-$1 left=0 x
  x=$(aws ecs describe-clusters --clusters "$n" --query 'clusters[?status!=`INACTIVE`].clusterName' 2>/dev/null); [ -z "$x" ] || { echo "LEFT cluster $x"; left=1; }
  x=$(aws logs describe-log-groups --log-group-name-prefix "/$n" --query 'logGroups[].logGroupName' 2>/dev/null); [ -z "$x" ] || { echo "LEFT log group $x"; left=1; }
  x=$(aws ecr describe-repositories --repository-names "$n" --query 'repositories[].repositoryName' 2>/dev/null); [ -z "$x" ] || { echo "LEFT ecr repository $x"; left=1; }
  x=$(aws iam get-role --role-name "$n" --query 'Role.RoleName' 2>/dev/null); [ -z "$x" ] || { echo "LEFT iam role $x"; left=1; }
  x=$(aws ec2 describe-vpcs --filters "Name=tag:$TAGK,Values=$id" --query 'Vpcs[].VpcId' 2>/dev/null); [ -z "$x" ] || { echo "LEFT vpc $x"; left=1; }
  x=$(aws ec2 describe-internet-gateways --filters "Name=tag:$TAGK,Values=$id" --query 'InternetGateways[].InternetGatewayId' 2>/dev/null); [ -z "$x" ] || { echo "LEFT internet gateway $x"; left=1; }
  return $left
}

all_ids() {
  { aws ec2 describe-vpcs --filters "Name=tag-key,Values=$TAGK" --query "Vpcs[].Tags[?Key=='$TAGK'].Value" 2>/dev/null
    aws ecs list-clusters --query 'clusterArns[]' 2>/dev/null | tr '\t' '\n' | sed -n "s|.*/$PREFIX-||p"
    aws ecr describe-repositories --query "repositories[?starts_with(repositoryName,'$PREFIX-')].repositoryName" 2>/dev/null | tr '\t' '\n' | sed "s|^$PREFIX-||"
    aws iam list-roles --query "Roles[?starts_with(RoleName,'$PREFIX-')].RoleName" 2>/dev/null | tr '\t' '\n' | sed "s|^$PREFIX-||"
    aws logs describe-log-groups --log-group-name-prefix "/$PREFIX-" --query 'logGroups[].logGroupName' 2>/dev/null | tr '\t' '\n' | sed "s|^/$PREFIX-||"
  } | tr '\t' '\n' | grep -v '^$' | sort -u
}

cmd_kill() {
  local ids=${1:-all} rc=0 i
  [ "$ids" != all ] || ids=$(all_ids)
  for i in $ids; do say "teardown $i"; teardown "$i" || rc=1; done
  [ -n "$ids" ] || say "nothing of this tool is left"
  return $rc
}

# ---- run -------------------------------------------------------------------------------------

ID=
WORK=
HOST_PID=
cleanup() {
  local rc=$?
  trap - EXIT INT TERM
  if [ -n "$HOST_PID" ]; then pkill -P "$HOST_PID" 2>/dev/null; kill "$HOST_PID" 2>/dev/null; fi
  if [ -n "$WORK" ]; then rm -rf "${WORK:?}"; fi
  if [ -n "$ID" ]; then
    say "teardown $ID"
    if teardown "$ID"; then say "teardown verified: nothing left"; else say "TEARDOWN INCOMPLETE: run \`$0 kill $ID\`"; [ "$rc" != 0 ] || rc=3; fi
  fi
  exit "$rc"
}

cmd_run() {
  local t
  for t in aws docker jq cargo; do command -v "$t" >/dev/null || { echo "run: $t is required" >&2; return 2; }; done
  local suites=${SUITES:-rest_exec rest_jobs_lifecycle rest_jobs_io rest_common endpoint conformance}
  ID=$(date +%y%m%d%H%M%S)-$$
  local n=$PREFIX-$ID account rc=0 s
  trap cleanup EXIT
  trap 'say interrupted; exit 130' INT TERM
  account=$(aws sts get-caller-identity --query Account) || return 2
  WORK=$(mktemp -d "$HOME/.cache/rest-fargate.XXXXXX") || return 2
  local work=$WORK

  # ---- the test binaries (static musl) and their image build context
  say "building the static test binaries"
  mkdir -p "$work/ctx/tests" "$OUT"
  local args=""
  for s in $suites; do args="$args --test $s"; done
  # shellcheck disable=SC2086
  (cd "$ROOT" && CC_x86_64_unknown_linux_musl=musl-gcc CARGO_TARGET_X86_64_UNKNOWN_LINUX_MUSL_LINKER=musl-gcc \
    ${BUILD_WRAP:-} cargo test -q -p beyond-execd --target $TARGET --no-run --message-format=json $args > "$work/build.json") || { echo "run: the test build failed" >&2; return 1; }
  local execd
  execd=$(jq -r 'select(.reason=="compiler-artifact" and .target.name=="execd" and (.target.kind|index("bin")) and .executable!=null) | .executable' "$work/build.json" | tail -1)
  # execd's path is compiled into every test (CARGO_BIN_EXE_execd): the image holds it at the same path.
  [ -n "$execd" ] || { echo "run: no execd binary in the build" >&2; return 1; }
  cp "$execd" "$work/ctx/execd"
  local exe
  for s in $suites; do
    exe=$(jq -r --arg s "$s" 'select(.reason=="compiler-artifact" and .target.name==$s and .profile.test==true) | .executable' "$work/build.json" | tail -1)
    [ -n "$exe" ] && [ "$exe" != null ] || { echo "run: no test binary for $s" >&2; return 1; }
    cp "$exe" "$work/ctx/tests/$s"
  done
  cp "$HERE/suite.sh" "$work/ctx/suite.sh"
  cat > "$work/ctx/Dockerfile" <<DOCKER
FROM public.ecr.aws/debian/debian:bookworm-slim
RUN apt-get update -qq && DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends sudo procps iproute2 ripgrep util-linux ca-certificates \\
 && rm -rf /var/lib/apt/lists/* \\
 && useradd -m -u 1000 user && echo 'user ALL=(ALL) NOPASSWD:ALL' > /etc/sudoers.d/user
COPY tests/ /opt/execd-tests/
COPY suite.sh /opt/suite.sh
COPY execd $execd
RUN chmod 755 $execd /opt/suite.sh /opt/execd-tests/*
USER user
WORKDIR /home/user
ENTRYPOINT ["/opt/suite.sh"]
DOCKER

  # ---- this host's run of the same binaries, in the background (the reference column)
  : > "$OUT/host.log"
  ( for s in $suites; do
      echo "     Running tests/$s.rs (host)"
      timeout 1500 "$work/ctx/tests/$s" --show-output "$@" 2>&1
    done > "$OUT/host.log" ) &
  HOST_PID=$!

  # ---- the stack: network, cluster, log group, execution role, image
  say "network, cluster, role (id $ID)"
  local tag="Key=$TAGK,Value=$ID" vpc igw rtb subnet sg
  vpc=$(aws ec2 create-vpc --cidr-block 10.89.0.0/24 --tag-specifications "ResourceType=vpc,Tags=[{$tag},{Key=Name,Value=$n}]" --query Vpc.VpcId) || return 1
  igw=$(aws ec2 create-internet-gateway --tag-specifications "ResourceType=internet-gateway,Tags=[{$tag}]" --query InternetGateway.InternetGatewayId) || return 1
  aws ec2 attach-internet-gateway --internet-gateway-id "$igw" --vpc-id "$vpc" || return 1
  rtb=$(aws ec2 create-route-table --vpc-id "$vpc" --tag-specifications "ResourceType=route-table,Tags=[{$tag}]" --query RouteTable.RouteTableId) || return 1
  aws ec2 create-route --route-table-id "$rtb" --destination-cidr-block 0.0.0.0/0 --gateway-id "$igw" >/dev/null || return 1
  subnet=$(aws ec2 create-subnet --vpc-id "$vpc" --cidr-block 10.89.0.0/25 --availability-zone ${REGION}a --tag-specifications "ResourceType=subnet,Tags=[{$tag}]" --query Subnet.SubnetId) || return 1
  aws ec2 associate-route-table --route-table-id "$rtb" --subnet-id "$subnet" >/dev/null || return 1
  # no ingress at all: the tests talk to themselves over loopback
  sg=$(aws ec2 create-security-group --group-name "$n" --description "execd rest suite: no ingress" --vpc-id "$vpc" --tag-specifications "ResourceType=security-group,Tags=[{$tag}]" --query GroupId) || return 1
  aws ecs create-cluster --cluster-name "$n" --tags "key=$TAGK,value=$ID" --capacity-providers FARGATE FARGATE_SPOT >/dev/null || return 1
  aws logs create-log-group --log-group-name "/$n" --tags "$TAGK=$ID" || return 1
  aws logs put-retention-policy --log-group-name "/$n" --retention-in-days 1 || return 1
  aws iam create-role --role-name "$n" --tags "Key=$TAGK,Value=$ID" --assume-role-policy-document \
    '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"ecs-tasks.amazonaws.com"},"Action":"sts:AssumeRole"}]}' >/dev/null || return 1
  aws iam attach-role-policy --role-name "$n" --policy-arn arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy || return 1
  aws ecr create-repository --repository-name "$n" --tags "Key=$TAGK,Value=$ID" >/dev/null || return 1
  local ecr="$account.dkr.ecr.$REGION.amazonaws.com"
  say "building and pushing the image"
  # the login token goes to docker's stdin, never to a log
  aws ecr get-login-password | docker login --username AWS --password-stdin "$ecr" >/dev/null 2>&1 || { echo "run: ecr login failed" >&2; return 1; }
  docker build -q --platform linux/amd64 -t "$ecr/$n:latest" "$work/ctx" >/dev/null || { echo "run: image build failed" >&2; return 1; }
  docker push -q "$ecr/$n:latest" >/dev/null || { echo "run: image push failed" >&2; return 1; }
  docker logout "$ecr" >/dev/null 2>&1
  docker rmi "$ecr/$n:latest" >/dev/null 2>&1
  sleep 8   # a new role takes a few seconds to be assumable by ECS
  local role="arn:aws:iam::$account:role/$n" td
  td=$(awsj ecs register-task-definition --family "$n" --requires-compatibilities FARGATE --network-mode awsvpc \
    --cpu "$CPU" --memory "$MEM" --execution-role-arn "$role" --tags "key=$TAGK,value=$ID" --container-definitions "$(jq -nc --arg img "$ecr/$n:latest" --arg g "/$n" --arg r "$REGION" \
    '[{name:"suite",image:$img,essential:true,logConfiguration:{logDriver:"awslogs",options:{"awslogs-group":$g,"awslogs-region":$r,"awslogs-stream-prefix":"s"}}}]')" \
    | jq -r .taskDefinition.taskDefinitionArn) || return 1

  # ---- one task per suite
  say "running ${suites} on $CAP ($CPU cpu, $MEM MiB)"
  declare -A arn
  local t0=$SECONDS ov
  for s in $suites; do
    ov=$(jq -nc --arg s "$s" --args '{containerOverrides:[{name:"suite",command:([$s]+$ARGS.positional)}]}' "$@")
    arn[$s]=$(awsj ecs run-task --cluster "$n" --task-definition "$td" --capacity-provider-strategy "capacityProvider=$CAP,weight=1" \
      --network-configuration "awsvpcConfiguration={subnets=[$subnet],securityGroups=[$sg],assignPublicIp=ENABLED}" --overrides "$ov" \
      --tags "key=$TAGK,value=$ID" | jq -r '.tasks[0].taskArn // empty')
    [ -n "${arn[$s]}" ] || { echo "run: $s: ecs run-task refused (no capacity?)" >&2; rc=1; }
  done
  local pending
  while :; do
    pending=0
    for s in $suites; do
      [ -n "${arn[$s]:-}" ] || continue
      [ "$(aws ecs describe-tasks --cluster "$n" --tasks "${arn[$s]}" --query 'tasks[0].lastStatus')" = STOPPED ] || pending=$((pending+1))
    done
    [ "$pending" = 0 ] && break
    [ $((SECONDS - t0)) -lt $DEADLINE_S ] || { echo "run: tasks still running after ${DEADLINE_S}s" >&2; rc=1; break; }
    sleep 10
  done
  local wall=$((SECONDS - t0))

  # ---- logs and the report
  local f tid d tok more page nt
  for s in $suites; do
    f="$OUT/$s.log"
    : > "$f"
    [ -n "${arn[$s]:-}" ] || { echo "== infra error: run-task refused" > "$f"; continue; }
    tid=${arn[$s]##*/}
    d=$(awsj ecs describe-tasks --cluster "$n" --tasks "${arn[$s]}")
    jq -r '.tasks[0] | "== task \(.taskArn|split("/")|last) platform \(.platformVersion) capacity \(.capacityProviderName), stopped: \(.stopCode // "-") \(.stoppedReason // "")"' <<<"$d" >> "$f"
    for try in 1 2 3 4 5 6; do   # the log stream lags the task by a few seconds
      tok=""; more=1
      : > "$f.body"
      while [ "$more" = 1 ]; do
        page=$(awsj logs get-log-events --log-group-name "/$n" --log-stream-name "s/suite/$tid" --start-from-head ${tok:+--next-token "$tok"} 2>/dev/null) || break
        jq -r '.events[].message' <<<"$page" >> "$f.body"
        nt=$(jq -r '.nextForwardToken' <<<"$page")
        if [ "$nt" = "$tok" ] || [ -z "$nt" ]; then more=0; fi
        tok=$nt
      done
      grep -q '^== exit ' "$f.body" && break
      sleep 6
    done
    cat "$f.body" >> "$f"; rm -f "$f.body"
    grep -q '^== exit ' "$f" || { echo "== infra error: the task left no exit marker (see the stopped reason above)" >> "$f"; rc=1; }
  done
  say "waiting for this host's run to finish"
  wait "$HOST_PID" 2>/dev/null
  local sargs=""
  for s in $suites; do sargs="$sargs --suite $s"; done
  # shellcheck disable=SC2086
  (cd "$ROOT" && ${BUILD_WRAP:-} cargo run -q -p beyond-sandbox-conformance --bin rest-report -- --provider Fargate --wall-s "$wall" --capacity "$CAP" \
    --out "$OUT" --host-log "$OUT/host.log" $sargs) || rc=1
  return $rc
}

case "${1:-run}" in
  run) shift || true; cmd_run "$@" ;;
  kill) cmd_kill "${2:-all}" ;;
  *) echo "usage: $0 run [libtest args] | kill [id|all]" >&2; exit 2 ;;
esac
