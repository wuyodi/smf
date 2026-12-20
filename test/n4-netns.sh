#!/usr/bin/env bash
# Run from the SMF repository root. Requires unprivileged user namespaces.
set -euo pipefail
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
go build -o "$tmp/agent" ./cmd/n4-route-agent
go test -tags=n4netns -c -o "$tmp/check" ./internal/sbi/processor
export N4_TEST_DIR=$tmp
unshare -Urn bash -euo pipefail <<'N4'
cd "$N4_TEST_DIR"
children=()
cleanup() {
    for proc in "${children[@]}"; do kill "$proc" 2>/dev/null || true; done
    wait || true
}
trap cleanup EXIT
unshare -n sleep 90 &
peer=$!
children+=("$peer")
for i in {1..100}; do
    [[ $(readlink /proc/self/ns/net) != "$(readlink /proc/$peer/ns/net)" ]] && break
    sleep .02
done
remote=(nsenter -t "$peer" -n)
ip link set lo up
ip addr add 10.206.0.2/32 dev lo
"${remote[@]}" ip link set lo up
"${remote[@]}" ip addr add 10.206.0.8/32 dev lo
for id in 2 3; do
    ip link add "net$id" type veth peer name "other$id" netns "$peer"
    ip addr add "10.20$id.0.2/24" dev "net$id"
    ip link set "net$id" up
    "${remote[@]}" ip link set "other$id" name "net$id"
    "${remote[@]}" ip addr add "10.20$id.0.8/24" dev "net$id"
    "${remote[@]}" ip link set "net$id" up
done
ip route add 10.206.0.8/32 via 10.202.0.8 dev net2 src 10.206.0.2
"${remote[@]}" ip route add 10.206.0.2/32 via 10.202.0.2 dev net2 src 10.206.0.8
./agent -socket 10.206.0.8.smf.sock -local 10.206.0.2 -peer 10.206.0.8 -via-a 10.202.0.8 -via-b 10.203.0.8 &
children+=("$!")
"${remote[@]}" ./agent -socket 10.206.0.8.upf.sock -local 10.206.0.8 -peer 10.206.0.2 -via-a 10.202.0.2 -via-b 10.203.0.2 &
children+=("$!")
N4_TEST_REMOTE=1 "${remote[@]}" ./check -test.run '^TestN4Namespaces$' &
children+=("$!")
for i in {1..100}; do
    [[ -f ready && -S 10.206.0.8.smf.sock && -S 10.206.0.8.upf.sock ]] && break
    sleep .05
done
test -f ready
./check -test.run '^TestN4Namespaces$' -test.v -test.timeout 25s
# Administrative down removes the local /32. No new interfaces were allocated.
test "$(ip -o link show | wc -l)" -eq 3
test "$("${remote[@]}" ip -o link show | wc -l)" -eq 3
N4
