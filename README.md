# veilid-mtu-sweep

minimal standalone probe for veilid packet-size loss and route-ordering
reliability. depends only on `veilid-core` and `tokio`.

two processes, one veilid node each:

```
cargo build --release
target/release/veilid-mtu-sweep server ./mtu-sweep
# once it prints "server ready", in another terminal:
target/release/veilid-mtu-sweep client ./mtu-sweep
```

the server allocates two private routes (`PreferOrdered` and `PreferUnordered`
hop ordering), writes `route-ordered.blob` and `route-unordered.blob` into the
directory, and answers every `app_call` with a reply of the size requested in
the first 4 payload bytes.

the client imports both routes, then sweeps:

- privacy route sequencing: the two server-allocated routes (ordered / unordered)
- safety route sequencing: `--safety-seqs` from `pro`, `pru`, `eno`
- direction: `req` = request of size N with a 64-byte reply,
  `rep` = 64-byte request with a reply of size N
- payload size: `--sizes` (default `64,512,1200,1472,1920,4096,16000,30000`)
  (max 32000; veilid's app_call message/reply limit is 32768)

options:

```
--attempts N       calls per cell (default 5)
--concurrency N    calls in flight (default 8)
--timeout-secs N   per-call deadline (default 10; veilid's rpc timeout is 5s)
```

server env:

```
SWEEP_ALLOC_RETRY=0   single route alloc attempt (default on: 10 tries, 500ms apart).
                      the unordered route's allocation pre-test fails often.
```

client env:

```
SWEEP_REIMPORT=0   do not re-import a dropped remote route (default on).
                   veilid releases an imported remote route after one failed ping;
                   the client re-imports the blob and retries the call once.
```

calls are shuffled across all cells before running so drift in network
conditions does not systematically bias one cell. every cell reports ok,
timeout (veilid 5s rpc timeout), other error, loss %, and p50 rtt of successful
calls. a summary buckets sizes as `<= 1200` and `> 1200`. `results.csv` in the
run directory has the same per-cell data (`total` is the call count for the
cell).

notes:

- sizes are `app_call` payload bytes, not wire bytes. veilid's envelope and
  route framing add roughly 100-800 bytes, so a 1200-byte payload is >1200 on
  the wire. this is why the interesting threshold can appear below/above
  payload sizes.
- payloads are deterministic pseudorandom so envelope compression cannot shrink
  them.
- `timeout` cannot tell whether the request or the reply was lost; use the
  `req` vs `rep` rows to localize.
- node state lives in `DIR/node-server` and `DIR/node-client`. delete to reset
  identity.
- server wrote the route blobs atomically (tmp + rename), so a client started
  at the same time will not read a partial blob.
- default veilid config, public network, default hop counts.

## as a veilid issue repro

to test against a patched `veilid-core`, add

```toml
[patch.crates-io]
veilid-core = { path = "../../veilid-core" }
```

to `Cargo.toml` (or point the dependency at a git/path). the crate is pinned to
`=0.6.0`.
