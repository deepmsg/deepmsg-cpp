# deepmsg-cpp

C++23 reimplementation of the Aeron **archive server** and **cluster** on top of
the official Aeron C client, C media driver and C archive client. The reference
is Aeron **1.54.2**, pinned as the submodule gitlink `481d4271ad`
(`third_party/aeron`, our fork `github.com/deepmsg/aeron`).

Goals, in two separate judgments:

- **Interchangeable** — wire bytes, disk bytes, counter type ids/key layouts and
  configuration names follow the reference; acceptance lines XA-0…XA-5 (archive)
  and XC-0…XC-7 (cluster) each pair with an oracle we did not write.
- **Fast** — only where the design points say so, always pre-registered and
  measured as `X-C / J-C` (same driver, same client, same machine).

## Benchmarks

The 1.54.2 cluster and media readings are in the
[`deepmsg/benchmarks`](https://github.com/deepmsg/benchmarks/tree/deepmsg/bench)
repository: the [60 s UDP four-arm matrix](https://github.com/deepmsg/benchmarks/blob/deepmsg/bench/records/2026-12-01-60s/UDP-4ARM.md),
the [60 s DPDK two-arm matrix](https://github.com/deepmsg/benchmarks/blob/deepmsg/bench/records/2026-12-01-60s/DPDK.md)
and the [30 minute cpp DPDK soak](https://github.com/deepmsg/benchmarks/blob/deepmsg/bench/records/2026-12-01-60s/SOAK.md).
The 60 s clean ceilings, in msg/s:

| arm | 32 B | 288 B | 1024 B |
|---|---|---|---|
| Java 1.54.2 (ref) | 501K | 600K | 150K |
| Rust | 2.8M | 850K | 200K |
| C++ main | 2.8M | 700K | 200K |
| C++ patch | 3.0M | 700K | 200K |
| DPDK C++ | 4M | 1.2M | 400K |
| DPDK Rust | 4M | 1.2M | 400K |

C++ patch is the raw `recvfrom`/`sendto` fork, not upstream. The in-repo
`docs/benchmarks.md` covers the archive and media micro-benchmarks; the
four-arm cluster and DPDK matrices live in the external records.

## Build

Prerequisites: **CMake ≥ 3.30** (Aeron 1.54.2 requires it), JDK 21, gcc 13.3 for
all presets and **clang-20** for the `debug-clang` preset (clang 18 reports
`__cpp_concepts=201907`, so libstdc++ 13 does not expose `std::expected`),
`libdpdk-dev` for the DPDK presets.

```sh
git submodule update --init --recursive
scripts/fetch-sbe.sh                      # sbe-all 1.42.0 (the version Aeron 1.54.2 uses)
cmake --preset debug
cmake --build build/debug --parallel
ctest --test-dir build/debug --output-on-failure
```

One command for everything (format, build, tests, hot-path audit, dependency
direction, forbidden symbols), over the presets the delivery rule names:

```sh
scripts/check.sh debug release debug-clang
```

Presets: `debug`, `release`, `dpdk`, `asan`, `tsan`, `release-pgo`, plus
`-clang` variants (`debug-clang`, …). `release-pgo` generates profiles into
`build/pgo`; `release-pgo-use` consumes them. `dpdk` and `asan` compile the
DPDK media in (`libdpdk-dev` required); every other preset builds without it.

### DPDK media

The kernel-bypass media is off by default. Build it with the `dpdk` preset
(Debug), or a Release tree for numbers:

```sh
cmake --preset dpdk
cmake --build build/dpdk --parallel "$(nproc)"

cmake -S . -B build/dpdk-release -DCMAKE_BUILD_TYPE=Release -DAXC_WITH_DPDK=ON
cmake --build build/dpdk-release --parallel "$(nproc)"
```

Turn it on with `deepmsg.dpdk.enabled=true` or the reference's
`aeron.udp.channel.transport.bindings.media=dpdk`; when it is on,
`deepmsg.dpdk.ipv4.address` is required and `deepmsg.dpdk.eal.args` /
`deepmsg.dpdk.port` name the port. A minimal properties file:

```properties
deepmsg.dpdk.enabled=true
deepmsg.dpdk.eal.args=-a 0000:03:00.0
deepmsg.dpdk.port=0000:03:00.0
deepmsg.dpdk.ipv4.address=10.10.0.1/24
```

The driver prints `dpdk media on ...` when the port opens. Build variants,
host setup (vfio, huge pages), the property table, threading modes and the v1
limits are in [`src/core/media/dpdk/README.md`](src/core/media/dpdk/README.md);
the byte-level contract is `docs/compat.md` §"DPDK media".

## Layout

| Path | Contents |
|---|---|
| `third_party/aeron` | the pinned reference, built through `add_subdirectory`; never patched |
| `src/core` | agents, idle strategies, clocks, counters, collections, config, the embedded driver and the client ABI (`axc::core`) |
| `src/core/media/dpdk` | the DPDK media (`axc::core::media::dpdk`), compiled only with `AXC_WITH_DPDK=ON` |
| `src/sbe` | generated codec headers + the guarded decode entry point |
| `src/archive/io` | segment writer and the `pread` / `mmap` readers |
| `src/archive/server` | conductor, control/recording/replay/replication sessions, catalog and its index |
| `src/cluster/*` | `common`, `election`, `consensus` (CM), `service` (container), `client`, `backup` |
| `apps/` | `deepmsg-archive-server`, `deepmsg-media-driver`, `deepmsg-cluster-node`, `deepmsg-consensus-module`, `deepmsg-clustered-service-container`, `deepmsg-cluster-backup`, sample services |
| `tools/` | `cluster-tool` (18 commands), `archive-tool-ro`, `repo/` self-checks |
| `test/` | `unit/` (gtest), `interop/` (reference Java/C peers), `golden/` (reference-written bytes), `alloc/`, `fuzz/` |
| `bench/` | micro benchmarks, the `x-c` / `j-c` / `x-j` arms, the `dpdk-*` paddock |
| `schemas/` | where the five SBE schemas come from and their sha256 (they are not copied in) |
| `include/` | the exported C cluster-client ABI; the C++ business API is `src/cluster/service/clustered_service.h` |
| `docs/` | `reference.md` (binary ↔ Java main), `compat.md` (byte contracts), `benchmarks.md`, `adr/` |
| `cmake/` | options, warnings, target helpers, Aeron/SBE/sanitizer/PGO/DPDK wiring |

Hot-path translation units are listed in `src/**/HOTPATH`; the audit fails the
build if one of them references `operator new`, `pthread_mutex_lock`,
`__cxa_allocate_exception` or `aeron_counters_reader_foreach_*`.

## License

Apache-2.0. Sources are transcribed from Aeron 1.54.2; see `NOTICE`.
