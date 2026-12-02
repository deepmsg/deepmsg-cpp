# deepmsg-cpp

C++23 reimplementation of the Aeron **archive server** and **cluster** on top of
the official Aeron C client, C media driver and C archive client. The reference
is Aeron **1.54.2**, pinned as the submodule gitlink `481d4271ad`
(`third_party/aeron`). That commit is an unmodified upstream tree; our fork
`github.com/deepmsg/aeron` is where the test and experiment branches live, not
the pin.

Goals, in two separate judgments:

- **Interchangeable** — wire bytes, disk bytes, counter type ids/key layouts and
  configuration names follow the reference; the archive (`XA-0…XA-5`) and
  cluster (`XC-0…XC-7`) acceptance lines each pair with an oracle we did not
  write: unmodified reference Java/C peers and goldens the reference wrote
  (`test/interop/`, `docs/compat.md`).
- **Fast** — only where the design points say so, always pre-registered and
  measured head to head as `x-c / j-c`: this build's archive against the
  reference's, on the same C driver, client and machine.

## Benchmarks

These are 1.54.2 end-to-end cluster readings: three cluster members and one
client on four `ecs.c9i.8xlarge` Spot machines, each member archiving to an
XFS data disk, 60 s per cell and two rounds. The client is the reference's Java
load harness in every arm, and only the members' implementation changes. The
full records are in
[`deepmsg/benchmarks`](https://github.com/deepmsg/benchmarks/tree/deepmsg/bench):
the [60 s UDP four-arm matrix](https://github.com/deepmsg/benchmarks/blob/deepmsg/bench/records/2026-12-01-60s/UDP-4ARM.md),
the [60 s DPDK two-arm matrix](https://github.com/deepmsg/benchmarks/blob/deepmsg/bench/records/2026-12-01-60s/DPDK.md)
and the [30 minute C++ DPDK soak](https://github.com/deepmsg/benchmarks/blob/deepmsg/bench/records/2026-12-01-60s/SOAK.md).

The 60 s clean ceilings — both rounds booked with `warnings=0`, no NAKs and no
back-pressure — in msg/s:

| arm | 32 B | 288 B | 1024 B |
|---|---|---|---|
| Java 1.54.2 (ref) | 501K | 600K | 150K |
| [Rust (`deepmsg`)](https://github.com/deepmsg/deepmsg) | 2.8M | 850K | 200K |
| C++ main | 2.8M | 700K | 200K |
| C++ patch | 3.0M | 700K | 200K |
| DPDK C++ | 4M | 1.2M | 400K |
| DPDK Rust | 4M | 1.2M | 400K |

The 30 minute soak ran 288 B at 600K msg/s: 1.08B messages, 380.4 GB recorded
per member, p50 102.1 µs and p99 175.9 µs, zero NAKs, no leader change and RSS
flat at 809 MB. `C++ main` builds against the unmodified Aeron 1.54.2 C driver;
`C++ patch` is the same build against the fork's single-datagram experiment
branch, which calls `recvfrom`/`sendto` through a direct `syscall` instruction
instead of glibc's cancellation-point wrappers. It is a comparison arm, not the
product path. The in-repo `docs/benchmarks.md` covers the archive and media
micro-benchmarks; the four-arm cluster and DPDK matrices live in the external
records.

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
| `third_party/aeron` | the pinned upstream reference (gitlink `481d4271ad`), built through `add_subdirectory`; never patched |
| `src/core` | agents, idle strategies, clocks, counters, collections, config, io and trace, the embedded driver and the client ABI (`axc::core`) |
| `src/core/media/dpdk` | the DPDK media (`axc::core::media::dpdk`), compiled only with `AXC_WITH_DPDK=ON` |
| `src/sbe` | the codec build wiring (schemas → generated headers under `build/`) and the guarded decode entry point |
| `src/archive/io` | segment writer, the synchronous writer and the `pread` / `mmap` readers |
| `src/archive/server` | conductor, authenticator, control/recording/replay/replication sessions, recorder/replayer, catalog and its index |
| `src/cluster/*` | `common`, `election`, `consensus` (CM), `service` (container), `client`, `backup` |
| `apps/` | `deepmsg-archive-server`, `deepmsg-media-driver`, `deepmsg-cluster-node`, `deepmsg-consensus-module`, `deepmsg-clustered-service-container`, `deepmsg-cluster-backup`, and the `basic-auction`, `echo` and `noop` services |
| `tools/` | `cluster-tool` (18 commands), `archive-tool-ro`, and `repo/` self-checks (citations, dependencies, forbidden symbols, hot paths) |
| `test/` | `unit/` (gtest), `interop/` (reference Java/C peers), `golden/` (reference-written bytes), `alloc/`, `fuzz/` (libFuzzer targets) |
| `bench/` | the `cpp-arms` `x-c` / `j-c` / `x-j` arms, the `dpdk-e3`, `dpdk-p6`, `dpdk-t4` and `dpdk-t6` paddocks, and the micro benchmarks |
| `scripts/` | the one gate (`check.sh`), the reference and SBE fetchers, schema verification and the fuzz runner |
| `schemas/` | where the five SBE schemas come from and their sha256 (they are not copied in) |
| `include/` | the exported C cluster-client ABI; the C++ business API is `src/cluster/service/clustered_service.h` |
| `docs/` | `reference.md` (binary ↔ Java main), `compat.md` (byte contracts), `upstream-1.54.2.md` (the 1.54.0 → 1.54.2 delta), `benchmarks.md`, `adr/` |
| `cmake/` | options, warnings, target helpers, Aeron/SBE/sanitizer/PGO/DPDK wiring |

`axc` is the namespace of the core, SBE and DPDK layers (`axc::core`,
`axc::sbe`, `axc::core::media::dpdk`) and the prefix of the CMake options
(`AXC_WITH_DPDK`, `AXC_SANITIZER`); the archive and cluster layers use
`deepmsg::archive::…` and `deepmsg::cluster::…`, and the binaries and the
user-facing vocabulary are `deepmsg-*`.

Hot-path translation units are listed in `src/**/HOTPATH`; the audit fails the
build if one of them references `operator new`, `pthread_mutex_lock`,
`__cxa_allocate_exception` or `aeron_counters_reader_foreach_*`.

## License

Apache-2.0. The archive server and cluster are C++23 ports of Aeron 1.54.2;
the DPDK media is ours. Protocol and state-machine behaviour are derived from
the reference — see `NOTICE`.
