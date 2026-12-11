# Litmus tests: the ordering protocol, checked exhaustively

`scripts/check_litmus.sh` runs these with **herd7** (herdtools7) against the official axiomatic memory
models: **AArch64** (ARMv8), **x86-TSO**, **C++11 / RC11**, **RISC-V (RVWMO)** and **POWER**. herd7 enumerates *every* execution the
model allows, so it covers weakly ordered hardware that the machine you run on may never exhibit (TSan
and stress tests on x86 cannot, because x86 hides most reorderings).

Each test names a *forbidden outcome* in an `exists` clause and carries `(* EXPECT: ... *)`:

* `Never`: the correct protocol. The bad outcome (a stale slot, a lost wakeup) is impossible.
* `Sometimes`: an **ablation**, i.e. the same protocol with one ordering weakened. The bad outcome is
  reachable, so that ordering is *necessary* on that architecture.

| Test | Models | Code it corresponds to | Mutant in `scripts/mutation_test.sh` |
|---|---|---|---|
| `aarch64/MP+stlr+ldar`, `c11/MP+rel+acq` | producer: write slot, release-store `tail_`; consumer: acquire-load `tail_`, read slot | `SpscQueue::try_emplace` / `try_pop`, `ByteRing::commit` / `poll`, `MpmcQueue` seq publish | "publish release->relaxed" |
| `aarch64/MP+str+ldar`, `c11/MP+rlx+acq` | ablation: relaxed publish | same | killed by TSan |
| `aarch64/MP+stlr+ldr`, `c11/MP+rel+rlx` | ablation: relaxed consume | same | "acquire->relaxed" |
| `aarch64/REUSE+stlr+ldar` | consumer: read slot, release-store `head_`; producer: acquire-load `head_`, overwrite slot | `try_pop` frees the slot, `try_emplace` reuses it | "free head_ release->relaxed" |
| `aarch64/REUSE+str+ldar`, `REUSE+stlr+ldr` | ablations (load buffering lets the overwrite be read) | same | killed by TSan |
| `aarch64/SB+dmb+dmb`, `x86/SB+mfences`, `c11/SB+fences-sc` | `BlockingSpsc` eventcount (Dekker): store, **seq_cst fence**, load of the other side's flag; a lost wakeup = both sides read stale | `BlockingSpsc::notify()` and `pop()` slow path | not TSan-checkable (TSan cannot model fences); this is the proof |
| `aarch64/SB+nofence`, `x86/SB+nofence`, `c11/SB+fences-acqrel` | ablations: no fence; or an acq_rel fence (**not enough**; it must be seq_cst) | same | n/a |
| `riscv/MP+rel+acq` (+ 2 ablations), `riscv/REUSE+rel+acq` (+ 2) | the same two handoffs with RISC-V's GCC mapping: release = `fence rw,w; sd`, acquire = `ld; fence r,rw` | as above | as above |
| `riscv/SB+fences` (+ `SB+nofence`, `SB+fence-rw-w+fence-r-rw`) | Dekker with `fence rw,rw`; release/acquire-style fences are **not enough** | `BlockingSpsc` | n/a |
| `ppc/MP+lwsync+ctrlisync` (+ 2 ablations), `ppc/REUSE+lwsync+ctrlisync` (+ 2) | POWER mapping: release = `lwsync; st`, acquire = `ld; cmp; bne-; isync` | as above | as above |
| `ppc/SB+syncs` (+ `SB+nofence`, `SB+lwsyncs`) | Dekker with a heavyweight `sync`; `lwsync` (the release/acquire barrier) is **not enough** | `BlockingSpsc` | n/a |
| `x86/MP+plain` | on x86-TSO plain MOVs already forbid the stale read | | why weakened orderings *pass* on x86 hardware |

The message-passing (MP) shape also describes `MpmcQueue`'s slot handshake and `FanInMpsc` (each ring is an
`SpscQueue`), and `ByteRing`'s record header + payload (everything below `tail_` is complete).

## What this does and does not prove

* **Proves** (at the protocol level, for the architectures above) that the orderings in the design tables are
  both **sufficient** (the `Never` tests) and **necessary** (each ablation is observable), and that the
  `BlockingSpsc` fences must be `seq_cst`.
* **Is an abstraction.** The tests model the handoff *protocol*, not the whole C++ code (no CAS retry loop
  of `MpmcQueue`, no mutex/condvar of `BlockingSpsc`'s sleep path, no index arithmetic). The link between the
  protocol and the code is `scripts/check_codegen.sh`: it shows the compiled hot paths contain exactly the
  `ldar`/`stlr` (AArch64) and plain `mov` (x86) the litmus tests model, with no `dmb`, no LL/SC and no `lock`.
* **Does not cover** every ISA (MIPS, LoongArch, s390x, ... are not checked) or the C++ standard library implementation.

## Getting herd7

```bash
opam install herdtools7                       # easiest if you use opam
# or build from source (what the development environment did; ~10 min on one core):
git clone https://github.com/herd/herdtools7 && cd herdtools7
sh ./version-gen.sh /tmp/hprefix
dune build -j 1 --profile release herd/herd.exe     # needs ocaml, dune, menhir, libmenhir-ocaml-dev, zarith
HERD7=$PWD/_build/default/herd/herd.exe HERD_LIBDIR=$PWD/herd/libdir ../scripts/check_litmus.sh
```
