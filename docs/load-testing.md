# Load testing on a controlled machine

A load test is only worth keeping if two runs of the same code give the same numbers. On a laptop they did not: the same scenario varied by 25 to 40% depending on what else was running, and the throwaway Postgres it uses has `fsync` and `synchronous_commit` off, so it is cheaper than any real deployment. This page describes the one machine whose numbers we compare, and how to use it.

Numbers from anywhere else are still useful to find a regression in your own change, and are labelled as unpinned in the report. They are never compared with the controlled ones.

## The machine

A computer that does nothing else. Not a desktop, not a build server.

| Part | Requirement | Why |
| --- | --- | --- |
| OS | Linux (Ubuntu LTS or similar) | Cores can be pinned (`taskset`, `--cpuset-cpus`). macOS cannot do it |
| CPU | 8 logical cores or more, 4 or more physical, a model that does not change | Postgres gets half of the physical cores and the generator the other half |
| Memory | 16 GB or more | 8 GB for Postgres, 2 GB heap for the generator, the rest for the system |
| Disk | A local SSD or NVMe with 20 GB free, not a network drive | Commits wait for the disk: this is most of what is measured |
| Software | Docker, JDK 17, git, `util-linux` (`taskset`, `lscpu`) | |
| Network | None needed, everything runs on the one machine | Network time to Postgres is therefore not measured |

### One-time setup

1. Install the OS, with no desktop and no other services. Leave automatic updates on only if they run at a time you choose.
2. Set the CPU governor to `performance`, so the clock does not move with load: `sudo cpupower frequency-set -g performance`, and make it permanent in the way your distribution does. If the BIOS has turbo or boost, switch it off: a fixed clock is slower and steadier, which is what a comparison needs.
3. Make a user for it, with no `sudo` but in the `docker` group.
4. Register the machine as a **self-hosted GitHub runner** for this repository, with the labels `linux` and `load`, and run it as that user's service. The workflow `load.yml` then runs on it.
5. Check the setup with the calibration below before trusting any number.

### Keeping the runner safe

A self-hosted runner runs whatever a workflow says, with that user's rights. So:

- `load.yml` runs only for `main` (`if: github.ref == 'refs/heads/main'`), never for a pull request, and the repository must not allow workflows from forks to reach it.
- The runner's user has no `sudo`, and the machine holds no secrets. Docker access is root-equivalent on that machine, which is why it does nothing else.
- Keep it private. If the repository ever becomes public, revisit this before it does.

## Running it

By hand, on the machine:

```bash
scripts/load/run.sh                         # the full profile, five repeats of each scenario
LOAD_PROFILE=quick scripts/load/run.sh      # a few scenarios once, to check that it works
LOAD_PROFILE=calibrate scripts/load/run.sh  # see below
```

Or from GitHub: Actions, `load`, Run workflow. It also runs weekly. Reports are kept as the run's artifact.

What the script does:

1. Refuses to start unless the machine is quiet (load average under 0.5; it waits up to two minutes).
2. Starts Postgres in a container named `durable-load-pg`, with `fsync` and `synchronous_commit` **on**, on the first half of the physical cores, with 8 GB, and its data directory under `build/load/pgdata`.
3. Compiles first, unpinned, and then runs the load generator pinned to the second half of the cores, with a fixed 2 GB heap.
4. Each scenario repeats on a **fresh database**, so tables do not grow from one repeat to the next. A warm-up run is thrown away.
5. Writes `build/load/<time>-<commit>/` with `report.json`, `environment.txt` and `run.log`, and removes the container.

It stops only what it started. `LOAD_UNPINNED=1` runs it without pinning, for a machine that is not Linux. `LOAD_DB_CPUS` and `LOAD_GEN_CPUS` set the two core lists yourself, for example when `lscpu -e` shows an odd layout.

## Is the machine steady? Calibrate first

Run `LOAD_PROFILE=calibrate scripts/load/run.sh`. It repeats two scenarios ten times each. **The machine is fit to compare numbers when, for each scenario, the range of `runs_per_s` (max minus min) is under about 10% of the median.** If not:

- Look at `environment.txt` for the governor and the load average at the start.
- Look for anything else running: `top` before the run, and a system update timer that fires in the middle.
- Check that the disk is not shared with something else, and has free space (a nearly full SSD slows down).
- Run it again at another hour before concluding anything.

Calibrate again after any change of kernel, Docker, Postgres image or hardware, and keep the first report as the machine's reference.

## Reading a report

`report.json` holds, per scenario, `median`, `min` and `max` of each metric over the repeats, and an `environment` block: the CPU, the core split, the JVM, Postgres's version and settings, and the load average before and after. A report whose `pinned` field is `no` or whose Postgres settings differ is not comparable with one that is.

| Metric | Meaning |
| --- | --- |
| `runs_per_s`, `steps_per_s` | Throughput of a burst, as fast as the fleet takes it |
| `claim_delay_*` in a burst | Mostly queueing, because every run is waiting at the start. Read it in the steady-arrival scenarios |
| `start_to_done_*`, `claim_delay_*` (steady) | What a run feels when work arrives below capacity: the latency |
| `events_per_run`, `log_kb_per_run` | Exact for a given graph and state: a change here is a change in what is stored |
| `resume_p50_ms` | A resume of a run with the given number of checkpoints |

Compare two reports by commit: the numbers of `main` against those of a branch. A difference smaller than the calibrated spread is noise.

## What it does not measure

- **Network time** between runners and Postgres: they share a machine.
- **A real model, a real tool, or a real database of yours.** The nodes do nothing, so these are limits of the library and Postgres, not of an application.
- **A busy, long-lived database**: every repeat starts empty. Table size, bloat and vacuum under months of use are not here.
- **Failures.** Failover, pool exhaustion and a slow or locked table are a separate set of tests, not yet written.

## Targets

To be set from the first calibrated reference, not from a laptop. The shape that is proposed:

| What | How it is held |
| --- | --- |
| Log bytes and events per run, for fixed graphs | Asserted in the normal build: they are exact |
| Resume time at 3,000 checkpoints | Asserted in the normal build with generous slack |
| Throughput of one runner, and of three, on one Postgres | Reported weekly, compared with the reference. A drop of more than the calibrated spread, twice in a row, is looked into. Not a gate on a pull request |
| p99 start-to-done at a fixed arrival rate below capacity | The same |

## Changing the scenarios

They are listed in `runner/src/test/kotlin/durable/runner/LoadBenchmark.kt`, as `burst(...)`, `arrivals(...)` and `resumeAt(...)`. A new scenario returns a map of named numbers; the harness does the repeating, the fresh database and the report. Keep the `full` profile to what runs in about an hour.
