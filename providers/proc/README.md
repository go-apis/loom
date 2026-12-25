# Local process provider

`providers/proc` is a [`loom.ResourceDriver`](../../resource_driver.go) for
processes on the controller's own host, on Linux and macOS
([spec](../../specs/loom-held-resources.md), §10). The runtime does not import
it. A service opts in:

```go
driver, err := proc.New(proc.Config{
    StateDir: "/var/lib/orders/processes", // private, persistent, on this host
    Templates: map[string]proc.Template{
        "worker": {
            Path: "/usr/local/bin/worker",
            Args: []string{"--once"},
            Dir:  "/var/lib/orders",
            Env:  map[string]string{"API_TOKEN": "WORKER_API_TOKEN"}, // variable: reference
        },
    },
})
// Config.ResourceDrivers: map[string]loom.ResourceDriver{"process": driver}
// In a look: loom.Hold(ctx, "worker", proc.Spec{Template: "worker"})
```

A spec only names a template. The process gets the variables of its template
and inherits nothing else. `LookupEnv` resolves the references at launch
(`os.LookupEnv` by default), and their values are never stored. Input and output
are `/dev/null`: a process that logs must do so by itself.

## Guarantees

- **One start per attempt.** The attempt is reserved in `StateDir`, durably and
  exclusively, before anything is spawned. A reserved attempt is never started
  again, also not after it was stopped. The one exception is a start proved to
  have spawned nothing, which takes its reservation back.
- **An unresolved start stays unresolved.** If the controller dies between the
  reservation and the record of the process, `Find` and `List` fail with
  `ErrUnresolved`. Nothing is started and nothing is signalled.
- **Only a verified group is signalled.** The identity of a process is its boot,
  PID namespace (Linux), PID, kernel start time and process group. On a mismatch
  nothing is signalled. A PID that now belongs to another process proves that
  the resource's whole group is gone, because the kernel does not reuse a PID
  that is still the ID of a group.
- **Stop ends the group, not only its leader.** `SIGTERM`, then after
  `StopGrace` `SIGKILL`. It succeeds only when nothing in the group runs. If the
  kernel refuses a signal (`EPERM`), `Stop` goes on until the group has ended or
  its context ends, and then reports the refusal: macOS also refuses to signal a
  group that is just ending.
- Processes outlive the controller, and a new controller adopts them.

## Limits

- One controller at a time may use a `StateDir`. Loom's controller lock ensures
  that for one installation and service, so do not share the directory further.
- A process that moves to another process group or session leaves the resource.
  Templates must not daemonize.
- Only the controller that spawned a process learns its exit code. Another one
  reports `exited` or `gone` without a code.
- If a leader ends while no controller runs, the driver knows its group by the
  members it saw last. If none of those is left but others are, `Alive` and
  `Stop` fail, and an operator must end them.
- For an adopted process, a few microseconds pass between the verification and
  the signal. A group that ends and has its ID reused in that time would be hit.
  A process spawned by the same controller holds its PID until the driver waits
  for it.
- There is no watcher. Exits are found by Loom's probes.
- A service manager can kill the processes together with the controller. With
  systemd, set `KillMode=process`.
- A small `*.settled` file stays for each stopped attempt. Files of attempts that
  Loom no longer retains can be deleted.

## Resolving an unresolved start

The file `<owner digest>.json` in `StateDir` holds the outside name, the template
and the time of the reservation, and has no `process`.

1. Look for a process of that template started at that time. End it if it is
   there.
2. Call `Driver.Abandon(outsideName)` in the service. Inventories are complete
   again, and the attempt can still not be started.
3. Record the proof with `loom resources resolve`.

A restart of the host settles it for the driver as well: no process survives.

## Tests

```sh
sh specs/loom-held-resources-check.sh 'TestResourceProcessLifecycle TestSignalOfAnEndingGroup' ./providers/proc
go test -race -count=1 ./providers/proc
```

The same tests run on Linux and macOS, with nothing skipped. They start only
copies of the test binary, from a temporary directory. Each copy registers its
identity there and is ended when its test ends, passed or not, and in any case
when its lifetime is over. `cleanup after a failed test` proves this for a test
that fails, one that panics and a test binary that is killed.

| Platform | Evidence |
| --- | --- |
| Linux 6.18.33.1 (WSL2), amd64, Go 1.26.11 | Tests above passed, 2026-12-25 |
| macOS 27.2.1, arm64, Go 1.26.11 | **Failed** on 615a0b2, 2026-12-25: `Stop` returned the `EPERM` that macOS answers for a group that has just ended. That is fixed since, and `TestSignalOfAnEndingGroup` gives the same answer on Linux. **A run on a Mac with the fix is outstanding** |
