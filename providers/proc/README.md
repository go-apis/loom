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
- **A controller does not lose a group that it started.** A leader that has ended
  stays a zombie, and so holds its PID and the group's ID, until the group is
  confirmed to be empty. Its exit code is reported at once. The zombie is waited
  for by the probe that finds the group empty, or by `Stop`, or by Loom's next
  inventory (every minute), because Loom does not probe an exited resource again.
- Processes outlive the controller, and a new controller adopts them.

## Limits

- One controller at a time may use a `StateDir`. Loom's controller lock ensures
  that for one installation and service, so do not share the directory further.
- A process that moves to another process group or session leaves the resource.
  Templates must not daemonize.
- Only the controller that spawned a process learns its exit code. Another one
  reports `exited` or `gone` without a code.
- **After a restart of the controller a group can still be lost.** The new
  controller is not the parent of the processes it adopts, so nothing holds the
  PID of a leader that ends, whether before or after the restart. The driver then
  knows the group by the members it saw last. If all of those have ended and
  others that they forked run, `Alive` and `Stop` fail with `the process group
  cannot be verified`, and nothing is signalled. A group whose leader still runs,
  or that has a member left from the last look, is not lost.
  [What to do](#ending-a-lost-group).
- The service must not wait for children it does not know, as with `wait4(-1)`,
  nor ignore `SIGCHLD`. Either gives up the PID of an ended leader: its exit code
  is lost, and its group can be, as after a restart.
- A process of another PID namespace of the same boot cannot be verified: a PID
  says nothing across namespaces. That is the case after a container is replaced
  whose `StateDir` is on a volume. `Alive` and `Stop` fail in the same way until
  the host restarts, or [an operator settles it](#settling-a-process-of-another-pid-namespace).
- For an adopted process, a few microseconds pass between the verification and
  the signal. A group that ends and has its ID reused in that time would be hit.
  A process spawned by the same controller holds its PID until the driver waits
  for it, which it never does before a signal.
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

## Ending a lost group

Only for `the process group cannot be verified` in the PID namespace the process
was started in. The file `<owner digest>.json` in `StateDir` holds the `process`,
with its `group`, and the `template`.

1. List the group: `pgrep -a -g GROUP` on Linux, `pgrep -l -g GROUP` on macOS.
2. Check that these are processes of that template. The ID can belong to a
   group of something else by now. Then leave it alone: the attempt settles once
   that group has ended, or the host has restarted.
3. End them, with `kill -KILL -- -GROUP`. The next probe or `Stop` finds the group
   empty and settles it. Nothing has to be called.

## Settling a process of another PID namespace

Only if `process.space` in the file differs from `readlink /proc/self/ns/pid` in
the service, and `process.boot` equals `/proc/sys/kernel/random/boot_id`.

1. Prove that nothing of the attempt runs, neither the process nor another of its
   group. That the container which ran it was removed is such a proof: a PID
   namespace ends with its first process, and every process in it. If the
   container shared the namespace of the host or of another container, it is not:
   look for the processes there, and end them.
2. Call `Driver.AbandonProcess(outsideName, proof)` in the service. The proof, in
   words, is kept in the settled file. Nothing is signalled.
3. The next probe answers `gone`, `Stop` succeeds, and the attempt can still not be
   started again.

It is refused for a process of this boot and namespace and for one of an earlier
boot, which `Stop` settles, for an attempt that this controller is starting or
started, and for one without a recorded process, which is for `Abandon`.

## Tests

```sh
sh specs/loom-held-resources-check.sh 'TestResourceProcessLifecycle TestSignalOfAnEndingGroup TestAGroupOutlivesItsLeader TestAProcessOfAnotherNamespaceCanBeSettled' ./providers/proc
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
| macOS 27.2.1, arm64, Go 1.26.11 | `TestResourceProcessLifecycle` and `TestSignalOfAnEndingGroup` passed on commit 1558402, 50 of 50 runs. **A run of the change after it is outstanding**: it keeps an ended leader with `waitid` and adds the other two tests. It was only compiled and vetted for macOS |
