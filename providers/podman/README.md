# Local Podman provider

`providers/podman` is a [`loom.ResourceDriver`](../../resource_driver.go) and
`loom.ResourceWatcher` for containers and pods of a Podman service on the
controller's own host ([spec](../../specs/loom-held-resources.md), §10). It uses
the libpod REST API over a Unix socket with `net/http` and no Podman bindings.
The runtime does not import it. A service opts in:

```go
driver, err := podman.New(podman.Config{
    Socket: "/run/orders/podman.sock", // no default
    Containers: map[string]podman.ContainerTemplate{
        "worker": {Container: podman.Container{
            Image:     "registry.example/worker@sha256:…", // must be present
            Command:   []string{"--once"},
            SecretEnv: map[string]string{"API_TOKEN": "worker-api-token"}, // variable: Podman secret
        }},
    },
    Pods: map[string]podman.PodTemplate{
        "job": {
            Main:     podman.Container{Image: "localhost/job:1"},
            Sidecars: []podman.Container{{Image: "localhost/proxy:1"}},
        },
    },
})
// Config.ResourceDrivers: map[string]loom.ResourceDriver{"podman": driver}
// In a look: loom.Hold(ctx, "pod", podman.Spec{Template: "job"})
```

A spec only names a template. Images are never pulled. Secrets are Podman
secrets, whose values the driver does not see. A pod's state is that of its
main container. Whoever can use the socket controls every container of that
service, so give Loom a Podman service of its own where possible.

## Guarantees

- **One start per attempt.** `ReplaySafe` is false. `Start` refuses an attempt of
  which anything exists, and asks for one start at most. The restart policy is
  `no`, and an exited container is adopted as exited.
- **Ownership is verified.** Everything created has labels with the full scope,
  name, owner digest and spec digest. An object is adopted, observed or removed
  only if all of them, its name, its kind and its 64-digit ID match. Something
  else under the same name is an error and is left alone.
- **Changes are made by ID.** Names are only looked up.
- **`ResourceNotStarted` is a proof.** `Start` answers it if nothing was asked of
  Podman, or if Podman refused, no container ran, and what was created is
  confirmed to be removed. A lost reply is never such a proof.
- **Only Podman's own "no such container" or "no such pod" is absence.** A socket
  that is not there, or another server's 404, is an error. An incomplete
  inventory is one, too. If an object's labels cannot be trusted, or two objects
  claim one identity, the error names them by kind and ID
  (`loom.ResourceInventoryRefused`), and by nothing else.
- `Stop` sends `SIGTERM`, then after `StopGrace` `SIGKILL`, removes the container
  or pod, and succeeds only if an inspection says that it is gone.

## Partial starts

| What is found | What `Alive` says |
| --- | --- |
| A pod without its main container, which is created last, and nothing in it ever started | `exited`, `failed`: its launch ended before it could ask for a start |
| A pod without its main container, and something in it has started | `exited` without a reason: the main container was removed by hand, and how it ended is not known |
| A pod whose main container was renamed, or with a member that cannot be read or does not say what it is | An error, so the resource is `unknown`: the job may well run |
| Created, and Podman recorded that the start was refused | `exited`, `failed` |
| Created, nothing else known | An error, so the resource is `unknown`: its start is lost or still pending |

None is completed or started later. A renamed main container also makes `Find`
and `List` fail, and `List` names it by its ID, until it has its name again,
`<pod>-main`. `Stop` needs no name: a release removes the whole pod by its ID,
the renamed container with it. The last kind stays `unknown` until the loop
or an operator releases it. That removes it by ID, and a late start then has no
target. Have the look release it after a time limit: see
[created and never started](../../docs/notes/held-resources.md#created-and-never-started).

## Limits

- Podman 4.0 or later. Only 4.9.3 was tested.
- A container added to the pod by someone else is removed with the pod.
- If a sidecar runs and the main container cannot be started, Podman does not
  record the refusal in the container, so the resource is `unknown`.
- A container that exits with a code from 129 to 192 is reported as `killed`.
- Labels copied to another container of the same installation and service, by
  `podman container clone` or from an image made with `podman commit`, make
  inventories fail until it is removed. Until then no orphan of any driver is
  stopped. A clone of a pod's container is in the same pod by default. Remove only
  the copy, never the pod:
  see [refused sweep](../../docs/notes/held-resources.md#refused-sweep).
- Podman's remote client cannot clone a container, so a clone comes from the
  local `podman` command on that host. A container run from an image made with
  `podman commit` can come from either.
- Changing a template does not change what is held already.
- Watching needs a Podman events backend other than `none`. Events are hints and
  carry no `Ref`. Without them Loom's probes find an exit.
- If Podman runs under systemd, containers must not be in the controller's
  cgroup, or they end with it.

## Tests

```sh
sh specs/loom-held-resources-check.sh 'TestResourcePodmanLifecycle' ./providers/podman
go test -race -count=1 ./providers/podman
```

By default all of it runs against a fake REST server on a socket of its own.
`TestPodmanIntegration` runs the same cases against a real service, through a
proxy that loses requests and replies. It is skipped, and says so, unless
`LOOM_TEST_PODMAN_SOCKET` is set. If that is set, a service that does not answer
is a failure. The test refuses the usual host and user sockets, and a service
that has any container or pod. Make a disposable service with storage of its
own, as a user without privileges:

```sh
lab=$(mktemp -d /var/tmp/lpod.XXXX)
mkdir -m 700 "$lab/run" "$lab/home" "$lab/tmp"
pod() {
    env -u DBUS_SESSION_BUS_ADDRESS -u CONTAINER_HOST -u XDG_CONFIG_HOME -u XDG_DATA_HOME \
        XDG_RUNTIME_DIR="$lab/run" HOME="$lab/home" TMPDIR="$lab/tmp" \
        podman --root "$lab/root" --runroot "$lab/runroot" --tmpdir "$lab/run/libpod" \
        --cgroup-manager cgroupfs --events-backend file "$@"
}
pod system service --time 0 "unix://$lab/s" &
sleep 2
LOOM_TEST_PODMAN_SOCKET="$lab/s" go test -race -count=1 -v -run '^TestPodmanIntegration$' ./providers/podman

pkill -f "unix://$lab/s"
pod unshare umount "$lab/root/overlay"
kill "$(cat "$lab/run/libpod/tmp/pause.pid")"
```

Then delete `$lab`. Files that belong to other users of the namespace need
`podman unshare`. The image is built from `testdata/helper`, without a registry.

| Backend | Evidence |
| --- | --- |
| Fake REST server | Tests above passed, 2026-12-24 |
| Podman 4.9.3, rootless, runc, overlay, Linux 6.18.33.1 (WSL2), Go 1.26.11 | `TestPodmanIntegration` passed on a disposable service as above, 2026-12-24 |
| Podman 5, rootful Podman, `podman machine` on macOS | **Not run** |

The release gate, R18, needs a real run on the release candidate. The fake is no
proof of the driver.
