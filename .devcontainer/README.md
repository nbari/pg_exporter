# pg_exporter Dev Container workspace (sshpod)

A contributor setup for **hosts where you cannot install packages**, such as Fedora
Atomic: everything runs in rootless Podman containers, started by
[sshpod](https://www.sshpod.com) from the [Dev Containers](https://containers.dev)
configuration in this directory.

On a machine where the Rust toolchain, `just` and Podman are installed, you do not
need any of this: work in the checkout directly (`just postgres`, `just test`), as
[CONTRIBUTING.md](../CONTRIBUTING.md) describes. Both ways run the same commands;
only the place differs.

## Design: one self-contained compose stack

The devcontainer is **Compose-based**: a single compose project (`compose.yaml`)
defines the **app** dev container *and* the **postgres** service it needs.
`sshpod up` brings both up together, so the environment is fully self-contained — no
host-side database or dependency management.

```
   host: podman + a Compose backend for `podman compose` + sshpod
     │  scripts/dev-up   (sshpod up pg-exporter --provider local)
     ▼
 ┌──────────── compose project (named by sshpod) ────────┐
 │  app  (service "app", user vscode)                    │
 │   └─ rust + mise (just, postgres client, cargo-edit)  │
 │   └─ this checkout at /workspaces/pg_exporter         │
 │                                                       │
 │  postgres:5432  (pg_stat_statements preloaded)        │
 └───────────────────────────────────────────────────────┘
```

Inside the project network the app reaches the database **by name** at
`postgres:5432` (container-to-container). There is **no host port-forward** in the
path, which means:

- no rootless-podman/`pasta` bulk-`COPY` stalls (client-side `pgbench` just works),
- no SELinux `:Z` juggling (handled by `security_opt: label=disable` + a named
  volume for the data),
- the app container needs **no container runtime of its own** — it only talks to
  postgres over the network.

So `just test` and the full local workflow run out of the box, with no podman in the
toolbox, no `:Z`, and no `PGBENCH_INIT_STEPS` override.

## Files

| File | Purpose |
| --- | --- |
| `devcontainer.json` | What sshpod reads: the compose file, the `app` service, the hooks, the forwarded port. |
| `compose.yaml` | The stack: `app` + `postgres` (pg_stat_statements preloaded), and the on-demand `prometheus` + `grafana`. |
| `init-db.sql` | First-boot SQL: `CREATE EXTENSION pg_stat_statements`. |
| `postcreate.sh` | One-time provisioning: system packages, latest stable Rust, `mise install`, dotfiles. |
| `post-start.sh` | Every start: wait for postgres, seed the test DB. |
| `configure-git.sh` | Git identity and SSH commit signing through the forwarded agent. |
| `../scripts/dev-up` | Host helper: registers the `local` provider on first use and runs `sshpod up`. |
| `../scripts/dev-ssh` | Host helper for entering or running commands in `/workspaces/pg_exporter`. |

Rust comes from the `devcontainers/rust` base image. `postcreate.sh` explicitly
updates and selects the latest stable toolchain whenever the workspace is created or
recreated, instead of relying on the image-bundled default. The remaining developer
tools are declared in [`../mise.toml`](../mise.toml) (just, neovim, cargo-edit, the
[slick](https://github.com/nbari/slick) prompt, tree-sitter, and the postgres client
task). `postcreate.sh` applies dotfiles with [chezmoi](https://chezmoi.io) so the
shell, prompt, and nvim config are set up. The repository is `PG_EXPORTER_DOTFILES`,
by default `https://github.com/sshpod/dotfiles.git`; name your own, or set it to `none`
to apply no dotfiles. The variable is read where the workspace runs: from your
environment with the `local` provider, from the VM's with an SSH provider. Dotfiles are
applied while the workspace is created, when a forwarded SSH agent can already be
used, so name a repository you trust. `zsh` is the default shell.

No Dev Container Features are used. sshpod builds Features for a Compose workspace
only from a committed, digest-pinned lockfile and with the Dev Container CLI
installed on the host, and this setup is meant for hosts that have only what is listed
under "Requirements on the host". What the Features installed before now comes from `postcreate.sh` (zsh, the
system packages) and `mise.toml` (neovim).

sshpod leaves Compose services as `compose.yaml` defines them, so two settings that
matter on a host like Fedora Atomic are stated there:

- **User mapping**: `userns_mode: "keep-id:uid=1000,gid=1000"` maps the account that
  runs rootless Podman to `vscode` in the container, so the checkout is writable
  inside and the files created there are yours outside. It needs rootless Podman. An
  image-based sshpod workspace gets this mapping from sshpod; a Compose one does not.
- **SELinux**: `security_opt: label=disable` on each service. This is this file's own
  choice, not something sshpod adds: it turns SELinux separation off for these
  containers, so that the repository files they bind (the init script, the Prometheus
  and Grafana provisioning) are readable without relabeling them. sshpod's `--allow`
  approvals do not apply to Compose service settings; review `compose.yaml` instead.

The checkout mount is not in `compose.yaml`: sshpod adds it to `app` at
`/workspaces/pg_exporter` (relabeled for sharing on an SELinux host), and picks the
compose project and container names. Do not add a workspace volume or a
`container_name`. For the same reason this configuration is for sshpod: VS Code's
"Reopen in Container" and the Dev Container CLI start `app` without the checkout.

## Requirements on the host

- Rootless [Podman](https://podman.io).
- A Compose backend for `podman compose` that accepts a second Compose file on stdin
  and supports `config --format json`. Docker Compose v2 does (sshpod is tested with
  2.26); `podman compose version` shows which backend Podman found. Fedora Atomic
  ships none. No package is needed for it: download the static `docker-compose` binary
  from the [Docker Compose releases](https://github.com/docker/compose/releases) into
  a directory on your `PATH` such as `~/.local/bin`, or name its path in
  `PODMAN_COMPOSE_PROVIDER`.
- [sshpod](https://github.com/sshpod/sshpod/releases) 0.9.0 or later. The release
  page has a static binary, and `.rpm`/`.deb` packages; with
  [mise](https://mise.jdx.dev): `mise use -g github:sshpod/sshpod`.

`sshpod doctor --provider local` checks the host, and `sshpod check` in the checkout
checks this configuration without starting anything.

## Usage

```bash
scripts/dev-up               # start the stack (app + postgres); first run provisions it
scripts/dev-ssh              # shell in as vscode, in /workspaces/pg_exporter
# inside the container:
just test                    # runs against the postgres service (no host DB needed)
```

```bash
scripts/dev-ssh 'just test'  # one command, without an interactive shell
scripts/dev-up --recreate    # new containers; also updates Rust to latest stable
```

`scripts/dev-up` registers an sshpod provider named `local` the first time
(`sshpod provider add local --type local`), then runs
`sshpod up pg-exporter --provider local --forward-agent` from the checkout. The plain
sshpod commands work too:

```bash
sshpod status pg-exporter --provider local
sshpod ssh pg-exporter --provider local --forward-agent --git-identity
sshpod exec pg-exporter --provider local -- cargo test --lib
sshpod down pg-exporter --provider local       # stop, keep everything
sshpod delete pg-exporter --provider local     # remove the containers, keep the volumes
```

The first `up` takes several minutes: it pulls the images, installs packages, and
builds the cargo tools listed in `mise.toml`. The toolchains, caches, build output
and the database live in named volumes, so a recreated workspace is fast.

### Changing the configuration

sshpod refuses to start a Compose workspace whose `compose.yaml` changed since its
containers were created. Apply such a change with `scripts/dev-up --recreate`
(`sshpod delete`, then `sshpod up`). The named volumes are kept, and `postcreate.sh`
runs again in the new `app` container, which takes about a minute.

The session settings of `devcontainer.json` (`remoteEnv`, `forwardPorts`) apply to
the next `sshpod ssh`, `exec` or `forward` without that. Its hooks run when a
container is created (`postCreateCommand`) or started (`postStartCommand`).

### Git identity and commit signing

sshpod relays the SSH agent of the host into the workspace when asked
(`--forward-agent`): it can list keys and sign, and the keys stay on the host. The
helper scripts pass the flag when `SSH_AUTH_SOCK` names a socket, and fall back to
the 1Password agent socket (`~/.1password/agent.sock`) when it does not. A Compose
workspace gets its agent mount when its containers are created: if the first
`scripts/dev-up` found no agent, run `scripts/dev-up --recreate` once one is running.

`scripts/dev-ssh` also passes `--git-identity`, which supplies a missing `user.name`
and `user.email` from the host's global git configuration for that session. To write
the identity and an SSH signing key into the workspace's git configuration instead,
export them before `scripts/dev-up` (an `.envrc` is a good place):

```bash
export GIT_USER_NAME="Your Name"
export GIT_USER_EMAIL="you@example.com"
export GIT_SIGNING_KEY="ssh-ed25519 AAAA..."   # the PUBLIC key, or the path of its file
scripts/dev-up
```

`configure-git.sh` then sets `user.name`, `user.email`, `gpg.format ssh`,
`gpg.ssh.program` (OpenSSH's `ssh-keygen`), `user.signingkey` and `commit.gpgsign`.
`user.signingkey` is written in git's `key::` form, which every key type needs but
`ssh-`, and the key is added to the allowed-signers file without removing other
entries. Only `scripts/dev-up` with `GIT_SIGNING_KEY` changes signing settings. On every
start the script sets `core.sshCommand`, unless your dotfiles set it, so
that git over SSH uses the forwarded agent.
This repository expects signed commits, so set these, or commit from the host.

`GIT_SIGNING_KEY` is only ever a public key: one line of the form
`ssh-ed25519 AAAA... comment` (git's `key::` in front is fine) that `ssh-keygen` reads
as a key, so the host needs `ssh-keygen`. Only its type and key data are sent to the workspace, and anything else is
refused before that. Given a path (`~/` is expanded), `scripts/dev-up` reads the first
line of the `.pub` file next to it, by that name, and treats it the same way; the
private key does not leave the host. The
signature is made by the host's agent, so the key has to be loaded there (`ssh-add -l`
lists it); a key that git on the host reads from a file is not enough, and a commit in
the workspace then fails with `Couldn't find key in agent`.

### Reaching the exporter from the host

The exporter listens on port 9432 inside `app`. Nothing is published on the host;
`sshpod forward` relays the port while it runs:

```bash
sshpod forward pg-exporter --provider local             # forwardPorts: 9432
sshpod forward pg-exporter --provider local 19432:9432  # or pick the local port
curl -s http://127.0.0.1:9432/metrics | head
```

Without a mapping, sshpod prints the address it listens on; when 9432 is taken on the
host it picks a free port.

### On another machine (SSH provider)

sshpod can also run the workspace on a Linux VM over SSH. Register the machine once
and name the provider:

```bash
sshpod provider add vm --type ssh --host user@vm
PG_EXPORTER_SSHPOD_PROVIDER=vm scripts/dev-up
PG_EXPORTER_SSHPOD_PROVIDER=vm scripts/dev-ssh
```

sshpod clones the repository on that machine (from this checkout's `origin`) and
starts the same stack there, so the VM needs Podman, a Compose backend, Git, and
read access to the repository. `${localEnv:...}` values in `devcontainer.json`, such
as `PG_EXPORTER_DOTFILES`, are read from the VM's environment in that case.

## Dashboards (Prometheus + Grafana) — on-demand

The devcontainer can run the full observability stack so you can iterate on
`grafana/dashboard.json` end-to-end. Prometheus and Grafana are defined in
`compose.yaml` behind the **`observability` compose profile**, so `scripts/dev-up`
(which starts only `app` + `postgres`) stays lean — they are **not** started by
default.

```bash
# inside the container: run the exporter so app:9432 has data
just watch

# on the host: bring up Prometheus + Grafana (joins the devcontainer network)
just metrics-dev          # -> Grafana http://localhost:3000, Prometheus :9090
just metrics-dev-stop     # stop them when done
```

For a workspace on a VM, run `just metrics-dev` on the VM host. From your
laptop, forward Grafana over SSH and keep the session open:

```bash
ssh -N -L 13000:127.0.0.1:3000 user@vm
```

Open the [PostgreSQL Monitoring Dashboard](http://localhost:13000/d/pg_exporter_monitoring/postgresql-monitoring-dashboard)
on your laptop. The compose stack publishes Grafana and Prometheus on the VM
and enables anonymous Grafana admin, so keep ports 3000 and 9090 private.
`just watch` enables the bloat collector for the **Vacuum & Bloat Pressure** row.

Why this is the agnostic approach:

- Prometheus scrapes the exporter by **service name** (`app:9432`) over the shared
  compose network — no `host.containers.internal`, host-gateway, or `127.0.0.1`
  forwarding tricks. It behaves identically on Linux, macOS, and fedora-atomic.
- Grafana provisions its datasource (`http://prometheus:9090`) and a **file-based
  dashboard provider** that **bind-mounts `grafana/dashboard.json`**
  (`updateIntervalSeconds: 10`), so editing the JSON **hot-reloads in Grafana within
  ~10s — no image rebuild, no restart**.

`just metrics-dev` (via `scripts/metrics-dev`) discovers the compose project sshpod
created and attaches Prometheus/Grafana to that exact network. It needs `just` on the
host; without it, run `./scripts/metrics-dev up` and `./scripts/metrics-dev down`. Note Grafana/Prometheus
publish host ports `3000`/`9090`, so stop the host-side bundled `just metrics` first if
it is running (it uses the same ports).

## How the database connection is wired

`compose.yaml` sets these in the `app` service, and the tooling honors them
(defaulting to `localhost` outside the container, so the host workflow is unchanged):

| Env | In-container value |
| --- | --- |
| `PG_HOST` | `postgres` |
| `PG_PORT` | `5432` |
| `PG_EXPORTER_DSN` | `postgresql://postgres:postgres@postgres:5432/postgres` |

## Notes

- **Multi-arch:** the base images (`devcontainers/rust`, `postgres`) are multi-arch,
  so Apple Silicon (arm64) and Linux (amd64/arm64) all work natively. Named volumes
  for the DB data and `target/` also make macOS builds fast.
- **Replication test:** the testcontainers-based `replica_topology` test needs a
  Docker/Podman socket; without one in the app container it **skips gracefully**, and
  the rest of the suite runs. To run it, expose a socket to the app container
  (e.g. a docker-outside-of-docker setup) — see `.github/workflows/test.yml` for the
  CI configuration.
