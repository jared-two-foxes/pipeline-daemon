# Run the platform with Docker Compose

Use one dedicated Linux amd64 host with Docker Engine, the Compose v2 plugin
(2.24 or newer), Git and local persistent storage. Docker Engine must start at
boot. Keep sufficient space for Rust builds, worker images, PostgreSQL and
retained checkouts. Only run trusted repositories. Access to the Docker socket
gives the daemon effective control of the host. Restrict Docker group membership
and protect the queue, credentials, API clients and backups accordingly.

Caddy is the only service with published ports. It routes `/v1/*` over a
private network to the API. The API shares the queue with the daemon and
has neither Docker access nor provider credentials. Both run as UID/GID
10001. The daemon uses the host engine for disposable sibling containers.
The one-shot `worker-image` service runs `/bin/true` to make Compose pull
the matching image before dispatch. An exit code of zero is expected.
Run one daemon per queue.

## Prepare the host

From the checked-out repository, start with fresh configuration files.
Leave any existing development `.env` intact by using a separate checkout.

```sh
umask 077
cp -n deploy/compose.env.example .env
cp -n deploy/daemon.env.example deploy/daemon.env
chmod 600 .env deploy/daemon.env
stat -Lc '%g' /var/run/docker.sock
openssl rand -hex 32
sudo install -d -m 0700 -o 10001 -g 10001 /srv/pipeline/{queue,jobs}
```

1. Set `DOCKER_GID` to the printed socket group and `PIPELINE_API_TOKEN` to
   the generated token. Set `PIPELINE_API_TARGETS` to a comma-separated list
   such as `jared-two-foxes/ordna-backend@main`. Token holders can read all
   job and decision history and submit work against every listed target.
2. Use a canonical absolute `PIPELINE_ROOT` on the Docker host, without
   symlinks, spaces or commas. If you change it, create the same two directories
   there. Keep the jobs mount at the same absolute path inside the daemon.
   The host resolves that path when mounting a ticket checkout into a worker.
   Use local storage with Linux file locking and atomic rename support.
3. Set `IMPLEMENTATION_MODEL`, the selected provider key and `LINEAR_API_KEY`
   in `deploy/daemon.env`. For private repositories set `GH_TOKEN` with
   repository read access. The supervisor uses GitHub CLI and its Git
   credential helper. Grant contents and PR write access only if enabling
   `PIPELINE_PUBLISH=1`. The daemon captures Linear requirements before
   dispatch. For a text source, mount the document directory read-only into
   the daemon and set `PIPELINE_TEXT_SOURCE_DIR` to that mount path. Only
   selected model keys reach the job. The container receives no Linear key,
   GitHub token or Docker socket. See [work source upgrades](../docs/architecture/work-source.md#upgrade).
   Use single-quoted env values for literal dollar signs.
4. Keep `PIPELINE_DRAIN` longer than `TICKET_WORKER_TIMEOUT` plus service setup,
   cleanup and publication. The defaults are 75 and 60 minutes respectively.
   Protect Docker logs and inspection access. Secrets in container environments
   can be read by Docker administrators. Use `docker compose config -q` to
   avoid printing the expanded configuration.

### Remote HTTPS

Point DNS at the server and allow inbound TCP 80 and 443. Set these values
in `.env` before starting the gateway. Caddy obtains and renews certificates
and redirects plain HTTP. Send bearer tokens only over HTTPS. Restrict access
with a VPN or upstream firewall where possible. Never publish 8787 or the
Docker socket. The API requires explicit `PIPELINE_API_PRIVATE_NETWORK=1`
for non-loopback binding. Compose supplies it on the internal network.

```dotenv
PIPELINE_SITE=pipeline.example.com
PIPELINE_LISTEN=0.0.0.0
HTTP_PORT=80
HTTPS_PORT=443
```

### Local WSL

Use the example's loopback-only HTTP settings and `http://localhost:8080`.
Keep the checkout and state on the Linux filesystem. Run a local Linux
Docker engine inside the WSL distribution so socket ownership and absolute
bind paths match. With systemd enabled, `sudo systemctl enable --now docker`
starts Docker when the distribution boots. Windows must start WSL after
a reboot. Shutting down WSL also stops the platform.

## Choose images and start

For published releases set `PIPELINE_VERSION` to the exact available
`vMAJOR.MINOR.PATCH` tag in GHCR. Authenticate on the host with
`docker login ghcr.io` if the packages are private. Use a package reader
credential separate from the supervisor's GitHub token.

```sh
docker compose config -q
docker compose pull
docker compose up -d --wait
docker compose ps -a
docker compose logs -f daemon api gateway
```

For a source build leave `PIPELINE_VERSION=local` and the default image names.
Run the following in place of pulling a published release. Reserve the local
tags for your own builds. Set `DELIVERY_REV` to a full Delivery commit to pin
the integration. The default resolves Delivery main at build time.

```sh
docker build -f Dockerfile.production -t ghcr.io/jared-two-foxes/pipeline-daemon:local .
./build-worker.sh ghcr.io/jared-two-foxes/linear-ticket-worker:local
docker compose up -d --wait
```

The Production images workflow smoke-tests the control image on PRs.
Pushing a release tag such as `v1.2.3` builds both images and publishes them
to GHCR using the repository's package write permission. Check that both
tags exist before deployment. No registry credentials are needed inside
the daemon to use pre-pulled images.

## Operations and recovery

Use the [API examples](../README.md) or `docker compose exec daemon pipeline-daemon status`.
The daemon waits for explicit submissions and polls existing PRs. Its JSON
attempt events contain job ID, attempt and outcome. Raw worker output and
other diagnostics also reach the rotated container logs. Keep logs private.
The API readiness probe checks queue readability. The daemon probe checks
lock ownership by a running daemon and Docker access to the configured
worker image. Investigate unhealthy services with `docker compose ps` and
`docker compose logs`. The restart policy handles exits and host restarts.
Health status alone does not trigger a restart.

Before upgrading or backing up, stop intake and drain the daemon. Inspect
any interrupted job and remaining Docker containers before requeueing.
Run the following with the actual state path and an existing protected
backup directory outside it.

```sh
docker compose stop gateway api
docker compose stop daemon
sudo tar -C /srv/pipeline -czf /secure-backups/pipeline-$(date +%F-%H%M%S).tgz queue jobs
```

Encrypt backups and separately preserve both private env files and release
versions. Caddy stores TLS state in named volumes. Keep these volumes across
upgrades. To upgrade, change the version, then pull and start as above.
`docker compose down` removes the containers while retaining state. Avoid
`down -v` on a live deployment.

To recover, stop the stack and extract a matching snapshot into an empty
state root with `sudo tar -C /srv/pipeline -xzf /secure-backups/SNAPSHOT.tgz`.
Restore credentials, numeric ownership and matching image versions. Check
the queue offline with `docker compose run --rm --no-deps daemon pipeline-daemon status`
before resuming dispatch. Preserve retained checkout locks until you have
confirmed no corresponding worker still runs. Roll back the queue and
checkouts together if downgrading across a queue format change.
