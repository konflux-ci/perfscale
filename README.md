# Konflux Perf&Scale team repository

## Installation / Setup

Bootstrap the development environment (installs Python via uv, pre-commit, jsonnet, jb, grafonnet vendor deps, and git hooks). `make setup` is an alias for `make bootstrap`:

```bash
make bootstrap
```

Verify the setup:

```bash
make check-all
```

Individual tools under `tools/` may need extra Python packages; see each tool's README (for example `tools/s3-artifact-collector/requirements.txt`).

## Repository structure

- `grafana/` - Grafana dashboard JSONs deployed to in-cluster Grafana instances via infra-deployments.
- `grafonnet-workdir/` - Jsonnet/Grafonnet source code for generating dashboards hosted on grafana.corp.redhat.com. See `grafonnet-workdir/README.md` for build instructions.
- `infra/` - Terraform for Perf&Scale AWS resources (probe-run artifacts S3 bucket). See `infra/README.md`.
- `tools/` - Operational scripts:
  - `oomkill-and-crashloopbackoff-detector/` - Parallel OOMKilled/CrashLoopBackOff detector across OpenShift clusters with forensic artifact collection and HTML reports.
  - `tasks-and-steps-resource-analyzer/` - Extracts Memory/CPU usage metrics (Max, P95, P90, Median) per Tekton task/step from Prometheus, with resource limit recommendations.
- `cleanup-dashboard.sh` - Strips `datasource` fields from dashboard JSONs before committing.
- `update-infra-ref.sh` - Updates the infra-deployments kustomization reference to a given commit SHA.

## In Konflux cluster Grafana dashboards

These dashboards appear in Grafana instances deployed in Konflux clusters and are stored in `grafana/` in this repository.

To add a dashboard, follow <https://github.com/redhat-appstudio/infra-deployments/blob/main/components/monitoring/README.md#teams-repository>.

In a nutshell:

1. Remove all `"datasource": {...}` from the dashboard json. You can use the script: `./cleanup-dashboard.sh grafana/dashboards/rhtap-performance.json`
2. Add dashboard json to `grafana/dashboards/` directory.
3. Add sections for it to `grafana/dashboard.yaml` and `grafana/kustomization.yaml` files.
4. Once merged, take git commit sha and create a infra-deployments PR to change the commit sha in `components/monitoring/grafana/base/dashboards/performance/kustomization.yaml` file. You can do the change with `./update-infra-ref.sh <sha>`.

## Other dashboards

These dashboards live in <https://grafana.corp.redhat.com/> and are generated from Jsonnet/Grafonnet source in `grafonnet-workdir/`. See `grafonnet-workdir/README.md` for how to build them.

- Organization on grafana.corp.redhat.com: **Konflux perf&scale** (initially requested in [RITM2070980](https://redhat.service-now.com/surl.do?n=RITM2070980))
- Probes dashboard data source: Perf Dept Integration Lab PostgreSQL DB schema ([INTLAB-459](https://issues.redhat.com/browse/INTLAB-459))

Access to our Grafana organization is guarded by these LDAP groups (ask owners of these groups to be added):

- For admin access: <https://rover.redhat.com/groups/group/konflux-perfscale-grafanacorp-admins>
- For user, read-only access: <https://rover.redhat.com/groups/group/konflux-perfscale-grafanacorp-users>

### Deploying to grafana.corp.redhat.com

After merging changes to `grafonnet-workdir/generated/`, push the dashboards with:

    ./tools/push-dashboards-to-corp-grafana.sh [--debug] [dashboard.json ...]

Without arguments it pushes every dashboard from `grafonnet-workdir/generated/`.

grafana.corp.redhat.com sits behind Red Hat SSO (Apache `mod_auth_mellon`):
requests without an SSO session are redirected to `auth.redhat.com` and never
reach the Grafana API, so plain API tokens do not work. The script therefore
authenticates with the session cookie of a logged-in browser:

1. Log in to <https://grafana.corp.redhat.com> in your browser.
2. Open the devtools (F12) -> Network tab -> any request -> Request Headers ->
   copy the whole `Cookie:` header value.
3. Store it (e.g. in `pass`) and run the script:

       GRAFANA_CORP_COOKIE="$(pass show RedHat/grafana.corp-redhat-com-cookie | head -n1)" \
           ./tools/push-dashboards-to-corp-grafana.sh

The SSO session expires after a few hours - when the script reports a redirect
to the Red Hat SSO login, log in again and update the stored cookie. Append
`--debug` to print request/response details with the Cookie header masked.

Grafana API tokens (service accounts) cannot be used: the SSO proxy in front of
Grafana does not know them and redirects such requests to the login page.

## AI agent skills

This repo uses the [`skills` CLI](https://github.com/mattpocock/skills) to manage reusable AI agent skills. Installed skills live in `.agents/skills/` with symlinks in `.claude/skills/`, and versions are tracked in `skills-lock.json`.

After cloning, restore installed skills from the lock file:

```bash
npx skills@latest experimental_install
```

Other useful commands:

```bash
npx skills@latest list                      # List installed skills
npx skills@latest add mattpocock/skills     # Add skills from a package
npx skills@latest update                    # Update to latest versions
npx skills@latest remove                    # Remove a skill
```
