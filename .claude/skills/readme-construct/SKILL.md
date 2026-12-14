---
name: readme-runbook
description: Write or rewrite a README.md for a shell script, Ansible playbook, Docker Compose or Helm chart project: exact commands, exact config/parameter tables, prep steps for RHEL/macOS/Windows, minimal wording.
---

# README Runbook

Goal: a new user reads only the README, copies and pastes, and gets the project running.

Three principles, in priority order:
1. **Exact commands**: every command runs as-is when copied.
2. **Exact config**: every parameter states its name, allowed values, default, and where to set it.
3. **Minimal words**: if a one-line comment says it, don't write a paragraph. No theory, no architecture overview.

---

## Step 1: Identify the project type

| Type | Signals |
|---|---|
| Shell script | Main logic in `*.sh`, no deployment framework |
| Ansible playbook | `playbook*.yml`, `inventory`, `roles/`, `group_vars/`, `ansible.cfg` |
| Docker Compose | `compose.yaml`, `docker-compose.yml`, `.env` |
| Helm chart | `Chart.yaml`, `values.yaml`, `templates/` |

If several apply (e.g. Ansible deploying Compose), use the entry command the user actually runs as the main type, and put the other type's steps under Deploy.

## Step 2: Collect facts from the project (never guess)

- **Entry point**: script name, playbook name, compose file, chart path or repo.
- **Parameter sources**:
  - Shell: `getopts` / `case "$1"`, `usage()`, environment variables read (`${VAR:-default}`).
  - Ansible: `roles/*/defaults/main.yml`, `group_vars/`, `host_vars/`, inventory variables, `-e` extra vars used by the playbook.
  - Compose: `.env` / `.env.example`, `environment:`, `ports:`, `volumes:`, `${VAR}` references.
  - Helm: `values.yaml` (including comments), `values.schema.json`, `.Values.*` used in `templates/`.
- **Allowed values**: find them in code (`case` branches, `when:` conditions, schema `enum`, `if eq` in templates). If not found, write `<TBD>`.
- **Versions**: tool and dependency versions (requirements files, `Chart.yaml` `version` / `appVersion`, image tags, collection versions).
- Any value that cannot be confirmed becomes a `<placeholder>` (e.g. `<namespace>`, `<nexus IP:port>`). When done, tell the user which placeholders remain.

## Step 3: Write with this fixed structure

Same order for every type. Omit sections with no content.

```markdown
# <Project name>
<One sentence: what it does>

## Contents          ← only if more than 5 sections
## Requirements
## Prerequisites     ← split into Red Hat family / macOS / Windows
## Configuration
## Deploy            ← or "Run" for scripts
## Verify
## Stop and Remove
## Troubleshooting
```

Separate sections with a single `&nbsp;` line.

---

## How to write each section

### Requirements

A ```text block or a table. Facts only.

```text
OS: Rocky Linux 8.10 / macOS 14+ / Windows 11
Tools: ansible-core 2.16.19, Python 3.11
Nodes: 3 brokers (2 core / 4 GB)     ← only for multi-node
```

### Prerequisites (three OSes)

Prerequisites are what the user installs on **the machine they operate from**. Use three subsections, each a complete, self-contained set of commands:

````markdown
### Red Hat family (RHEL / Rocky / AlmaLinux)
```sh
$ sudo dnf install -y <package>
```

### macOS
```sh
$ brew install <package>
```

### Windows
```powershell
PS> winget install --id <PackageId> -e
```
````

Rules:
- Package managers: `dnf` for Red Hat family, `brew` for macOS, `winget` (in PowerShell) for Windows.
- Package names, IDs and repo URLs come from official docs. If unsure, look them up; don't guess from memory.
- Follow each install with a version check, e.g. `ansible --version`, `docker compose version`, `helm version`.
- If a tool can't run natively on an OS, say so and give the alternative:
  - Ansible control node doesn't support Windows → the Windows subsection says "Use WSL (Ubuntu)", gives `wsl --install`, and the remaining commands run inside WSL.
  - Shell scripts on Windows → state to run them in WSL or Git Bash.
- Preparation for target hosts (e.g. Ansible managed nodes) goes in a separate "### Target hosts" subsection, only for their actual OS.
- Offline / air-gapped alternatives go directly under the main command, with the comment `# air-gapped: use this instead`.

### Configuration (required, most important)

One sentence saying **which file to edit or how to pass values**, then a table, then a minimal working example.

```markdown
| Parameter | Description | Allowed values | Default | Required |
|---|---|---|---|---|
| `LOG_LEVEL` | Log level | `debug` / `info` / `warn` / `error` | `info` | No |
| `DB_PORT` | Database port | Integer 1–65535 | `5432` | No |
| `DB_PASSWORD` | Database password | String | none | **Yes** |
```

Rules:
- Allowed values: list every option if the set is finite; otherwise give type + range / format (`true` / `false`, `1–65535`, `path`, `host:port`, `1Gi`).
- Description fits on one line. If a parameter depends on another, say so there (e.g. "Required when `tls.enabled=true`").
- If there are many parameters, list only the ones users **normally change**, then add a final line: "Other parameters: see `<file>`".
- Secrets: only state how to supply them (vault, Secret, environment variable). Use `<password>` in examples; never write fake passwords.
- Minimal example: only the values that must change, ready to copy into a file.

Where parameters live per type:

| Type | File / method | Example format |
|---|---|---|
| Shell | CLI flags, environment variables | Parameter column shows `-n, --name <value>` |
| Ansible | State the exact file and group (e.g. `group_vars/all.yml`, the `kafka_broker:` block in inventory) | YAML snippet |
| Compose | `.env` (provide `cp .env.example .env`) | `KEY=value` |
| Helm | Custom `my-values.yaml`, or `--set` | Parameter column uses dot notation `image.tag`; example in YAML |

### Deploy (or Run)

Exact means:
- `cd` into the right directory first, or use full paths.
- Use long option names (`--namespace`, not `-n`) unless the tool only has short ones.
- Never abbreviate with `...`. Break long commands across lines: `\` in sh, backtick `` ` `` in PowerShell.
- Pin versions (`--version 1.2.3`, image tags). Never `latest`.
- If a dry-run exists, put it before the real command.

Standard command sets per type (adapt to the project):

**Shell script**
```sh
$ chmod +x ./<script>.sh
$ ./<script>.sh --<option> <value>
```
Then 2–4 common-case examples, each with a one-line comment.

**Ansible playbook**
```sh
$ cd <project dir>
# Install required collections / roles
$ ansible-galaxy collection install -r requirements.yml
# Check all hosts are reachable
$ ansible -i <inventory> all -m ping
# Syntax check
$ ansible-playbook -i <inventory> <playbook>.yml --syntax-check
# Dry run (no changes to hosts)
$ ansible-playbook -i <inventory> <playbook>.yml --check
# Deploy
$ ansible-playbook -i <inventory> <playbook>.yml
```
Add the real `--vault-id` flags if vault is used; list every inventory if there are several. If the project's tasks don't support `--check`, drop the dry run and add a one-line Note.

**Docker Compose**
```sh
$ cd <project dir>
$ cp .env.example .env
# Validate the merged config
$ docker compose config --quiet
$ docker compose pull
$ docker compose up -d
```
Always use `docker compose` (v2). Use legacy `docker-compose` only if the project explicitly requires it.

**Helm chart**
```sh
# Only if the chart is in a remote repo
$ helm repo add <repo-name> <repo URL>
$ helm repo update
# Dry run: preview the resources
$ helm upgrade --install <release> <chart> \
    --namespace <namespace> --create-namespace \
    --version <chart version> \
    --values my-values.yaml \
    --dry-run
# Deploy: remove --dry-run
```
Always use `helm upgrade --install`, so the same command installs and upgrades.

### Verify

Command + trimmed expected output, so the user can tell it worked.

| Type | Verify with |
|---|---|
| Shell | Output file exists, exit code (`echo $?` returns `0`) |
| Ansible | `failed=0` in PLAY RECAP, service state (`systemctl status <service>`) |
| Compose | `docker compose ps` (STATUS `running` / `healthy`), `docker compose logs -f <service>` |
| Helm | `helm status <release> --namespace <namespace>`, `kubectl get pods --namespace <namespace>` (`Running`) |

If there is an HTTP endpoint, add one `curl` with the expected response.

### Stop and Remove

Commands only. Add a Note to anything that deletes data.
- Compose: `docker compose down`; `--volumes` deletes data → add `***Note: ***`.
- Helm: `helm uninstall <release> --namespace <namespace>`; rollback with `helm rollback <release> <revision> --namespace <namespace>`.
- Ansible: if there's a removal playbook or tag, use it; otherwise write "No automated removal" and list the manual commands.
- Shell: only if the script creates files or services.

### Troubleshooting

```markdown
1. <Symptom or error message, one sentence>.<br>
   Fix: <what to do, with the command>.
```
- At most one extra sentence on cause; point to a file for details (e.g. "See hosts_kr.yml").
- Experience from other environments may be marked "for reference". Omit this section if there are no known issues.

---

## Command formatting (all types)

- Prefix sh commands with `$ `, PowerShell commands with `PS> `; no prefix on output.
- Explanations are `#` comments above the command, one line each.
- Mark where to run only when it differs: `# on every host`, `# control node only`, `# requires root`.
- One way per step. No "you can also…" except for situational differences such as OS or air-gapped.
- Necessary warnings go after the code block as `***Note: ...***`, at most two sentences.

## Don't write

- Architecture overviews, design rationale, feature lists, badges, contributing guides, licenses (unless asked).
- Prose paragraphs longer than two lines: turn them into comments, table rows, or Troubleshooting entries.
- Adjectives like "powerful", "seamless", "easy".
- Commands or parameter values not backed by the project or official docs.

## README language

Write the README in the user's language; default to Traditional Chinese, translating the section headings above. Keep commands, file names, parameter names and technical terms in English.