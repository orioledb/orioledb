# Security Policy

## Reporting a vulnerability

Please report suspected vulnerabilities privately, through GitHub's
[private vulnerability reporting form](https://github.com/orioledb/orioledb/security/advisories/new).
Do not open a public issue, pull request or Discord thread for them.

Everything else is a regular bug: please open a
[public issue](https://github.com/orioledb/orioledb/issues).

## Private or public?

Report **privately** if a user can cross a security boundary, that is, do
something their privileges don't allow:

- [ ] read or change data without permission, including bypassing `GRANT`s or
      row-level security;
- [ ] gain the privileges of another role or of a superuser;
- [ ] execute arbitrary code, or access files, through a server process;
- [ ] read server memory they should not see, or corrupt it in a way they can
      control;
- [ ] do any of the above, or crash the server, without being able to log in.

If none of these apply, report **publicly**. In particular, these are bugs,
often serious ones, but usually not vulnerabilities:

- a crash, hang, deadlock or excessive resource usage caused by SQL from a
  logged-in user;
- wrong query results, data loss or corruption, recovery or replication
  failures, unless they expose data to a user who may not see it;
- an assertion failure, or a problem that needs a development build
  (`IS_DEV=1`);
- anything that requires superuser privileges, access to the server's operating
  system, or modified data files.

This follows
[PostgreSQL's definition](https://www.postgresql.org/support/security/) of a
security vulnerability.

**Not sure? Report privately.** We can always move a report to a public issue,
but we can't make a public one private again.

## Where to report

| Problem in | Report to |
| ---------- | --------- |
| OrioleDB, its Docker images, or its [PostgreSQL patches](https://github.com/orioledb/postgres) | [This repository](https://github.com/orioledb/orioledb/security/advisories/new) |
| PostgreSQL itself (reproducible without OrioleDB and its patches) | [PostgreSQL security team](https://www.postgresql.org/support/security/) |
| Supabase's hosted platform | [Supabase on HackerOne](https://hackerone.com/supabase) |

Please test only on systems you own.

## What to include

- OrioleDB version or commit, PostgreSQL version, and how you installed them.
- The role the attacker starts with, and what they gain.
- The shortest steps to reproduce, preferably an SQL script, with the output.
- Any non-default settings, and a stack trace if the server crashes.

Please report each problem separately. If you used an AI tool to find a
problem, reproduce it yourself before reporting.

## Supported versions

Security fixes go to `main` and to the most recent
[release branch](doc/contributing/backpatching.mdx#release-branches). Older
release branches and beta releases don't get fixes, so please check that the
problem exists in the
[latest release](https://github.com/orioledb/orioledb/releases/latest) or in
`main`.

## Disclosure

We discuss the report with you in the private advisory. Please keep the details
private until a fix is released; we will agree on the disclosure date with you.
For confirmed vulnerabilities we publish a
[security advisory](https://github.com/orioledb/orioledb/security/advisories)
and credit you, unless you prefer otherwise. If the report turns out to be a
regular bug, we will ask you to open a public issue.
