# Security policy

## Supported versions

Security fixes are released for the latest minor version of handu-flow.

| Version | Supported |
|---|---|
| latest release | yes |
| older releases | no |

## Reporting a vulnerability

Please **do not** open a public issue. Report it privately through GitHub:
**Security → Report a vulnerability** on
[hhandoo/handu-flow](https://github.com/hhandoo/handu-flow/security/advisories/new).

Include what is affected, how to reproduce it and the impact you see. You can expect an
acknowledgement within a few working days; fixes are released as a patch version and
credited in the advisory unless you prefer otherwise.

## Scope and practices

- handu-flow runs inside your Spark driver with the permissions of your `SparkSession`;
  it does not open network ports or store credentials.
- Feed YAML, `config.ini` and custom SQL files are trusted input: `custom_selection` and
  `custom_check` run the SQL they contain. Protect these files like code.
- Dependencies are audited with `pip-audit` and the code with `bandit` and CodeQL in
  CI; Dependabot proposes dependency updates.
- Releases are published from GitHub Actions with PyPI Trusted Publishing, without
  long-lived API tokens.
