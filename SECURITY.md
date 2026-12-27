# Security policy

**Senorita has had no independent security review.** Its protections are described and tested in the open, but whether they are enough for your data is your own decision.

## Reporting a vulnerability

Please report it privately, not in a public issue: use [Report a vulnerability](https://github.com/code-hamster-rohit/senorita/security/advisories/new) on the repository's Security tab. If that page does not let you, open an issue that only asks for a private contact and says nothing about the problem.

These help:

- The version of Senorita (`senorita.__version__`) or the commit you used, and your Windows and Python versions.
- What an attacker can do, and what they need for it.
- A small program that shows the problem.

## What happens then

- **Within 7 days** you get an answer: whether we can reproduce the problem, and what we think of its severity.
- **A fix is published within 30 days** for a problem of critical or high severity (CVSS 7.0 or more), and **within 90 days** for others. If that cannot be done, we say why, and agree on a date with you.
- The fix comes in a patch release of every supported version, with a [GitHub security advisory](https://github.com/code-hamster-rohit/senorita/security/advisories) that describes the problem, the affected versions and the fixed ones. The advisory requests a **CVE**, through GitHub as the CVE numbering authority.
- The details are published with the fix, unless we agree on another time with you. Tell us if you would like to be named in the advisory.

## Supported versions

| Version | Gets security fixes |
|---|---|
| 1.0.x | yes |
| Development builds before 1.0 | no: upgrade to 1.0 ([docs/upgrading.md](docs/upgrading.md)) |

Fixes go to the newest minor release of the current major version. When a new major version comes out, the last minor release of the one before gets security fixes for 12 more months. [docs/versioning.md](docs/versioning.md) has the whole policy.

## Checking a release

Releases are published on the repository's [releases page](https://github.com/code-hamster-rohit/senorita/releases). Every file of a release has a Sigstore attestation of the workflow, commit and tag that built it, and the wheels have SBOMs. [docs/releases.md](docs/releases.md) shows how to check them with `gh attestation verify` before you install anything.

## What counts as a vulnerability

The [security guide](docs/security.md) lists what Senorita protects against and what it does not. Anything that breaks one of those promises counts, for example:

- Input from a user is read as a query operator, although the application follows the guide.
- An encrypted cluster can be read without a key, or changed without being noticed.
- One request takes more time or memory than the limits allow.
- An error message shows a stored or queried value, a passphrase or a key.
