# Security policy

**Senorita has had no independent security review.** Its protections are described and tested in the open, but whether they are enough for your data is your own decision.

## Reporting a vulnerability

Please report it privately, not in a public issue: use [Report a vulnerability](https://github.com/code-hamster-rohit/senorita/security/advisories/new) on the repository's Security tab. If that page does not let you, open an issue that only asks for a private contact and says nothing about the problem.

These help:

- The commit you used, and your Windows and Python versions.
- What an attacker can do, and what they need for it.
- A small program that shows the problem.

There is no promised response time before the first release. Tell us if you would like to be named when the fix is published.

## Supported versions

There is no release yet. Fixes go to the `main` branch only.

## What counts as a vulnerability

The [security guide](docs/security.md) lists what Senorita protects against and what it does not. Anything that breaks one of those promises counts, for example:

- Input from a user is read as a query operator, although the application follows the guide.
- An encrypted cluster can be read without a key, or changed without being noticed.
- One request takes more time or memory than the limits allow.
- An error message shows a stored or queried value, a passphrase or a key.
