# Releases

What a release of Senorita holds, how to check its files before you install them, and how a release is made. Which versions get fixes is in [versioning.md](versioning.md); how to move a cluster to a new release is in [upgrading.md](upgrading.md).

Releases are published on the repository's [releases page](https://github.com/code-hamster-rohit/senorita/releases), not on PyPI.

## What a release holds

| File | What it is |
|---|---|
| `senorita-1.0.0-cp315-cp315-win_amd64.whl` | The wheel for CPython 3.15 on x86-64 (Intel and AMD) |
| `senorita-1.0.0-cp315-cp315t-win_amd64.whl` | The wheel for free-threaded CPython 3.15 (3.15t) on x86-64 |
| `senorita-1.0.0-cp315-cp315-win_arm64.whl` | The wheel for CPython 3.15 on arm64 |
| `senorita-1.0.0-cp315-cp315t-win_arm64.whl` | The wheel for free-threaded CPython 3.15 on arm64 |
| `senorita-1.0.0.tar.gz` | The source distribution |
| `senorita-1.0.0-x86-64.cdx.json`, `senorita-1.0.0-arm64.cdx.json` | The SBOMs: the Rust crates compiled into each processor's wheels, in CycloneDX. Senorita has no Python dependencies |
| `SHA256SUMS.txt` | The SHA-256 checksum of every file above |
| `senorita-1.0.0.provenance.sigstore.json` | The attestation of where every file above was built, as a Sigstore bundle |
| `senorita-1.0.0-x86-64.sbom.sigstore.json`, `senorita-1.0.0-arm64.sbom.sigstore.json` | The attestations that bind each SBOM to its wheels |

The wheels and the source distribution bring the license, and the [notices](../THIRD-PARTY-NOTICES.txt) of the projects whose code is compiled into the wheels.

Every wheel is built with profile-guided optimisation on its own processor: an x86-64 runner builds the x86-64 wheels, and an arm64 runner the arm64 ones. Before anything is published, each wheel is installed on its processor and Python, and the whole test suite runs against it. A wheel is built from the source distribution as well, and tested too.

The wheels are built for one Python version each. A stable-ABI (`abi3`) wheel would serve later versions too, but it made most operations 1–6% slower, and encoding records 23% slower, so it is not used ([the measurement](design/m7-v1.md), step 5). A new CPython version gets wheels in a new release. Until then, pip can build one from the source distribution, which needs Rust and the Visual Studio Build Tools ([setup](../readme.md#development-setup)).

## Checking a release's files

Check the files before you install them, on a machine with the [GitHub CLI](https://cli.github.com) (`gh`), logged in to GitHub. The commands are for PowerShell; for another release, change the version.

**1. Download them** into an empty folder:

```powershell
gh release download v1.0.0 --repo code-hamster-rohit/senorita --dir senorita-1.0.0
```

**2. Check where each file was built.** Every file of the release has a build-provenance attestation: a statement of the repository, the workflow, the commit and the tag that made it. It is signed with a short-lived certificate that Sigstore issued to that run of the workflow, on the strength of the identity GitHub gave the run. This checks it for one file:

```powershell
gh attestation verify senorita-1.0.0/senorita-1.0.0-cp315-cp315-win_amd64.whl `
    --repo code-hamster-rohit/senorita `
    --signer-workflow code-hamster-rohit/senorita/.github/workflows/release.yml `
    --source-ref refs/tags/v1.0.0 --deny-self-hosted-runners
```

And this checks every file:

```powershell
Get-ChildItem senorita-1.0.0 | Where-Object Name -NotLike '*.sigstore.json' | ForEach-Object {
    gh attestation verify $_.FullName --repo code-hamster-rohit/senorita `
        --signer-workflow code-hamster-rohit/senorita/.github/workflows/release.yml `
        --source-ref refs/tags/v1.0.0 --deny-self-hosted-runners
    if ($LASTEXITCODE -ne 0) { throw "$($_.Name) did not verify" }
}
```

If every file verifies, each one is byte for byte what the release workflow of this repository built from the commit of the tag `v1.0.0`, on a runner of GitHub's. The release workflow makes the same check on every file before it publishes them. The check does not show that the code is free of bugs, or that nobody had taken over the repository when the release was made.

The options matter: `--signer-workflow` refuses a file that another workflow of the repository made, and `--source-ref` refuses one built from another branch or tag, such as a dry run of the release workflow.

**3. The SBOMs.** This checks that a wheel's SBOM is the one the release workflow wrote for it:

```powershell
gh attestation verify senorita-1.0.0/senorita-1.0.0-cp315-cp315-win_amd64.whl `
    --repo code-hamster-rohit/senorita `
    --signer-workflow code-hamster-rohit/senorita/.github/workflows/release.yml `
    --source-ref refs/tags/v1.0.0 --deny-self-hosted-runners `
    --predicate-type https://cyclonedx.org/bom
```

**Without asking GitHub for the attestations:** the release includes them as Sigstore bundles. Add `--bundle senorita-1.0.0/senorita-1.0.0.provenance.sigstore.json` to the first command (or the SBOM bundle of the file's processor to the second), and `gh` checks the file against the bundle. It still fetches Sigstore's public keys. As `gh attestation verify --help` warns, a bundle records the repository's name as it was when the release was made, so a check with `--bundle` cannot notice that the repository was renamed, or that another one now has its name.

**The checksums.** `SHA256SUMS.txt` has its own attestation, so check it as in step 2, then the files against it. In Git Bash: `sha256sum -c SHA256SUMS.txt`, in the folder of the files. In PowerShell:

```powershell
Get-Content senorita-1.0.0/SHA256SUMS.txt | ForEach-Object {
    $hash, $name = $_ -split '  ', 2
    $actual = (Get-FileHash "senorita-1.0.0/$name" -Algorithm SHA256).Hash
    if ($actual -ne $hash) { throw "$name does not match its checksum" }
}
```

**An immutable release.** If the release's page marks it as immutable, its files and its tag can no longer change, and GitHub attests the release itself:

```powershell
gh release verify v1.0.0 --repo code-hamster-rohit/senorita
gh release verify-asset v1.0.0 senorita-1.0.0/senorita-1.0.0-cp315-cp315-win_amd64.whl `
    --repo code-hamster-rohit/senorita
```

**Authenticode.** A release whose changelog entry says its extension is signed also carries a Windows code signature on the extension DLL of every wheel. After installing, check it in PowerShell:

```powershell
Get-AuthenticodeSignature (python -c "import senorita._core as c; print(c.__file__)") | Format-List
```

`Status` must be `Valid`. Releases without that line in the changelog have no Authenticode signature; the attestations above are their signature.

## Installing

Once the files are checked, install from the folder; pip picks the wheel that fits your Python and processor:

```powershell
python -m pip install --no-index --find-links senorita-1.0.0 senorita==1.0.0
```

To deploy on a server, copy the checked wheel there and `pip install` that file. The [operations guide](operations.md#installing) has the rest.

## How a release is made

The workflow `.github/workflows/release.yml` builds, tests, attests and publishes. A maintainer:

1. **Sets the version** in `pyproject.toml`, `Cargo.toml` (and so `Cargo.lock`) and `python/senorita/__init__.py`. `tests/test_version.py` checks that they agree, and that the changelog has an entry for the version.
2. **Writes the changelog entry:** moves what is under "Unreleased" to `## [X.Y.Z] - YYYY-MM-DD`, with the day of the release.
3. **Merges** that into `main`, with CI green.
4. **Runs the release workflow by hand** on `main` (Actions, Release, *Run workflow*): a dry run that builds, tests and attests everything, but publishes nothing. Its attestations name `refs/heads/main`, so the checks above refuse its files.
5. **Tags the merge commit** `vX.Y.Z` and pushes the tag. The workflow runs again, and publishes the release only if all of this holds:
   - the tag is `v` followed by the version in `pyproject.toml`;
   - the changelog's entry for the version has a date;
   - the release has every file listed above, all of that version;
   - every wheel passed the test suite on its processor and Python, and so did the wheel built from the source distribution;
   - every file passes the check of step 2 above.

   If one of them fails, nothing is published. Fix the cause, then delete the tag and push it again, or make a new patch release.
6. **Checks the release:** its notes, its files, and one file with the commands above.

A pull request that changes how wheels are built runs the same workflow without signing, attesting or publishing, so a change to the build shows its effect before it is merged.

### Repository settings

- **Release immutability** (Settings, General, Releases): published files and tags can no longer change, and GitHub attests each release.
- **The environment `release`** (Settings, Environments): the jobs that sign and publish run in it. Protection rules set there apply to them: required reviewers before anything is signed or published, or the branches and tags that may use it. If it allows tags only, a run by hand on `main` waits at those jobs.

### Signing with Authenticode

The workflow can sign the extension DLL of every wheel with an Authenticode certificate from [Azure Artifact Signing](https://learn.microsoft.com/azure/artifact-signing/), the signature that Windows itself checks. It needs an Azure subscription and a paid Artifact Signing account. Until both exist, the step is skipped, and the attestations are the releases' only signature. To set it up:

1. **In Azure:** create an Artifact Signing account and a certificate profile of public trust. Microsoft checks the identity of the publisher first.
2. **An identity for the workflow:** in Microsoft Entra ID, register an application, and give it a federated credential for GitHub Actions with the repository `code-hamster-rohit/senorita` and the entity type *Environment*, named `release`. The workflow then logs in through OpenID Connect, and no password or key is stored anywhere.
3. **Its role:** on the Artifact Signing account, give that application the role *Artifact Signing Certificate Profile Signer*.
4. **In the repository** (Settings, Secrets and variables, Actions):
   - secrets `AZURE_CLIENT_ID`, `AZURE_TENANT_ID` and `AZURE_SUBSCRIPTION_ID`, the application's and the subscription's ids;
   - repository variables `ARTIFACT_SIGNING_ENDPOINT` (the account's region endpoint, such as `https://eus.codesigning.azure.net/`), `ARTIFACT_SIGNING_ACCOUNT` and `ARTIFACT_SIGNING_PROFILE`. They must be repository variables: the workflow decides from `ARTIFACT_SIGNING_ACCOUNT` whether to sign, before the job enters the environment.
5. **Run the workflow by hand.** The `sign` job signs the four DLLs, with an RFC 3161 timestamp, so that a signature stays valid after its certificate expires. It checks each signature and packs the wheels again. Then the wheels are tested, attested and published as before.

From the first release that is signed, the changelog entry says so.
