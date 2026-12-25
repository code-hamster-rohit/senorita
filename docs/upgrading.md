# Upgrading Senorita

How to move a cluster to a new release, how to go back, and what a release that changes a file format must bring. The formats themselves, and the rules for their versions, are in [format.md](format.md).

## Moving to a new release

1. **Read the changelog** of every release between yours and the new one. A release that writes a file in a new form says so there, and what it means for going back.
2. **Take a backup, and check it**, while the old release still runs:

   ```python
   info = cluster.backup("D:/backups/before-upgrade")
   senorita.verify_backup(info.path, drill=True, encryption=key)  # key: only if encrypted
   ```

   `drill=True` restores the backup into a temporary folder and checks every tree and index there.
3. **Stop the application.** Only one process can have a cluster open, so the new one cannot start before.
4. **Install the new release** and start the application. On its first open the new build replays the log and checks the files, as after any restart.

A release of 1.x opens every file that 1.0 or a later release wrote ([format.md](format.md#10-versions-from-10-on)). Within 1.x, an upgrade is always only these steps.

## Going back

Install the older release again. If it opens the cluster, that is all.

If it refuses a file with `IncompatibleFormatError` ("written by a newer Senorita"), the newer release wrote that file in a form the older one does not know. The changelog says which releases do that, and when. Then either:

- **restore the backup** taken before the upgrade: what was committed after it is lost; or
- **move the data across:** with the newer release, export each collection to NDJSON (`collection.export_ndjson(path)`). Then, with the older release, create a new cluster and import it (`collection.import_ndjson(path)`). NDJSON holds records only. If a collection has a key of its own, create it with this key before the import (`create_collection("products", key="name")`, or `key = "name"` in the setup file). Otherwise its records get an `_id`. Create the indexes again, and set up encryption, migrations and settings as before.

A cluster that the older release cannot read is never changed by it: it refuses the file before it writes anything.

## From a development build

Builds before 1.0 wrote some formats that 1.0 does not read. A cluster opens with 1.0 if its data file has format version 3, its log version 2, its key file version 1, and its backups format 1. That covers every development build since M4, and `IncompatibleFormatError` says when one does not.

**Take a new full backup** of an encrypted cluster once 1.0 has opened it. Development builds could leave a key out of a backup if keys were changed, or encryption was turned on, while the backup was made. Such a backup cannot be restored.

**Run `repair()` once** if the cluster has a unique index, or if your program stored tuples in a field with an index. Development builds wrote some entries of such indexes in another form, or not at all, so that a search could miss a record or find it twice. `check(deep=True)` names the indexes in question, and `repair()` builds them again.

For an older cluster: export every collection with the build that wrote it, then create a cluster with 1.0 and import them, as above.

## What a format change must bring

A change to any stored structure after 1.0 is made as a new version of that structure. The release that makes it brings:

1. **A reader of every older version** written since 1.0. A build keeps reading them, and refuses only newer ones.
2. **The new version only where the new form is written.** A file that the new form never touched keeps its version, so older releases still open it.
3. **Compatibility fixtures** of the release in `tests/compat/<release>/`, made by the program committed beside them. Every older set must still pass `tests/test_compat.py`, and no set is ever made again.
4. **A changelog entry** that names the structure, the new version, what writes it, and which older releases then refuse the file. An upgrade note goes into this document when going back needs more than reinstalling.
5. **The specification** of the new version in [format.md](format.md), beside the old one.

A major release may stop reading a version written by an older major release, but only after the deprecation period of [versioning.md](versioning.md), and with a way across: a conversion that the new release runs on open, or export and import.
