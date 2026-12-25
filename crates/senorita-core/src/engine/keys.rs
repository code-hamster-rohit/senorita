//! Encryption of a cluster: opening it with a key, and changing its keys
//! while it runs (M4 design, sections 6.5 and 6.6).
//!
//! **Order matters.** A new key is stored before anything is written with it,
//! and an old one is forgotten only after everything that needed it has been
//! written again. So after a crash at any moment, the key file opens all that
//! is on the disk.
//!
//! **Locks:** `reencrypt_at` before `keys`. Whoever adds a data key holds both,
//! because the last step of re-encrypting forgets every key but the newest: one
//! that stopped being the newest at that very moment is still needed.

use std::io::ErrorKind;
use std::path::Path;

use zeroize::Zeroizing;

use super::{Engine, Holder, lock};
use crate::crypto::{Cipher, KeySource, Keys, Unlock};
use crate::error::{Error, Result};
use crate::pager::{FIRST_DATA_PAGE, PageId};
use crate::vfs::Vfs;

/// How to open an encrypted cluster, or to encrypt one.
pub struct KeyOptions {
    pub source: KeySource,
    /// Open the cluster with its recovery key. `source` opens it from then on.
    pub recovery: Option<Zeroizing<String>>,
    /// For a cluster that is not encrypted yet.
    pub cipher: Cipher,
}

/// What [`Engine::encryption`] reports.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EncryptionInfo {
    pub cipher: Cipher,
    /// The key provider that opens the cluster.
    pub provider: &'static str,
    pub has_recovery_key: bool,
    /// The number of the data key that everything is written with.
    pub data_key: u32,
    /// Something stored may still need an older key, or none:
    /// [`Engine::reencrypt_step`] has work to do.
    pub rotating: bool,
}

/// How far [`Engine::reencrypt_step`] got.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Reencryption {
    pub done: PageId,
    pub total: u64,
    pub finished: bool,
}

/// Where re-encrypting goes on.
#[derive(Clone, Copy, Debug)]
pub(super) enum Phase {
    /// Write the pages from this one on again, if an older key protects them.
    Rewrite(PageId),
    /// Everything was written again: look at each page on the disk once more
    /// before the old keys go.
    Verify(PageId),
}

impl Phase {
    pub(super) const START: Self = Self::Rewrite(FIRST_DATA_PAGE);
}

/// Pages looked at by one step, whatever its budget: looking is cheap.
const LOOK: u64 = 4096;

/// The keys of the cluster in `dir`, opened or, for a new cluster, created
/// and stored. `None` if it is not encrypted. `exists`: it has a data file.
pub(crate) fn unlock(
    vfs: &dyn Vfs,
    dir: &Path,
    exists: bool,
    page_size: usize,
    key: Option<&KeyOptions>,
) -> Result<Option<Keys>> {
    let encrypted = Keys::exist(vfs, dir)?;
    let Some(key) = key else {
        return if encrypted {
            Err(Error::Key(
                "this cluster is encrypted: open it with its key (encryption=...)".into(),
            ))
        } else {
            Ok(None)
        };
    };
    if encrypted {
        // Also when a crash interrupted creating the cluster after its key
        // file was stored: that file is used, never replaced.
        return match &key.recovery {
            None => Keys::load(vfs, dir, &Unlock::Source(&key.source)),
            Some(text) => {
                let mut keys = Keys::load(vfs, dir, &Unlock::Recovery(text))?;
                keys.set_source(&key.source)?;
                keys.save(vfs, dir)?;
                Ok(keys)
            }
        }
        .map(Some);
    }
    if exists {
        // Never opened silently: somebody may have put a cluster that they
        // can read in the place of the encrypted one.
        return Err(Error::Key(
            "a key was given, but this cluster is not encrypted. If it should be, its files \
             were exchanged. To encrypt it, open it without a key and use \
             cluster.encryption.enable()"
                .into(),
        ));
    }
    if key.recovery.is_some() {
        return Err(Error::Key(
            "a recovery key opens an existing cluster, and there is none here".into(),
        ));
    }
    let mut keys = Keys::create(key.cipher, page_size, &key.source)?;
    keys.save(vfs, dir)?;
    Ok(Some(keys))
}

impl Engine {
    /// How the cluster is encrypted; `None` if it is not.
    #[must_use]
    pub fn encryption(&self) -> Option<EncryptionInfo> {
        let keys = lock(&self.keys);
        keys.as_ref().map(|keys| EncryptionInfo {
            cipher: keys.cipher(),
            provider: keys.provider(),
            has_recovery_key: keys.has_recovery_key(),
            data_key: keys.active().0,
            rotating: keys.is_rotating(),
        })
    }

    /// Change a copy of the keys, store it, and only then use it.
    ///
    /// If storing fails, the cluster goes on with the old keys. The file may
    /// hold the old or the new ones then, so the caller should try again.
    fn change_keys<T>(&self, change: impl FnOnce(&mut Keys) -> Result<T>) -> Result<T> {
        let mut current = lock(&self.keys);
        let Some(keys) = current.as_ref() else {
            return Err(Error::InvalidArgument(
                "this cluster is not encrypted: use cluster.encryption.enable()".into(),
            ));
        };
        let mut next = keys.duplicate();
        let out = change(&mut next)?;
        next.save(self.vfs.as_ref(), &self.dir)?;
        self.ring.replace(&next);
        *current = Some(next);
        Ok(out)
    }

    /// Open the cluster with `source` from now on.
    pub fn set_key_source(&self, source: &KeySource) -> Result<()> {
        self.change_keys(|keys| keys.set_source(source))
    }

    /// A new recovery key, as text to write down. It replaces the old one.
    pub fn create_recovery_key(&self) -> Result<Zeroizing<String>> {
        self.change_keys(Keys::create_recovery_key)
    }

    /// Replace the master key. Returns a new recovery key, if there was one:
    /// the old one no longer opens the cluster.
    pub fn rotate_master_key(&self, source: &KeySource) -> Result<Option<Zeroizing<String>>> {
        self.change_keys(|keys| {
            let had_recovery_key = keys.has_recovery_key();
            keys.rotate_master(source)?;
            had_recovery_key
                .then(|| keys.create_recovery_key())
                .transpose()
        })
    }

    /// Write everything with a new data key from now on. What is stored
    /// already keeps its key until [`Engine::reencrypt_step`] gets to it.
    pub fn rotate_data_key(&self) -> Result<()> {
        let mut at = lock(&self.reencrypt_at); // waits for a step to end
        self.change_keys(Keys::rotate_data)?;
        *at = Phase::START;
        Ok(())
    }

    /// Start to encrypt a cluster that is not encrypted.
    /// [`Engine::reencrypt_step`] does the rest.
    pub fn enable_encryption(&self, key: &KeyOptions) -> Result<()> {
        let mut at = lock(&self.reencrypt_at);
        let mut current = lock(&self.keys);
        if current.is_some() {
            return Err(Error::InvalidArgument(
                "this cluster is encrypted already".into(),
            ));
        }
        let page_size = self.store.pager().page_size();
        let mut keys = Keys::create(key.cipher, page_size, &key.source)?;
        keys.allow_plaintext();
        keys.save(self.vfs.as_ref(), &self.dir)?;
        self.ring.replace(&keys);
        *current = Some(keys);
        *at = Phase::START;
        Ok(())
    }

    /// After a change of the data key: write up to `budget` more pages again,
    /// with the new one. Once no page needs an old key, forget those, and
    /// report that it is finished. Call it until then; reads and commits go on
    /// in between.
    ///
    /// A page overwritten in place can be torn by a crash, and only its image
    /// in the log repairs it. So the pages are changed like by a commit: in a
    /// transaction that logs them whole.
    pub fn reencrypt_step(&self, budget: usize) -> Result<Reencryption> {
        // Held throughout: two callers would only do the same work twice.
        let mut at = lock(&self.reencrypt_at);
        let total = self.store.pager().page_count();
        let progress = |done: PageId| Reencryption {
            done: done.min(total),
            total,
            finished: false,
        };
        if !lock(&self.keys).as_ref().is_some_and(Keys::is_rotating) {
            return Ok(Reencryption {
                finished: true,
                ..progress(total)
            });
        }
        match *at {
            Phase::Rewrite(from) => {
                let limit = budget.clamp(1, (self.options.store.pager.cache_pages / 2).max(1));
                let (old, next) = self.find_old(from, total, limit)?;
                if !old.is_empty() {
                    self.change_pages(&old)?;
                    self.checkpoint_backstop(); // without the latch
                }
                if next < total {
                    *at = Phase::Rewrite(next);
                } else {
                    // Writes what is still in the cache, starts a new log, and
                    // writes one of the two meta pages: hence twice, and each
                    // under the latch, start to end.
                    self.checkpoint_latched()?;
                    self.checkpoint_latched()?;
                    if let Some(why) = self.store.wal().undeleted() {
                        // Who gets at the files could still read it.
                        return Err(Error::Io(std::io::Error::other(format!(
                            "the log from before the change of keys is still there: {why}"
                        ))));
                    }
                    *at = Phase::Verify(0);
                }
                Ok(progress(next))
            }
            Phase::Verify(from) => {
                let (old, next) = self.find_old(from, total, 1)?;
                if let Some(&missed) = old.first() {
                    // Written by a thread that had begun before the change.
                    *at = Phase::Rewrite(missed.max(FIRST_DATA_PAGE));
                    return Ok(progress(missed));
                }
                if next < total {
                    *at = Phase::Verify(next);
                    return Ok(progress(total));
                }
                self.forget_old_keys()?;
                *at = Phase::START;
                Ok(Reencryption {
                    finished: true,
                    ..progress(total)
                })
            }
        }
    }

    /// Nothing in the cluster needs an old key any more. But a backup that is
    /// being made may have copied what does.
    fn forget_old_keys(&self) -> Result<()> {
        let mut kept = lock(&self.keys_for_copies);
        if self.store.is_copied() {
            if let Some(keys) = lock(&self.keys).as_ref() {
                match kept.as_mut() {
                    Some(kept) => kept.adopt(keys)?,
                    None => *kept = Some(keys.duplicate()),
                }
            }
        } else {
            *kept = None;
        }
        self.change_keys(|keys| {
            keys.drop_retired();
            Ok(())
        })
    }

    /// The keys for a copy of the cluster ([`Store::start_copy`]) that is
    /// complete, and that nobody dropped yet: those of now, those from before
    /// it began, and those that came and went meanwhile. `None` if the cluster
    /// is not encrypted.
    pub(super) fn keys_of_copy(&self, before: Option<&Keys>) -> Result<Option<Keys>> {
        let kept = lock(&self.keys_for_copies);
        let Some(mut keys) = lock(&self.keys).as_ref().map(Keys::duplicate) else {
            return Ok(None);
        };
        match before {
            Some(before) => keys.adopt(before)?,
            // Encryption was turned on meanwhile.
            None => keys.allow_plaintext(),
        }
        if let Some(kept) = kept.as_ref() {
            keys.adopt(kept)?;
        }
        Ok(Some(keys))
    }

    /// A copy is done, or was given up: if it was the last one, nobody needs
    /// old keys any more.
    pub(super) fn forget_keys_of_copies(&self) {
        let mut kept = lock(&self.keys_for_copies);
        if !self.store.is_copied() {
            *kept = None;
        }
    }

    /// Change these pages, so that they are written again, in one log record.
    pub(super) fn change_pages(&self, ids: &[PageId]) -> Result<()> {
        let _w = self.exclusive(Holder::Encryption);
        let txn = self.store.begin()?;
        // They were found without the latch: a compaction may have cut the
        // file since.
        let end = txn.pager().page_count();
        for &id in ids.iter().filter(|&&id| id < end) {
            drop(txn.pager().write(id)?); // marks it as changed
        }
        txn.append()?; // durable before its pages are: see `vacuum`
        Ok(())
    }

    /// The pages from `from` on that are not stored with the active key, up to
    /// `limit` of them, and where to look next.
    fn find_old(&self, from: PageId, total: u64, limit: usize) -> Result<(Vec<PageId>, PageId)> {
        let active = self.ring.active_key();
        let end = total.min(from + LOOK);
        let mut old = Vec::new();
        let mut id = from;
        while id < end && old.len() < limit {
            match self.store.pager().key_on_disk(id) {
                Ok(key) if key == active => {}
                Ok(_) => old.push(id),
                // Not written yet: it will be, with the active key.
                Err(Error::Io(e)) if e.kind() == ErrorKind::UnexpectedEof => {}
                Err(e) => return Err(e),
            }
            id += 1;
        }
        Ok((old, id))
    }
}
