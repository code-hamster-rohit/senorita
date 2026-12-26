//! Reading every page from the disk now and then, because a page that nobody
//! reads can rot unnoticed (M5 design, section 5.2).
//!
//! Pages are read past the cache. One that is damaged on the disk but still
//! cached is written again; any other damage is reported.

use super::{DATA_FILE, Engine, Holder, lock};
use crate::error::{Error, Result};
use crate::pager::{FIRST_DATA_PAGE, PageId, RawReader};

/// The data file, opened once for all steps.
pub(super) struct Scrubber(RawReader);

impl std::fmt::Debug for Scrubber {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Scrubber")
    }
}

/// What [`Engine::scrub`] did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Scrubbed {
    pub checked: u64,
    /// Damaged pages that were written again from the cache.
    pub healed: Vec<PageId>,
    /// Damaged pages that nothing here can repair.
    pub damaged: Vec<PageId>,
    /// Where the next step goes on. `None`: the last page was reached.
    pub next: Option<PageId>,
}

impl Engine {
    /// Check up to `pages` pages on the disk, beginning with page `from`: as the
    /// last checkpoint wrote them, or an earlier one. The caller keeps the place, so
    /// that several can be on their way through the file at the same time.
    pub fn scrub(&self, from: PageId, pages: u64) -> Result<Scrubbed> {
        let mut kept = lock(&self.scrubber);
        let Scrubber(reader) = match &mut *kept {
            Some(scrubber) => scrubber,
            none => {
                let path = self.dir.join(DATA_FILE);
                let reader = self.store.pager().raw_reader(self.vfs.as_ref(), &path)?;
                none.insert(Scrubber(reader))
            }
        };
        let mut out = Scrubbed::default();
        let mut stored = Vec::new();
        let end = self.store.pager().saved()?.0.page_count;
        let last = end.min(from.saturating_add(pages)); // of this step
        for id in from..last {
            out.checked += 1;
            match reader.read_on(id, last, &mut stored) {
                Ok(_) => {}
                Err(Error::Corruption(_)) => self.heal(reader, id, &mut out)?,
                Err(e) => return Err(e),
            }
        }
        out.next = (last < end).then_some(last);
        Ok(out)
    }

    /// Page `id` is damaged on the disk. Look again while nobody writes, then
    /// write it again if there is a good copy.
    fn heal(&self, reader: &mut RawReader, id: PageId, out: &mut Scrubbed) -> Result<()> {
        // Nobody: a checkpoint writes without the latch.
        let mut turn = lock(&self.checkpointing);
        let _w = self.exclusive(Holder::Other);
        let pager = self.store.pager();
        let mut stored = Vec::new();
        if id >= pager.saved()?.0.page_count || reader.read(id, &mut stored).is_ok() {
            return Ok(()); // cut off, or written in the meantime
        }
        if id < FIRST_DATA_PAGE {
            // Each checkpoint writes one of the two meta pages.
            self.run_checkpoint(&mut turn)?;
            self.run_checkpoint(&mut turn)?;
        } else if pager.rewrite(id)? {
            pager.sync_file()?;
        }
        match reader.read(id, &mut stored) {
            Ok(_) => out.healed.push(id),
            Err(Error::Corruption(why)) => match pager.damaged(id, why) {
                Error::Corruption(why) => {
                    self.report_damage(&why);
                    out.damaged.push(id);
                }
                lost => return Err(lost),
            },
            Err(e) => return Err(e),
        }
        Ok(())
    }
}
