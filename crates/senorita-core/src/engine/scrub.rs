//! Reading every page from the disk now and then, because a page that nobody
//! reads can rot unnoticed (M5 design, section 5.2).
//!
//! Pages are read past the cache. One that is damaged on the disk but still
//! cached is written again; any other damage is reported.

use super::{DATA_FILE, Engine, Holder, lock};
use crate::error::{Error, Result};
use crate::pager::{FIRST_DATA_PAGE, PageId, RawReader};

pub(super) struct Scrubber {
    reader: RawReader,
    at: PageId,
}

impl std::fmt::Debug for Scrubber {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Scrubber").field("at", &self.at).finish()
    }
}

/// What one [`Engine::scrub_step`] did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Scrubbed {
    pub checked: u64,
    /// Damaged pages that were written again from the cache.
    pub healed: Vec<PageId>,
    /// Damaged pages that nothing here can repair.
    pub damaged: Vec<PageId>,
    /// The last page was reached: the next step starts at the first one.
    pub finished: bool,
}

impl Engine {
    /// Where the next [`Engine::scrub_step`] goes on. Programs that restart
    /// often should start at a random place, or the end is never reached.
    pub fn scrub_from(&self, page: PageId) -> Result<()> {
        let path = self.dir.join(DATA_FILE);
        let reader = self.store.pager().raw_reader(self.vfs.as_ref(), &path)?;
        *lock(&self.scrubber) = Some(Scrubber { reader, at: page });
        Ok(())
    }

    /// Check up to `pages` more pages on the disk: those that the last
    /// checkpoint wrote, or an earlier one.
    pub fn scrub_step(&self, pages: u64) -> Result<Scrubbed> {
        if lock(&self.scrubber).is_none() {
            self.scrub_from(0)?;
        }
        let mut state = lock(&self.scrubber);
        let Some(Scrubber { reader, at }) = state.as_mut() else {
            return Ok(Scrubbed::default()); // somebody else's turn to set it
        };
        let mut out = Scrubbed::default();
        let mut stored = Vec::new();
        let end = self.store.pager().saved()?.0.page_count;
        while out.checked < pages {
            if *at >= end {
                *at = 0;
                out.finished = true;
                break;
            }
            let id = *at;
            let last = end.min(id + (pages - out.checked)); // of this step
            *at += 1;
            out.checked += 1;
            match reader.read_on(id, last, &mut stored) {
                Ok(_) => {}
                Err(Error::Corruption(_)) => self.heal(reader, id, &mut out)?,
                Err(e) => return Err(e),
            }
        }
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
