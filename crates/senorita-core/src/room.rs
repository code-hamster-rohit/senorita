//! Room for vectors that can grow large.
//!
//! The allocator of the Python extension, mimalloc, has pages of 4 MiB for blocks
//! from 64 to 512 KiB, a page for each size, and a thread keeps those that it has
//! used once. A vector that grows to half a megabyte comes through three or four
//! sizes: that left 10 to 14 MiB with each thread that had ever read a long list or
//! inserted a thousand records at once, for as long as it lived. A larger block has
//! a page of its own, which goes back at once. So what can grow that much passes
//! over the sizes in between.

/// Up to so many bytes, a vector grows as any other does,
const SMALL: usize = 60 << 10;
/// and then it has room for this many at least.
const LARGE: usize = 1 << 20;

/// Makes room for `more` elements, as [`Vec::reserve`] does.
pub fn reserve<T>(vec: &mut Vec<T>, more: usize) {
    let needed = vec.len() + more;
    if needed <= vec.capacity() {
        return;
    }
    let mut room = needed.max(2 * vec.capacity());
    if room * size_of::<T>() > SMALL {
        room = room.max(LARGE / size_of::<T>());
    }
    vec.reserve_exact(room - vec.len());
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The rooms, in bytes, that a vector has while `parts` parts of `part` elements
    /// are added to it.
    fn rooms<T: Copy + PartialEq + std::fmt::Debug>(
        one: T,
        part: usize,
        parts: usize,
    ) -> Vec<usize> {
        let (mut vec, mut rooms) = (Vec::new(), Vec::new());
        for n in 1..=parts {
            reserve(&mut vec, part);
            assert!(vec.capacity() >= n * part);
            vec.extend_from_slice(&vec![one; part]);
            let (room, held) = (vec.capacity() * size_of::<T>(), vec.len() * size_of::<T>());
            assert!(room <= LARGE.max(2 * held), "{room} for {held}");
            if rooms.last() != Some(&room) {
                rooms.push(room);
            }
        }
        assert_eq!(vec, vec![one; part * parts]);
        rooms
    }

    #[test]
    fn a_vector_passes_over_the_sizes_that_a_thread_would_keep() {
        let all = [
            rooms(7u8, 1, 3 * LARGE),
            rooms(7u8, 300, 9_000),
            rooms(7u8, 70_000, 40),
            rooms(7u8, 1_500_000, 3),
            rooms([1u64; 7], 1, 50_000),
            rooms([1u64; 7], 2_000, 20),
        ];
        for rooms in all {
            let last = *rooms.last().unwrap();
            assert!(last >= LARGE - 100, "{rooms:?}");
            let between = |room: &&usize| (SMALL + 1..LARGE - 100).contains(*room);
            assert_eq!(rooms.iter().find(between), None, "{rooms:?}");
            assert!(rooms.len() < 24, "it grows by leaps: {rooms:?}");
        }
    }

    #[test]
    fn small_vectors_and_empty_elements_take_no_more_than_they_need() {
        let mut vec = Vec::new();
        reserve(&mut vec, 0);
        assert_eq!(vec.capacity(), 0);
        reserve(&mut vec, 100);
        assert_eq!(vec.capacity(), 100);
        vec.push(1u8);
        reserve(&mut vec, 99);
        assert_eq!(vec.capacity(), 100, "there is room");
        reserve(&mut vec, 100);
        assert_eq!(
            vec.capacity(),
            200,
            "twice as much, so that it seldom moves"
        );
        reserve(&mut vec![(); 5], usize::MAX - 5);
    }
}
