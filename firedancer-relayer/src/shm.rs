use std::{
    fs::OpenOptions,
    io,
    mem::{offset_of, size_of},
    net::{IpAddr, Ipv4Addr},
    os::unix::{
        fs::{MetadataExt, OpenOptionsExt},
        io::AsRawFd,
    },
    path::Path,
    ptr::NonNull,
    sync::atomic::{fence, AtomicI64, AtomicU16, AtomicU32, AtomicU64, Ordering},
};

use bytes::Bytes;
use log::{info, warn};
use solana_perf::packet::{BytesPacket, Meta};

pub const DEFAULT_SHM_PATH: &str = "/dev/shm/haqq-fd-tpu";
pub const SHM_MAGIC: u64 = 0x3154_4446_5151_4148; // "HAQQFDT1" LE
pub const SHM_VERSION: u32 = 1;
pub const SHM_CAPACITY: usize = 4096;
pub const SHM_MASK: u64 = (SHM_CAPACITY as u64) - 1;
pub const SHM_MAX_PAYLOAD: usize = 4096;
pub const MAX_HOLD_DELAY_MS: u32 = 100;

const PAYLOAD_WORDS: usize = SHM_MAX_PAYLOAD / size_of::<u64>();

#[repr(C, align(64))]
pub struct ShmHeader {
    pub magic: AtomicU64,
    pub version: AtomicU32,
    pub capacity: AtomicU32,
    pub slot_size: AtomicU32,
    pub max_payload_sz: AtomicU32,
    pub producer_epoch: AtomicU64,
    pub write_seq: AtomicU64,
    pub producer_dropped: AtomicU64,
    _pad0: [AtomicU64; 2],

    pub sidecar_heartbeat_seq: AtomicU64,
    pub hold_delay_ms: AtomicU32,
    _pad1: AtomicU32,
    _pad2: [AtomicU64; 6],
}

#[repr(C, align(64))]
pub struct ShmSlot {
    pub seq: AtomicU64,
    pub payload_sz: AtomicU16,
    pub expiry_ms: AtomicU16,
    pub source_ipv4: AtomicU32,
    pub first_seen_nanos: AtomicI64,
    pub source_tpu: AtomicU16,
    _pad0: AtomicU16,
    _pad1: AtomicU32,
    _pad2: [AtomicU64; 4],
    pub payload: [AtomicU64; PAYLOAD_WORDS],
}

#[repr(C, align(64))]
pub struct ShmRing {
    pub hdr: ShmHeader,
    pub slots: [ShmSlot; SHM_CAPACITY],
}

const _: () = {
    assert!(size_of::<ShmHeader>() == 128);
    assert!(offset_of!(ShmHeader, sidecar_heartbeat_seq) == 64);
    assert!(offset_of!(ShmHeader, hold_delay_ms) == 72);
    assert!(size_of::<ShmSlot>() == 4160);
    assert!(offset_of!(ShmSlot, payload) == 64);
    assert!(size_of::<ShmRing>() == 128 + SHM_CAPACITY * 4160);
};

#[derive(Default, Debug)]
pub struct DrainOutcome {
    pub drained: usize,
    pub overrun: u64,
    pub expiry_ms: u32,
}

/// Unmaps an unvalidated mapping on early error without writing to it.
struct MmapGuard(NonNull<ShmRing>);

impl Drop for MmapGuard {
    fn drop(&mut self) {
        // SAFETY: ptr was mapped with size_of::<ShmRing>() in ShmReader::open.
        unsafe {
            libc::munmap(self.0.as_ptr().cast(), size_of::<ShmRing>());
        }
    }
}

pub struct ShmReader {
    ptr: NonNull<ShmRing>,
    dev: u64,
    ino: u64,
    last_epoch: u64,
    next_seq: u64,
    scratch: [u8; SHM_MAX_PAYLOAD],
}

// SAFETY: ShmReader owns its process-local mmap pointer and is only mutated on its owning thread.
unsafe impl Send for ShmReader {}

impl ShmReader {
    pub fn open(path: &Path) -> io::Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(path)?;
        let meta = file.metadata()?;
        if !meta.is_file() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "SHM path is not a regular file",
            ));
        }
        let expected_len = size_of::<ShmRing>() as u64;
        if meta.len() < expected_len {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!("SHM file too small ({} < {expected_len})", meta.len()),
            ));
        }

        // SAFETY: file is opened read/write and validated to be at least size_of::<ShmRing>() bytes.
        let addr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                size_of::<ShmRing>(),
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                file.as_raw_fd(),
                0,
            )
        };
        if addr == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }

        let ptr = NonNull::new(addr.cast::<ShmRing>())
            .ok_or_else(|| io::Error::other("mmap returned null"))?;
        let guard = MmapGuard(ptr);

        // SAFETY: all fields in ShmRing are atomic (UnsafeCell-backed), aligned, and live for guard.
        let (epoch, write_seq) = {
            let hdr = &unsafe { guard.0.as_ref() }.hdr;
            let magic = hdr.magic.load(Ordering::Acquire);
            let version = hdr.version.load(Ordering::Relaxed);
            let capacity = hdr.capacity.load(Ordering::Relaxed);
            let slot_size = hdr.slot_size.load(Ordering::Relaxed);
            let max_payload = hdr.max_payload_sz.load(Ordering::Relaxed);
            let epoch = hdr.producer_epoch.load(Ordering::Acquire);

            if magic != SHM_MAGIC
                || version != SHM_VERSION
                || capacity as usize != SHM_CAPACITY
                || slot_size as usize != size_of::<ShmSlot>()
                || max_payload as usize != SHM_MAX_PAYLOAD
                || epoch == 0
                || (epoch & 1) != 0
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "SHM header not ready or mismatched (magic=0x{magic:x}, version={version}, epoch={epoch}, cap={capacity}, slot={slot_size}, mtu={max_payload})"
                    ),
                ));
            }
            let write_seq = hdr.write_seq.load(Ordering::Acquire);
            if hdr.producer_epoch.load(Ordering::Acquire) != epoch {
                return Err(io::Error::new(
                    io::ErrorKind::Interrupted,
                    "SHM producer restarted during attach",
                ));
            }
            (epoch, write_seq)
        };

        std::mem::forget(guard);
        Ok(Self {
            ptr,
            dev: meta.dev(),
            ino: meta.ino(),
            last_epoch: epoch,
            next_seq: write_seq.saturating_add(1),
            scratch: [0u8; SHM_MAX_PAYLOAD],
        })
    }

    #[inline]
    fn ring(&self) -> &ShmRing {
        // SAFETY: all fields in ShmRing are atomic (UnsafeCell-backed), 64B-aligned, live for &self.
        unsafe { self.ptr.as_ref() }
    }

    pub fn has_same_file(&self, path: &Path) -> bool {
        std::fs::symlink_metadata(path)
            .map(|m| m.file_type().is_file() && m.dev() == self.dev && m.ino() == self.ino)
            .unwrap_or(false)
    }

    pub fn set_heartbeat(&self, connected: bool, delay_ms: u32) {
        let hdr = &self.ring().hdr;
        if connected {
            hdr.hold_delay_ms
                .store(delay_ms.min(MAX_HOLD_DELAY_MS), Ordering::Release);
            hdr.sidecar_heartbeat_seq.fetch_add(1, Ordering::Release);
        } else {
            hdr.hold_delay_ms.store(0, Ordering::Release);
        }
    }

    pub fn skip_to_head(&mut self) {
        let (magic, epoch, write_seq, epoch_after) = {
            let hdr = &self.ring().hdr;
            let magic = hdr.magic.load(Ordering::Acquire);
            let epoch = hdr.producer_epoch.load(Ordering::Acquire);
            let write_seq = hdr.write_seq.load(Ordering::Acquire);
            let epoch_after = hdr.producer_epoch.load(Ordering::Acquire);
            (magic, epoch, write_seq, epoch_after)
        };
        if magic != SHM_MAGIC || epoch == 0 || (epoch & 1) != 0 || epoch != epoch_after {
            return;
        }
        if epoch != self.last_epoch {
            self.last_epoch = epoch;
        }
        self.next_seq = write_seq.saturating_add(1);
    }

    pub fn drain_batch(&mut self, max_packets: usize, out: &mut Vec<BytesPacket>) -> DrainOutcome {
        let mut outcome = DrainOutcome::default();
        let (magic, epoch, head, epoch_after, slots_ptr, hdr_ptr) = {
            let ring = self.ring();
            let hdr = &ring.hdr;
            let magic = hdr.magic.load(Ordering::Acquire);
            let epoch = hdr.producer_epoch.load(Ordering::Acquire);
            let head = hdr.write_seq.load(Ordering::Acquire);
            let epoch_after = hdr.producer_epoch.load(Ordering::Acquire);
            (
                magic,
                epoch,
                head,
                epoch_after,
                ring.slots.as_ptr(),
                hdr as *const ShmHeader,
            )
        };
        if magic != SHM_MAGIC || epoch == 0 || (epoch & 1) != 0 || epoch != epoch_after {
            return outcome;
        }

        if epoch != self.last_epoch {
            info!(
                "Firedancer SHM producer epoch changed ({} -> {}); resetting cursor",
                self.last_epoch, epoch
            );
            self.last_epoch = epoch;
            self.next_seq = 1;
        }

        if head < self.next_seq {
            return outcome;
        }

        let backlog = head - self.next_seq + 1;
        if backlog > SHM_CAPACITY as u64 {
            let skipped = backlog - SHM_CAPACITY as u64;
            outcome.overrun += skipped;
            self.next_seq = head - (SHM_CAPACITY as u64) + 1;
        }

        let skip_overrun = |hdr: &ShmHeader, next_seq: &mut u64, outcome: &mut DrainOutcome| {
            let latest = hdr.write_seq.load(Ordering::Acquire);
            outcome.overrun += latest.saturating_sub(*next_seq) + 1;
            *next_seq = latest.saturating_add(1);
        };

        while outcome.drained < max_packets && self.next_seq <= head {
            let msg_seq = self.next_seq;
            let Some(after_seq) = msg_seq.checked_add(1) else {
                break;
            };
            let idx = ((msg_seq - 1) & SHM_MASK) as usize;
            let expected_even = msg_seq.wrapping_mul(2);
            // SAFETY: idx < SHM_CAPACITY and pointers come from live mmap.
            let slot = unsafe { &*slots_ptr.add(idx) };
            let hdr = unsafe { &*hdr_ptr };

            let s1 = slot.seq.load(Ordering::Acquire);
            if s1 != expected_even {
                if s1 > expected_even && hdr.producer_epoch.load(Ordering::Acquire) == epoch {
                    skip_overrun(hdr, &mut self.next_seq, &mut outcome);
                }
                break;
            }

            let payload_sz = slot.payload_sz.load(Ordering::Relaxed) as usize;
            let expiry_ms = slot.expiry_ms.load(Ordering::Relaxed) as u32;
            let source_ipv4 = slot.source_ipv4.load(Ordering::Relaxed);

            if outcome.drained > 0 && expiry_ms != outcome.expiry_ms {
                break;
            }

            if payload_sz == 0 || payload_sz > SHM_MAX_PAYLOAD {
                fence(Ordering::Acquire);
                let s2 = slot.seq.load(Ordering::Relaxed);
                let epoch_now = hdr.producer_epoch.load(Ordering::Relaxed);
                let magic_now = hdr.magic.load(Ordering::Relaxed);
                if s2 != expected_even || epoch_now != epoch || magic_now != SHM_MAGIC {
                    if epoch_now == epoch && magic_now == SHM_MAGIC && s2 > expected_even {
                        skip_overrun(hdr, &mut self.next_seq, &mut outcome);
                    }
                    break;
                }
                warn!("ignoring invalid SHM payload_sz={payload_sz} at seq={msg_seq}");
                self.next_seq = after_seq;
                continue;
            }

            let word_cnt = payload_sz.div_ceil(size_of::<u64>());
            for w in 0..word_cnt {
                let word = slot.payload[w].load(Ordering::Relaxed);
                let off = w * size_of::<u64>();
                self.scratch[off..off + size_of::<u64>()].copy_from_slice(&word.to_ne_bytes());
            }

            fence(Ordering::Acquire);
            let s2 = slot.seq.load(Ordering::Relaxed);
            let epoch_now = hdr.producer_epoch.load(Ordering::Relaxed);
            let magic_now = hdr.magic.load(Ordering::Relaxed);
            if s2 != expected_even || epoch_now != epoch || magic_now != SHM_MAGIC {
                if epoch_now == epoch && magic_now == SHM_MAGIC && s2 > expected_even {
                    skip_overrun(hdr, &mut self.next_seq, &mut outcome);
                }
                break;
            }

            let mut meta = Meta::default();
            meta.size = payload_sz;
            meta.addr = IpAddr::V4(Ipv4Addr::from(source_ipv4.to_le_bytes()));
            out.push(BytesPacket::new(
                Bytes::copy_from_slice(&self.scratch[..payload_sz]),
                meta,
            ));

            outcome.drained += 1;
            outcome.expiry_ms = expiry_ms;
            self.next_seq = after_seq;
        }

        outcome
    }
}

impl Drop for ShmReader {
    fn drop(&mut self) {
        self.ring().hdr.hold_delay_ms.store(0, Ordering::Release);
        // SAFETY: ptr was mapped with size_of::<ShmRing>() in ShmReader::open.
        unsafe {
            libc::munmap(self.ptr.as_ptr().cast(), size_of::<ShmRing>());
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        fs::OpenOptions,
        io::{Read, Seek, SeekFrom, Write},
        os::unix::fs::symlink,
    };

    use super::*;

    fn temp_path(tag: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!(
            "haqq-shm-unit-{tag}-{}-{}.shm",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    fn create_mapped_ring(path: &Path, magic: u64, epoch: u64) -> *mut ShmRing {
        let mut f = OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(path)
            .unwrap();
        f.set_len(size_of::<ShmRing>() as u64).unwrap();
        f.flush().unwrap();
        let ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                size_of::<ShmRing>(),
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                f.as_raw_fd(),
                0,
            )
        };
        assert_ne!(ptr, libc::MAP_FAILED);
        let ring = unsafe { &*(ptr.cast::<ShmRing>()) };
        ring.hdr.version.store(SHM_VERSION, Ordering::Relaxed);
        ring.hdr
            .capacity
            .store(SHM_CAPACITY as u32, Ordering::Relaxed);
        ring.hdr
            .slot_size
            .store(size_of::<ShmSlot>() as u32, Ordering::Relaxed);
        ring.hdr
            .max_payload_sz
            .store(SHM_MAX_PAYLOAD as u32, Ordering::Relaxed);
        ring.hdr.producer_epoch.store(epoch, Ordering::Release);
        ring.hdr.write_seq.store(0, Ordering::Release);
        ring.hdr.magic.store(magic, Ordering::Release);
        ptr.cast()
    }

    fn publish_slot(ring: &ShmRing, msg_seq: u64, payload: &[u8], ipv4: [u8; 4]) {
        let idx = ((msg_seq - 1) & SHM_MASK) as usize;
        let slot = &ring.slots[idx];
        slot.seq.store(msg_seq * 2 - 1, Ordering::Relaxed);
        fence(Ordering::Release);
        slot.payload_sz
            .store(payload.len() as u16, Ordering::Relaxed);
        slot.expiry_ms.store(30, Ordering::Relaxed);
        slot.source_ipv4
            .store(u32::from_le_bytes(ipv4), Ordering::Relaxed);
        let mut buf = [0u8; SHM_MAX_PAYLOAD];
        buf[..payload.len()].copy_from_slice(payload);
        for w in 0..payload.len().div_ceil(8) {
            let word = u64::from_ne_bytes(buf[w * 8..(w + 1) * 8].try_into().unwrap());
            slot.payload[w].store(word, Ordering::Relaxed);
        }
        slot.seq.store(msg_seq * 2, Ordering::Release);
        ring.hdr.write_seq.store(msg_seq, Ordering::Release);
    }

    #[test]
    fn test_shm_guards_boundaries_wraparound_and_replacement() {
        // 1. MmapGuard does not clobber offset 72 on invalid magic or odd epoch, and rejects symlinks.
        let bad_path = temp_path("bad");
        let bad_ptr = create_mapped_ring(&bad_path, 0x1122_3344_5566_7788, 2);
        unsafe { &*bad_ptr }
            .hdr
            .hold_delay_ms
            .store(0xdead_beef, Ordering::Release);
        assert!(ShmReader::open(&bad_path).is_err());
        let mut raw = [0u8; 4];
        let mut f = OpenOptions::new().read(true).open(&bad_path).unwrap();
        f.seek(SeekFrom::Start(72)).unwrap();
        f.read_exact(&mut raw).unwrap();
        assert_eq!(u32::from_ne_bytes(raw), 0xdead_beef);

        // Odd epoch also rejected without clobbering offset 72.
        unsafe { &*bad_ptr }
            .hdr
            .magic
            .store(SHM_MAGIC, Ordering::Release);
        unsafe { &*bad_ptr }
            .hdr
            .producer_epoch
            .store(3, Ordering::Release);
        assert!(ShmReader::open(&bad_path).is_err());
        assert_eq!(
            unsafe { &*bad_ptr }
                .hdr
                .hold_delay_ms
                .load(Ordering::Acquire),
            0xdead_beef
        );
        unsafe { libc::munmap(bad_ptr.cast(), size_of::<ShmRing>()) };
        let _ = std::fs::remove_file(&bad_path);

        // 2. Valid ring: symlink rejected, word-copy boundaries, torn slot, overrun & unlink detection.
        let path = temp_path("live");
        let link = temp_path("link");
        let ptr = create_mapped_ring(&path, SHM_MAGIC, 2);
        let ring = unsafe { &*ptr };
        symlink(&path, &link).unwrap();
        assert!(ShmReader::open(&link).is_err());
        let _ = std::fs::remove_file(&link);

        let mut reader = ShmReader::open(&path).unwrap();
        assert!(reader.has_same_file(&path));

        // Exact boundary payload sizes: 1, 7, 8, 9, 4095, 4096.
        let mut seq = 0u64;
        let sizes = [1usize, 7, 8, 9, 4095, 4096];
        for (i, &sz) in sizes.iter().enumerate() {
            seq += 1;
            let data: Vec<u8> = (0..sz).map(|b| ((b + i) & 0xff) as u8).collect();
            publish_slot(ring, seq, &data, [10, 0, 0, (i + 1) as u8]);
        }
        let mut out = Vec::new();
        let res = reader.drain_batch(16, &mut out);
        assert_eq!(res.drained, sizes.len());
        assert_eq!(res.overrun, 0);
        for (i, &sz) in sizes.iter().enumerate() {
            let expected: Vec<u8> = (0..sz).map(|b| ((b + i) & 0xff) as u8).collect();
            assert_eq!(out[i].data(..).unwrap(), expected.as_slice());
            assert_eq!(out[i].meta().addr.to_string(), format!("10.0.0.{}", i + 1));
        }

        // Torn slot (odd seq) stops drain without emitting corrupted data.
        seq += 1;
        let torn_idx = ((seq - 1) & SHM_MASK) as usize;
        ring.slots[torn_idx]
            .seq
            .store(seq * 2 - 1, Ordering::Release);
        ring.hdr.write_seq.store(seq, Ordering::Release);
        out.clear();
        assert_eq!(reader.drain_batch(4, &mut out).drained, 0);

        // Wraparound overrun (> SHM_CAPACITY ahead) skips cleanly and reads latest slots intact.
        for _ in 0..(SHM_CAPACITY + 5) {
            seq += 1;
            publish_slot(ring, seq, &[0xAB; 16], [192, 168, 1, 1]);
        }
        out.clear();
        let res = reader.drain_batch(8, &mut out);
        assert!(res.overrun > 0);
        assert_eq!(res.drained, 8);
        assert_eq!(out[0].data(..).unwrap(), &[0xAB; 16]);

        // Unlink + recreate changes inode and is detected by has_same_file().
        let _ = std::fs::remove_file(&path);
        let mut new_file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&path)
            .unwrap();
        new_file.write_all(&[0u8; 8]).unwrap();
        assert!(!reader.has_same_file(&path));

        drop(reader);
        unsafe { libc::munmap(ptr.cast(), size_of::<ShmRing>()) };
        let _ = std::fs::remove_file(&path);
    }
}
