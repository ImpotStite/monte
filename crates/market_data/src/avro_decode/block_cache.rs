//! Optional disk cache of decompressed zstd blocks for repeated offline runs.
//! The archive remains authoritative. The slot hash only selects a candidate,
//! and a hit must match the entire compressed block byte for byte.
use super::decompress_zstd_block;
use anyhow::Result;
use std::{
    fs::{self, File},
    io::{Read, Write},
    path::{Path, PathBuf},
};

const SLOTS: u32 = 16_384;
const MAX_ENTRY: usize = 256 * 1024;
const HEADER: usize = 8;

pub(super) fn directory() -> Option<PathBuf> {
    let root = std::env::var_os("MONTE_AVRO_BLOCK_CACHE").filter(|s| !s.is_empty())?;
    let directory = PathBuf::from(root).join("monte-avro-zstd-v1");
    fs::create_dir_all(&directory).ok()?;
    Some(directory)
}

fn read_entry(path: &Path) -> Option<Vec<u8>> {
    let file = File::open(path).ok()?;
    let len = file.metadata().ok()?.len();
    if len > MAX_ENTRY as u64 {
        return None;
    }
    // Bound the read even if the file grows after the metadata check.
    let mut entry = Vec::with_capacity(len as usize);
    file.take(MAX_ENTRY as u64 + 1)
        .read_to_end(&mut entry)
        .ok()?;
    (entry.len() <= MAX_ENTRY).then_some(entry)
}

fn hit<'a>(entry: &'a [u8], raw: &[u8]) -> Option<&'a [u8]> {
    let (len, rest) = entry.split_first_chunk::<4>()?;
    if u32::from_le_bytes(*len) as usize != raw.len() {
        return None;
    }
    let (checksum, rest) = rest.split_first_chunk::<4>()?;
    let decoded = rest.strip_prefix(raw)?;
    (crc32fast::hash(decoded) == u32::from_le_bytes(*checksum)).then_some(decoded)
}

pub(super) fn decompress(directory: &Path, raw: &[u8], out: &mut Vec<u8>) -> Result<()> {
    if raw.len() > MAX_ENTRY - HEADER {
        return decompress_zstd_block(raw, out);
    }
    let slot = crc32fast::hash(raw) % SLOTS;
    let path = directory.join(format!("{slot:04x}.block"));
    if let Some(entry) = read_entry(&path)
        && let Some(decoded) = hit(&entry, raw)
    {
        out.clear();
        out.extend_from_slice(decoded);
        return Ok(());
    }

    decompress_zstd_block(raw, out)?;
    if HEADER + raw.len() + out.len() <= MAX_ENTRY {
        // Concurrent readers see the previous entry or the complete new one.
        // A competing writer or a full disk can at worst cost a cache miss.
        let temp = path.with_extension(format!("{}.tmp", std::process::id()));
        if let Ok(mut file) = File::create_new(&temp) {
            let result = file
                .write_all(&(raw.len() as u32).to_le_bytes())
                .and_then(|_| file.write_all(&crc32fast::hash(out).to_le_bytes()))
                .and_then(|_| file.write_all(raw))
                .and_then(|_| file.write_all(out))
                .and_then(|_| fs::rename(&temp, path));
            if result.is_err() {
                let _ = fs::remove_file(temp);
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn entries_check_the_full_source_and_recover_from_corruption() {
        let root = std::env::temp_dir().join(format!("monte-avro-cache-{}", std::process::id()));
        fs::create_dir_all(&root).unwrap();
        let data = b"cached market data";
        let raw = zstd::encode_all(data.as_slice(), 1).unwrap();
        let path = root.join(format!("{:04x}.block", crc32fast::hash(&raw) % SLOTS));
        let mut out = Vec::new();
        decompress(&root, &raw, &mut out).unwrap();
        assert_eq!(out, data);
        let entry = fs::read(&path).unwrap();
        assert_eq!(hit(&entry, &raw), Some(data.as_slice()));
        assert!(hit(&entry, &raw[..raw.len() - 1]).is_none());
        let mut other = raw.clone();
        other[0] ^= 1;
        assert!(hit(&entry, &other).is_none());
        out.push(0);
        decompress(&root, &raw, &mut out).unwrap();
        assert_eq!(out, data);
        let mut damaged = entry.clone();
        *damaged.last_mut().unwrap() ^= 1;
        // An oversized slot must miss even if its payload passes the checksum.
        let mut oversized = entry.clone();
        oversized.resize(MAX_ENTRY + 1, 0);
        let checksum = crc32fast::hash(&oversized[HEADER + raw.len()..]);
        oversized[4..HEADER].copy_from_slice(&checksum.to_le_bytes());
        for bad in [&damaged[..], &entry[..3], &oversized[..]] {
            fs::write(&path, bad).unwrap();
            out.clear();
            decompress(&root, &raw, &mut out).unwrap();
            assert_eq!(out, data);
            assert_eq!(fs::read(&path).unwrap(), entry);
        }
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn oversized_entries_and_missing_directories_do_not_block_replay() {
        let root = std::env::temp_dir().join(format!("monte-avro-large-{}", std::process::id()));
        let mut out = Vec::new();
        let raw = zstd::encode_all(&b"abc"[..], 1).unwrap();
        decompress(&root, &raw, &mut out).unwrap();
        assert_eq!(out, b"abc");
        fs::create_dir_all(&root).unwrap();
        let data = vec![42; MAX_ENTRY];
        let raw = zstd::encode_all(data.as_slice(), 1).unwrap();
        decompress(&root, &raw, &mut out).unwrap();
        assert_eq!(out, data);
        assert!(fs::read_dir(&root).unwrap().next().is_none());
        fs::remove_dir_all(root).unwrap();
    }
}
