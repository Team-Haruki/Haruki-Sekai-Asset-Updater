//! Rewrites a UnityFS bundle without its own compression.
//!
//! The game compresses every block of a bundle with LZ4, which leaves little
//! for a stronger compressor to find. A bundle with stored blocks is as valid
//! and compresses about a fifth better.

use std::fmt::Display;

const SIGNATURE: &[u8] = b"UnityFS\0";
const COMPRESSION_MASK: u32 = 0x3f;
/// The block table follows the data instead of the header.
const TABLE_AT_END: u32 = 0x80;
/// The data starts at a multiple of 16.
const DATA_IS_ALIGNED: u32 = 0x200;
/// From this version on the block table starts at a multiple of 16.
const ALIGNED_TABLE_VERSION: u32 = 7;
/// Hash of the uncompressed data and the number of blocks.
const TABLE_START: usize = 20;
const BLOCK_ROW: usize = 10;

#[derive(Debug, thiserror::Error)]
#[error("not a UnityFS bundle that can be unpacked: {0}")]
pub struct UnityFsError(String);

fn invalid(message: impl Display) -> UnityFsError {
    UnityFsError(message.to_string())
}

/// Reads big-endian fields one after another.
struct Reader<'a> {
    bytes: &'a [u8],
    position: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, length: usize) -> Result<&'a [u8], UnityFsError> {
        let end = self.position.checked_add(length);
        let bytes = end.and_then(|end| self.bytes.get(self.position..end));
        let bytes = bytes.ok_or_else(|| invalid("it ends too early"))?;
        self.position += length;
        Ok(bytes)
    }

    fn u16(&mut self) -> Result<u16, UnityFsError> {
        let bytes = self.take(2)?;
        Ok(u16::from_be_bytes([bytes[0], bytes[1]]))
    }

    fn u32(&mut self) -> Result<u32, UnityFsError> {
        let bytes = self.take(4)?;
        Ok(u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
    }

    fn length(&mut self) -> Result<usize, UnityFsError> {
        usize::try_from(self.u32()?).map_err(invalid)
    }

    fn skip_text(&mut self) -> Result<(), UnityFsError> {
        while self.take(1)? != [0] {}
        Ok(())
    }

    fn align(&mut self) {
        self.position = self.position.next_multiple_of(16);
    }
}

/// `limit` is what the whole bundle may still grow to.
fn unpacked(bytes: &[u8], size: usize, flags: u32, limit: usize) -> Result<Vec<u8>, UnityFsError> {
    if size > limit {
        return Err(invalid("it is too large"));
    }
    let data = match flags & COMPRESSION_MASK {
        0 => bytes.to_vec(),
        // LZ4 and LZ4HC have the same format.
        2 | 3 => lz4_flex::block::decompress(bytes, size).map_err(invalid)?,
        other => return Err(invalid(format!("compression {other}"))),
    };
    if data.len() == size {
        Ok(data)
    } else {
        Err(invalid("a block has another size than the table says"))
    }
}

/// Returns the bundle with every block and the block table stored. `max_size`
/// limits the result, since a small file can claim any size.
pub fn unpack_unity_fs(bundle: &[u8], max_size: usize) -> Result<Vec<u8>, UnityFsError> {
    let mut reader = Reader {
        bytes: bundle,
        position: 0,
    };
    if reader.take(SIGNATURE.len())? != SIGNATURE {
        return Err(invalid("another signature"));
    }
    let version = reader.u32()?;
    // The versions of the player and the engine.
    reader.skip_text()?;
    reader.skip_text()?;
    let names_end = reader.position;
    reader.take(8)?;
    let (packed_table, table_size) = (reader.length()?, reader.length()?);
    let flags = reader.u32()?;
    if version >= ALIGNED_TABLE_VERSION {
        reader.align();
    }
    let table = if flags & TABLE_AT_END == 0 {
        reader.take(packed_table)?
    } else {
        let start = bundle.len().checked_sub(packed_table);
        &bundle[start.ok_or_else(|| invalid("it ends too early"))?..]
    };
    let mut table = unpacked(table, table_size, flags, max_size)?;
    if flags & DATA_IS_ALIGNED != 0 {
        reader.align();
    }

    let mut rows = Reader {
        bytes: &table.clone(),
        position: TABLE_START - 4,
    };
    let count = rows.length()?;
    let mut data = Vec::new();
    for index in 0..count {
        let (size, packed_size) = (rows.length()?, rows.length()?);
        let block_flags = rows.u16()?;
        let block = reader.take(packed_size)?;
        let limit = max_size.saturating_sub(data.len());
        data.extend(unpacked(block, size, u32::from(block_flags), limit)?);
        // Now as long as before the compression, and not compressed.
        let row = TABLE_START + index * BLOCK_ROW;
        let stored = block_flags & !(COMPRESSION_MASK as u16);
        table.copy_within(row..row + 4, row + 4);
        table[row + 8..row + BLOCK_ROW].copy_from_slice(&stored.to_be_bytes());
    }

    let mut output = bundle[..names_end].to_vec();
    let size_at = output.len();
    let table_length = u32::try_from(table.len()).map_err(invalid)?;
    let flags = flags & !(COMPRESSION_MASK | TABLE_AT_END | DATA_IS_ALIGNED);
    output.extend([0; 8]);
    for field in [table_length, table_length, flags] {
        output.extend(field.to_be_bytes());
    }
    if version >= ALIGNED_TABLE_VERSION {
        output.resize(output.len().next_multiple_of(16), 0);
    }
    output.extend(table);
    output.extend(data);
    let total = output.len() as u64;
    output[size_at..size_at + 8].copy_from_slice(&total.to_be_bytes());
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;

    const LIMIT: usize = 1 << 20;

    /// A bundle with two LZ4 blocks and one stored one.
    fn bundle(version: u32, flags: u32) -> (Vec<u8>, Vec<u8>) {
        let blocks: [&[u8]; 3] = [&[7; 5000], b"stored", &[b"abcd".repeat(900)].concat()];
        let mut table = vec![1; 16];
        table.extend(3_u32.to_be_bytes());
        let mut data = Vec::new();
        for (index, block) in blocks.iter().enumerate() {
            let is_stored = index == 1;
            let packed = if is_stored {
                block.to_vec()
            } else {
                lz4_flex::block::compress(block)
            };
            table.extend((block.len() as u32).to_be_bytes());
            table.extend((packed.len() as u32).to_be_bytes());
            table.extend((if is_stored { 0x40_u16 } else { 0x43 }).to_be_bytes());
            data.extend(packed);
        }
        table.extend(b"the nodes");
        let packed_table = lz4_flex::block::compress(&table);

        let mut bytes = SIGNATURE.to_vec();
        bytes.extend(version.to_be_bytes());
        bytes.extend(b"5.x.x\x002022.3.21f1\0");
        bytes.extend([0; 8]);
        let flags = flags | 0x43;
        for field in [packed_table.len() as u32, table.len() as u32, flags] {
            bytes.extend(field.to_be_bytes());
        }
        if version >= ALIGNED_TABLE_VERSION {
            bytes.resize(bytes.len().next_multiple_of(16), 0);
        }
        if flags & TABLE_AT_END == 0 {
            bytes.extend(&packed_table);
        }
        if flags & DATA_IS_ALIGNED != 0 {
            bytes.resize(bytes.len().next_multiple_of(16), 0);
        }
        bytes.extend(data);
        if flags & TABLE_AT_END != 0 {
            bytes.extend(&packed_table);
        }
        (bytes, blocks.concat())
    }

    #[test]
    fn every_layout_is_stored_with_the_same_data() {
        for version in [6, 8] {
            for flags in [0, TABLE_AT_END, DATA_IS_ALIGNED] {
                let (packed, data) = bundle(version, flags);
                let stored = unpack_unity_fs(&packed, LIMIT).unwrap();
                assert!(stored.ends_with(&data), "{version} {flags:x}");
                let mut reader = Reader {
                    bytes: &stored,
                    position: SIGNATURE.len() + 4 + 6 + 12,
                };
                let size = reader.take(8).unwrap();
                assert_eq!(size, (stored.len() as u64).to_be_bytes());
                let table = reader.u32().unwrap();
                assert_eq!(reader.u32().unwrap(), table);
                assert_eq!(reader.u32().unwrap(), 0x40);
                // Already stored, so it stays as it is.
                assert_eq!(unpack_unity_fs(&stored, LIMIT).unwrap(), stored);
            }
        }
    }

    #[test]
    fn a_damaged_bundle_is_refused() {
        let (packed, data) = bundle(8, 0);
        let error = |bytes: &[u8], limit| unpack_unity_fs(bytes, limit).unwrap_err().to_string();
        assert!(error(b"UnityWeb\0\0\0\0", LIMIT).contains("signature"));
        for length in [4, 30, 60, packed.len() - 1] {
            assert!(error(&packed[..length], LIMIT).contains("not a UnityFS bundle"));
        }
        assert!(error(&packed, data.len() - 1).contains("too large"));
        let mut lzma = packed.clone();
        let flags = SIGNATURE.len() + 4 + 6 + 12 + 8 + 8 + 3;
        lzma[flags] = 0x41;
        assert!(error(&lzma, LIMIT).contains("compression 1"));
    }
}
