use std::fmt;
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::crc32;

const OP_PUT: u8 = 1;
const OP_DELETE: u8 = 2;
const HEADER_LEN: usize = 8; // len (u32) + crc32 (u32)
const FIXED_PAYLOAD_LEN: usize = 9; // op (u8) + klen (u32) + vlen (u32)

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WalRecord {
    Put { key: Vec<u8>, value: Vec<u8> },
    Delete { key: Vec<u8> },
}

#[derive(Debug)]
pub enum WalError {
    Io(io::Error),
    MidLogCorruption { offset: usize, reason: &'static str },
    RecordTooLarge(usize),
}

impl fmt::Display for WalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "WAL I/O error: {e}"),
            Self::MidLogCorruption { offset, reason } => {
                write!(f, "WAL mid-log corruption at byte {offset}: {reason}")
            }
            Self::RecordTooLarge(n) => write!(f, "WAL record exceeds u32 length: {n} bytes"),
        }
    }
}

impl std::error::Error for WalError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<io::Error> for WalError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplayResult {
    pub records: Vec<WalRecord>,
    pub valid_len: usize,
    pub truncated_bytes: usize,
}

/// Append-only CRC32-framed WAL:
/// `[len: u32 LE][crc32: u32 LE][op: u8 (1=Put,2=Delete)][klen: u32 LE][vlen: u32 LE][key][val]`
pub struct Wal {
    path: PathBuf,
    file: File,
}

impl Wal {
    pub fn open(path: impl AsRef<Path>) -> Result<(Self, ReplayResult), WalError> {
        let path = path.as_ref().to_path_buf();
        let mut file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&path)?;

        let mut buf = Vec::new();
        file.read_to_end(&mut buf)?;

        let replay = Self::replay_bytes(&buf)?;
        if replay.truncated_bytes > 0 {
            file.set_len(replay.valid_len as u64)?;
            file.sync_data()?;
        }
        file.seek(SeekFrom::End(0))?;

        Ok((Self { path, file }, replay))
    }

    pub fn append(&mut self, record: &WalRecord) -> Result<(), WalError> {
        let frame = encode_frame(record)?;
        self.file.write_all(&frame)?;
        self.file.sync_data()?;
        Ok(())
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Replays frames from raw bytes. A partial or corrupted final frame is treated
    /// as a torn tail and truncated back to `valid_len`; corruption before EOF errors.
    pub fn replay_bytes(buf: &[u8]) -> Result<ReplayResult, WalError> {
        let mut records = Vec::new();
        let mut offset = 0usize;

        while offset < buf.len() {
            let remaining = buf.len() - offset;
            if remaining < HEADER_LEN {
                return Ok(ReplayResult {
                    records,
                    valid_len: offset,
                    truncated_bytes: remaining,
                });
            }

            let len = u32::from_le_bytes(buf[offset..offset + 4].try_into().unwrap()) as usize;
            let expected_crc = u32::from_le_bytes(buf[offset + 4..offset + 8].try_into().unwrap());

            let Some(payload_end) = offset
                .checked_add(HEADER_LEN)
                .and_then(|start| start.checked_add(len))
            else {
                return Ok(ReplayResult {
                    records,
                    valid_len: offset,
                    truncated_bytes: remaining,
                });
            };

            if payload_end > buf.len() {
                return Ok(ReplayResult {
                    records,
                    valid_len: offset,
                    truncated_bytes: remaining,
                });
            }

            let is_tail = payload_end == buf.len();
            let payload = &buf[offset + HEADER_LEN..payload_end];

            if crc32(payload) != expected_crc {
                if is_tail {
                    return Ok(ReplayResult {
                        records,
                        valid_len: offset,
                        truncated_bytes: remaining,
                    });
                }
                return Err(WalError::MidLogCorruption {
                    offset,
                    reason: "crc32 mismatch",
                });
            }

            match decode_payload(payload) {
                Ok(rec) => {
                    records.push(rec);
                    offset = payload_end;
                }
                Err(reason) => {
                    if is_tail {
                        return Ok(ReplayResult {
                            records,
                            valid_len: offset,
                            truncated_bytes: remaining,
                        });
                    }
                    return Err(WalError::MidLogCorruption { offset, reason });
                }
            }
        }

        Ok(ReplayResult {
            records,
            valid_len: offset,
            truncated_bytes: 0,
        })
    }
}

pub fn encode_frame(record: &WalRecord) -> Result<Vec<u8>, WalError> {
    let (op, key, val) = match record {
        WalRecord::Put { key, value } => (OP_PUT, key.as_slice(), value.as_slice()),
        WalRecord::Delete { key } => (OP_DELETE, key.as_slice(), &[][..]),
    };

    let payload_len = FIXED_PAYLOAD_LEN
        .checked_add(key.len())
        .and_then(|n| n.checked_add(val.len()))
        .ok_or(WalError::RecordTooLarge(usize::MAX))?;

    let len_u32 = u32::try_from(payload_len).map_err(|_| WalError::RecordTooLarge(payload_len))?;
    let klen_u32 = u32::try_from(key.len()).map_err(|_| WalError::RecordTooLarge(key.len()))?;
    let vlen_u32 = u32::try_from(val.len()).map_err(|_| WalError::RecordTooLarge(val.len()))?;

    let mut frame = Vec::with_capacity(HEADER_LEN + payload_len);
    frame.extend_from_slice(&len_u32.to_le_bytes());
    frame.extend_from_slice(&0u32.to_le_bytes()); // crc placeholder
    frame.push(op);
    frame.extend_from_slice(&klen_u32.to_le_bytes());
    frame.extend_from_slice(&vlen_u32.to_le_bytes());
    frame.extend_from_slice(key);
    frame.extend_from_slice(val);

    let checksum = crc32(&frame[HEADER_LEN..]);
    frame[4..8].copy_from_slice(&checksum.to_le_bytes());
    Ok(frame)
}

fn decode_payload(payload: &[u8]) -> Result<WalRecord, &'static str> {
    if payload.len() < FIXED_PAYLOAD_LEN {
        return Err("payload shorter than fixed header");
    }
    let op = payload[0];
    let klen = u32::from_le_bytes(payload[1..5].try_into().unwrap()) as usize;
    let vlen = u32::from_le_bytes(payload[5..9].try_into().unwrap()) as usize;

    let expected = FIXED_PAYLOAD_LEN
        .checked_add(klen)
        .and_then(|n| n.checked_add(vlen))
        .ok_or("key/value length overflow")?;
    if expected != payload.len() {
        return Err("payload length does not match klen + vlen");
    }

    let key = payload[9..9 + klen].to_vec();
    let val = &payload[9 + klen..];
    match op {
        OP_PUT => Ok(WalRecord::Put {
            key,
            value: val.to_vec(),
        }),
        OP_DELETE if vlen == 0 => Ok(WalRecord::Delete { key }),
        OP_DELETE => Err("delete record has non-zero value length"),
        _ => Err("unknown op code"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn temp_wal_path(tag: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("quorum_kv_{tag}_{}_{nanos}.wal", std::process::id()))
    }

    #[test]
    fn wal_round_trip_and_torn_tail_truncation() {
        let path = temp_wal_path("torn");
        let _ = fs::remove_file(&path);

        let r1 = WalRecord::Put {
            key: b"alpha".to_vec(),
            value: b"one".to_vec(),
        };
        let r2 = WalRecord::Delete {
            key: b"alpha".to_vec(),
        };

        let (mut wal, replay) = Wal::open(&path).unwrap();
        assert!(replay.records.is_empty());
        wal.append(&r1).unwrap();
        wal.append(&r2).unwrap();
        drop(wal);

        // Append half of a third frame to simulate a crash mid-write.
        let r3 = WalRecord::Put {
            key: b"beta".to_vec(),
            value: b"two-partial".to_vec(),
        };
        let torn = encode_frame(&r3).unwrap();
        let mut f = OpenOptions::new().append(true).open(&path).unwrap();
        f.write_all(&torn[..torn.len() / 2]).unwrap();
        drop(f);

        let (_wal, replay) = Wal::open(&path).unwrap();
        assert_eq!(replay.records, vec![r1.clone(), r2.clone()]);
        assert_eq!(replay.truncated_bytes, torn.len() / 2);

        // File must be physically truncated so subsequent reopen is clean.
        let (_wal, replay2) = Wal::open(&path).unwrap();
        assert_eq!(replay2.records, vec![r1, r2]);
        assert_eq!(replay2.truncated_bytes, 0);

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn wal_crc_bit_flip_tail_vs_mid_log() {
        let r1 = WalRecord::Put {
            key: b"k1".to_vec(),
            value: b"v1".to_vec(),
        };
        let r2 = WalRecord::Put {
            key: b"k2".to_vec(),
            value: b"v2".to_vec(),
        };
        let mut buf = encode_frame(&r1).unwrap();
        let f1_len = buf.len();
        buf.extend_from_slice(&encode_frame(&r2).unwrap());

        // Flip a bit in the tail frame -> cleanly truncated back to r1.
        let mut tail_corrupt = buf.clone();
        *tail_corrupt.last_mut().unwrap() ^= 0x01;
        let res = Wal::replay_bytes(&tail_corrupt).unwrap();
        assert_eq!(res.records, vec![r1.clone()]);
        assert_eq!(res.valid_len, f1_len);
        assert_eq!(res.truncated_bytes, buf.len() - f1_len);

        // Flip a bit in the first frame -> explicit mid-log corruption error.
        let mut mid_corrupt = buf;
        mid_corrupt[f1_len - 1] ^= 0x80;
        let err = Wal::replay_bytes(&mid_corrupt).unwrap_err();
        assert!(matches!(err, WalError::MidLogCorruption { offset: 0, .. }));
    }
}
