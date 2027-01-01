use std::fs::{self, OpenOptions};
use std::io::Write;
use std::time::{SystemTime, UNIX_EPOCH};

use quorum_kv::{KvStore, RaftCluster, Wal, WalRecord, crc32, wal::encode_frame};

fn main() {
    println!("=== quorum-kv demo (pure Rust std, zero external crates) ===");

    // 1. CRC32 IEEE 802.3 vector
    let checksum = crc32(b"123456789");
    println!("\n[1] CRC32(\"123456789\") = 0x{checksum:08X} (expected 0xCBF43926)");

    // 2. WAL torn-write tail recovery
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let wal_path = std::env::temp_dir().join(format!("quorum_kv_demo_{nanos}.wal"));
    {
        let (mut wal, _) = Wal::open(&wal_path).unwrap();
        wal.append(&WalRecord::Put {
            key: b"user:1".to_vec(),
            value: b"alice".to_vec(),
        })
        .unwrap();
        wal.append(&WalRecord::Put {
            key: b"user:2".to_vec(),
            value: b"bob".to_vec(),
        })
        .unwrap();
        wal.append(&WalRecord::Delete {
            key: b"user:1".to_vec(),
        })
        .unwrap();
    }
    let partial = encode_frame(&WalRecord::Put {
        key: b"user:3".to_vec(),
        value: b"charlie-partial".to_vec(),
    })
    .unwrap();
    let torn_len = partial.len() / 2;
    OpenOptions::new()
        .append(true)
        .open(&wal_path)
        .unwrap()
        .write_all(&partial[..torn_len])
        .unwrap();

    let (mut store, truncated) = KvStore::open_wal(&wal_path).unwrap();
    println!(
        "\n[2] WAL recovery: truncated {truncated} torn tail bytes; user:1={:?}, user:2={:?}",
        store.get(b"user:1").map(|b| String::from_utf8_lossy(b).into_owned()),
        store.get(b"user:2").map(|b| String::from_utf8_lossy(b).into_owned()),
    );

    // 3. SSTable flush, Bloom filter check, tombstone compaction
    let gen1 = store.flush().unwrap();
    store.put(b"user:2", b"bob-v2").unwrap();
    store.put(b"user:4", b"dana").unwrap();
    let gen2 = store.flush().unwrap();
    let before_count = store.sstable_count();
    let before_entries: usize = store.sstables().iter().map(|t| t.len()).sum();
    let bloom_skip = !store.sstables()[0].may_contain(b"user:999");
    let range: Vec<(String, String)> = store
        .range(b"user:0", b"user:9")
        .into_iter()
        .map(|(k, v)| (String::from_utf8(k).unwrap(), String::from_utf8(v).unwrap()))
        .collect();
    let dropped = store.compact();
    let after_entries: usize = store.sstables().iter().map(|t| t.len()).sum();
    println!(
        "\n[3] LSM/SSTable: flushed gen {gen1} & gen {gen2}; bloom_skip(user:999)={bloom_skip}; range={range:?}"
    );
    println!(
        "    compaction: {before_count} SSTables ({before_entries} entries) -> {} SSTable ({after_entries} entries), dropped {dropped} obsolete tombstone(s)",
        store.sstable_count()
    );
    drop(store);
    let _ = fs::remove_file(&wal_path);

    // 4. Deterministic 3-node Raft partition & heal
    let seed = 42u64;
    let mut cluster = RaftCluster::new(seed);
    let l1 = cluster.wait_for_leader(30).unwrap();
    let t1 = cluster.nodes()[l1].current_term;
    let i1 = cluster.propose("PUT user:2=bob-v2").unwrap();
    let i2 = cluster.propose("PUT user:4=dana").unwrap();
    println!(
        "\n[4] Raft (seed={seed}): leader=node-{l1} term={t1}, committed indices [{i1}, {i2}]"
    );

    cluster.isolate(l1);
    let stale = cluster.propose("PUT stale=uncommitted");
    println!("    isolated node-{l1}: write to stale leader -> {}", stale.unwrap_err());

    let l2 = (0..30)
        .find_map(|_| {
            cluster.tick();
            let id = cluster.leader()?;
            (id != l1 && cluster.nodes()[id].current_term > t1).then_some(id)
        })
        .unwrap();
    let t2 = cluster.nodes()[l2].current_term;
    let i3 = cluster.propose("PUT user:5=eve").unwrap();
    println!(
        "    majority failover: new leader=node-{l2} term={t2}, committed index {i3}"
    );

    cluster.heal();
    cluster.run_ticks(15);
    cluster.check_invariants().unwrap();
    let log_lens: Vec<usize> = cluster.nodes().iter().map(|n| n.log.len()).collect();
    let commits: Vec<usize> = cluster.nodes().iter().map(|n| n.commit_index).collect();
    println!(
        "    healed: log_lens={log_lens:?}, commit_indices={commits:?}, leader_history={:?}, invariants=OK",
        cluster.leader_history()
    );
}
