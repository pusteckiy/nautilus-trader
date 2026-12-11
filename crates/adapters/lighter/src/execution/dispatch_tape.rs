use std::{
    env,
    fs::OpenOptions,
    io::{self, BufWriter, Write},
    sync::{
        Arc, OnceLock,
        atomic::{AtomicU64, Ordering},
        mpsc::{self, Receiver, RecvTimeoutError, SyncSender},
    },
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

const CAPACITY: usize = 4096;
const FLUSH_INTERVAL: Duration = Duration::from_secs(1);
const HASH_HEX_LEN: usize = 80;
static TAPE: OnceLock<io::Result<Option<Tape>>> = OnceLock::new();

struct Tape {
    records: SyncSender<Sample>,
    dropped: Arc<AtomicU64>,
}

impl Tape {
    fn try_record(&self, sample: Sample) {
        if self.records.try_send(sample).is_err() {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }
}

pub(super) fn initialize() -> Result<(), &'static io::Error> {
    TAPE.get_or_init(|| {
        let Some(path) = env::var_os("NAUTILUS_LIGHTER_DISPATCH_TAPE") else {
            return Ok(None);
        };
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        let file = options.open(path)?;
        let (records, receiver) = mpsc::sync_channel(CAPACITY);
        let dropped = Arc::new(AtomicU64::new(0));
        let writer_dropped = Arc::clone(&dropped);
        thread::Builder::new()
            .name("lighter-dispatch-tape".into())
            .spawn(move || {
                let mut writer = BufWriter::with_capacity(65_536, file);
                if let Err(error) = write_tape(&mut writer, receiver, &writer_dropped) {
                    eprintln!("Lighter dispatch telemetry stopped: {error}");
                }
            })?;
        Ok(Some(Tape { records, dropped }))
    })
    .as_ref()
    .map(|_| ())
}

fn tape() -> Option<&'static Tape> {
    TAPE.get()?.as_ref().ok()?.as_ref()
}

pub(super) fn now_ns() -> u64 {
    if tape().is_none() {
        return 0;
    }
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |time| time.as_nanos() as u64)
}

#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Signing {
    pub(super) started_ns: u64,
    pub(super) prepared_ns: u64,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct TxKey {
    tx_type: u8,
    connection_epoch: u64,
    nonce: i64,
    hash: [u8; HASH_HEX_LEN],
}

impl TxKey {
    pub(super) fn new(tx_type: u8, connection_epoch: u64, nonce: i64, hash: &str) -> Option<Self> {
        tape()?;
        Some(Self {
            tx_type,
            connection_epoch,
            nonce,
            hash: hash.as_bytes().try_into().ok()?,
        })
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Dispatch {
    pub(super) polled_ns: u64,
    pub(super) nonce_ready_ns: u64,
    pub(super) quota_ready_ns: u64,
    pub(super) ws_call_ns: u64,
    // The adapter observes the local writer's result after the channel hops back.
    pub(super) ws_return_ns: u64,
}

impl Dispatch {
    pub(super) fn record(self, key: Option<TxKey>, signing: Signing, local_write_ok: bool) {
        if let (Some(tape), Some(key)) = (tape(), key) {
            tape.try_record(Sample {
                key,
                signing,
                dispatch: self,
                local_write_ok,
            });
        }
    }
}

struct Sample {
    key: TxKey,
    signing: Signing,
    dispatch: Dispatch,
    local_write_ok: bool,
}

fn write_sample(writer: &mut impl Write, sample: Sample) -> io::Result<()> {
    let Sample {
        key:
            TxKey {
                tx_type,
                connection_epoch,
                nonce,
                hash,
            },
        signing: Signing {
            started_ns,
            prepared_ns,
        },
        dispatch:
            Dispatch {
                polled_ns,
                nonce_ready_ns,
                quota_ready_ns,
                ws_call_ns,
                ws_return_ns,
            },
        local_write_ok,
    } = sample;
    let hash = std::str::from_utf8(&hash).expect("transaction hash is hex");
    let local_write_ok = u8::from(local_write_ok);
    writeln!(
        writer,
        "{tx_type},{connection_epoch},{hash},{nonce},{started_ns},{prepared_ns},{polled_ns},{nonce_ready_ns},{quota_ready_ns},{ws_call_ns},{ws_return_ns},{local_write_ok},",
    )
}

fn write_tape(
    writer: &mut impl Write,
    receiver: Receiver<Sample>,
    dropped: &AtomicU64,
) -> io::Result<()> {
    writeln!(
        writer,
        "tx_type,connection_epoch,tx_hash,nonce,prepare_start_ns,prepared_ns,send_polled_ns,nonce_ready_ns,quota_ready_ns,ws_call_ns,ws_return_ns,local_write_ok,dropped_total"
    )?;
    let mut next_flush = Instant::now() + FLUSH_INTERVAL;
    let mut last_dropped = 0;
    loop {
        let disconnected =
            match receiver.recv_timeout(next_flush.saturating_duration_since(Instant::now())) {
                Ok(sample) => {
                    write_sample(writer, sample)?;
                    false
                }
                Err(error) => error == RecvTimeoutError::Disconnected,
            };
        let now = Instant::now();
        if disconnected || now >= next_flush {
            let drops = dropped.load(Ordering::Relaxed);
            if drops != last_dropped {
                writeln!(writer, "dropped,,,,,,,,,,,,{drops}")?;
                last_dropped = drops;
            }
            writer.flush()?;
            next_flush = now + FLUSH_INTERVAL;
        }
        if disconnected {
            return Ok(());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Sample {
        Sample {
            key: TxKey {
                tx_type: 14,
                connection_epoch: 2,
                nonce: 3,
                hash: [b'a'; HASH_HEX_LEN],
            },
            signing: Signing {
                started_ns: 4,
                prepared_ns: 5,
            },
            dispatch: Dispatch {
                polled_ns: 6,
                nonce_ready_ns: 7,
                quota_ready_ns: 8,
                ws_call_ns: 9,
                ws_return_ns: 10,
            },
            local_write_ok: true,
        }
    }

    #[test]
    fn csv_preserves_local_boundaries_and_loss_count() {
        let (sender, receiver) = mpsc::sync_channel(1);
        let dropped = Arc::new(AtomicU64::new(0));
        let tape = Tape {
            records: sender,
            dropped: Arc::clone(&dropped),
        };
        tape.try_record(sample());
        tape.try_record(sample());
        tape.try_record(sample());
        drop(tape);
        let mut output = Vec::new();
        write_tape(&mut output, receiver, &dropped).unwrap();
        let output = String::from_utf8(output).unwrap();
        let rows: Vec<_> = output.lines().collect();
        assert_eq!(rows.len(), 3);
        assert!(rows.iter().all(|row| row.split(',').count() == 13));
        assert_eq!(
            rows[1],
            format!("14,2,{},3,4,5,6,7,8,9,10,1,", "a".repeat(80))
        );
        assert_eq!(rows[2].rsplit(',').next(), Some("2"));
    }
}
