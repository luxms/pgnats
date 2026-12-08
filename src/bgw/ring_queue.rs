use pgrx::PGRXSharedMemory;

pub(crate) const HEADER_SIZE: usize = size_of::<usize>();

/// Errors surfaced by the allocation-free receive path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RingError {
    /// The framed length exceeds the maximum payload size, or the read/write
    /// pointers are inconsistent with the buffered data.
    Corrupt,
    /// The caller-provided output buffer is too small for the message.
    TooSmall,
}

#[repr(C)]
pub struct RingQueue<const CAPACITY: usize> {
    read: usize,
    write: usize,
    is_full: bool,
    buffer: [u8; CAPACITY],
}

impl<const CAPACITY: usize> RingQueue<CAPACITY> {
    pub const fn new() -> Self {
        Self {
            read: 0,
            write: 0,
            is_full: false,
            buffer: [0; CAPACITY],
        }
    }
}

impl<const CAPACITY: usize> Default for RingQueue<CAPACITY> {
    fn default() -> Self {
        Self {
            read: 0,
            write: 0,
            is_full: false,
            buffer: [0; CAPACITY],
        }
    }
}

impl<const CAPACITY: usize> RingQueue<CAPACITY> {
    #[allow(clippy::result_unit_err)]
    // Implementation must be well-tested
    #[allow(clippy::indexing_slicing)]
    pub fn try_send(&mut self, msg: &[u8]) -> Result<(), ()> {
        if self.is_full {
            return Err(());
        }

        let msg_len = msg.len();
        if CAPACITY < HEADER_SIZE || msg_len > (CAPACITY - HEADER_SIZE) {
            return Err(());
        }

        // | |<--------total len-------->|<----------free---------->|        |
        // │ |<---header--->|<---data--->|<----------free---------->|        │
        // | read                        write                      capacity |
        let total_len = HEADER_SIZE + msg_len;
        let read = self.read;
        let write = self.write;

        if write >= read {
            // │ |<---data--->|<-------free------>|        │
            // | read         write               capacity |

            let free = CAPACITY - (write - read);
            if free < total_len {
                return Err(());
            }

            let header = write + HEADER_SIZE;
            let header_data = msg_len.to_le_bytes();

            let end_space = CAPACITY - write;
            if end_space >= HEADER_SIZE {
                self.buffer[write..header].copy_from_slice(&header_data);
            } else {
                // wrap header
                self.buffer[write..].copy_from_slice(&header_data[..end_space]);
                self.buffer[..HEADER_SIZE - end_space].copy_from_slice(&header_data[end_space..]);
            }

            let header = header % CAPACITY;
            let end_space = CAPACITY - header;
            if end_space >= msg_len {
                self.buffer[header..header + msg_len].copy_from_slice(msg);
            } else {
                // wrap data
                self.buffer[header..].copy_from_slice(&msg[..end_space]);
                self.buffer[..msg_len - end_space].copy_from_slice(&msg[end_space..]);
            }
        } else {
            // │ |<---data--->|<---free--->|<---data--->|        │
            // |              write        read         capacity |

            let free = read - write;
            if free < total_len {
                return Err(());
            }

            // continuous memory
            let header = write + HEADER_SIZE;
            let header_data = msg_len.to_le_bytes();

            self.buffer[write..header].copy_from_slice(&header_data);
            self.buffer[header..header + msg.len()].copy_from_slice(msg);
        }

        self.write = (write + total_len) % CAPACITY;
        self.is_full = self.write == self.read;

        Ok(())
    }

    // Implementation must be well-tested
    #[allow(clippy::indexing_slicing)]
    pub fn try_recv(&mut self) -> Option<Vec<u8>> {
        let read = self.read;
        let write = self.write;
        let header = read + HEADER_SIZE;

        if read == write && !self.is_full {
            return None;
        }

        if write > read {
            let mut len_bytes = [0u8; HEADER_SIZE];
            len_bytes.copy_from_slice(&self.buffer[read..header]);
            let msg_len = usize::from_le_bytes(len_bytes);

            if !self.is_full && write - read < HEADER_SIZE + msg_len {
                // corrupted data?
                return None;
            }

            // continuous memory
            let mut msg = vec![0u8; msg_len];
            msg.copy_from_slice(&self.buffer[header..header + msg_len]);

            self.read = (header + msg_len) % CAPACITY;
            self.is_full = false;

            Some(msg)
        } else {
            let mut len_bytes = [0u8; HEADER_SIZE];
            let end_space = CAPACITY - read;

            if HEADER_SIZE <= end_space {
                len_bytes.copy_from_slice(&self.buffer[read..header]);
            } else {
                // read wrapped header
                len_bytes[..end_space].copy_from_slice(&self.buffer[read..]);
                len_bytes[end_space..].copy_from_slice(&self.buffer[..HEADER_SIZE - end_space]);
            }

            let msg_len = usize::from_le_bytes(len_bytes);

            if !self.is_full && CAPACITY - (read - write) < HEADER_SIZE + msg_len {
                // courrupted data?
                return None;
            }

            let header = header % CAPACITY;
            let mut msg = vec![0u8; msg_len];
            let end_space = CAPACITY - header;
            if msg_len <= end_space {
                msg.copy_from_slice(&self.buffer[header..header + msg_len]);
            } else {
                // read wrapped data
                msg[..end_space].copy_from_slice(&self.buffer[header..]);
                msg[end_space..].copy_from_slice(&self.buffer[..msg_len - end_space]);
            }

            self.read = (read + HEADER_SIZE + msg_len) % CAPACITY;
            self.is_full = false;

            Some(msg)
        }
    }

    /// Bounded, allocation-free receive.
    ///
    /// Validates the framed length and the read/write bounds *before* copying,
    /// then copies the payload into `out`. Returns `Ok(None)` when the queue is
    /// empty, `Err(RingError::Corrupt)` when the header is invalid, and
    /// `Err(RingError::TooSmall)` when `out` cannot hold the message.
    ///
    /// On a corrupt header the read/write cursors are left untouched so the
    /// caller can decide how to recover (e.g. [`RingQueue::clear`]).
    // Implementation must be well-tested
    #[allow(clippy::indexing_slicing)]
    pub fn try_recv_into(&mut self, out: &mut [u8]) -> Result<Option<usize>, RingError> {
        let read = self.read;
        let write = self.write;

        // Empty when the cursors coincide and the ring is not full.
        if read == write && !self.is_full {
            return Ok(None);
        }

        // A valid framed length can never exceed the payload area. Guard the
        // subtraction so a too-small CAPACITY does not underflow.
        if CAPACITY < HEADER_SIZE {
            return Err(RingError::Corrupt);
        }

        // Read the length word, handling a header that wraps the ring end.
        let mut len_bytes = [0u8; HEADER_SIZE];
        let end_space = CAPACITY - read;
        if end_space >= HEADER_SIZE {
            len_bytes.copy_from_slice(&self.buffer[read..read + HEADER_SIZE]);
        } else {
            len_bytes[..end_space].copy_from_slice(&self.buffer[read..]);
            len_bytes[end_space..].copy_from_slice(&self.buffer[..HEADER_SIZE - end_space]);
        }

        let msg_len = usize::from_le_bytes(len_bytes);

        // Reject a length that cannot fit in the payload area.
        if msg_len > CAPACITY - HEADER_SIZE {
            return Err(RingError::Corrupt);
        }

        let total_len = HEADER_SIZE + msg_len;

        // Bytes currently buffered. When full, the whole ring is occupied.
        let available = if self.is_full {
            CAPACITY
        } else if write >= read {
            write - read
        } else {
            CAPACITY - read + write
        };

        // The framed record must be fully present, otherwise the header (or the
        // read/write cursors) are inconsistent with the buffered data.
        if total_len > available {
            return Err(RingError::Corrupt);
        }

        if msg_len > out.len() {
            return Err(RingError::TooSmall);
        }

        // Copy the payload, handling a payload that wraps the ring end.
        let data = (read + HEADER_SIZE) % CAPACITY;
        let end_space = CAPACITY - data;
        if end_space >= msg_len {
            out[..msg_len].copy_from_slice(&self.buffer[data..data + msg_len]);
        } else {
            out[..end_space].copy_from_slice(&self.buffer[data..]);
            out[end_space..msg_len].copy_from_slice(&self.buffer[..msg_len - end_space]);
        }

        self.read = (read + total_len) % CAPACITY;
        self.is_full = false;

        Ok(Some(msg_len))
    }

    /// Discard all buffered data by resetting the cursors to an empty state.
    ///
    /// This is the recovery action for an unrecoverably corrupt header: the
    /// framing is broken, so message boundaries cannot be found again without
    /// starting over.
    pub fn clear(&mut self) {
        self.read = 0;
        self.write = 0;
        self.is_full = false;
    }
}

#[cfg(test)]
impl<const CAPACITY: usize> RingQueue<CAPACITY> {
    /// Test-only: access the raw ring buffer to craft corrupt frames.
    pub(crate) fn debug_buffer_mut(&mut self) -> &mut [u8; CAPACITY] {
        &mut self.buffer
    }

    /// Test-only: read the current read cursor.
    pub(crate) fn debug_read(&self) -> usize {
        self.read
    }
}

// SAFETY:
// `RingQueue` contains only plain data (no pointers, references, or Drop types),
// has a stable memory layout, and does not rely on Rust-managed ownership,
// making it safe to place inside Postgres shared memory.
unsafe impl<const CAPACITY: usize> PGRXSharedMemory for RingQueue<CAPACITY> {}

#[cfg(test)]
mod tests {
    use super::*;

    const TEST_CAPACITY: usize = 64;

    #[test]
    fn test_full_record_at_every_ring_offset() {
        for offset in 0..TEST_CAPACITY {
            let mut queue = RingQueue::<TEST_CAPACITY>::default();
            // Advancing by HEADER_SIZE + 1 visits every offset of this ring.
            for _ in 0..offset {
                queue.try_send(&[1]).unwrap();
                assert_eq!(queue.try_recv(), Some(vec![1]));
            }
            let payload = vec![42; TEST_CAPACITY - HEADER_SIZE];
            queue.try_send(&payload).unwrap();
            assert!(queue.try_send(&[]).is_err());
            assert_eq!(queue.try_recv(), Some(payload));
            assert_eq!(queue.try_recv(), None);
            queue.try_send(&[7]).unwrap();
            assert_eq!(queue.try_recv(), Some(vec![7]));
        }
    }

    #[test]
    fn test_small_capacities_reject_without_panicking() {
        assert!(RingQueue::<0>::default().try_send(&[]).is_err());
        assert!(RingQueue::<{ HEADER_SIZE - 1 }>::default()
            .try_send(&[])
            .is_err());
        let mut queue = RingQueue::<HEADER_SIZE>::default();
        queue.try_send(&[]).unwrap();
        assert_eq!(queue.try_recv(), Some(vec![]));
        assert_eq!(queue.try_recv(), None);
    }

    #[test]
    fn test_send_and_recv_single_message() {
        let mut queue = RingQueue::<TEST_CAPACITY>::default();
        let msg = b"hello world";
        assert!(queue.try_send(msg).is_ok());
        assert_eq!(queue.try_recv().unwrap(), msg.as_slice());
        assert!(queue.try_recv().is_none());
    }

    #[test]
    fn test_queue_full() {
        let mut queue = RingQueue::<TEST_CAPACITY>::default();
        let msg = [1u8; 10];
        let mut count = 0;
        while queue.try_send(&msg).is_ok() {
            count += 1;
        }
        assert_eq!(count, TEST_CAPACITY / (10 + HEADER_SIZE));
        assert!(queue.try_send(&msg).is_err());
        assert!(queue.try_recv().is_some());
        assert!(queue.try_send(&msg).is_ok());
    }

    #[test]
    fn test_empty_queue() {
        let mut queue = RingQueue::<TEST_CAPACITY>::default();
        assert!(queue.try_recv().is_none());
    }

    #[test]
    fn test_wrap_around() {
        let mut queue = RingQueue::<TEST_CAPACITY>::default();
        let msg1 = [1u8; 20];
        let msg2 = [2u8; 20];
        let msg3 = [3u8; 20];

        assert!(queue.try_send(&msg1).is_ok());
        assert!(queue.try_send(&msg2).is_ok());

        assert_eq!(queue.try_recv().unwrap(), msg1);

        assert!(queue.try_send(&msg3).is_ok());

        assert_eq!(queue.try_recv().unwrap(), msg2);
        assert_eq!(queue.try_recv().unwrap(), msg3);
        assert!(queue.try_recv().is_none());
    }

    #[test]
    fn test_variable_message_sizes() {
        let mut queue = RingQueue::<TEST_CAPACITY>::default();
        let msg1 = [1u8; 5];
        let msg2 = [2u8; 10];
        let msg3 = [3u8; 15];
        assert!(queue.try_send(&msg1).is_ok());
        assert!(queue.try_send(&msg2).is_ok());
        assert!(queue.try_send(&msg3).is_ok());
        assert_eq!(queue.try_recv().unwrap(), msg1);
        assert_eq!(queue.try_recv().unwrap(), msg2);
        assert_eq!(queue.try_recv().unwrap(), msg3);
        assert!(queue.try_recv().is_none());
    }

    #[test]
    fn test_capacity_overflow_and_recovery() {
        let mut queue = RingQueue::<TEST_CAPACITY>::default();

        let msg = [42u8; 10];
        let max_msgs = TEST_CAPACITY / (HEADER_SIZE + msg.len());
        let mut sent = 0;
        while queue.try_send(&msg).is_ok() {
            sent += 1;
        }
        assert!(
            sent == max_msgs || sent == max_msgs - 1,
            "Sent: {} (expected ~{})",
            sent,
            max_msgs
        );
        assert!(queue.try_send(&msg).is_err());
        assert!(queue.try_recv().is_some());
        assert!(queue.try_send(&msg).is_ok());
    }

    #[test]
    fn test_wrap_around_capacity() {
        let mut queue = RingQueue::<TEST_CAPACITY>::default();
        let msg = [7u8; 10];
        let max_msgs = TEST_CAPACITY / (HEADER_SIZE + msg.len());

        for _ in 0..3 {
            let mut sent = 0;
            while queue.try_send(&msg).is_ok() {
                sent += 1;
            }
            assert!(sent == max_msgs || sent == max_msgs - 1);
            let mut recvd = 0;
            while queue.try_recv().is_some() {
                recvd += 1;
            }
            assert_eq!(sent, recvd);
        }

        assert!(queue.try_send(&msg).is_ok());
        assert_eq!(queue.try_recv().unwrap(), msg);
    }

    #[test]
    fn test_fill_queue_exactly_and_recv_all() {
        const COUNT: usize = 4;
        let mut queue = RingQueue::<{ 2 * HEADER_SIZE * COUNT }>::default();
        let msg = [0xABu8; HEADER_SIZE];
        let max_msgs = 2 * HEADER_SIZE * COUNT / (HEADER_SIZE + msg.len());
        let mut sent = 0;
        for _ in 0..max_msgs {
            assert!(queue.try_send(&msg).is_ok());
            sent += 1;
        }
        assert_eq!(sent, COUNT);
        assert!(queue.try_send(&msg).is_err());
        for _ in 0..sent {
            assert_eq!(queue.try_recv().unwrap(), msg);
        }
        assert!(queue.try_recv().is_none());
    }

    #[test]
    fn test_message_split_across_wrap() {
        const BUF_SIZE: usize = HEADER_SIZE + 2 + HEADER_SIZE / 2;
        let mut queue = RingQueue::<BUF_SIZE>::default();
        let msg1 = [0x11u8; 2];
        let msg2 = [0x22u8; 2];

        assert!(queue.try_send(&msg1).is_ok());
        assert_eq!(queue.try_recv().unwrap(), msg1);
        assert!(queue.try_send(&msg2).is_ok());
        assert_eq!(queue.try_recv().unwrap(), msg2);
        assert!(queue.try_recv().is_none());
    }

    #[test]
    fn test_try_recv_into_empty() {
        let mut queue = RingQueue::<TEST_CAPACITY>::default();
        let mut out = [0u8; TEST_CAPACITY];
        assert_eq!(queue.try_recv_into(&mut out), Ok(None));
    }

    #[test]
    fn test_try_recv_into_roundtrip() {
        let mut queue = RingQueue::<TEST_CAPACITY>::default();
        let msg1 = b"hello";
        let msg2 = b"world with a longer payload";

        assert!(queue.try_send(msg1).is_ok());
        assert!(queue.try_send(msg2).is_ok());

        let mut out = [0u8; TEST_CAPACITY];
        assert_eq!(queue.try_recv_into(&mut out).unwrap(), Some(msg1.len()));
        assert_eq!(&out[..msg1.len()], msg1);
        assert_eq!(queue.try_recv_into(&mut out).unwrap(), Some(msg2.len()));
        assert_eq!(&out[..msg2.len()], msg2);
        assert_eq!(queue.try_recv_into(&mut out), Ok(None));
    }

    #[test]
    fn test_try_recv_into_corrupt_header() {
        let mut queue = RingQueue::<TEST_CAPACITY>::default();
        assert!(queue.try_send(&[1, 2, 3]).is_ok());

        // Overwrite the length word with a value larger than the payload area.
        let bogus = TEST_CAPACITY.to_le_bytes();
        queue.debug_buffer_mut()[0..HEADER_SIZE].copy_from_slice(&bogus);

        let mut out = [0u8; TEST_CAPACITY];
        assert_eq!(queue.try_recv_into(&mut out), Err(RingError::Corrupt));

        // The cursors are left untouched so the caller can reset.
        assert_eq!(queue.debug_read(), 0);
        queue.clear();
        assert_eq!(queue.try_recv_into(&mut out), Ok(None));
    }

    #[test]
    fn test_try_recv_into_corrupt_header_truncated_bounds() {
        // A length word that is within the payload area but larger than the
        // bytes actually buffered must be rejected as corrupt.
        let mut queue = RingQueue::<TEST_CAPACITY>::default();
        assert!(queue.try_send(&[1, 2, 3]).is_ok());

        // Claim a length larger than the buffered record (5 payload bytes).
        let bogus = (TEST_CAPACITY - HEADER_SIZE).to_le_bytes();
        queue.debug_buffer_mut()[0..HEADER_SIZE].copy_from_slice(&bogus);

        let mut out = [0u8; TEST_CAPACITY];
        assert_eq!(queue.try_recv_into(&mut out), Err(RingError::Corrupt));
    }

    #[test]
    fn test_try_recv_into_max_length() {
        let mut queue = RingQueue::<TEST_CAPACITY>::default();
        let payload = vec![0xAAu8; TEST_CAPACITY - HEADER_SIZE];
        assert!(queue.try_send(&payload).is_ok());

        let mut out = vec![0u8; TEST_CAPACITY - HEADER_SIZE];
        assert_eq!(queue.try_recv_into(&mut out).unwrap(), Some(payload.len()));
        assert_eq!(out, payload);

        // A too-small output buffer must be rejected, not truncated.
        assert!(queue.try_send(&payload).is_ok());
        let mut small = [0u8; 1];
        assert_eq!(queue.try_recv_into(&mut small), Err(RingError::TooSmall));
    }

    #[test]
    fn test_try_recv_into_message_split_across_wrap() {
        const BUF_SIZE: usize = HEADER_SIZE + 2 + HEADER_SIZE / 2;
        let mut queue = RingQueue::<BUF_SIZE>::default();
        let msg1 = [0x11u8; 2];
        let msg2 = [0x22u8; 2];

        assert!(queue.try_send(&msg1).is_ok());
        let mut out = [0u8; BUF_SIZE];
        assert_eq!(queue.try_recv_into(&mut out).unwrap(), Some(2));
        assert_eq!(&out[..2], &msg1);

        assert!(queue.try_send(&msg2).is_ok());
        let mut out2 = [0u8; BUF_SIZE];
        assert_eq!(queue.try_recv_into(&mut out2).unwrap(), Some(2));
        assert_eq!(&out2[..2], &msg2);
        assert_eq!(queue.try_recv_into(&mut out2), Ok(None));
    }
}
