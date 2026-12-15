//! awan-storage/server/src/direct_io.rs
//! 4096-Byte Sector-Aligned Direct I/O Buffer Allocation and Positional I/O

use std::alloc::{alloc_zeroed, dealloc, Layout};
use std::fs::{File, OpenOptions};
use std::io;
use std::ops::{Deref, DerefMut};
use std::path::Path;

pub const SECTOR_SIZE: usize = 4096;

/// RAII 4096-byte physical sector aligned byte buffer.
pub struct AlignedBuffer {
    ptr: *mut u8,
    layout: Layout,
    len: usize,
}

unsafe impl Send for AlignedBuffer {}
unsafe impl Sync for AlignedBuffer {}

impl AlignedBuffer {
    /// Allocates a zeroed buffer whose memory address and length are multiples of 4096 bytes.
    pub fn new(min_capacity: usize) -> Self {
        let len = if min_capacity == 0 {
            SECTOR_SIZE
        } else {
            min_capacity
                .checked_next_multiple_of(SECTOR_SIZE)
                .expect("AlignedBuffer capacity overflow")
        };

        let layout = Layout::from_size_align(len, SECTOR_SIZE)
            .expect("Valid layout with 4096-byte alignment");

        // Zeroed: every byte of the buffer may reach the disk (superblock tail, needle padding), and
        // handing out a slice of uninitialised memory is undefined behaviour.
        let ptr = unsafe { alloc_zeroed(layout) };
        if ptr.is_null() {
            std::alloc::handle_alloc_error(layout);
        }

        Self { ptr, layout, len }
    }

    pub fn from_slice(data: &[u8]) -> Self {
        let mut buf = Self::new(data.len());
        buf[..data.len()].copy_from_slice(data);
        buf
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn as_ptr(&self) -> *const u8 {
        self.ptr
    }

    pub fn as_mut_ptr(&mut self) -> *mut u8 {
        self.ptr
    }
}

impl Deref for AlignedBuffer {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
    }
}

impl DerefMut for AlignedBuffer {
    fn deref_mut(&mut self) -> &mut Self::Target {
        unsafe { std::slice::from_raw_parts_mut(self.ptr, self.len) }
    }
}

impl Drop for AlignedBuffer {
    fn drop(&mut self) {
        unsafe {
            dealloc(self.ptr, self.layout);
        }
    }
}

/// Cross-platform aligned file wrapper with Direct I/O and graceful fallback.
pub struct AlignedFile {
    file: File,
    direct_io_active: bool,
}

impl AlignedFile {
    /// Opens or creates a file with Direct I/O flags if supported by the OS/filesystem.
    pub fn open_direct(path: &Path, read_only: bool) -> io::Result<Self> {
        let mut opts = OpenOptions::new();
        opts.read(true);
        if !read_only {
            opts.write(true).create(true);
        }

        let force_direct = std::env::var("AWAN_DIRECT_IO").ok().as_deref() == Some("1");

        #[cfg(target_os = "windows")]
        if force_direct {
            use std::os::windows::fs::OpenOptionsExt;
            // 0x20000000 = FILE_FLAG_NO_BUFFERING
            let mut direct_opts = opts.clone();
            direct_opts.custom_flags(0x20000000);
            if let Ok(file) = direct_opts.open(path) {
                return Ok(Self {
                    file,
                    direct_io_active: true,
                });
            }
        }

        #[cfg(target_os = "linux")]
        if force_direct {
            use std::os::unix::fs::OpenOptionsExt;
            let mut direct_opts = opts.clone();
            direct_opts.custom_flags(libc::O_DIRECT);
            if let Ok(file) = direct_opts.open(path) {
                return Ok(Self {
                    file,
                    direct_io_active: true,
                });
            }
        }

        // Fallback to standard aligned file I/O
        let file = opts.open(path)?;
        Ok(Self {
            file,
            direct_io_active: false,
        })
    }

    /// Opens or creates a file for reading and writing through the page cache, never with
    /// direct I/O: for small unaligned writes such as a volume's journal.
    pub fn open_buffered(path: &Path) -> io::Result<Self> {
        let file = OpenOptions::new().read(true).write(true).create(true).truncate(false).open(path)?;
        Ok(Self { file, direct_io_active: false })
    }

    pub fn is_direct_io(&self) -> bool {
        self.direct_io_active
    }

    pub fn file(&self) -> &File {
        &self.file
    }

    /// Positional write of a 4096-byte aligned buffer at a 4096-byte aligned offset.
    /// Lock-free and thread-safe across concurrent callers without holding a file mutex.
    pub fn write_aligned_at(&self, offset: u64, buf: &[u8]) -> io::Result<()> {
        debug_assert_eq!(offset % SECTOR_SIZE as u64, 0, "offset must be 4096-byte aligned");
        debug_assert_eq!(buf.len() % SECTOR_SIZE, 0, "buffer size must be 4096-byte aligned");

        #[cfg(target_os = "windows")]
        {
            use std::os::windows::fs::FileExt;
            let mut total_written = 0;
            while total_written < buf.len() {
                let n = self.file.seek_write(&buf[total_written..], offset + total_written as u64)?;
                if n == 0 {
                    return Err(io::Error::new(io::ErrorKind::WriteZero, "zero bytes written in seek_write"));
                }
                total_written += n;
            }
            Ok(())
        }

        #[cfg(target_os = "linux")]
        {
            use std::os::unix::fs::FileExt;
            self.file.write_all_at(buf, offset)?;
            Ok(())
        }

        #[cfg(not(any(target_os = "windows", target_os = "linux")))]
        {
            use std::io::{Seek, SeekFrom, Write};
            let mut file_clone = self.file.try_clone()?;
            file_clone.seek(SeekFrom::Start(offset))?;
            file_clone.write_all(buf)?;
            Ok(())
        }
    }

    /// Positional read into a 4096-byte aligned buffer from a 4096-byte aligned offset.
    /// Lock-free and thread-safe across concurrent callers.
    pub fn read_aligned_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        debug_assert_eq!(offset % SECTOR_SIZE as u64, 0, "offset must be 4096-byte aligned");
        debug_assert_eq!(buf.len() % SECTOR_SIZE, 0, "buffer size must be 4096-byte aligned");

        #[cfg(target_os = "windows")]
        {
            use std::os::windows::fs::FileExt;
            let mut total_read = 0;
            while total_read < buf.len() {
                let n = self.file.seek_read(&mut buf[total_read..], offset + total_read as u64)?;
                if n == 0 {
                    return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "unexpected eof in seek_read"));
                }
                total_read += n;
            }
            Ok(())
        }

        #[cfg(target_os = "linux")]
        {
            use std::os::unix::fs::FileExt;
            self.file.read_exact_at(buf, offset)?;
            Ok(())
        }

        #[cfg(not(any(target_os = "windows", target_os = "linux")))]
        {
            use std::io::{Read, Seek, SeekFrom};
            let mut file_clone = self.file.try_clone()?;
            file_clone.seek(SeekFrom::Start(offset))?;
            file_clone.read_exact(buf)?;
            Ok(())
        }
    }

    pub fn set_len(&self, size: u64) -> io::Result<()> {
        self.file.set_len(size)
    }

    pub fn make_sparse(&self) -> io::Result<()> {
        #[cfg(target_os = "windows")]
        {
            use std::os::windows::io::AsRawHandle;
            extern "system" {
                fn DeviceIoControl(
                    hDevice: *mut std::ffi::c_void,
                    dwIoControlCode: u32,
                    lpInBuffer: *mut std::ffi::c_void,
                    nInBufferSize: u32,
                    lpOutBuffer: *mut std::ffi::c_void,
                    nOutBufferSize: u32,
                    lpBytesReturned: *mut u32,
                    lpOverlapped: *mut std::ffi::c_void,
                ) -> i32;
            }
            const FSCTL_SET_SPARSE: u32 = 0x000900C4;
            let mut bytes_returned: u32 = 0;
            let handle = self.file.as_raw_handle();
            let res = unsafe {
                DeviceIoControl(
                    handle as *mut _,
                    FSCTL_SET_SPARSE,
                    std::ptr::null_mut(),
                    0,
                    std::ptr::null_mut(),
                    0,
                    &mut bytes_returned,
                    std::ptr::null_mut(),
                )
            };
            if res == 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        }

        #[cfg(not(target_os = "windows"))]
        {
            Ok(())
        }
    }

    pub fn metadata(&self) -> io::Result<std::fs::Metadata> {
        self.file.metadata()
    }

    pub fn sync_all(&self) -> io::Result<()> {
        self.file.sync_all()
    }

    /// `fdatasync` on Unix, `FlushFileBuffers` on Windows: the data and the size are durable.
    pub fn sync_data(&self) -> io::Result<()> {
        self.file.sync_data()
    }

    /// Clones a 4096-byte aligned byte range directly from `src` at `src_offset` to `dest_offset`
    /// via Linux `ioctl(FICLONERANGE)` without copying payload bytes. Returns
    /// `io::ErrorKind::Unsupported` outside Linux or `InvalidInput` on unaligned arguments.
    pub fn clone_range_from(&self, src: &AlignedFile, src_offset: u64, len: u64, dest_offset: u64) -> io::Result<()> {
        let align = SECTOR_SIZE as u64;
        if !src_offset.is_multiple_of(align) || !dest_offset.is_multiple_of(align) || !len.is_multiple_of(align) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "FICLONERANGE requires 4096-byte aligned offset and length",
            ));
        }
        if len == 0 {
            return Ok(());
        }

        #[cfg(target_os = "linux")]
        {
            use std::os::unix::io::AsRawFd;

            #[repr(C)]
            struct FileCloneRange {
                src_fd: i64,
                src_offset: u64,
                src_length: u64,
                dest_offset: u64,
            }
            const _: () = assert!(std::mem::size_of::<FileCloneRange>() == 32);
            const FICLONERANGE: libc::Ioctl = 0x4020_940d as libc::Ioctl;

            let range = FileCloneRange {
                src_fd: src.file.as_raw_fd() as i64,
                src_offset,
                src_length: len,
                dest_offset,
            };
            let rc = unsafe {
                libc::ioctl(
                    self.file.as_raw_fd(),
                    FICLONERANGE,
                    &range as *const FileCloneRange,
                )
            };
            if rc < 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        }

        #[cfg(not(target_os = "linux"))]
        {
            let _ = (src, src_offset, len, dest_offset);
            Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "FICLONERANGE is only supported on Linux",
            ))
        }
    }
}

/// A positioned write of all of `buf` at `offset` (no alignment), without a shared cursor.
pub fn write_all_at(file: &File, offset: u64, buf: &[u8]) -> io::Result<()> {
    #[cfg(target_os = "windows")]
    {
        use std::os::windows::fs::FileExt;
        let mut total = 0;
        while total < buf.len() {
            let n = file.seek_write(&buf[total..], offset + total as u64)?;
            if n == 0 {
                return Err(io::Error::new(io::ErrorKind::WriteZero, "zero bytes written in seek_write"));
            }
            total += n;
        }
        Ok(())
    }

    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::FileExt;
        file.write_all_at(buf, offset)
    }

    #[cfg(not(any(target_os = "windows", target_os = "linux")))]
    {
        use std::io::{Seek, SeekFrom, Write};
        let mut file_clone = file.try_clone()?;
        file_clone.seek(SeekFrom::Start(offset))?;
        file_clone.write_all(buf)
    }
}

/// A positioned read through the page cache (no alignment), on a file opened without direct
/// I/O. Lock-free across callers: no shared cursor. Pages read this way stay in the page
/// cache but not in the process's RSS, unlike pages read through a mapping (#155).
pub fn read_exact_at(file: &File, offset: u64, buf: &mut [u8]) -> io::Result<()> {
    #[cfg(target_os = "windows")]
    {
        use std::os::windows::fs::FileExt;
        let mut total_read = 0;
        while total_read < buf.len() {
            let n = file.seek_read(&mut buf[total_read..], offset + total_read as u64)?;
            if n == 0 {
                return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "unexpected eof in seek_read"));
            }
            total_read += n;
        }
        Ok(())
    }

    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::FileExt;
        file.read_exact_at(buf, offset)
    }

    #[cfg(not(any(target_os = "windows", target_os = "linux")))]
    {
        use std::io::{Read, Seek, SeekFrom};
        let mut file_clone = file.try_clone()?;
        file_clone.seek(SeekFrom::Start(offset))?;
        file_clone.read_exact(buf)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn aligned_buffer_sizes_alignment_reads_writes_and_drop() {
        let sizes = [0usize, 1, SECTOR_SIZE, SECTOR_SIZE + 1, 1024 * 1024];
        for (idx, &size) in sizes.iter().enumerate() {
            let mut buf = AlignedBuffer::new(size);
            let expected_len = if size == 0 {
                SECTOR_SIZE
            } else {
                size.div_ceil(SECTOR_SIZE) * SECTOR_SIZE
            };
            assert_eq!(buf.len(), expected_len);
            assert!(!buf.is_empty());
            assert_eq!((buf.as_ptr() as usize) % SECTOR_SIZE, 0);
            let slice: &[u8] = &buf;
            assert_eq!(buf.as_ptr(), slice.as_ptr());
            let ptr = buf.as_mut_ptr();
            let slice_mut: &mut [u8] = &mut buf;
            assert_eq!(ptr, slice_mut.as_mut_ptr());

            let len = buf.len();
            if len <= 8192 {
                assert!(buf.iter().all(|&b| b == 0));
            } else {
                for off in (0..len).step_by(SECTOR_SIZE) {
                    assert_eq!(buf[off], 0);
                }
                assert_eq!(buf[len / 2], 0);
                assert_eq!(buf[len - 1], 0);
            }

            let tag = (idx as u8).wrapping_add(0x41);
            buf[0] = tag;
            buf[len / 2] = tag ^ 0x55;
            buf[len - 1] = tag ^ 0xAA;

            let ro: &[u8] = &buf;
            assert_eq!(ro[0], tag);
            assert_eq!(ro[len / 2], tag ^ 0x55);
            assert_eq!(ro[len - 1], tag ^ 0xAA);
            assert_eq!(unsafe { *buf.as_ptr().add(len - 1) }, tag ^ 0xAA);
        }

        let payload = b"awanfs-aligned-buffer-slice";
        let from = AlignedBuffer::from_slice(payload);
        assert_eq!(from.len(), SECTOR_SIZE);
        assert_eq!((from.as_ptr() as usize) % SECTOR_SIZE, 0);
        assert_eq!(&from[..payload.len()], payload);
        assert!(from[payload.len()..].iter().all(|&b| b == 0));
    }

    #[test]
    fn aligned_buffer_send_and_sync_across_threads() {
        let payload = b"cross-thread-aligned-payload";
        let buf = AlignedBuffer::from_slice(payload);
        let moved = std::thread::spawn(move || {
            let mut inner = buf;
            inner[SECTOR_SIZE - 1] = 0x5A;
            inner
        })
        .join()
        .expect("sender thread panicked");

        let shared = Arc::new(moved);
        let mut readers = Vec::new();
        for _ in 0..2 {
            let s = Arc::clone(&shared);
            readers.push(std::thread::spawn(move || {
                assert_eq!(&s[..payload.len()], payload);
                assert_eq!(s[SECTOR_SIZE - 1], 0x5A);
            }));
        }
        for r in readers {
            r.join().expect("reader thread panicked");
        }
    }
}
