use std::fs::{File, OpenOptions};
use std::hint::black_box;
use std::io::{self, Write};
use std::path::PathBuf;
use std::time::Instant;

struct ReadOnlyMmap {
    ptr: *const u8,
    len: usize,
    #[cfg(windows)]
    mapping: isize,
}

impl ReadOnlyMmap {
    fn map(file: &File, len: usize) -> io::Result<Self> {
        #[cfg(windows)]
        {
            use std::os::windows::io::AsRawHandle;
            #[link(name = "kernel32")]
            extern "system" {
                fn CreateFileMappingW(
                    file: isize,
                    attrs: *const core::ffi::c_void,
                    protect: u32,
                    max_size_high: u32,
                    max_size_low: u32,
                    name: *const u16,
                ) -> isize;
                fn MapViewOfFile(
                    mapping: isize,
                    desired_access: u32,
                    offset_high: u32,
                    offset_low: u32,
                    bytes_to_map: usize,
                ) -> *const u8;
                fn CloseHandle(handle: isize) -> i32;
            }
            const PAGE_READONLY: u32 = 0x02;
            const FILE_MAP_READ: u32 = 0x04;
            let handle = file.as_raw_handle() as isize;
            let mapping = unsafe {
                CreateFileMappingW(handle, std::ptr::null(), PAGE_READONLY, 0, 0, std::ptr::null())
            };
            if mapping == 0 {
                return Err(io::Error::last_os_error());
            }
            let ptr = unsafe { MapViewOfFile(mapping, FILE_MAP_READ, 0, 0, len) };
            if ptr.is_null() {
                let err = io::Error::last_os_error();
                unsafe { CloseHandle(mapping) };
                return Err(err);
            }
            Ok(Self { ptr, len, mapping })
        }
        #[cfg(unix)]
        {
            use std::os::unix::io::AsRawFd;
            extern "C" {
                fn mmap(
                    addr: *mut core::ffi::c_void,
                    len: usize,
                    prot: i32,
                    flags: i32,
                    fd: i32,
                    offset: i64,
                ) -> *mut core::ffi::c_void;
            }
            const PROT_READ: i32 = 1;
            const MAP_PRIVATE: i32 = 2;
            let ptr = unsafe {
                mmap(
                    std::ptr::null_mut(),
                    len,
                    PROT_READ,
                    MAP_PRIVATE,
                    file.as_raw_fd(),
                    0,
                )
            };
            if ptr == (!0usize as *mut core::ffi::c_void) {
                return Err(io::Error::last_os_error());
            }
            Ok(Self {
                ptr: ptr as *const u8,
                len,
            })
        }
    }

    fn as_slice(&self) -> &[u8] {
        unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
    }
}

impl Drop for ReadOnlyMmap {
    fn drop(&mut self) {
        #[cfg(windows)]
        {
            #[link(name = "kernel32")]
            extern "system" {
                fn UnmapViewOfFile(base: *const core::ffi::c_void) -> i32;
                fn CloseHandle(handle: isize) -> i32;
            }
            unsafe {
                UnmapViewOfFile(self.ptr as *const core::ffi::c_void);
                CloseHandle(self.mapping);
            }
        }
        #[cfg(unix)]
        {
            extern "C" {
                fn munmap(addr: *mut core::ffi::c_void, len: usize) -> i32;
            }
            unsafe {
                munmap(self.ptr as *mut core::ffi::c_void, self.len);
            }
        }
    }
}

fn read_exact_at(file: &File, offset: u64, buf: &mut [u8]) -> io::Result<()> {
    #[cfg(windows)]
    {
        use std::os::windows::fs::FileExt;
        let mut total = 0;
        while total < buf.len() {
            let n = file.seek_read(&mut buf[total..], offset + total as u64)?;
            if n == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "unexpected eof in seek_read",
                ));
            }
            total += n;
        }
        Ok(())
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        file.read_exact_at(buf, offset)
    }
}

struct XorShift64(u64);

impl XorShift64 {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
}

fn parse_arg<T: std::str::FromStr>(args: &[String], name: &str, default: T) -> T {
    for i in 0..args.len() {
        if args[i] == name && i + 1 < args.len() {
            if let Ok(v) = args[i + 1].parse::<T>() {
                return v;
            }
        }
    }
    default
}

fn parse_str_arg(args: &[String], name: &str) -> Option<String> {
    for i in 0..args.len() {
        if args[i] == name && i + 1 < args.len() {
            return Some(args[i + 1].clone());
        }
    }
    None
}

fn fold_sample(buf: &[u8]) -> u64 {
    let mid = buf.len() / 2;
    (buf[0] as u64)
        ^ ((buf[mid] as u64) << 8)
        ^ ((buf[buf.len() - 1] as u64) << 16)
}

fn percentile(sorted: &[u64], num: usize, den: usize) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = ((sorted.len() - 1) * num) / den;
    sorted[idx]
}

fn main() -> io::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let dir = parse_str_arg(&args, "--dir")
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir);
    let file_mib: usize = parse_arg(&args, "--file-mib", 48);
    let ops: usize = parse_arg(&args, "--ops", 100_000);
    let block_bytes: usize = parse_arg(&args, "--block-bytes", 4096);
    let seed: u64 = parse_arg(&args, "--seed", 42).max(1);

    let file_bytes = file_mib * 1024 * 1024;
    let blocks = file_bytes / block_bytes;
    assert!(blocks > 0, "file_bytes must be >= block_bytes");

    let file_path = dir.join(format!("awanfs_e1_probe_{}.bin", std::process::id()));
    {
        let mut f = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&file_path)?;
        let mut chunk = vec![0u8; 1024 * 1024];
        for (i, b) in chunk.iter_mut().enumerate() {
            *b = ((i * 31 + 7) & 0xff) as u8;
        }
        for m in 0..file_mib {
            chunk[0] = (m & 0xff) as u8;
            f.write_all(&chunk)?;
        }
        f.flush()?;
    }

    let mut rng = XorShift64(seed);
    let offsets: Vec<usize> = (0..ops)
        .map(|_| ((rng.next() as usize) % blocks) * block_bytes)
        .collect();

    let file = File::open(&file_path)?;
    let mut buf = vec![0u8; block_bytes];

    // Warm the OS file cache with one sequential pass.
    for b in 0..blocks {
        read_exact_at(&file, (b * block_bytes) as u64, &mut buf)?;
        black_box(&buf);
    }

    // Batch timing for mean_ns without per-op timer overhead.
    let mut seek_sum = 0u64;
    let t_seek_batch = Instant::now();
    for &off in &offsets {
        read_exact_at(&file, off as u64, &mut buf)?;
        seek_sum = seek_sum.wrapping_add(fold_sample(&buf));
        black_box(&buf);
    }
    let seek_batch_elapsed = t_seek_batch.elapsed();

    // Per-op timing for median and p99.
    let mut seek_samples = Vec::with_capacity(ops);
    for &off in &offsets {
        let t0 = Instant::now();
        read_exact_at(&file, off as u64, &mut buf)?;
        let dt = t0.elapsed().as_nanos() as u64;
        seek_samples.push(dt);
        black_box(&buf);
    }
    seek_samples.sort_unstable();
    let seek_med = percentile(&seek_samples, 50, 100);
    let seek_p99 = percentile(&seek_samples, 99, 100);
    let seek_mean = seek_batch_elapsed.as_nanos() as f64 / ops as f64;
    let seek_total_ms = seek_batch_elapsed.as_secs_f64() * 1000.0;

    // Map the same file and warm PTEs with one sequential copy pass.
    let mmap = ReadOnlyMmap::map(&file, file_bytes)?;
    let mapped = mmap.as_slice();
    for b in 0..blocks {
        let off = b * block_bytes;
        buf.copy_from_slice(&mapped[off..off + block_bytes]);
        black_box(&buf);
    }

    // Batch timing for mean_ns without per-op timer overhead.
    let mut mmap_sum = 0u64;
    let t_mmap_batch = Instant::now();
    for &off in &offsets {
        buf.copy_from_slice(&mapped[off..off + block_bytes]);
        mmap_sum = mmap_sum.wrapping_add(fold_sample(&buf));
        black_box(&buf);
    }
    let mmap_batch_elapsed = t_mmap_batch.elapsed();

    // Per-op timing for median and p99.
    let mut mmap_samples = Vec::with_capacity(ops);
    for &off in &offsets {
        let t0 = Instant::now();
        buf.copy_from_slice(&mapped[off..off + block_bytes]);
        let dt = t0.elapsed().as_nanos() as u64;
        mmap_samples.push(dt);
        black_box(&buf);
    }
    mmap_samples.sort_unstable();
    let mmap_med = percentile(&mmap_samples, 50, 100);
    let mmap_p99 = percentile(&mmap_samples, 99, 100);
    let mmap_mean = mmap_batch_elapsed.as_nanos() as f64 / ops as f64;
    let mmap_total_ms = mmap_batch_elapsed.as_secs_f64() * 1000.0;

    drop(mmap);
    drop(file);
    let _ = std::fs::remove_file(&file_path);

    if seek_sum != mmap_sum {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("checksum mismatch: seek={} mmap={}", seek_sum, mmap_sum),
        ));
    }

    let med_x = if mmap_med > 0 { seek_med as f64 / mmap_med as f64 } else { 0.0 };
    let p99_x = if mmap_p99 > 0 { seek_p99 as f64 / mmap_p99 as f64 } else { 0.0 };
    let mean_x = if mmap_mean > 0.0 { seek_mean / mmap_mean } else { 0.0 };

    println!(
        "os={} arch={} file_bytes={} block_bytes={} ops={} seed={}",
        std::env::consts::OS,
        std::env::consts::ARCH,
        file_bytes,
        block_bytes,
        ops,
        seed
    );
    println!(
        "seek_read median_ns={} p99_ns={} mean_ns={:.2} total_ms={:.2} checksum={}",
        seek_med, seek_p99, seek_mean, seek_total_ms, seek_sum
    );
    println!(
        "mmap_copy median_ns={} p99_ns={} mean_ns={:.2} total_ms={:.2} checksum={}",
        mmap_med, mmap_p99, mmap_mean, mmap_total_ms, mmap_sum
    );
    println!(
        "ratio median_x={:.2} p99_x={:.2} mean_x={:.2}",
        med_x, p99_x, mean_x
    );
    Ok(())
}
