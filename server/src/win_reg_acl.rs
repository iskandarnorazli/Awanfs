//! Windows registry key DACL hardening for persisted service credentials (#858).
//!
//! By default, keys under `HKLM\SYSTEM\CurrentControlSet\Services\<svc>` inherit read
//! permissions for `BUILTIN\Users`. When `awanfs service install` forwards sensitive
//! environment variables (such as `AWANFS_ACCESS_KEY` / `AWANFS_SECRET_KEY`) into the
//! service's `Environment` registry value, this module replaces the key's DACL with a
//! protected DACL (`D:P`) granting access only to `SYSTEM`, `Administrators`, and
//! (when resolvable) the service's own virtual account (`NT SERVICE\awanfs`) *before*
//! writing the value.

#![cfg(windows)]

use std::ffi::{c_void, OsStr};
use std::os::windows::ffi::OsStrExt;
use windows_sys::Win32::System::Registry::{
    RegCloseKey, RegCreateKeyExW, RegSetValueExW, HKEY, HKEY_CURRENT_USER, HKEY_LOCAL_MACHINE,
    KEY_WRITE, REG_OPTION_NON_VOLATILE,
};

/// Well-known Windows registry hives accepted by [`set_hardened_registry_value`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RegRoot {
    LocalMachine,
    CurrentUser,
}

impl RegRoot {
    fn as_hkey(self) -> HKEY {
        match self {
            RegRoot::LocalMachine => HKEY_LOCAL_MACHINE,
            RegRoot::CurrentUser => HKEY_CURRENT_USER,
        }
    }
}

const WRITE_DAC: u32 = 0x0004_0000;
const DACL_SECURITY_INFORMATION: u32 = 0x0000_0004;
const SDDL_REVISION_1: u32 = 1;
const ERROR_INSUFFICIENT_BUFFER: u32 = 122;
const ERROR_NONE_MAPPED: u32 = 1332;

#[link(name = "advapi32")]
extern "system" {
    fn ConvertStringSecurityDescriptorToSecurityDescriptorW(
        string_security_descriptor: *const u16,
        string_sd_revision: u32,
        security_descriptor: *mut *mut c_void,
        security_descriptor_size: *mut u32,
    ) -> i32;

    fn ConvertSecurityDescriptorToStringSecurityDescriptorW(
        security_descriptor: *const c_void,
        requested_string_sd_revision: u32,
        security_information: u32,
        string_security_descriptor: *mut *mut u16,
        string_security_descriptor_len: *mut u32,
    ) -> i32;

    fn RegSetKeySecurity(
        hkey: HKEY,
        security_information: u32,
        p_security_descriptor: *const c_void,
    ) -> u32;

    fn RegGetKeySecurity(
        hkey: HKEY,
        security_information: u32,
        p_security_descriptor: *mut c_void,
        lpcb_security_descriptor: *mut u32,
    ) -> u32;

    fn LookupAccountNameW(
        lp_system_name: *const u16,
        lp_account_name: *const u16,
        sid: *mut c_void,
        cb_sid: *mut u32,
        referenced_domain_name: *mut u16,
        cch_referenced_domain_name: *mut u32,
        pe_use: *mut u32,
    ) -> i32;

    fn ConvertSidToStringSidW(sid: *const c_void, string_sid: *mut *mut u16) -> i32;
}

#[link(name = "kernel32")]
extern "system" {
    fn LocalFree(hmem: *mut c_void) -> *mut c_void;
    fn GetLastError() -> u32;
}

struct LocalAllocGuard(*mut c_void);

impl Drop for LocalAllocGuard {
    fn drop(&mut self) {
        if !self.0.is_null() {
            // SAFETY: pointer was allocated by `ConvertStringSecurityDescriptor*` or `ConvertSidToStringSidW`.
            unsafe {
                LocalFree(self.0);
            }
        }
    }
}

fn to_wide_null(s: &str) -> Result<Vec<u16>, String> {
    if s.contains('\0') {
        return Err("Win32 string argument contains interior NUL byte".to_string());
    }
    Ok(OsStr::new(s).encode_wide().chain(std::iter::once(0)).collect())
}

/// Resolves a Windows account name (such as `NT SERVICE\awanfs`) to its SDDL string SID (`S-1-5-...`).
/// Returns `Ok(None)` if the account does not exist (`ERROR_NONE_MAPPED`).
fn lookup_account_string_sid(account: &str) -> Result<Option<String>, String> {
    let acct_w = to_wide_null(account)?;
    let mut sid_len: u32 = 0;
    let mut domain_len: u32 = 0;
    let mut sid_use: u32 = 0;

    // SAFETY: probing required buffer lengths with null output pointers is documented by Win32.
    let ok = unsafe {
        LookupAccountNameW(
            std::ptr::null(),
            acct_w.as_ptr(),
            std::ptr::null_mut(),
            &mut sid_len,
            std::ptr::null_mut(),
            &mut domain_len,
            &mut sid_use,
        )
    };
    if ok == 0 {
        // SAFETY: reads thread-local Win32 last error code.
        let err = unsafe { GetLastError() };
        if err == ERROR_NONE_MAPPED {
            return Ok(None);
        }
        if err != ERROR_INSUFFICIENT_BUFFER {
            return Err(format!("LookupAccountNameW({}) failed with {}", account, err));
        }
    }

    // `SID` requires 4-byte alignment; allocate as `Vec<u32>`.
    let mut sid_buf = vec![0u32; (sid_len as usize).div_ceil(4)];
    let mut domain_buf = vec![0u16; domain_len as usize];
    // SAFETY: buffers are aligned and at least the sizes returned by the first `LookupAccountNameW` call.
    let ok = unsafe {
        LookupAccountNameW(
            std::ptr::null(),
            acct_w.as_ptr(),
            sid_buf.as_mut_ptr() as *mut c_void,
            &mut sid_len,
            domain_buf.as_mut_ptr(),
            &mut domain_len,
            &mut sid_use,
        )
    };
    if ok == 0 {
        // SAFETY: reads thread-local Win32 last error code.
        let err = unsafe { GetLastError() };
        return Err(format!("LookupAccountNameW({}) failed with {}", account, err));
    }

    let mut str_sid_ptr: *mut u16 = std::ptr::null_mut();
    // SAFETY: `sid_buf` contains a valid 4-byte-aligned SID populated by `LookupAccountNameW`.
    let conv_ok = unsafe { ConvertSidToStringSidW(sid_buf.as_ptr() as *const c_void, &mut str_sid_ptr) };
    if conv_ok == 0 || str_sid_ptr.is_null() {
        // SAFETY: reads thread-local Win32 last error code.
        let err = unsafe { GetLastError() };
        return Err(format!("ConvertSidToStringSidW({}) failed with {}", account, err));
    }
    let _guard = LocalAllocGuard(str_sid_ptr as *mut c_void);

    // SAFETY: `str_sid_ptr` is NUL-terminated UTF-16 allocated by `ConvertSidToStringSidW`.
    let mut len = 0usize;
    unsafe {
        while *str_sid_ptr.add(len) != 0 {
            len += 1;
        }
        let slice = std::slice::from_raw_parts(str_sid_ptr, len);
        Ok(Some(String::from_utf16_lossy(slice)))
    }
}

/// Builds a protected registry DACL (`D:P`) granting full access only to `SYSTEM` (`SY`)
/// and `Administrators` (`BA`), plus read-only (`KR`) to `service_account` when resolvable.
/// Blocks inheritance so `BUILTIN\Users`, `Authenticated Users`, and `Everyone` have zero access.
pub fn build_service_key_sddl(service_account: Option<&str>) -> Result<String, String> {
    let mut sddl = String::from("D:P(A;CI;KA;;;SY)(A;CI;KA;;;BA)");
    if let Some(acct) = service_account {
        if let Some(sid) = lookup_account_string_sid(acct)? {
            sddl.push_str(&format!("(A;CI;KR;;;{})", sid));
        }
    }
    Ok(sddl)
}

/// Applies an SDDL DACL string to an already-open registry key handle (`WRITE_DAC` required).
///
/// # Safety
/// `hkey` must be a valid open Windows registry handle granted `WRITE_DAC`.
pub unsafe fn apply_sddl_to_hkey(hkey: HKEY, sddl: &str) -> Result<(), String> {
    let sddl_w = to_wide_null(sddl)?;
    let mut sd_ptr: *mut c_void = std::ptr::null_mut();
    // SAFETY: `sddl_w` is NUL-terminated UTF-16; `sd_ptr` receives the LocalAlloc security descriptor.
    let ok = unsafe {
        ConvertStringSecurityDescriptorToSecurityDescriptorW(
            sddl_w.as_ptr(),
            SDDL_REVISION_1,
            &mut sd_ptr,
            std::ptr::null_mut(),
        )
    };
    if ok == 0 || sd_ptr.is_null() {
        // SAFETY: reads thread-local Win32 last error code.
        let err = unsafe { GetLastError() };
        return Err(format!(
            "ConvertStringSecurityDescriptorToSecurityDescriptorW failed with {}",
            err
        ));
    }
    let _guard = LocalAllocGuard(sd_ptr);

    // SAFETY: `hkey` is a valid key handle opened with `WRITE_DAC`, and `sd_ptr` is a valid SD.
    let status = unsafe { RegSetKeySecurity(hkey, DACL_SECURITY_INFORMATION, sd_ptr) };
    if status != 0 {
        return Err(format!("RegSetKeySecurity failed with {}", status));
    }
    Ok(())
}

/// Reads back the DACL of an open registry key handle (`READ_CONTROL` required) as an SDDL string.
///
/// # Safety
/// `hkey` must be a valid open Windows registry handle granted `READ_CONTROL`.
pub unsafe fn read_hkey_dacl_sddl(hkey: HKEY) -> Result<String, String> {
    let mut size: u32 = 0;
    // SAFETY: probing required buffer size with null pointer.
    let probe = unsafe { RegGetKeySecurity(hkey, DACL_SECURITY_INFORMATION, std::ptr::null_mut(), &mut size) };
    if probe != ERROR_INSUFFICIENT_BUFFER && probe != 0 {
        return Err(format!("RegGetKeySecurity(probe) failed with {}", probe));
    }
    // `SECURITY_DESCRIPTOR` requires 8-byte alignment on 64-bit Windows; allocate as `Vec<u64>`.
    let mut buf = vec![0u64; (size as usize).div_ceil(8)];
    // SAFETY: `buf` is 8-byte-aligned and at least `size` bytes long.
    let status = unsafe {
        RegGetKeySecurity(
            hkey,
            DACL_SECURITY_INFORMATION,
            buf.as_mut_ptr() as *mut c_void,
            &mut size,
        )
    };
    if status != 0 {
        return Err(format!("RegGetKeySecurity failed with {}", status));
    }

    let mut out_ptr: *mut u16 = std::ptr::null_mut();
    let mut out_len: u32 = 0;
    // SAFETY: `buf` contains a valid binary security descriptor returned by `RegGetKeySecurity`.
    let ok = unsafe {
        ConvertSecurityDescriptorToStringSecurityDescriptorW(
            buf.as_ptr() as *const c_void,
            SDDL_REVISION_1,
            DACL_SECURITY_INFORMATION,
            &mut out_ptr,
            &mut out_len,
        )
    };
    if ok == 0 || out_ptr.is_null() {
        // SAFETY: reads thread-local Win32 last error code.
        let err = unsafe { GetLastError() };
        return Err(format!(
            "ConvertSecurityDescriptorToStringSecurityDescriptorW failed with {}",
            err
        ));
    }
    let _guard = LocalAllocGuard(out_ptr as *mut c_void);

    // SAFETY: `out_ptr` is NUL-terminated UTF-16 allocated by Win32.
    let mut len = 0usize;
    unsafe {
        while *out_ptr.add(len) != 0 {
            len += 1;
        }
        let slice = std::slice::from_raw_parts(out_ptr, len);
        Ok(String::from_utf16_lossy(slice))
    }
}

/// Opens/creates `subkey` under `root`, applies the protected service DACL **before** writing
/// `name`, and then sets the registry value. Fails closed if DACL hardening fails.
pub fn set_hardened_registry_value(
    root: RegRoot,
    subkey: &str,
    name: &str,
    kind: u32,
    data: &[u8],
    service_account: Option<&str>,
) -> Result<(), String> {
    let data_len = u32::try_from(data.len())
        .map_err(|_| format!("registry value {} exceeds u32 length ({})", name, data.len()))?;
    let sddl = build_service_key_sddl(service_account)?;
    let subkey_w = to_wide_null(subkey)?;
    let name_w = to_wide_null(name)?;
    let mut hkey: HKEY = std::ptr::null_mut();
    // SAFETY: `root.as_hkey()` is a predefined Win32 hive handle, `subkey_w` is NUL-terminated
    // UTF-16, and `hkey` receives the opened/created key handle.
    let status = unsafe {
        RegCreateKeyExW(
            root.as_hkey(),
            subkey_w.as_ptr(),
            0,
            std::ptr::null(),
            REG_OPTION_NON_VOLATILE,
            KEY_WRITE | WRITE_DAC,
            std::ptr::null(),
            &mut hkey,
            std::ptr::null_mut(),
        )
    };
    if status != 0 {
        return Err(format!("RegCreateKeyExW({}) failed with {}", subkey, status));
    }

    // SAFETY: `hkey` was just opened with `KEY_WRITE | WRITE_DAC`.
    let harden_res = unsafe { apply_sddl_to_hkey(hkey, &sddl) };
    let write_res = if let Err(e) = harden_res {
        Err(format!("failed to harden DACL on {}: {}", subkey, e))
    } else {
        // SAFETY: `hkey` is valid, `name_w` is NUL-terminated UTF-16, and `data_len` is exact.
        let set_status = unsafe {
            RegSetValueExW(
                hkey,
                name_w.as_ptr(),
                0,
                kind,
                data.as_ptr(),
                data_len,
            )
        };
        if set_status != 0 {
            Err(format!(
                "RegSetValueExW({}\\{}) failed with {}",
                subkey, name, set_status
            ))
        } else {
            Ok(())
        }
    };

    // SAFETY: `hkey` was opened by `RegCreateKeyExW`.
    unsafe {
        RegCloseKey(hkey);
    }
    write_res
}
